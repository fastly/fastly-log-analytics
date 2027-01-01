from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest

from backend.core.clickhouse.client import ClickHouseClient
from backend.core.clickhouse.constants import (
    _QUERY_SETTINGS,
    REQUEST_FACTS_TABLE,
    REQUEST_FACTS_V2_TABLE,
)
from backend.core.clickhouse.params import _date_value
from backend.high_scale.capture import ALL_CAPTURED, insight_capture_mask
from backend.high_scale.insights import evaluator, sql_queries
from tests.high_scale._ch_test_helpers import ALL_FIELDS

pytestmark = pytest.mark.no_postgres


def _run_chdb(db: Any, sql: str, params: dict[str, Any], *, analyzer: int) -> list[dict[str, Any]]:
    bound = {k: _date_value(v) if isinstance(v, datetime) else str(v) for k, v in params.items()}
    raw = str(db.query(f"{sql} SETTINGS enable_analyzer={analyzer}", "JSON", params=bound))
    return list(json.loads(raw)["data"])


def _seed_tables(db: Any, *, include_shield: bool, b_vis: str, b_pend: str, now: datetime) -> None:
    db.query("SET session_timezone = 'UTC'")
    db.query(
        "CREATE TABLE high_scale_batch_publications ("
        "service_id String, domain String, generation UInt64, batch_id UUID, "
        "publication_state String, manifest_version UInt64"
        ") ENGINE = MergeTree() ORDER BY (service_id, domain, generation, batch_id)"
    )
    db.query(
        "INSERT INTO high_scale_batch_publications VALUES "
        f"('svc1', 'request', 1, '{b_vis}', 'visible', 1), "
        f"('svc1', 'request', 1, '{b_pend}', 'pending', 1)"
    )
    db.query(
        f"CREATE TABLE {REQUEST_FACTS_TABLE} ("
        "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
        "publication_state Enum8('pending' = 1, 'visible' = 2), client_ip String, url String, "
        "custom_fields Map(String, String), "
        "`_cf_resp_vary` LowCardinality(String) DEFAULT '', "
        "`_cf_cache` LowCardinality(String) DEFAULT '', "
        "`_cf_edge` LowCardinality(String) DEFAULT '', "
        "`_cf_rid` String DEFAULT '', "
        "`_cf_prid` String DEFAULT '', "
        "`_cf_pop` LowCardinality(String) DEFAULT '', "
        "`_cf_ottfb` String DEFAULT '', "
        "`_cf_ua` LowCardinality(String) DEFAULT '', "
        "`_cf_sample_prob` String DEFAULT '', "
        "`_cf_ddos_detected` LowCardinality(String) DEFAULT '', "
        "`_cf_fastly_error` LowCardinality(String) DEFAULT '', "
        "INDEX idx_publication_state publication_state TYPE minmax GRANULARITY 1"
        ") ENGINE = MergeTree() ORDER BY (service_id, toStartOfHour(event_timestamp), event_timestamp)"
    )
    db.query(
        f"CREATE TABLE {REQUEST_FACTS_V2_TABLE} ("
        "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
        "publication_state Enum8('pending' = 1, 'visible' = 2), client_ip Nullable(IPv6), url String, "
        "custom_fields Map(String, String), "
        "`_cf_resp_vary` LowCardinality(String) DEFAULT '', "
        "`_cf_cache` LowCardinality(String) DEFAULT '', "
        "`_cf_edge` Nullable(UInt8), "
        "`_cf_rid` String DEFAULT '', "
        "`_cf_prid` String DEFAULT '', "
        "`_cf_pop` LowCardinality(String) DEFAULT '', "
        "`_cf_ottfb` Nullable(UInt64), "
        "`_cf_ua` String DEFAULT '', "
        "`_cf_sample_prob` Nullable(Float64), "
        "`_cf_ddos_detected` Nullable(UInt8), "
        "`_cf_fastly_error` LowCardinality(String) DEFAULT ''"
        ") ENGINE = MergeTree() ORDER BY (service_id, toStartOfHour(event_timestamp), event_timestamp)"
    )
    w_ts = now - timedelta(minutes=30)
    b_ts = now - timedelta(hours=3)
    w_s = w_ts.strftime("%Y-%m-%d %H:%M:%S.000")
    b_s = b_ts.strftime("%Y-%m-%d %H:%M:%S.000")

    v1_rows: list[str] = []
    v2_rows: list[str] = []
    # vary_fragmentation rows: '*', 'Cookie', 'Accept-Encoding, User-Agent', 'x*' (must NOT match!), 'accept-encoding', ''
    vary_cases = [
        ("*", 22, "HIT", "visible", b_vis),
        ("Cookie", 21, "MISS", "visible", b_vis),
        ("Accept-Encoding, User-Agent", 20, "HIT-STALE", "visible", b_vis),
        ("x*", 25, "HIT", "visible", b_vis),
        ("accept-encoding", 25, "HIT", "visible", b_vis),
        ("Cookie", 25, "HIT", "pending", b_pend),
    ]
    for vary_val, cnt, cache_val, pub_state, bid in vary_cases:
        url_val = f"/v/{vary_val.replace(',', '_').replace(' ', '')}"
        for _ in range(cnt):
            v1_rows.append(
                f"('svc1', '{w_s}', '{bid}', '{pub_state}', '1.2.3.4', '{url_val}', "
                f"map('resp_vary', '{vary_val}', 'cache', '{cache_val}'), "
                f"'{vary_val}', '{cache_val}', '', '', '', '', '', '', '', '', '')"
            )
            v2_rows.append(
                f"('svc1', '{w_s}', '{bid}', '{pub_state}', toIPv6('::ffff:1.2.3.4'), '{url_val}', "
                f"map(), '{vary_val}', '{cache_val}', NULL, '', '', '', NULL, '', NULL, NULL, '')"
            )

    # shield_path_degradation rows (edge only, or edge + shield)
    for i in range(6):
        v1_rows.append(
            f"('svc1', '{w_s}', '{b_vis}', 'visible', '2.2.2.{i}', '/e', "
            f"map('edge', 'true', 'rid', 'r{i}', 'pop', 'FRA', 'ottfb', '10000'), "
            f"'', '', 'true', 'r{i}', '', 'FRA', '10000', '', '', '', '')"
        )
        v2_rows.append(
            f"('svc1', '{w_s}', '{b_vis}', 'visible', toIPv6('::ffff:2.2.2.{i}'), '/e', "
            f"map(), '', '', 1, 'r{i}', '', 'FRA', 10000, '', NULL, NULL, '')"
        )
        v1_rows.append(
            f"('svc1', '{b_s}', '{b_vis}', 'visible', '2.2.2.{i}', '/e', "
            f"map('edge', 'true', 'rid', 'rb{i}', 'pop', 'FRA', 'ottfb', '4000'), "
            f"'', '', 'true', 'rb{i}', '', 'FRA', '4000', '', '', '', '')"
        )
        v2_rows.append(
            f"('svc1', '{b_s}', '{b_vis}', 'visible', toIPv6('::ffff:2.2.2.{i}'), '/e', "
            f"map(), '', '', 1, 'rb{i}', '', 'FRA', 4000, '', NULL, NULL, '')"
        )
        if include_shield:
            v1_rows.append(
                f"('svc1', '{w_s}', '{b_vis}', 'visible', '3.3.3.{i}', '/s', "
                f"map('edge', 'false', 'prid', 'r{i}', 'pop', 'IAD', 'ottfb', '2000'), "
                f"'', '', 'false', '', 'r{i}', 'IAD', '2000', '', '', '', '')"
            )
            v2_rows.append(
                f"('svc1', '{w_s}', '{b_vis}', 'visible', toIPv6('::ffff:3.3.3.{i}'), '/s', "
                f"map(), '', '', 0, '', 'r{i}', 'IAD', 2000, '', NULL, NULL, '')"
            )
            v1_rows.append(
                f"('svc1', '{b_s}', '{b_vis}', 'visible', '3.3.3.{i}', '/s', "
                f"map('edge', 'false', 'prid', 'rb{i}', 'pop', 'IAD', 'ottfb', '1000'), "
                f"'', '', 'false', '', 'rb{i}', 'IAD', '1000', '', '', '', '')"
            )
            v2_rows.append(
                f"('svc1', '{b_s}', '{b_vis}', 'visible', toIPv6('::ffff:3.3.3.{i}'), '/s', "
                f"map(), '', '', 0, '', 'rb{i}', 'IAD', 1000, '', NULL, NULL, '')"
            )

    # stale_browser_version rows: two Chrome 120 UAs sharing overlapping IPs + bot Chrome 120 + modern Chrome 135
    for i in range(300):
        ip_a = f"10.0.0.{i % 10}"
        ip_b = f"10.0.0.{(i + 5) % 10}"
        ua_a = "Mozilla/5.0 Chrome/120.0.0.0 Safari/537.36"
        ua_b = "Mozilla/5.0 X11 Chrome/120.0.0.0 Safari/537.36"
        v1_rows.append(
            f"('svc1', '{w_s}', '{b_vis}', 'visible', '{ip_a}', '/u', "
            f"map('ua', '{ua_a}'), '', '', '', '', '', '', '', '{ua_a}', '', '', '')"
        )
        v1_rows.append(
            f"('svc1', '{w_s}', '{b_vis}', 'visible', '{ip_b}', '/u', "
            f"map('ua', '{ua_b}'), '', '', '', '', '', '', '', '{ua_b}', '', '', '')"
        )
        v2_rows.append(
            f"('svc1', '{w_s}', '{b_vis}', 'visible', toIPv6('::ffff:{ip_a}'), '/u', "
            f"map(), '', '', NULL, '', '', '', NULL, '{ua_a}', NULL, NULL, '')"
        )
        v2_rows.append(
            f"('svc1', '{w_s}', '{b_vis}', 'visible', toIPv6('::ffff:{ip_b}'), '/u', "
            f"map(), '', '', NULL, '', '', '', NULL, '{ua_b}', NULL, NULL, '')"
        )
    # Bot Chrome 120 (must be excluded) + modern Chrome 135 (must be excluded) + pending Chrome 118 (must be excluded)
    for ua_ex, pub_ex, bid_ex in (
        ("Googlebot Chrome/120.0.0.0", "visible", b_vis),
        ("Mozilla/5.0 Chrome/135.0.0.0", "visible", b_vis),
        ("Mozilla/5.0 Chrome/118.0.0.0", "pending", b_pend),
    ):
        for _ in range(10):
            v1_rows.append(
                f"('svc1', '{w_s}', '{bid_ex}', '{pub_ex}', '9.9.9.9', '/x', "
                f"map('ua', '{ua_ex}'), '', '', '', '', '', '', '', '{ua_ex}', '', '', '')"
            )
            v2_rows.append(
                f"('svc1', '{w_s}', '{bid_ex}', '{pub_ex}', toIPv6('::ffff:9.9.9.9'), '/x', "
                f"map(), '', '', NULL, '', '', '', NULL, '{ua_ex}', NULL, NULL, '')"
            )

    db.query(f"INSERT INTO {REQUEST_FACTS_TABLE} VALUES " + ", ".join(v1_rows))
    db.query(f"INSERT INTO {REQUEST_FACTS_V2_TABLE} VALUES " + ", ".join(v2_rows))


def test_ignore_data_skipping_indices_allowlist_and_validation() -> None:
    assert "ignore_data_skipping_indices" in _QUERY_SETTINGS
    client = ClickHouseClient.__new__(ClickHouseClient)
    with pytest.raises(ValueError, match="ignore_data_skipping_indices"):
        client.execute("SELECT 1", settings={"ignore_data_skipping_indices": "idx; DROP TABLE x"})


def test_vary_fragmentation_superset_prewhere_chdb_parity(tmp_path: Any) -> None:
    chdb_session = pytest.importorskip("chdb.session")
    now = datetime(2026, 12, 29, 12, 0, tzinfo=UTC)
    w_start = now - timedelta(hours=1)
    b_start = w_start - timedelta(hours=24)
    b_vis = "11111111-1111-1111-1111-111111111111"
    b_pend = "22222222-2222-2222-2222-222222222222"
    params = {"service_id": "svc1", "baseline_start": b_start, "window_start": w_start, "window_end": now}

    with chdb_session.Session(path=str(tmp_path / "chdb_vf")) as db:
        _seed_tables(db, include_shield=False, b_vis=b_vis, b_pend=b_pend, now=now)
        for table in (REQUEST_FACTS_TABLE, REQUEST_FACTS_V2_TABLE):
            sql = sql_queries._base_sql(
                sql_queries.DETECTIONS["vary_fragmentation"],
                "vary_fragmentation",
                use_cf=True,
                window_hours=1.0,
                window_start=w_start,
                window_end=now,
                table=table,
            )
            pre, where = sql.split(" PREWHERE ", 1)[1].split(" WHERE ", 1)
            assert "multiSearchAnyCaseInsensitive(`_cf_resp_vary`, ['*', 'cookie', 'user-agent'])" in pre
            assert " OR " not in pre
            assert "`_cf_resp_vary` = '*'" in where
            for analyzer in (0, 1):
                rows = _run_chdb(db, sql, params, analyzer=analyzer)
                assert [(r["resp_vary"], int(r["total"]), int(r["hits"]), int(r["cacheable"])) for r in rows] == [
                    ("*", 22, 22, 22),
                    ("Cookie", 21, 0, 21),
                    ("Accept-Encoding, User-Agent", 20, 20, 20),
                ], (table, analyzer, rows)


def test_shield_edge_only_and_has_rows_chdb_parity(tmp_path: Any) -> None:
    chdb_session = pytest.importorskip("chdb.session")
    now = datetime(2026, 12, 29, 12, 0, tzinfo=UTC)
    w_start = now - timedelta(hours=1)
    b_start = w_start - timedelta(hours=24)
    b_vis = "11111111-1111-1111-1111-111111111111"
    b_pend = "22222222-2222-2222-2222-222222222222"
    params = {"service_id": "svc1", "baseline_start": b_start, "window_start": w_start, "window_end": now}

    with chdb_session.Session(path=str(tmp_path / "chdb_spd_edge")) as db:
        _seed_tables(db, include_shield=False, b_vis=b_vis, b_pend=b_pend, now=now)
        for table in (REQUEST_FACTS_TABLE, REQUEST_FACTS_V2_TABLE):
            probe_sql = sql_queries.shield_has_rows_sql(
                use_cf=True,
                baseline_start=b_start,
                window_start=w_start,
                window_end=now,
                table=table,
            )
            assert "publication_state" not in probe_sql
            assert "batch_id" not in probe_sql
            full_sql = sql_queries._base_sql(
                sql_queries.DETECTIONS["shield_path_degradation"],
                "shield_path_degradation",
                use_cf=True,
                baseline_hours=24.0,
                window_hours=1.0,
                baseline_start=b_start,
                window_start=w_start,
                window_end=now,
                table=table,
                constant_sample_weight=True,
            )
            edge_sql = sql_queries._base_sql(
                sql_queries.DETECTIONS["shield_path_degradation"],
                "shield_path_degradation",
                use_cf=True,
                baseline_hours=24.0,
                window_hours=1.0,
                baseline_start=b_start,
                window_start=w_start,
                window_end=now,
                table=table,
                constant_sample_weight=True,
                edge_only=True,
            )
            assert "groupArrayIf" not in edge_sql
            for analyzer in (0, 1):
                assert int(_run_chdb(db, probe_sql, params, analyzer=analyzer)[0]["has_shield"]) == 0
                assert _run_chdb(db, full_sql, params, analyzer=analyzer) == _run_chdb(
                    db, edge_sql, params, analyzer=analyzer
                )

    with chdb_session.Session(path=str(tmp_path / "chdb_spd_shield")) as db:
        _seed_tables(db, include_shield=True, b_vis=b_vis, b_pend=b_pend, now=now)
        for table in (REQUEST_FACTS_TABLE, REQUEST_FACTS_V2_TABLE):
            probe_sql = sql_queries.shield_has_rows_sql(
                use_cf=True,
                baseline_start=b_start,
                window_start=w_start,
                window_end=now,
                table=table,
            )
            for analyzer in (0, 1):
                assert int(_run_chdb(db, probe_sql, params, analyzer=analyzer)[0]["has_shield"]) == 1


def test_stale_browser_version_two_phase_chdb_parity(tmp_path: Any) -> None:
    chdb_session = pytest.importorskip("chdb.session")
    now = datetime(2026, 12, 29, 12, 0, tzinfo=UTC)
    w_start = now - timedelta(hours=1)
    b_start = w_start - timedelta(hours=24)
    b_vis = "11111111-1111-1111-1111-111111111111"
    b_pend = "22222222-2222-2222-2222-222222222222"
    params = {
        "service_id": "svc1",
        "baseline_start": b_start,
        "window_start": w_start,
        "window_end": now,
        "baseline_hours": 24.0,
        "window_hours": 1.0,
    }

    with chdb_session.Session(path=str(tmp_path / "chdb_sbv")) as db:
        _seed_tables(db, include_shield=False, b_vis=b_vis, b_pend=b_pend, now=now)
        for table in (REQUEST_FACTS_TABLE, REQUEST_FACTS_V2_TABLE):
            one_shot_sql = sql_queries._base_sql(
                sql_queries.DETECTIONS["stale_browser_version"],
                "stale_browser_version",
                use_cf=True,
                baseline_hours=24.0,
                window_hours=1.0,
                baseline_start=b_start,
                window_start=w_start,
                window_end=now,
                table=table,
                constant_sample_weight=True,
            )
            p1_sql = sql_queries._base_sql(
                sql_queries.DETECTIONS["stale_browser_version"],
                "stale_browser_version",
                use_cf=True,
                baseline_hours=24.0,
                window_hours=1.0,
                baseline_start=b_start,
                window_start=w_start,
                window_end=now,
                table=table,
                constant_sample_weight=True,
                include_ips=False,
            )
            assert "by_ua AS (" in p1_sql
            assert "client_ip" not in p1_sql
            ip_sql = sql_queries.stale_browser_version_ips_sql(
                ["120"],
                use_cf=True,
                window_hours=1.0,
                window_start=w_start,
                window_end=now,
                table=table,
            )
            for analyzer in (0, 1):
                one_shot = _run_chdb(db, one_shot_sql, params, analyzer=analyzer)
                p1 = _run_chdb(db, p1_sql, params, analyzer=analyzer)
                ips_map = {str(r["cv"]): int(r["w_ips"]) for r in _run_chdb(db, ip_sql, params, analyzer=analyzer)}
                for r in p1:
                    cv = str(r["label"]).removeprefix("Chrome ")
                    r["w_ips"] = ips_map.get(cv, 0)
                assert len(one_shot) == 1
                assert [(r["label"], int(r["w_reqs"]), int(r["w_ips"])) for r in p1] == [
                    (r["label"], int(r["w_reqs"]), int(r["w_ips"])) for r in one_shot
                ], (table, analyzer, p1, one_shot)
                assert int(p1[0]["w_ips"]) == 10


def test_evaluator_real_ch_sets_ignore_pub_state_and_runs_fast_paths(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "false")
    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: frozenset(ALL_FIELDS))
    evaluator._INSIGHTS_CACHE.clear()
    evaluator._INSIGHTS_TELEMETRY_CACHE.clear()
    evaluator._INSIGHTS_PARTIAL_CACHE.clear()
    evaluator._INSIGHTS_HISTORY_CACHE.clear()
    evaluator._INSIGHTS_COVERAGE_CACHE.clear()

    now = datetime(2026, 12, 29, 12, 0, tzinfo=UTC)
    recorded: list[tuple[str, dict[str, str] | None]] = []

    class _FakeRealCH:
        def execute(
            self,
            sql: str,
            params: dict[str, Any] | None = None,
            *,
            settings: dict[str, str] | None = None,
        ) -> list[dict[str, Any]]:
            del params
            recorded.append((sql, settings))
            if "/* insight:history */" in sql:
                return [
                    {
                        "earliest": now - timedelta(days=5),
                        "window_total": 1000,
                        "min_sample_prob": 1.0,
                        "window_invalid_status": 0,
                        "baseline_invalid_status": 0,
                        "captured": ALL_CAPTURED,
                        "window_captured": ALL_CAPTURED,
                        "insight_mask": insight_capture_mask(ALL_FIELDS),
                        "window_mask": insight_capture_mask(ALL_FIELDS),
                        "hours": [],
                        "hour_rows": [],
                        "hour_checksums": [],
                    }
                ]
            if "/* insight:fields */" in sql:
                return [{"fields": sorted(ALL_FIELDS)}]
            if "/* insight:shield_has_rows */" in sql:
                return [{"has_shield": 0}]
            if "/* insight:group_fact_baseline */" in sql:
                return [
                    {
                        "_q": "_sbv_w",
                        "_r": json.dumps({"cv": "120", "w_reqs": 600}),
                    }
                ]
            if "/* insight:fused_sbv_and_shield_baseline */" in sql:
                return [
                    {
                        "_q": "_sbv_b",
                        "_r": json.dumps({"cv": "120", "b_reqs": 100}),
                    }
                ]
            if "/* insight:stale_browser_version_ips */" in sql:
                return [{"cv": "120", "w_ips": 42}]
            return []

    monkeypatch.setattr(evaluator, "is_real_clickhouse_client", lambda _c: True)
    service = SimpleNamespace(service_id="svc-r30", client=_FakeRealCH())
    payload, _ = evaluator._evaluate(
        service,  # type: ignore[arg-type]
        1.0,
        24.0,
        None,
        now.isoformat(),
        False,
        "",
        {},
        frozenset(ALL_FIELDS),
    )
    cards = {c["id"]: c for c in payload["insights"]}
    assert cards["stale_browser_version"]["items"], (cards["stale_browser_version"], [s[:80] for s, _ in recorded])
    assert cards["stale_browser_version"]["items"][0]["baseline_val"] == 42

    assert any("/* insight:shield_has_rows */" in sql for sql, _ in recorded)
    gfb_calls = [(sql, st) for sql, st in recorded if "/* insight:group_fact_baseline */" in sql]
    assert len(gfb_calls) == 1
    gfb_sql, gfb_settings = gfb_calls[0]
    assert gfb_settings is not None and gfb_settings.get("ignore_data_skipping_indices") == "idx_publication_state"
    assert "groupArrayIf" not in gfb_sql
    assert "GROUP BY GROUPING SETS" not in gfb_sql
    assert "'_sbv_w' AS _q" in gfb_sql
    b_calls = [(sql, st) for sql, st in recorded if "/* insight:fused_sbv_and_shield_baseline */" in sql]
    assert len(b_calls) == 1
    assert b_calls[0][1] is not None and b_calls[0][1].get("ignore_data_skipping_indices") == "idx_publication_state"
    assert any("/* insight:stale_browser_version_ips */" in sql for sql, _ in recorded)
