from __future__ import annotations

import json
import threading
import time
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest

from backend.core.clickhouse.params import _date_value
from backend.core.clickhouse.workload import BACKGROUND_WORKLOAD
from backend.high_scale.capture import ALL_CAPTURED, insight_capture_mask
from backend.high_scale.ingest_controller import HighScaleService
from backend.high_scale.insights import batches, evaluator, sql_queries
from backend.high_scale.insights.sql_queries import DETECTIONS, _base_sql, rewrite_materialized_cf
from tests.high_scale._ch_test_helpers import ALL_FIELDS

pytestmark = pytest.mark.no_postgres

_SVC = "svc-r21-d"
_BID = "11111111-1111-1111-1111-111111111111"


def _run_chdb(db: Any, sql: str, params: dict[str, Any], *, analyzer: int) -> list[dict[str, Any]]:
    bound = {k: _date_value(v) if isinstance(v, datetime) else str(v) for k, v in params.items()}
    raw = str(db.query(f"{sql} SETTINGS enable_analyzer={analyzer}", "JSON", params=bound))
    return list(json.loads(raw)["data"])


def _seed_pubs(db: Any) -> None:
    db.query(
        "CREATE TABLE high_scale_batch_publications ("
        "service_id String, domain String, generation UInt64, batch_id UUID, "
        "publication_state String, manifest_version UInt64"
        ") ENGINE = MergeTree() ORDER BY (service_id, domain, generation, batch_id)"
    )
    db.query(f"INSERT INTO high_scale_batch_publications VALUES ('{_SVC}', 'request', 1, '{_BID}', 'visible', 1)")


@pytest.mark.parametrize("use_v2", [False, True], ids=["v1", "v2"])
@pytest.mark.parametrize("stride", [1, 20], ids=["stride1", "stride20"])
@pytest.mark.parametrize("analyzer", [0, 1], ids=["analyzer0", "analyzer1"])
def test_fingerprint_spread_candidates_single_scan_parity(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Any,
    use_v2: bool,
    stride: int,
    analyzer: int,
) -> None:
    chdb_session = pytest.importorskip("chdb.session")
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true" if use_v2 else "false")
    table = "request_facts_v2" if use_v2 else "request_facts"
    now = datetime(2026, 12, 29, 4, 0, tzinfo=UTC)
    w_start = now - timedelta(hours=1)
    active = {"botnet_grouping", "cipher_spread", "residential_fingerprint_dispersion"}
    present = {"ip", "ja4", "asn", "p_type", "tls_ciphers_sha"}

    sql = batches._build_fingerprint_spread_candidates(
        active,
        present=present,
        rollup_span=None,
        filter_clause="",
        window_hours=1.0,
        window_start=w_start,
        window_end=now,
        row_sample_stride=stride,
    )
    assert "UNION ALL" not in sql
    if stride > 1:
        assert "ARRAY JOIN arrayFilter(x -> x.2 != '', [('fp', _fp), ('cipher', _cipher)]) AS p" in sql
    else:
        assert "GROUP BY GROUPING SETS ((_fp), (_cipher))" in sql
    assert "LIMIT 2001 BY kind" in sql

    with chdb_session.Session(path=str(tmp_path / f"fp_{int(use_v2)}_{stride}_{analyzer}")) as db:
        db.query("SET session_timezone = 'UTC'")
        _seed_pubs(db)
        if use_v2:
            db.query(
                "CREATE TABLE request_facts_v2 ("
                "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
                "publication_state Enum8('pending' = 1, 'visible' = 2), client_ip Nullable(IPv6), "
                "custom_fields Map(String, String), `_cf_ja4` String, `_cf_tls_ciphers_sha` String, "
                "`_cf_p_type` LowCardinality(String) DEFAULT '', `_cf_asn` Nullable(UInt32) DEFAULT NULL"
                ") ENGINE = MergeTree() ORDER BY (service_id, toStartOfHour(event_timestamp), event_timestamp)"
            )
        else:
            db.query(
                "CREATE TABLE request_facts ("
                "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
                "publication_state Enum8('pending' = 1, 'visible' = 2), client_ip String, "
                "custom_fields Map(String, String)"
                ") ENGINE = MergeTree() ORDER BY (service_id, toStartOfHour(event_timestamp), event_timestamp)"
            )

        def _pick(prefix: str, want_zero: bool) -> str:
            for i in range(1, 500):
                val = f"{prefix}-{i}"
                h = int(str(db.query(f"SELECT cityHash64('{val}') % 20", "TSV")).strip())
                if (h == 0) == want_zero:
                    return val
            raise AssertionError("failed to find hash candidate")

        fp_keep = _pick("fp-k", True)
        fp_drop = _pick("fp-d", False)
        c_keep = _pick("ci-k", True)
        c_drop = _pick("ci-d", False)

        vals: list[str] = []
        ts = (w_start + timedelta(minutes=10)).strftime("%Y-%m-%d %H:%M:%S.000")
        for i in range(5):
            ip = f"198.51.100.{i + 1}"
            if use_v2:
                vals.append(
                    f"('{_SVC}', '{ts}', '{_BID}', 'visible', toIPv6('::ffff:{ip}'), "
                    f"map('ja4', '{fp_keep}', 'tls_ciphers_sha', '{c_drop}'), '{fp_keep}', '{c_drop}')"
                )
                vals.append(
                    f"('{_SVC}', '{ts}', '{_BID}', 'visible', toIPv6('::ffff:{ip}'), "
                    f"map('ja4', '{fp_drop}', 'tls_ciphers_sha', '{c_keep}'), '{fp_drop}', '{c_keep}')"
                )
            else:
                vals.append(
                    f"('{_SVC}', '{ts}', '{_BID}', 'visible', '{ip}', "
                    f"map('ja4', '{fp_keep}', 'tls_ciphers_sha', '{c_drop}'))"
                )
                vals.append(
                    f"('{_SVC}', '{ts}', '{_BID}', 'visible', '{ip}', "
                    f"map('ja4', '{fp_drop}', 'tls_ciphers_sha', '{c_keep}'))"
                )
        for i in range(4):
            ip = f"203.0.113.{i + 1}"
            if use_v2:
                vals.append(
                    f"('{_SVC}', '{ts}', '{_BID}', 'visible', toIPv6('::ffff:{ip}'), "
                    "map('ja4', 'fp-low', 'tls_ciphers_sha', 'ci-low'), 'fp-low', 'ci-low')"
                )
            else:
                vals.append(
                    f"('{_SVC}', '{ts}', '{_BID}', 'visible', '{ip}', "
                    "map('ja4', 'fp-low', 'tls_ciphers_sha', 'ci-low'))"
                )
        if use_v2:
            db.query(
                f"INSERT INTO {table} (service_id, event_timestamp, batch_id, publication_state, client_ip, "
                "custom_fields, `_cf_ja4`, `_cf_tls_ciphers_sha`) VALUES " + ", ".join(vals)
            )
        else:
            db.query(f"INSERT INTO {table} VALUES " + ", ".join(vals))

        params: dict[str, Any] = {"service_id": _SVC, "window_start": w_start, "window_end": now}
        got = {
            (r["kind"], r["k"])
            for r in _run_chdb(
                db, rewrite_materialized_cf(sql, params, use_cf=use_v2, table=table), params, analyzer=analyzer
            )
        }
        expected = (
            {("fp", fp_keep), ("cipher", c_keep)}
            if stride > 1
            else {("fp", fp_keep), ("fp", fp_drop), ("cipher", c_keep), ("cipher", c_drop)}
        )
        assert got == expected


@pytest.mark.parametrize("use_v2", [False, True], ids=["v1", "v2"])
def test_shield_path_splits_batch_fence_and_uses_limit_1_probe(
    monkeypatch: pytest.MonkeyPatch,
    use_v2: bool,
) -> None:
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true" if use_v2 else "false")
    now = datetime(2026, 12, 29, 4, 0, tzinfo=UTC)
    w_start = now - timedelta(hours=1)
    b_start = w_start - timedelta(hours=24)
    sql = _base_sql(
        DETECTIONS["shield_path_degradation"],
        "shield_path_degradation",
        baseline_hours=24.0,
        window_hours=1.0,
        baseline_start=b_start,
        window_start=w_start,
        window_end=now,
    )
    assert "__SHIELD_PREWHERE__" not in sql
    assert "__SHIELD_FENCE__" not in sql

    base_part, rest = sql.split("grp AS (", 1)
    grp_part, joined_part = rest.split("joined AS (", 1)
    base_pre, base_where = base_part.split(" PREWHERE ", 1)[1].split(" WHERE ", 1)

    assert "shield_logs" not in sql
    assert sql.count("FROM request_facts") == 2
    assert "batch_id" not in base_pre
    assert "batch_id" in base_where
    assert "GROUP BY req_id HAVING notEmpty(edges)" in grp_part
    assert "Direct to Origin" in joined_part

    probe_sql = base_where.split("(SELECT count() FROM (", 1)[1].split(")) > 0", 1)[0]
    probe_pre, probe_where = probe_sql.split(" PREWHERE ", 1)[1].split(" WHERE ", 1)
    assert "batch_id" not in probe_pre
    assert "batch_id" in probe_where
    assert "GROUP BY custom_fields['pop']" not in probe_sql
    assert "HAVING sum(" not in probe_sql
    assert probe_where.endswith("LIMIT 1")


def test_crawler_disparity_referrals_short_circuits_and_guards_domain(monkeypatch: pytest.MonkeyPatch) -> None:
    for use_v2, table, ref_col, ua_col in (
        (False, "request_facts", "custom_fields['referer']", "custom_fields['ua']"),
        (True, "request_facts_v2", "`_cf_referer`", "`_cf_ua`"),
    ):
        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true" if use_v2 else "false")
        sql = sql_queries.crawler_disparity_referrals_sql(
            cand_bots_arr="['google']",
            cand_cons_arr="['ggl']",
            cand_doms_arr="['']",
            use_cf=use_v2,
            table=table,
        )
        assert sql.count(f"FROM {table} ") == 1
        assert "ref_vals" not in sql and "ua_vals" not in sql
        assert f"multiSearchAnyCaseInsensitive({ua_col}, ['-user', '-externalfetcher'])" in sql
        assert f"positionCaseInsensitive({ua_col}, '-user')" not in sql
        assert f"positionCaseInsensitive({ua_col}, '-externalfetcher')" not in sql
        if use_v2:
            assert "uniqCombinedState(assumeNotNull(client_ip))" in sql
            assert "replaceRegexpOne" not in sql
        assert f"NOT multiSearchAnyCaseInsensitive({ua_col}," in sql
        assert (
            f"toLowCardinality(substringIndex(domainWithoutWWW(lower(domain({ref_col}))), '.', 1)) AS _ref_dom" in sql
        )
        assert "HAVING ref_stem IN ['google']" in sql


@pytest.mark.parametrize("stride", [1, 20], ids=["stride1", "stride20"])
@pytest.mark.parametrize("analyzer", [0, 1], ids=["analyzer0", "analyzer1"])
def test_batch_beaconing_prefilters_under_13_without_changing_results(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Any,
    stride: int,
    analyzer: int,
) -> None:
    chdb_session = pytest.importorskip("chdb.session")
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "false")
    now = datetime(2026, 12, 29, 4, 0, tzinfo=UTC)
    w_start = now - timedelta(hours=1)
    sql, src = batches._build_beaconing(
        {"repeated_patterns", "repeated_patterns_fp"},
        present={"ip", "ua", "ja4"},
        rollup_span=None,
        filter_clause="",
        row_sample_stride=stride,
        window_start=w_start,
        window_end=now,
    )
    assert src == "fact"
    assert "HAVING count() >= 13 AND (max(" in sql
    meta_sql = sql.split("meta AS (", 1)[1]
    probe_fragment = meta_sql.split("WHERE ", 1)[1].split(") GROUP BY ", 1)[0]
    assert "custom_fields['ua']" not in probe_fragment
    assert "bot_ua_regex" not in probe_fragment

    with chdb_session.Session(path=str(tmp_path / f"bcn_{stride}_{analyzer}")) as db:
        db.query("SET session_timezone = 'UTC'")
        _seed_pubs(db)
        db.query(
            "CREATE TABLE request_facts ("
            "service_id LowCardinality(String), batch_id UUID, "
            "publication_state Enum8('pending' = 1, 'visible' = 2), "
            "event_timestamp DateTime64(3, 'UTC'), client_ip String, "
            "custom_fields Map(String, String)"
            ") ENGINE = MergeTree() ORDER BY (service_id, toStartOfHour(event_timestamp), event_timestamp)"
        )

        def _pick_ip(base_prefix: str) -> str:
            for i in range(1, 500):
                ip = f"{base_prefix}.{i}"
                if int(str(db.query(f"SELECT cityHash64('{ip}') % 20", "TSV")).strip()) == 0:
                    return ip
            raise AssertionError("failed to find matching IP")

        beacon_ip = _pick_ip("203.0.113")
        short_ip = _pick_ip("198.51.100")
        tight_ip = _pick_ip("192.0.2")
        bot_mix_ip = next(
            ip
            for i in range(1, 500)
            for ip in [f"198.18.0.{i}"]
            if ip not in {beacon_ip, short_ip, tight_ip}
            and int(str(db.query(f"SELECT cityHash64('{ip}') % 20", "TSV")).strip()) == 0
        )

        rows: list[str] = []
        # Valid 20-hit beacon (60s gap).
        for i in range(20):
            ts = (w_start + timedelta(minutes=5, seconds=i * 60)).strftime("%Y-%m-%d %H:%M:%S.000")
            rows.append(f"('{_SVC}', '{_BID}', 'visible', '{ts}', '{beacon_ip}', map('ua', 'curl/8', 'ja4', ''))")
        # Only 12 hits (dropped by < 13).
        for i in range(12):
            ts = (w_start + timedelta(minutes=5, seconds=i * 60)).strftime("%Y-%m-%d %H:%M:%S.000")
            rows.append(f"('{_SVC}', '{_BID}', 'visible', '{ts}', '{short_ip}', map('ua', 'curl/8', 'ja4', ''))")
        # 15 hits within 10s span (dropped by span < 12).
        for i in range(15):
            ts = (w_start + timedelta(minutes=10, seconds=i % 10)).strftime("%Y-%m-%d %H:%M:%S.000")
            rows.append(f"('{_SVC}', '{_BID}', 'visible', '{ts}', '{tight_ip}', map('ua', 'curl/8', 'ja4', ''))")
        # 20 bot hits + 10 human hits (30 total -> passes probe, dropped by bot_filter + n_events >= 13).
        for i in range(20):
            ts = (w_start + timedelta(minutes=20, seconds=i * 30)).strftime("%Y-%m-%d %H:%M:%S.000")
            rows.append(
                f"('{_SVC}', '{_BID}', 'visible', '{ts}', '{bot_mix_ip}', map('ua', 'Googlebot/2.1', 'ja4', ''))"
            )
        for i in range(10):
            ts = (w_start + timedelta(minutes=30, seconds=i * 60)).strftime("%Y-%m-%d %H:%M:%S.000")
            rows.append(f"('{_SVC}', '{_BID}', 'visible', '{ts}', '{bot_mix_ip}', map('ua', 'curl/8', 'ja4', ''))")
        db.query("INSERT INTO request_facts VALUES " + ", ".join(rows))

        params: dict[str, Any] = {
            "service_id": _SVC,
            "window_start": w_start,
            "window_end": now,
            "bot_ua_regex": "Googlebot",
        }
        res = _run_chdb(db, sql, params, analyzer=analyzer)
        assert [r["entity"] for r in res] == [beacon_ip]
        assert float(res[0]["avg_interval"]) == pytest.approx(60.0)


def test_heavy_scan_semaphore_caps_concurrent_exec_to_two(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: list(ALL_FIELDS))
    monkeypatch.setattr(evaluator, "_HEAVY_SCAN_SEMAPHORE", threading.BoundedSemaphore(2))
    evaluator._INSIGHTS_HISTORY_CACHE.clear()

    lock = threading.Lock()
    active = 0
    peak = 0

    class _SlowCH:
        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            nonlocal active, peak
            with lock:
                active += 1
                peak = max(peak, active)
            try:
                time.sleep(0.03)
                if "/* insight:history */" in sql:
                    now = datetime.now(UTC)
                    return [
                        {
                            "earliest": now - timedelta(days=10),
                            "window_total": 1000,
                            "min_sample_prob": 1.0,
                            "window_invalid_status": 0,
                            "baseline_invalid_status": 0,
                            "captured": ALL_CAPTURED,
                            "window_captured": ALL_CAPTURED,
                            "insight_mask": insight_capture_mask(ALL_FIELDS),
                            "window_mask": insight_capture_mask(ALL_FIELDS),
                        }
                    ]
                return []
            finally:
                with lock:
                    active -= 1

    def _run_one(sid: str) -> None:
        svc = SimpleNamespace(service_id=sid, client=_SlowCH())
        evaluator._evaluate(svc, 1.0, 24.0, None, None, False, "", {}, frozenset(ALL_FIELDS), max_workers=2)  # type: ignore[arg-type]

    threads = [threading.Thread(target=_run_one, args=(f"svc-sem-{i}",)) for i in range(2)]
    for t in threads:
        t.start()
    for t in threads:
        t.join(15)
    assert peak <= 2


def test_timeout_cooldown_skips_stale_refresh_refire_and_defer_stops_units(monkeypatch: pytest.MonkeyPatch) -> None:
    evaluator._INSIGHTS_CACHE.clear()
    evaluator._INSIGHTS_TELEMETRY_CACHE.clear()
    evaluator._INSIGHTS_PARTIAL_CACHE.clear()
    evaluator._INSIGHTS_LAST_RESULT.clear()
    evaluator._INSIGHTS_REFRESH_FAILURES.clear()
    evaluator._INSIGHTS_REFRESH_COOLDOWNS.clear()
    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: [])

    client = SimpleNamespace()
    svc = HighScaleService(service_id="svc-cd", client=client, cursor_secret=b"s", request_watermark=None)  # type: ignore[arg-type]
    req = SimpleNamespace(window_size_hrs=24.0, baseline_hours=168.0, filters=None)
    table = sql_queries.request_facts_read_table()
    cache_key = evaluator._with_read_table_key(
        ("svc-cd", id(client), 24.0, 168.0, evaluator.resolve_clamp_cache_key(None, None, None), 0, "", (), ()),
        table,
    )
    good_payload = {
        "insights": [
            {
                "id": "cache_collapse",
                "severity": "clean",
                "summary": "OK",
                "description": "",
                "category": "perf",
                "title": "Cache",
                "items": [],
            }
        ],
        "window_start": "2026-12-28T00:00:00+00:00",
        "window_end": "2026-12-29T00:00:00+00:00",
        "baseline_start": "2026-12-21T00:00:00+00:00",
        "baseline_end": "2026-12-28T00:00:00+00:00",
        "computed_at": "2026-12-29T00:00:00+00:00",
        "window_hours": 24.0,
        "baseline_hours": 168.0,
        "window_total_requests": 100,
    }
    evaluator._store(cache_key, good_payload, False, [])
    # Evict from hot cache so insights_endpoint takes the _INSIGHTS_LAST_RESULT branch.
    evaluator._INSIGHTS_CACHE.pop(cache_key, None)

    timeout_payload = {
        **good_payload,
        "insights": [
            {
                "id": "cache_collapse",
                "severity": "error",
                "summary": "Query failed: ClickHouse timeout",
                "description": "",
                "category": "perf",
                "title": "Cache",
                "items": [],
            }
        ],
    }
    job = evaluator._start_or_join(
        cache_key,
        lambda on_meta=None: (timeout_payload, True),
        interactive=False,
        workload=BACKGROUND_WORKLOAD,
    )
    job.future.result(5)
    assert cache_key in evaluator._INSIGHTS_REFRESH_COOLDOWNS
    evaluator._INSIGHTS_PARTIAL_CACHE.pop(cache_key, None)

    calls = 0

    def _fake_eval(*_a: Any, **_kw: Any) -> tuple[dict[str, Any], bool]:
        nonlocal calls
        calls += 1
        return good_payload, False

    monkeypatch.setattr(evaluator, "_evaluate", _fake_eval)
    resp = evaluator.insights_endpoint(svc, req, None, None)
    assert resp.is_cached is True
    assert resp.refreshing is False
    assert calls == 0

    # force_refresh bypasses stale-refresh cooldown immediately.
    evaluator.insights_endpoint(svc, req, None, None, force_refresh=True)
    assert calls == 1

    # should_defer stops evaluation units cleanly with partial error cards.
    monkeypatch.undo()
    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: list(ALL_FIELDS))
    evaluator._INSIGHTS_HISTORY_CACHE.clear()
    executed: list[str] = []

    class _CountingCH:
        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            executed.append(sql)
            if "/* insight:history */" in sql:
                now = datetime.now(UTC)
                return [
                    {
                        "earliest": now - timedelta(days=10),
                        "window_total": 1000,
                        "min_sample_prob": 1.0,
                        "window_invalid_status": 0,
                        "baseline_invalid_status": 0,
                        "captured": ALL_CAPTURED,
                        "window_captured": ALL_CAPTURED,
                        "insight_mask": insight_capture_mask(ALL_FIELDS),
                        "window_mask": insight_capture_mask(ALL_FIELDS),
                    }
                ]
            return []

    defer_payload, partial = evaluator._evaluate(
        SimpleNamespace(service_id="svc-defer", client=_CountingCH()),  # type: ignore[arg-type]
        1.0,
        24.0,
        None,
        None,
        False,
        "",
        {},
        frozenset(ALL_FIELDS),
        should_defer=lambda: True,
    )
    assert partial is True
    assert any(c.get("severity") == "error" and "Deferred" in str(c.get("summary")) for c in defer_payload["insights"])
    assert not any("/* insight:batch_" in q for q in executed)
