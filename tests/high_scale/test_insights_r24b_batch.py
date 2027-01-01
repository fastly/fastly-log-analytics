"""Focused tests and chDB parity checks for R24b High-Scale batch-insight & multiplex fixes."""

from __future__ import annotations

import json
import re
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest

from backend.core.clickhouse.params import _date_value
from backend.high_scale import network as hs_network
from backend.high_scale.capture import ALL_CAPTURED, insight_capture_mask
from backend.high_scale.insights import batches, evaluator, sql_queries
from backend.high_scale.insights.sql_queries import (
    INSIGHTS_BASELINE_MAX_ROWS,
    build_baseline_sample_plan,
    rewrite_materialized_cf,
)
from tests.high_scale._ch_test_helpers import ALL_FIELDS

pytestmark = pytest.mark.no_postgres

_SVC = "svc-r24b"
_BID = "11111111-1111-1111-1111-111111111111"
_BPEND = "22222222-2222-2222-2222-222222222222"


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
    db.query(
        "INSERT INTO high_scale_batch_publications VALUES "
        f"('{_SVC}', 'request', 1, '{_BID}', 'visible', 1), "
        f"('{_SVC}', 'request', 1, '{_BPEND}', 'pending', 1)"
    )


def _clear_eval_caches() -> None:
    evaluator._INSIGHTS_CACHE.clear()
    evaluator._INSIGHTS_TELEMETRY_CACHE.clear()
    evaluator._INSIGHTS_PARTIAL_CACHE.clear()
    evaluator._INSIGHTS_HISTORY_CACHE.clear()
    evaluator._INSIGHTS_HOUR_HISTORY_CACHE.clear()
    evaluator._INSIGHTS_COVERAGE_CACHE.clear()
    evaluator._INSIGHTS_HOUR_COVERAGE_CACHE.clear()


def test_ip_outlier_3phase_high_stride_and_overflow_prewhere(monkeypatch: pytest.MonkeyPatch) -> None:
    now = datetime(2026, 12, 29, 2, 0, 0, tzinfo=UTC)
    w_start = now - timedelta(hours=24)
    b_start = w_start - timedelta(hours=168)
    first_req_h = (int(b_start.timestamp()) // 3600) * 3600
    last_full_h_end = (int(now.timestamp()) // 3600) * 3600
    hour_counts = {
        h: 40_000_000 if idx in (2, 3) else 4_250_000 for idx, h in enumerate(range(first_req_h, last_full_h_end, 3600))
    }

    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true")
    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: list(ALL_FIELDS))
    monkeypatch.setattr("backend.utils.pop_utils.get_pop_lat_lon_map", lambda: {"SJC": (37.36, -121.93)})
    monkeypatch.setattr(evaluator, "_window", lambda *_a, **_kw: (b_start, w_start, now))
    monkeypatch.setattr(evaluator, "is_real_clickhouse_client", lambda _c: True)
    monkeypatch.setattr(hs_network, "_hs_estimated_window_rows", lambda *_a, **_kw: 245_000_000.0)
    monkeypatch.setattr(hs_network, "_network_row_count_stride", lambda _rows: 500)
    _clear_eval_caches()

    seen: dict[str, str] = {}

    class _ThreePhaseCH:
        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            del params
            m = re.search(r"/\* insight:(\w+) \*/", sql)
            if not m:
                return []
            tag = m.group(1)
            seen[tag] = sql
            if tag == "hour_requests":
                return [{"hour": h, "requests": cnt} for h, cnt in hour_counts.items()]
            if tag == "history":
                return [
                    {
                        "earliest": b_start - timedelta(hours=2),
                        "window_total": 5000,
                        "min_sample_prob": 1.0,
                        "window_invalid_status": 0,
                        "baseline_invalid_status": 0,
                        "captured": ALL_CAPTURED,
                        "window_captured": ALL_CAPTURED,
                        "insight_mask": insight_capture_mask(ALL_FIELDS),
                        "window_mask": insight_capture_mask(ALL_FIELDS),
                        "hours": list(hour_counts),
                        "hour_rows": [10] * len(hour_counts),
                        "hour_checksums": [str(h * 7) for h in hour_counts],
                    }
                ]
            if tag == "group_candidates":
                return [
                    {
                        "_q": "batch_ip_outlier_candidates",
                        "_r": json.dumps(
                            {
                                "k": "198.51.100.9",
                                "max_bytes": 900.0,
                                "avg_bytes": 500.0,
                                "rs_w_total": 5,
                                "max_reqs": 0.0,
                                "avg_reqs": 0.0,
                                "ca_w_total": 0,
                            }
                        ),
                    }
                ]
            if tag == "batch_ip_outlier_baseline":
                return [{"ip": "198.51.100.9", "rs_b_total": 20, "rs_b_hi": 1}]
            if tag == "batch_ip_outlier_finalists":
                return [{"ip": "198.51.100.9", "rs_b_p95": 100.0, "rs_b_total": 20}]
            return []

    svc = SimpleNamespace(service_id="svc-r24b-io", client=_ThreePhaseCH())
    env, has_err = evaluator._evaluate(svc, 24.0, 168.0, None, None, False, "", {}, frozenset(ALL_FIELDS))  # type: ignore[arg-type]
    assert not has_err
    assert "group_candidates" in seen
    assert "batch_ip_outlier_baseline" in seen
    assert "batch_ip_outlier_finalists" in seen
    assert "quantileExactIf(0.95)" in seen["batch_ip_outlier_finalists"]
    assert "quantileTDigestIf(0.95)" not in seen["batch_ip_outlier_finalists"]

    expected_w_plan = build_baseline_sample_plan(
        w_start, now, 4, hour_counts=hour_counts, max_rows=INSIGHTS_BASELINE_MAX_ROWS
    )
    cand_sql = batches._build_ip_outlier_candidates(
        {"request_size_anomaly", "connection_abuse"},
        present=set(ALL_FIELDS),
        rollup_span=None,
        filter_clause="",
        window_hours=24.0,
        window_start=w_start,
        window_end=now,
        row_sample_stride=500,
        window_sample_plan=expected_w_plan,
    )
    ip_expr = batches._column_expr("ip", "request_facts_v2")
    assert "cityHash64(assumeNotNull(client_ip)) % 500 = 0" in cand_sql
    assert " * 4 AS rs_w_total" not in cand_sql
    assert "countIf(_rs_val > 0) AS rs_w_total" in cand_sql

    ov_sql, _ = batches._build_ip_outlier(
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
        row_sample_stride=500,
        window_sample_plan=expected_w_plan,
    )
    pre, where = ov_sql.split(" PREWHERE ", 1)[1].split(" WHERE ", 1)
    assert "batch_id" not in pre
    assert "batch_id" in where or "high_scale_batch_publications" in where
    assert pre.index("isNotNull(`_cf_req_header_bytes`)") < pre.index(f"cityHash64({ip_expr}) % 500 = 0")
    assert next(c for c in env["insights"] if c["id"] == "request_size_anomaly")["items"][0]["label"] == "198.51.100.9"


@pytest.mark.parametrize("use_v2", [False, True], ids=["v1", "v2"])
@pytest.mark.parametrize("analyzer", [0, 1], ids=["analyzer0", "analyzer1"])
def test_crawler_disparity_referrals_split_and_prewhere_chdb_parity(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Any,
    use_v2: bool,
    analyzer: int,
) -> None:
    chdb_session = pytest.importorskip("chdb.session")
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true" if use_v2 else "false")
    table = "request_facts_v2" if use_v2 else "request_facts"
    now = datetime(2026, 12, 29, 12, 0, tzinfo=UTC)
    w_start = now - timedelta(hours=1)
    b_start = w_start - timedelta(hours=2)

    common_kw: dict[str, Any] = {
        "cand_bots_arr": "['google', 'gpt', 'bing']",
        "cand_cons_arr": "['ggl', 'gpt', 'bng']",
        "cand_doms_arr": "['google', 'openai', 'bing']",
        "cand_doms_non_empty_arr": "['google', 'openai', 'bing']",
        "cand_cons_ge3_arr": "['ggl', 'gpt', 'bng']",
        "cand_bots_ge3_arr": "['google', 'gpt', 'bing']",
        "baseline_hours": 2.0,
        "window_hours": 1.0,
        "baseline_start": b_start,
        "window_start": w_start,
        "window_end": now,
        "table": table,
        "use_cf": use_v2,
    }
    both_sql = sql_queries.crawler_disparity_referrals_sql(**common_kw, phase="both")
    win_sql = sql_queries.crawler_disparity_referrals_sql(**common_kw, phase="window")
    base_sql = sql_queries.crawler_disparity_referrals_sql(**common_kw, phase="baseline")

    for s in (both_sql, win_sql, base_sql):
        assert "WITH ref_vals AS (" not in s
        assert "ua_vals AS (" not in s
        assert "INNER JOIN " not in s
        assert "LEFT JOIN " not in s
        assert s.count(f"FROM {table} PREWHERE ") == 1
        pre, where = s.split(" PREWHERE ", 1)[1].split(" WHERE ", 1)
        assert "multiSearchAnyCaseInsensitive" not in pre
        assert "multiSearchAnyCaseInsensitive" in s
        assert "batch_id" not in pre
        assert "batch_id" in where or "high_scale_batch_publications" in where
        assert "positionCaseInsensitive(" not in s
        assert "multiSearchAnyCaseInsensitive(" in s
        assert "['-user', '-externalfetcher']" in s

    with chdb_session.Session(path=str(tmp_path / f"cd_{int(use_v2)}_{analyzer}")) as db:
        db.query("SET session_timezone = 'UTC'")
        _seed_pubs(db)
        if use_v2:
            db.query(
                "CREATE TABLE request_facts_v2 ("
                "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
                "publication_state Enum8('pending' = 1, 'visible' = 2), client_ip Nullable(IPv6), "
                "custom_fields Map(String, String), `_cf_ua` String, `_cf_referer` String"
                ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)"
            )
        else:
            db.query(
                "CREATE TABLE request_facts ("
                "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
                "publication_state Enum8('pending' = 1, 'visible' = 2), client_ip String, "
                "custom_fields Map(String, String)"
                ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)"
            )
        rows = [
            # Window: overlap row where UA has -User AND referer is non-empty -> must resolve to 'gpt'.
            ("2026-12-29 11:10:00.000", "1.1.1.1", "ChatGPT-User/1.0", "https://example.org/"),
            ("2026-12-29 11:11:00.000", "1.1.1.2", "Mozilla/5.0", "https://www.google.com/search?q=1"),
            ("2026-12-29 11:12:00.000", "1.1.1.3", "Googlebot/2.1", "https://www.google.com/"),
            # Baseline rows.
            ("2026-12-29 10:10:00.000", "2.2.2.1", "Mozilla/5.0", "https://www.bing.com/"),
            ("2026-12-29 10:11:00.000", "2.2.2.2", "ChatGPT-ExternalFetcher/1.0", "https://example.org/"),
        ]
        vals = []
        for ts, ip, ua, ref in rows:
            if use_v2:
                vals.append(f"('{_SVC}', '{ts}', '{_BID}', 'visible', toIPv6('::ffff:{ip}'), map(), '{ua}', '{ref}')")
            else:
                vals.append(f"('{_SVC}', '{ts}', '{_BID}', 'visible', '{ip}', map('ua', '{ua}', 'referer', '{ref}'))")
        db.query(f"INSERT INTO {table} VALUES " + ", ".join(vals))

        params: dict[str, Any] = {
            "service_id": _SVC,
            "baseline_start": b_start,
            "window_start": w_start,
            "window_end": now,
        }
        both_rows = {
            r["bot_stem"]: (int(r["w_referrals"]), int(r["b_referrals"]))
            for r in _run_chdb(db, both_sql, params, analyzer=analyzer)
        }
        w_rows = {r["bot_stem"]: int(r["w_referrals"]) for r in _run_chdb(db, win_sql, params, analyzer=analyzer)}
        b_rows = {r["bot_stem"]: int(r["b_referrals"]) for r in _run_chdb(db, base_sql, params, analyzer=analyzer)}
        combined = {k: (w_rows.get(k, 0), b_rows.get(k, 0)) for k in set(w_rows) | set(b_rows)}
        assert both_rows == {"gpt": (1, 1), "google": (1, 0), "bing": (0, 1)}
        assert combined == both_rows


def test_crawler_disparity_evaluator_filters_top10_and_skips_empty_baseline(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "false")
    fields = frozenset({"timestamp", "ua", "referer", "ip", "resp_bytes"})
    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: list(fields))
    now = datetime(2026, 12, 29, 12, 0, tzinfo=UTC)
    w_start = now - timedelta(hours=1)
    b_start = w_start - timedelta(hours=24)
    monkeypatch.setattr(evaluator, "_window", lambda *_a, **_kw: (b_start, w_start, now))

    def _run(bot_rows: list[dict[str, Any]], w_ref_rows: list[dict[str, Any]]) -> dict[str, str]:
        _clear_eval_caches()
        seen: dict[str, str] = {}

        class _CH:
            def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
                del params
                m = re.search(r"/\* insight:(\w+) \*/", sql)
                if not m:
                    return []
                tag = m.group(1)
                seen[tag] = sql
                if tag == "history":
                    return [
                        {
                            "earliest": b_start - timedelta(hours=1),
                            "window_total": 10000,
                            "min_sample_prob": 1.0,
                            "window_invalid_status": 0,
                            "baseline_invalid_status": 0,
                            "captured": ALL_CAPTURED,
                            "window_captured": ALL_CAPTURED,
                            "insight_mask": insight_capture_mask(fields),
                            "window_mask": insight_capture_mask(fields),
                        }
                    ]
                if tag == "crawler_disparity_candidates":
                    return [{"bot_stem": r["bot_stem"]} for r in bot_rows]
                if tag == "crawler_disparity_bots":
                    return bot_rows
                if tag == "crawler_disparity_referral_matches":
                    return [{"_k": "ref", "val": "https://bot11.example/"}]
                if tag == "crawler_disparity_referrals":
                    return w_ref_rows
                if tag == "crawler_disparity_referrals_baseline":
                    return [{"bot_stem": r["bot_stem"], "b_referrals": 2} for r in bot_rows[:10]]
                if tag == "crawler_disparity_site_totals":
                    return [{"site_resp_total": 1_000_000}]
                return []

        evaluator._evaluate(
            SimpleNamespace(service_id="svc-r24b-cd", client=_CH()),  # type: ignore[arg-type]
            1.0,
            24.0,
            None,
            now.isoformat(),
            False,
            "",
            {},
            fields,
        )
        return seen

    bots_12 = [
        {
            "bot_stem": f"bot{i:02d}",
            "raw_tok": f"bot{i:02d}crawler",
            "ua_dom": f"bot{i:02d}",
            "w_crawls": 200 + i * 20,
            "b_crawls": 100,
            "w_bytes": 10_000,
            "b_bytes": 5_000,
        }
        for i in range(12)
    ]
    seen_top = _run(bots_12, [])
    assert "crawler_disparity_referrals_baseline" in seen_top
    b_sql = seen_top["crawler_disparity_referrals_baseline"]
    assert "'bot11'" in b_sql and "'bot02'" in b_sql
    assert "'bot00'" not in b_sql and "'bot01'" not in b_sql

    seen_none = _run(bots_12[:2], [{"bot_stem": "bot00", "w_referrals": 50}, {"bot_stem": "bot01", "w_referrals": 50}])
    assert "crawler_disparity_referrals" in seen_none
    assert "crawler_disparity_referrals_baseline" not in seen_none


@pytest.mark.parametrize("use_v2", [False, True], ids=["v1", "v2"])
@pytest.mark.parametrize("analyzer", [0, 1], ids=["analyzer0", "analyzer1"])
def test_latency_dim_2phase_chdb_parity_and_overflow(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Any,
    use_v2: bool,
    analyzer: int,
) -> None:
    chdb_session = pytest.importorskip("chdb.session")
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true" if use_v2 else "false")
    table = "request_facts_v2" if use_v2 else "request_facts"
    now = datetime(2026, 12, 29, 12, 0, tzinfo=UTC)
    w_start = now - timedelta(hours=1)
    b_start = w_start - timedelta(hours=2)
    active = {"pop_latency_regression", "region_latency", "city_latency_regressions"}

    with chdb_session.Session(path=str(tmp_path / f"lat_{int(use_v2)}_{analyzer}")) as db:
        db.query("SET session_timezone = 'UTC'")
        _seed_pubs(db)
        if use_v2:
            db.query(
                "CREATE TABLE request_facts_v2 ("
                "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
                "publication_state Enum8('pending' = 1, 'visible' = 2), country LowCardinality(String), "
                "custom_fields Map(String, String), `_cf_pop` LowCardinality(String), "
                "`_cf_server_region` LowCardinality(String), `_cf_city` LowCardinality(String), "
                "`_cf_region` LowCardinality(String), `_cf_elapsed` Nullable(Float64)"
                ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)"
            )
        else:
            db.query(
                "CREATE TABLE request_facts ("
                "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
                "publication_state Enum8('pending' = 1, 'visible' = 2), country LowCardinality(String), "
                "custom_fields Map(String, String)"
                ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)"
            )
        vals: list[str] = []

        def _add(ts: str, ctry: str, pop: str, sreg: str, city: str, reg: str, el: int) -> None:
            cf = f"map('pop', '{pop}', 'server_region', '{sreg}', 'city', '{city}', 'region', '{reg}', 'elapsed', '{el}')"
            if use_v2:
                vals.append(
                    f"('{_SVC}', '{ts}', '{_BID}', 'visible', '{ctry}', {cf}, '{pop}', '{sreg}', '{city}', '{reg}', {el})"
                )
            else:
                vals.append(f"('{_SVC}', '{ts}', '{_BID}', 'visible', '{ctry}', {cf})")

        for _ in range(55):
            _add("2026-12-29 10:15:00.000", "US", "IAD", "us-east", "Ashburn", "VA", 100_000)
            _add("2026-12-29 10:15:00.000", "US", "LAX", "us-west", "BaseOnly", "CA", 100_000)
        for _ in range(25):
            _add("2026-12-29 11:15:00.000", "US", "IAD", "us-east", "Ashburn", "VA", 800_000)
        for _ in range(5):
            _add("2026-12-29 10:15:00.000", "DE", "FRA", "eu", "Small", "HE", 100_000)
            _add("2026-12-29 11:15:00.000", "DE", "FRA", "eu", "Small", "HE", 900_000)
        db.query(f"INSERT INTO {table} VALUES " + ", ".join(vals))

        base_params: dict[str, Any] = {
            "service_id": _SVC,
            "baseline_start": b_start,
            "window_start": w_start,
            "window_end": now,
        }
        old_sql, _ = batches._build_latency_dim(
            active,
            present=set(ALL_FIELDS),
            rollup_span=None,
            filter_clause="",
            baseline_hours=2.0,
            window_hours=1.0,
            baseline_start=b_start,
            window_start=w_start,
            window_end=now,
        )
        old_rows = batches._extract_latency_dim(
            _run_chdb(
                db,
                rewrite_materialized_cf(old_sql, base_params, use_cf=use_v2, table=table),
                base_params,
                analyzer=analyzer,
            ),
            active,
            window_hours=1.0,
            baseline_hours=2.0,
        )

        win_sql, _ = batches._build_latency_dim_window(
            active, filter_clause="", window_hours=1.0, window_start=w_start, window_end=now
        )
        assert "quantile(0.95)" in win_sql and "quantileTDigest" not in win_sql
        win_rows = _run_chdb(
            db,
            rewrite_materialized_cf(win_sql, base_params, use_cf=use_v2, table=table),
            base_params,
            analyzer=analyzer,
        )
        base_spec, overflow = batches._build_latency_dim_baseline(
            active, win_rows, filter_clause="", baseline_hours=2.0, baseline_start=b_start, window_start=w_start
        )
        assert not overflow and base_spec is not None
        b_sql, b_params = base_spec
        assert "quantile(0.95)" in b_sql and "quantileTDigest" not in b_sql
        b_merged = {**base_params, **b_params}
        b_rows = _run_chdb(
            db, rewrite_materialized_cf(b_sql, b_merged, use_cf=use_v2, table=table), b_merged, analyzer=analyzer
        )
        new_rows = batches._extract_latency_dim(
            batches._merge_latency_dim_phase2(win_rows, b_rows),
            active,
            window_hours=1.0,
            baseline_hours=2.0,
        )
        assert new_rows == old_rows
        assert len(new_rows["pop_latency_regression"]) == 1
        assert len(new_rows["region_latency"]) == 1
        assert len(new_rows["city_latency_regressions"]) == 1

    # Overflow triggers single-pass fallback only for overflowing dim.
    many_cities = [
        {
            "g_pop": 1,
            "g_reg": 1,
            "g_city": 0,
            "pop": "",
            "server_region": "",
            "city": f"C{i}",
            "region": "R",
            "country": "US",
            "w_total": 12,
            "w_p95": 900.0,
        }
        for i in range(2001)
    ]
    spec_ov, ov_ids = batches._build_latency_dim_baseline(
        active, many_cities, filter_clause="", baseline_hours=2.0, baseline_start=b_start, window_start=w_start
    )
    assert spec_ov is None and ov_ids == {"city_latency_regressions"}


@pytest.mark.parametrize("use_v2", [False, True], ids=["v1", "v2"])
@pytest.mark.parametrize("analyzer", [0, 1], ids=["analyzer0", "analyzer1"])
def test_fingerprint_spread_baseline_only_no_array_join_chdb_parity(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Any,
    use_v2: bool,
    analyzer: int,
) -> None:
    chdb_session = pytest.importorskip("chdb.session")
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true" if use_v2 else "false")
    table = "request_facts_v2" if use_v2 else "request_facts"
    now = datetime(2026, 12, 29, 12, 0, tzinfo=UTC)
    w_start = now - timedelta(hours=1)
    b_start = w_start - timedelta(hours=2)
    active = {"botnet_grouping", "cipher_spread", "residential_fingerprint_dispersion"}

    with chdb_session.Session(path=str(tmp_path / f"fp_{int(use_v2)}_{analyzer}")) as db:
        db.query("SET session_timezone = 'UTC'")
        _seed_pubs(db)
        if use_v2:
            db.query(
                "CREATE TABLE request_facts_v2 ("
                "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
                "publication_state Enum8('pending' = 1, 'visible' = 2), client_ip Nullable(IPv6), "
                "custom_fields Map(String, String), `_cf_ja4` String, `_cf_tls_ciphers_sha` String, "
                "`_cf_p_type` LowCardinality(String), `_cf_asn` Nullable(UInt32)"
                ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)"
            )
        else:
            db.query(
                "CREATE TABLE request_facts ("
                "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
                "publication_state Enum8('pending' = 1, 'visible' = 2), client_ip String, "
                "custom_fields Map(String, String)"
                ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)"
            )
        vals: list[str] = []

        def _add(ts: str, ip: str, ja4: str, cipher: str, asn: int, ptype: str) -> None:
            cf = f"map('ja4', '{ja4}', 'tls_ciphers_sha', '{cipher}', 'asn', '{asn}', 'p_type', '{ptype}')"
            if use_v2:
                vals.append(
                    f"('{_SVC}', '{ts}', '{_BID}', 'visible', toIPv6('::ffff:{ip}'), {cf}, '{ja4}', '{cipher}', '{ptype}', {asn})"
                )
            else:
                vals.append(f"('{_SVC}', '{ts}', '{_BID}', 'visible', '{ip}', {cf})")

        # Window: fp_res qualifies for both botnet and residential dispersion (30 res IPs, 5 ASNs).
        for i in range(30):
            _add(
                "2026-12-29 11:30:00.000", f"198.51.100.{i + 1}", "fp_res", "cipher_both", 1000 + (i % 5), "residential"
            )
        # Window: fp_bot qualifies for botnet only (6 hosting IPs).
        for i in range(6):
            _add("2026-12-29 11:31:00.000", f"203.0.113.{i + 1}", "fp_bot", "cipher_other", 9999, "hosting")
        # Baseline: 1 overlapping row on (fp_res, cipher_both) + 2 rows on (fp_bot, cipher_other).
        _add("2026-12-29 10:15:00.000", "192.0.2.1", "fp_res", "cipher_both", 2001, "residential")
        _add("2026-12-29 10:16:00.000", "192.0.2.2", "fp_bot", "cipher_both", 9999, "hosting")
        _add("2026-12-29 10:17:00.000", "192.0.2.3", "fp_bot", "cipher_other", 9999, "hosting")
        db.query(f"INSERT INTO {table} VALUES " + ", ".join(vals))

        base_params: dict[str, Any] = {
            "service_id": _SVC,
            "baseline_start": b_start,
            "window_start": w_start,
            "window_end": now,
            "baseline_hours": 2.0,
            "window_hours": 1.0,
        }
        cand_sql = batches._build_fingerprint_spread_candidates(
            active,
            present=set(ALL_FIELDS),
            rollup_span=None,
            filter_clause="",
            window_hours=1.0,
            window_start=w_start,
            window_end=now,
        )
        cand_rows = _run_chdb(
            db,
            rewrite_materialized_cf(cand_sql, base_params, use_cf=use_v2, table=table),
            base_params,
            analyzer=analyzer,
        )
        parsed = batches._parse_fingerprint_spread_candidates(active, cand_rows)
        assert parsed is not None
        assert parsed["res_fp"] == ["fp_res"]

        fp_b_spec = batches._build_fingerprint_spread_baseline(
            active,
            cand_rows,
            parsed,
            present=set(ALL_FIELDS),
            filter_clause="",
            baseline_hours=2.0,
            baseline_start=b_start,
            window_start=w_start,
        )
        assert fp_b_spec is not None
        fp_b_sql, fp_b_params = fp_b_spec
        assert "ARRAY JOIN" not in fp_b_sql
        assert "GROUP BY GROUPING SETS ((fp_k), (c_k))" in fp_b_sql
        pre, where = fp_b_sql.split(" PREWHERE ", 1)[1].split(" WHERE ", 1)
        assert fp_b_sql.index("cand_fp_0") < fp_b_sql.index(" PREWHERE ")
        assert pre.index("service_id={service_id:String}") < pre.index("_fp_keys")
        assert "batch_id" not in pre and ("batch_id" in where or "high_scale_batch_publications" in where)
        assert fp_b_sql.count("cand_fp_0") == 1
        assert fp_b_sql.count("cand_cipher_0") == 1
        assert "cand_res_fp_0" in fp_b_sql

        merged_b_params = {**base_params, **fp_b_params}
        fp_b_rows = _run_chdb(
            db,
            rewrite_materialized_cf(fp_b_sql, merged_b_params, use_cf=use_v2, table=table),
            merged_b_params,
            analyzer=analyzer,
        )
        new_out = batches._extract_fingerprint_spread(
            batches._merge_fingerprint_spread_phase2(active, cand_rows, fp_b_rows, parsed),
            active,
            window_hours=1.0,
            baseline_hours=2.0,
        )

        old_params: dict[str, Any] = {}
        old_sql, _ = batches._build_fingerprint_spread(
            active,
            present=set(ALL_FIELDS),
            rollup_span=None,
            filter_clause="",
            baseline_hours=2.0,
            window_hours=1.0,
            candidates={"fp": parsed["fp"], "cipher": parsed["cipher"]},
            candidate_params=old_params,
            baseline_start=b_start,
            window_start=w_start,
            window_end=now,
        )
        old_merged_params = {**base_params, **old_params}
        old_out = batches._extract_fingerprint_spread(
            _run_chdb(
                db,
                rewrite_materialized_cf(old_sql, old_merged_params, use_cf=use_v2, table=table),
                old_merged_params,
                analyzer=analyzer,
            ),
            active,
            window_hours=1.0,
            baseline_hours=2.0,
        )
        assert new_out == old_out

        # Empty res_fp omits p_type and asn from Phase 2 SQL completely.
        no_res_spec = batches._build_fingerprint_spread_baseline(
            active,
            cand_rows,
            {"fp": parsed["fp"], "cipher": parsed["cipher"], "res_fp": []},
            present=set(ALL_FIELDS),
            filter_clause="",
            baseline_hours=2.0,
            baseline_start=b_start,
            window_start=w_start,
        )
        assert no_res_spec is not None
        assert "p_type" not in no_res_spec[0] and "asn" not in no_res_spec[0]


def test_network_asn_baseline_grouping_sets_and_alias_dedupe() -> None:
    b_start = datetime(2026, 12, 29, 9, 0, tzinfo=UTC)
    w_start = datetime(2026, 12, 29, 11, 0, tzinfo=UTC)
    win_nasn = [
        {
            "kind": "nah_asn",
            "k": "15169",
            "k2": "",
            "w_total": 60,
            "w_ploss": 0.05,
            "w_jitter": 25000.0,
            "w_retrans": 2.0,
        },
        {"kind": "amp", "k": "7922", "k2": "501", "w_total": 25, "amp_w_med": 80.0},
        {"kind": "mdd_metro", "k": "502", "w_total": 30, "mdd_w_med": 20000.0},
    ]
    specs, ov = batches._build_network_asn_phase2_specs(
        {"network_asn_health", "asn_metro_performance", "metro_delivery_degradation"},
        win_nasn,
        filter_clause="",
        baseline_hours=2.0,
        baseline_start=b_start,
        window_start=w_start,
    )
    assert not ov and set(specs) == {"combined"}
    sql, params = specs["combined"]
    assert "ARRAY JOIN _dims AS d" not in sql
    assert sql.count("UNION ALL") == 2
    assert "GROUP BY GROUPING SETS" not in sql
    assert sql.count("high_scale_batch_publications") == 3
    assert "WITH vis AS (" not in sql and ", vis AS (" not in sql
    from backend.core.clickhouse.client import _PUB_FENCE_RE

    assert _PUB_FENCE_RE.search(sql) is not None
    for pname in params:
        assert sql.count(pname) == 1
    arms = sql.split(" UNION ALL ")
    assert len(arms) == 3
    for arm in arms:
        pre, where = arm.split(" PREWHERE ", 1)[1].split(" WHERE ", 1)
        assert "batch_id" not in pre and "batch_id IN (SELECT batch_id FROM high_scale_batch_publications " in where


def test_multiplex_groups_parity_error_isolation_and_round_trip_reduction(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "false")
    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: list(ALL_FIELDS))
    monkeypatch.setattr("backend.utils.pop_utils.get_pop_lat_lon_map", lambda: {"SJC": (37.36, -121.93)})
    now = datetime(2026, 12, 29, 12, 0, tzinfo=UTC)
    w_start = now - timedelta(hours=1)
    b_start = w_start - timedelta(hours=24)
    monkeypatch.setattr(evaluator, "_window", lambda *_a, **_kw: (b_start, w_start, now))

    # Confirm compression_snapshot and rollup groups are never inside _MULTIPLEX_GROUPS.
    all_mux_keys = {k for _, members in evaluator._MULTIPLEX_GROUPS for k in members}
    assert "compression_snapshot" not in all_mux_keys
    assert not any(name.startswith("group_rollup_") for name, _ in evaluator._MULTIPLEX_GROUPS)

    def _run_with_mux(
        mux_groups: tuple[tuple[str, frozenset[str]], ...], *, fail_tag: str | None = None
    ) -> tuple[dict[str, Any], list[str]]:
        monkeypatch.setattr(evaluator, "_MULTIPLEX_GROUPS", mux_groups)
        _clear_eval_caches()
        tags: list[str] = []

        def _rows_for(tag: str) -> list[dict[str, Any]]:
            if tag == fail_tag:
                raise RuntimeError("boom")
            if tag == "history":
                return [
                    {
                        "earliest": b_start - timedelta(hours=2),
                        "window_total": 5000,
                        "min_sample_prob": 1.0,
                        "window_invalid_status": 0,
                        "baseline_invalid_status": 0,
                        "captured": ALL_CAPTURED,
                        "window_captured": ALL_CAPTURED,
                        "insight_mask": insight_capture_mask(ALL_FIELDS),
                        "window_mask": insight_capture_mask(ALL_FIELDS),
                    }
                ]
            if tag == "fastly_error_spike":
                return [{"fastly_error": "H2", "w_cnt": 50, "b_cnt": 10}]
            return []

        class _MuxCH:
            def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
                del params
                m = re.search(r"/\* insight:(\w+) \*/", sql)
                tag = m.group(1) if m else "unknown"
                tags.append(tag)
                if tag.startswith("group_"):
                    branch_tags = list(re.findall(r"SELECT '([^']+)' AS _q, formatRow\('JSONEachRow', \*\) AS _r", sql))
                    for left, right in re.findall(r"if\([^,]+,\s*'([^']+)',\s*'([^']+)'\) AS _q", sql):
                        branch_tags.extend((left, right))
                    out: list[dict[str, Any]] = []
                    for bt in branch_tags:
                        for row in _rows_for(bt):
                            out.append({"_q": bt, "_r": json.dumps(row)})
                    return out
                return _rows_for(tag)

        env, _ = evaluator._evaluate(
            SimpleNamespace(service_id="svc-r24b-mux", client=_MuxCH()),  # type: ignore[arg-type]
            1.0,
            24.0,
            None,
            now.isoformat(),
            False,
            "",
            {},
            frozenset(ALL_FIELDS),
        )
        return env, tags

    saved_groups = evaluator._MULTIPLEX_GROUPS
    env_nomux, tags_nomux = _run_with_mux(())
    env_mux, tags_mux = _run_with_mux(saved_groups)
    assert len(tags_mux) < len(tags_nomux) - 5
    assert "group_fact_window" in tags_mux
    assert "group_fact_baseline" in tags_mux
    assert "group_candidates" in tags_mux
    assert "compression_snapshot" in tags_mux

    cards_nomux = {c["id"]: (c["severity"], c["items"]) for c in env_nomux["insights"]}
    cards_mux = {c["id"]: (c["severity"], c["items"]) for c in env_mux["insights"]}
    assert cards_mux == cards_nomux

    # Error isolation: a failing branch inside group_fact_baseline falls back individually.
    env_err, tags_err = _run_with_mux(saved_groups, fail_tag="fastly_error_spike")
    by_id = {c["id"]: c for c in env_err["insights"]}
    assert by_id["fastly_error_spike"]["severity"] == "error"
    assert by_id["stale_browser_version"]["severity"] != "error"
    assert "fastly_error_spike" in tags_err and "stale_browser_version" in tags_err
