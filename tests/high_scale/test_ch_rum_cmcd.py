from __future__ import annotations

import json
import re
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest

from backend.core.clickhouse.params import _parameter
from backend.high_scale import cmcd as hs_cmcd
from backend.high_scale import rum as hs_rum
from backend.high_scale.capture import ALL_CAPTURED
from backend.high_scale.ingest_controller import HighScaleService
from backend.high_scale.insights import evaluator
from backend.high_scale.insights.batches import (
    _URL_PERF_CANDIDATE_LIMIT,
    DETECTION_BATCHES,
    _build_url_perf,
    _build_url_perf_candidates,
)
from backend.high_scale.insights.sql_queries import DETECTIONS, _base_sql
from backend.models.analytics import CmcdRequest, InsightsRequest
from tests.high_scale._ch_test_helpers import ALL_FIELDS
from tests.high_scale._ch_test_helpers import RecordingCHClient as _RecordingCHClient

pytestmark = pytest.mark.no_postgres


@pytest.fixture(autouse=True)
def _stub_config_and_clear_caches(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: ALL_FIELDS)
    monkeypatch.setattr(hs_cmcd, "_asn_names", lambda _sid, _asns: {7922: "Comcast"})
    evaluator._INSIGHTS_CACHE.clear()
    evaluator._INSIGHTS_TELEMETRY_CACHE.clear()
    evaluator._INSIGHTS_PARTIAL_CACHE.clear()
    evaluator._INSIGHTS_HISTORY_CACHE.clear()
    evaluator._INSIGHTS_LAST_RESULT.clear()
    evaluator._INSIGHTS_REFRESH_FAILURES.clear()
    hs_cmcd._memo.cache.clear()
    hs_rum._rum_memo.cache.clear()


def test_crawler_disparity_tightens_row_filter_and_computes_bot_needle_once() -> None:
    sql = _base_sql(DETECTIONS["crawler_disparity"], "crawler_disparity", baseline_hours=168.0)

    base_section = sql.split("pre AS (")[0]
    assert "event_timestamp >= {window_start:DateTime64(3)}" in base_section
    assert "(custom_fields['referer'] != '' AND custom_fields['referer'] != '-')" in base_section
    assert "multiSearchAnyCaseInsensitive(custom_fields['ua'], ['-user', '-externalfetcher'])" in base_section
    assert base_section.count("multiSearchAnyCaseInsensitive(custom_fields['ua'], ['-user', '-externalfetcher'])") == 1
    assert "positionCaseInsensitive(custom_fields['ua'], '-user')" not in base_section
    assert "positionCaseInsensitive(custom_fields['ua'], '-externalfetcher')" not in base_section
    assert "positionCaseInsensitive(ua, '-user') > 0" not in base_section

    cte_body = "pre AS (" + sql.split("pre AS (", 1)[1]
    pre_part, after_pre = cte_body.split("tagged AS (", 1)
    tagged_part, classified_and_rest = after_pre.split("classified AS (", 1)
    classified_part = classified_and_rest.split("gs AS (", 1)[0]

    assert "AS is_bot_ua" in base_section
    assert pre_part.count("multiSearchAnyCaseInsensitive(ua,") == 1
    assert "AS is_ref_ua" in pre_part
    assert "multiSearchAnyCaseInsensitive" not in tagged_part
    assert "if(is_bot_ua, lower(ua), '') AS ua_lower" in tagged_part
    assert "if(is_bot_ua, extract(ua_lower," in tagged_part
    assert "if(NOT is_bot_ua AND ip != '' AND is_ref_ua," in tagged_part
    assert "if(is_bot_ua AND raw_tok != ''," in classified_part
    assert "if(ua_ref_tok != '', ua_ref_tok," in classified_part
    assert "if(NOT is_bot_ua AND ip != '' AND referer != '' AND referer != '-'," in classified_part

    def _handler(q: str, _params: dict[str, Any]) -> list[dict[str, Any]]:
        if "/* insight:history */" in q:
            return [
                {
                    "earliest": datetime.now(UTC) - timedelta(days=10),
                    "window_total": 1000,
                    "hours": [],
                    "captured": ALL_CAPTURED,
                }
            ]
        if "/* insight:fields */" in q:
            return [{"fields": ALL_FIELDS}]
        if "/* insight:crawler_disparity_candidates */" in q:
            return [{"bot_stem": "claude", "w_crawls": 1200}]
        if "/* insight:group_candidates */" in q and "SELECT 'crawler_disparity_candidates' AS _q" in q:
            return [
                {
                    "_q": "crawler_disparity_candidates",
                    "_r": json.dumps({"bot_stem": "claude", "w_crawls": 1200}),
                }
            ]
        if "/* insight:crawler_disparity_bots */" in q:
            return [
                {
                    "bot_stem": "claude",
                    "raw_tok": "claudebot",
                    "ua_dom": "",
                    "w_crawls": 1200,
                    "b_crawls": 80,
                    "w_bytes": 120_000_000,
                    "b_bytes": 5_000_000,
                }
            ]
        if "/* insight:crawler_disparity_referral_matches */" in q:
            return [{"_k": "ref", "val": "https://claude.ai/"}]
        if "/* insight:crawler_disparity_referrals */" in q:
            return [{"bot_stem": "claude", "w_referrals": 1, "b_referrals": 1}]
        return []

    client = _RecordingCHClient(_handler)
    service = SimpleNamespace(service_id="svc-ch-crawler", client=client)
    resp = evaluator.insights_endpoint(service, InsightsRequest(window_size_hrs=24, baseline_hours=168), None, None)  # type: ignore[arg-type]
    cards = {c.id: c for c in resp.insights}
    assert cards["crawler_disparity"].severity == "warning"
    assert cards["crawler_disparity"].items[0].meta["crawls"] == 1200


def test_url_perf_raises_candidate_limit_and_drops_redundant_fallback_subquery() -> None:
    assert _URL_PERF_CANDIDATE_LIMIT == 2000
    present = {"url", "elapsed", "status", "resp_bytes", "resp_header_content_encoding"}
    active = {"latency_regression", "payload_compression_regression"}

    cand_sql = _build_url_perf_candidates(active, present=present, rollup_span=None, filter_clause="")
    assert "LIMIT 2001" in cand_sql
    assert (
        "quantileTDigestIf(0.95)(toFloat64OrNull(custom_fields['elapsed']), custom_fields['elapsed'] != '') >= 200000"
        in cand_sql
    )
    assert "maxIf(" not in cand_sql
    assert "quantileIf(" not in cand_sql

    batch = next(b for b in DETECTION_BATCHES if b.name == "url_perf")
    assert batch.parse_candidates is not None
    at_limit = [{"k": f"/p/{i}"} for i in range(2000)]
    above_limit = [{"k": f"/p/{i}"} for i in range(2001)]
    assert batch.parse_candidates(active, at_limit) == {"url": [f"/p/{i}" for i in range(2000)]}
    assert batch.parse_candidates(active, above_limit) == {"url": None}

    fallback_sql, _ = _build_url_perf(
        active, present=present, rollup_span=None, filter_clause="", candidates={"url": None}
    )
    assert "WHERE url != '' " in fallback_sql
    assert "IN (SELECT url FROM" not in fallback_sql

    c_params: dict[str, Any] = {}
    prewhere_sql, _ = _build_url_perf(
        active,
        present=present,
        rollup_span=None,
        filter_clause="",
        candidates={"url": ["/api/v1"]},
        candidate_params=c_params,
    )
    prewhere_match = re.search(r"PREWHERE (.*?) WHERE (.*?) AND \(url != '' AND url IN ", prewhere_sql)
    assert (
        prewhere_match is not None
        and "custom_fields['elapsed'] != ''" in prewhere_match.group(1)
        and "cand_url" not in prewhere_match.group(1)
        and "batch_id IN (" not in prewhere_match.group(1)
        and "batch_id IN (" in prewhere_match.group(2)
        and "url IN JSONExtract({cand_url_0:String}, 'Array(String)')" in prewhere_sql.split(" WHERE ", 1)[1]
    )
    assert "WHERE url != '' " not in prewhere_sql.split("FROM base", 1)[1]
    assert c_params == {"cand_url_0": '["/api/v1"]'}


def test_candidate_in_clause_bounds_clickhouse_http_form_fields_and_field_size() -> None:
    present = {"url", "elapsed", "ttl", "hits", "age", "status", "resp_bytes", "ua", "oretries"}
    active = {"latency_regression"}
    urls = [f"/api/v1/item/{i}?pad={'x' * 120}" for i in range(2000)]

    c_params: dict[str, Any] = {}
    sql, _ = _build_url_perf(
        active,
        present=present,
        rollup_span=None,
        filter_clause="",
        candidates={"url": urls},
        candidate_params=c_params,
    )
    assert 1 < len(c_params) < 20
    assert "url IN arrayConcat(" in sql
    for v in c_params.values():
        assert len(_parameter(v).encode("utf-8")) <= 65536
    reconstructed = [
        item for k in sorted(c_params, key=lambda s: int(s.rsplit("_", 1)[1])) for item in json.loads(c_params[k])
    ]
    assert reconstructed == urls

    adv_urls = ["/a' OR 1=1 --\n\t\\N\"", "/b\\c"]
    adv_params: dict[str, Any] = {}
    adv_sql, _ = _build_url_perf(
        active,
        present=present,
        rollup_span=None,
        filter_clause="",
        candidates={"url": adv_urls},
        candidate_params=adv_params,
    )
    assert list(adv_params.keys()) == ["cand_url_0"]
    assert json.loads(adv_params["cand_url_0"]) == adv_urls
    assert "OR 1=1" not in adv_sql


def test_cmcd_projects_minimal_columns_per_task_and_hashes_sid() -> None:
    def _handler(sql: str, _params: dict[str, Any]) -> list[dict[str, Any]]:
        if "cmcd:probe" in sql:
            return [
                {
                    "events": 20,
                    "sessions": 4,
                    **{
                        f"has_{k}": 1
                        for k in ("bl", "br", "bs", "mtp", "ot", "sf", "st", "su", "tb", "cid", "country", "asn")
                    },
                    "rebuffer_sessions": 1,
                    "avg_br_v": 2400.0,
                    "avg_br_all": 2200.0,
                    "avg_bl_v": 10.0,
                    "avg_bl_all": 9.0,
                    "med_mtp_v": 7000.0,
                    "med_mtp_all": 6500.0,
                }
            ]
        return []

    client = _RecordingCHClient(_handler)
    svc = SimpleNamespace(service_id="svc-ch-cmcd", client=client)
    req = CmcdRequest(bucket_seconds=300, top_n=10)

    hs_cmcd.cmcd_aggregates(
        svc,
        req,
        "2026-11-25T10:00:00Z",
        "2026-11-25T11:00:00Z",
        {
            "overview",
            "sessions_ts",
            "buffer_health_ts",
            "bitrate_ts",
            "throughput_ts",
            "startup_ts",
            "session_duration_dist",
            "top_content",
            "rebuffer_by_country",
            "rebuffer_by_asn",
            "object_type_dist",
            "streaming_format_dist",
        },
        False,
    )  # type: ignore[arg-type]

    by_marker = {
        re.search(r"/\* (cmcd:\w+) \*/", sql).group(1): sql  # type: ignore[union-attr]
        for sql, _, _ in client.calls
    }

    ts_sql = by_marker["cmcd:timeseries"]
    ts_events = ts_sql.split("FROM (", 1)[1].split("GROUP BY bucket", 1)[0]
    for col in ("cmcd['cid']", "cmcd['sf']", "cmcd['st']", "country", "asn"):
        assert col not in ts_events
    assert "uniqExact(cityHash64(sid)) AS concurrent_sessions" in ts_sql
    assert "uniqExactIf(cityHash64(sid), bs = 1)" in ts_sql
    assert "quantilesTDigestIf(0.5, 0.95)" in ts_sql
    assert "quantilesTDigestIf(0.5, 0.95, 0.99)" in ts_sql

    sess_sql = by_marker["cmcd:sessions"]
    sess_events = sess_sql.split("FROM (", 1)[1].split("GROUP BY sid)", 1)[0]
    assert "event_timestamp AS ts" in sess_events
    assert "cmcd['sid'] AS sid" in sess_events
    for col in ("cmcd['cid']", "cmcd['ot']", "cmcd['bl']", "cmcd['br']", "cmcd['mtp']", "cmcd['bs']"):
        assert col not in sess_events

    sb_sql = by_marker["cmcd:session_breakdowns"]
    country_part, br_bl_part = sb_sql.split(" UNION ALL ", 1)
    assert "country != ''" in country_part
    assert "quantileTDigestIf(0.5)(mtp" in country_part
    assert "quantileTDigest(0.5)(mtp)" in country_part
    for col in ("event_timestamp AS ts", "cmcd['cid']", "cmcd['br']", "cmcd['bl']", "asn"):
        assert col not in country_part
    assert "cityHash64(cmcd['sid']) AS sid_h" in br_bl_part
    assert "cmcd['sid'] AS sid," not in br_bl_part
    assert "WHERE cid != '' OR asn IS NOT NULL" in br_bl_part
    assert "GROUP BY GROUPING SETS ((cid, sid_h), (asn, sid_h))" in br_bl_part
    assert "quantileTDigest" not in br_bl_part
    for col in (
        "event_timestamp AS ts",
        "country",
        "cmcd['mtp']",
        "cmcd['sf']",
        "cmcd['st']",
        "cmcd['tb']",
        "cmcd['su']",
    ):
        assert col not in br_bl_part

    bd_sql = by_marker["cmcd:breakdowns"]
    bd_events = bd_sql.split("WITH events AS (", 1)[1].split(") SELECT", 1)[0]
    assert "cmcd['ot'] AS ot" in bd_events
    assert "cmcd['sf'] AS sf" in bd_events
    for col in ("event_timestamp AS ts", "cmcd['cid']", "cmcd['br']", "cmcd['bl']", "cmcd['mtp']", "country"):
        assert col not in bd_events

    hs_cmcd._memo.cache.clear()
    client.calls.clear()
    hs_cmcd.cmcd_aggregates(
        svc,
        req,
        "2026-11-25T10:00:00Z",
        "2026-11-25T11:00:00Z",
        {"rebuffer_by_country", "object_type_dist"},
        False,
    )  # type: ignore[arg-type]
    narrow = {
        re.search(r"/\* (cmcd:\w+) \*/", sql).group(1): sql  # type: ignore[union-attr]
        for sql, _, _ in client.calls
    }
    country_events = narrow["cmcd:session_breakdowns"].split("WITH events AS (", 1)[1].split(") SELECT", 1)[0]
    assert "country" in country_events and "cmcd['mtp']" in country_events
    for col in ("cmcd['cid']", "cmcd['br']", "cmcd['bl']", "asn"):
        assert col not in country_events
    assert "GROUP BY country, sid_h)" in narrow["cmcd:session_breakdowns"]

    ot_events = narrow["cmcd:breakdowns"].split("WITH events AS (", 1)[1].split(") SELECT", 1)[0]
    ot_select = ot_events.split("FROM ", 1)[0]
    assert "cmcd['ot'] AS ot" in ot_select
    assert "cmcd['sid']" not in ot_select and "cmcd['sf']" not in ot_select


def test_cmcd_session_breakdown_variants_specialize_aggregates_and_filters(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def _empty(_sql: str, _params: dict[str, Any]) -> list[dict[str, Any]]:
        return []

    class _FakeLiveClient(_RecordingCHClient):
        def __init__(self) -> None:
            super().__init__(_empty)
            self._http = SimpleNamespace(_transport=object())

    req = CmcdRequest(bucket_seconds=300, top_n=10)
    monkeypatch.setattr(hs_cmcd, "_is_live_clickhouse_client", lambda _c: True)

    # Folded with sessions_ts only (no duration dist): sess_only omits max(ts) and GROUPING SETS;
    # 2 dims (content + country) emits a single-dim cid branch without GROUPING SETS or row_number().
    live = _FakeLiveClient()
    svc_live = SimpleNamespace(service_id="svc-variants-live", client=live)
    hs_cmcd.cmcd_aggregates(
        svc_live,
        req,
        "2026-11-25T10:00:00Z",
        "2026-11-25T10:20:00Z",
        {"sessions_ts", "top_content", "rebuffer_by_country"},
        False,
    )  # type: ignore[arg-type]
    folded_sql = next(sql for sql, _, _ in live.calls if "/* cmcd:sessions_and_breakdowns */" in sql)
    sess_b, country_b, content_b = folded_sql.split(" UNION ALL ")
    assert "min(ts) AS first_ts" in sess_b and "max(ts)" not in sess_b
    assert "GROUPING SETS" not in sess_b and "quantileTDigest" not in sess_b and "sumIf(br," not in sess_b
    assert "WHERE country != ''" in country_b and "quantileTDigestIf(0.5)(mtp" in country_b
    assert "sumIf(br," not in country_b and "sumIf(bl," not in country_b
    assert "WHERE cid != ''" in content_b and "GROUP BY cid, sid_h" in content_b
    assert "GROUPING SETS" not in content_b and "row_number()" not in content_b
    assert "quantileTDigest" not in content_b and "asn" not in content_b

    # Folded with session_duration_dist only (no sessions_ts): sess_only omits first_ts and GROUPING SETS.
    hs_cmcd._memo.cache.clear()
    live.calls.clear()
    hs_cmcd.cmcd_aggregates(
        svc_live,
        req,
        "2026-11-25T10:00:00Z",
        "2026-11-25T10:20:00Z",
        {"session_duration_dist", "rebuffer_by_country", "rebuffer_by_asn"},
        False,
    )  # type: ignore[arg-type]
    dur_sql = next(sql for sql, _, _ in live.calls if "/* cmcd:sessions_and_breakdowns */" in sql)
    dur_sess_b, _, dur_asn_b = dur_sql.split(" UNION ALL ")
    assert "first_ts" not in dur_sess_b and "max(ts)" in dur_sess_b and "GROUPING SETS" not in dur_sess_b
    assert "WHERE asn IS NOT NULL" in dur_asn_b and "GROUP BY asn, sid_h" in dur_asn_b
    assert "GROUPING SETS" not in dur_asn_b and "row_number()" not in dur_asn_b

    # Non-live content + asn (no country): single branch, no UNION ALL, no quantileTDigest.
    hs_cmcd._memo.cache.clear()
    monkeypatch.setattr(hs_cmcd, "_is_live_clickhouse_client", lambda _c: False)
    nonlive = _RecordingCHClient(_empty)
    svc_nonlive = SimpleNamespace(service_id="svc-variants-nonlive", client=nonlive)
    hs_cmcd.cmcd_aggregates(
        svc_nonlive,
        req,
        "2026-11-25T10:00:00Z",
        "2026-11-25T10:20:00Z",
        {"top_content", "rebuffer_by_asn"},
        False,
    )  # type: ignore[arg-type]
    sb_sql = next(sql for sql, _, _ in nonlive.calls if "/* cmcd:session_breakdowns */" in sql)
    assert "UNION ALL" not in sb_sql
    assert "quantileTDigest" not in sb_sql
    assert "WHERE cid != '' OR asn IS NOT NULL" in sb_sql
    assert "GROUP BY GROUPING SETS ((cid, sid_h), (asn, sid_h))" in sb_sql
    assert "avgIf(br," in sb_sql and "avgIf(bl," in sb_sql


def test_rum_analytics_applies_prewhere_and_fuses_slowest_queries(monkeypatch: pytest.MonkeyPatch) -> None:
    class _RumClient:
        def __init__(self) -> None:
            self.calls: list[str] = []

        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            self.calls.append(sql)
            if "rum_analytics_counts" in sql:
                return [{"beacons": 5, "pageviews": 5, "interactions": 0, "errors": 0, "sampled": 0}]
            if "rum_analytics_slowest" in sql:
                return [
                    {
                        "kind": "url",
                        "k": "/assets/app%20bundle.js",
                        "requests": 12,
                        "avg_ms": 420.0,
                        "p50_ms": 400.0,
                        "p95_ms": 750.0,
                        "p99_ms": 900.0,
                        "matched_requests": 8,
                        "edge_avg_ms": 110.0,
                        "edge_p50_ms": 100.0,
                        "edge_p95_ms": 200.0,
                        "edge_p99_ms": 250.0,
                    },
                    {
                        "kind": "asn",
                        "k": "13335",
                        "requests": 12,
                        "avg_ms": 420.0,
                        "p50_ms": 400.0,
                        "p95_ms": 750.0,
                        "p99_ms": 900.0,
                        "matched_requests": 8,
                        "edge_avg_ms": 110.0,
                        "edge_p50_ms": 100.0,
                        "edge_p95_ms": 200.0,
                        "edge_p99_ms": 250.0,
                    },
                ]
            return []

    client = _RumClient()
    svc = HighScaleService("svc-ch-rum", client, b"secret", None)
    monkeypatch.setattr(
        "backend.repositories.utils.response_shaping.asn.resolve_asn_names_map",
        lambda _sid, _asns: {13335: "CLOUDFLARENET"},
    )
    res = hs_rum.rum_analytics(
        svc,
        "2026-11-25T00:00:00Z",
        "2026-11-26T00:00:00Z",
        filters={"country": {"mode": "include", "values": ["US"]}},
    )

    assert len(client.calls) == 7
    assert not any("rum_analytics_slowest_urls" in s or "rum_analytics_slowest_networks" in s for s in client.calls)
    slowest_sql = next(s for s in client.calls if "/* rum_analytics_slowest */" in s)
    assert slowest_sql.count("FROM request_facts PREWHERE ") == 1
    assert "ttlb_joined AS (" in slowest_sql
    assert "UNION ALL" not in slowest_sql
    assert "ARRAY JOIN [('url'," in slowest_sql and "LIMIT 20 BY kind" in slowest_sql

    # Every rum_vitals_facts and rum_error_facts scan uses PREWHERE for visibility + time window.
    for sql in client.calls:
        for table in ("rum_vitals_facts", "rum_error_facts"):
            for match in re.finditer(rf"FROM {table}\s+(\w+)", sql):
                assert match.group(1) == "PREWHERE", f"Expected PREWHERE after {table} in: {sql}"
        assert "WHERE " in sql and "lower(country) IN ({flt_0_0:String})" in sql

    assert res["slowest_urls"] == [
        {
            "url": "/assets/app bundle.js",
            "requests": 12,
            "avg": 420.0,
            "p50": 400.0,
            "p95": 750.0,
            "p99": 900.0,
            "matched_requests": 8,
            "edge_avg": 110.0,
            "edge_p50": 100.0,
            "edge_p95": 200.0,
            "edge_p99": 250.0,
        }
    ]
    assert res["slowest_networks"] == [
        {
            "asn": "AS13335",
            "label": "CLOUDFLARENET (13335)",
            "requests": 12,
            "avg": 420.0,
            "p50": 400.0,
            "p95": 750.0,
            "p99": 900.0,
            "matched_requests": 8,
            "edge_avg": 110.0,
            "edge_p50": 100.0,
            "edge_p95": 200.0,
            "edge_p99": 250.0,
        }
    ]


def test_cmcd_filter_clauses_preserves_multi_bucket_filter_specs() -> None:
    prewhere, where, params, use_request_facts = hs_cmcd._filter_clauses(
        {
            "country": [
                {"mode": "include", "values": ["US", "GB"]},
                {"mode": "exclude", "values": ["CA"]},
            ],
            "response_1": [
                {"mode": "include", "values": ["alpha"]},
                {"mode": "exclude", "values": ["beta"]},
            ],
        }
    )

    assert use_request_facts is True
    assert any("IN (" in c for c in prewhere)
    assert any("NOT IN (" in c for c in prewhere)
    assert set(params.values()) >= {"US", "GB", "CA", "response_1", "alpha", "beta"}
    assert len([c for c in where if "custom_fields[" in c]) == 2


def test_url_perf_candidates_p95_gate_matches_tdigest_and_handles_empty_in_chdb(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    chdb = pytest.importorskip("chdb")
    session = chdb.session.Session()
    session.query("DROP DATABASE IF EXISTS fla_url_perf_cand")
    session.query("CREATE DATABASE fla_url_perf_cand")
    session.query("USE fla_url_perf_cand")
    batch_id = "00000000-0000-0000-0000-000000000001"
    session.query(
        """
        CREATE TABLE high_scale_batch_publications (
            batch_id UUID, service_id String, domain String, generation UInt64,
            publication_state String, manifest_version UInt64
        ) ENGINE = MergeTree() ORDER BY (service_id, domain, generation, batch_id)
        """
    )
    session.query(
        f"INSERT INTO high_scale_batch_publications VALUES ('{batch_id}', 'svc1', 'request', 1, 'visible', 1)"
    )
    session.query(
        """
        CREATE TABLE request_facts (
            service_id String, event_timestamp DateTime64(3, 'UTC'), batch_id UUID,
            publication_state Enum8('pending' = 1, 'visible' = 2), url String, custom_fields Map(String, String)
        ) ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)
        """
    )
    session.query(
        """
        CREATE TABLE request_facts_v2 (
            service_id String, event_timestamp DateTime64(3, 'UTC'), batch_id UUID,
            url String, `_cf_elapsed` Nullable(UInt64)
        ) ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)
        """
    )

    samples: list[tuple[str, str | None]] = [
        *[("/small_keep", "100")] * 4,
        ("/small_keep", "210000"),
        *[("/single_spike_drop", "1000")] * 19,
        ("/single_spike_drop", "1000000"),
        *[("/edge_drop", "1000")] * 18,
        ("/edge_drop", "199999"),
        ("/edge_drop", "1000000"),
        *[("/empty_drop", "")] * 5,
        *[("/bad_drop", "abc")] * 5,
        *[("/null_drop", None)] * 5,
    ]
    ts = "2026-12-27 10:15:00.000"
    v1_vals = [
        f"('svc1', toDateTime64('{ts}', 3), '{batch_id}', 'visible', '{url}', {{'elapsed': '{val}'}})"
        for url, val in samples
        if val is not None
    ]
    v2_vals = [
        f"('svc1', toDateTime64('{ts}', 3), '{batch_id}', '{url}', {val if val is not None and val.isdigit() else 'NULL'})"
        for url, val in samples
    ]
    session.query("INSERT INTO request_facts VALUES " + ", ".join(v1_vals))
    session.query("INSERT INTO request_facts_v2 VALUES " + ", ".join(v2_vals))

    params = {
        "service_id": "svc1",
        "window_start": "2026-12-27 10:00:00.000",
        "window_end": "2026-12-27 11:00:00.000",
    }
    for v2_flag in ("0", "1"):
        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", v2_flag)
        sql = _build_url_perf_candidates(
            {"latency_regression"}, present={"url", "elapsed"}, rollup_span=None, filter_clause=""
        )
        assert "quantileTDigestIf(0.95)(" in sql and "maxIf(" not in sql and "quantileIf(" not in sql
        rows = json.loads(str(session.query(sql, "JSON", params=params)))["data"]
        assert [r["k"] for r in rows] == ["/small_keep"], (v2_flag, rows)


def test_cmcd_materialized_sessions_and_breakdowns_isolates_country_tdigest(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    def _empty(_sql: str, _params: dict[str, Any]) -> list[dict[str, Any]]:
        return []

    class _FakeLiveClient(_RecordingCHClient):
        def __init__(self) -> None:
            super().__init__(_empty)
            self._http = SimpleNamespace(_transport=object())

    req = CmcdRequest(bucket_seconds=300, top_n=10)
    monkeypatch.setattr(hs_cmcd, "_is_live_clickhouse_client", lambda _c: True)
    monkeypatch.setattr(hs_cmcd, "_use_materialized_cmcd_cols", lambda *_a, **_kw: True)
    monkeypatch.setattr(hs_cmcd, "cmcd_rollup_read_enabled", lambda: False)

    live = _FakeLiveClient()
    svc_live = SimpleNamespace(service_id="svc-mat-2br", client=live)
    hs_cmcd.cmcd_aggregates(
        svc_live,
        req,
        "2026-11-25T10:00:00Z",
        "2026-11-25T10:20:00Z",
        {"sessions_ts", "session_duration_dist", "top_content", "rebuffer_by_country", "rebuffer_by_asn"},
        False,
    )  # type: ignore[arg-type]
    sb_sql = next(sql for sql, _, _ in live.calls if "/* cmcd:sessions_and_breakdowns */" in sql)
    parts = sb_sql.split(" UNION ALL ")
    assert len(parts) == 2
    country_part, merged_part = parts
    assert "WHERE country != ''" in country_part and "quantileTDigestIf(0.5)(mtp" in country_part
    assert "GROUP BY GROUPING SETS ((sid_h), (cid, sid_h), (asn_key, sid_h))" in merged_part
    assert "quantileTDigest" not in merged_part
