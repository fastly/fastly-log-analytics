from __future__ import annotations

import re
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest

from backend.high_scale import network as hs_network
from backend.high_scale.capture import ALL_CAPTURED
from backend.high_scale.ingest_controller import HighScaleService
from backend.high_scale.ingest_controller import service as hs_service
from backend.high_scale.insights import evaluator
from backend.high_scale.insights.batches import (
    _IP_ABUSE_CANDIDATE_LIMIT,
    DETECTION_BATCHES,
    _build_ip_abuse,
    _build_ip_abuse_candidates,
    _build_latency_dim,
    _build_network_asn,
    _build_origin_perf,
    _build_url_perf,
)
from backend.high_scale.insights.sql_queries import (
    DETECTIONS,
    _base_sql,
    window_sample_stride,
)
from backend.models.analytics import AssetsRequest, InsightsRequest, NetworkQualityRequest
from backend.utils.bounded_cache import CacheRegistry
from tests.high_scale._ch_test_helpers import ALL_FIELDS, make_ch_test_service
from tests.high_scale._ch_test_helpers import FakeRealCHClient as _FakeRealClickHouseClient

pytestmark = pytest.mark.no_postgres


def _service(client: Any, sid: str = "svc-assets-net") -> HighScaleService:
    return make_ch_test_service(client, sid, b"assets-net-secret-32-bytes-0000!")


@pytest.fixture(autouse=True)
def _stub_config_and_clear_caches(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: ALL_FIELDS)
    hs_service._memo.cache.clear()
    hs_service._memo._telemetry_cache.clear()
    hs_network._network_memo.cache.clear()
    hs_network._network_memo._telemetry_cache.clear()
    hs_network._SHIELD_ACTIVE_CACHE.clear()
    evaluator._INSIGHTS_CACHE.clear()
    evaluator._INSIGHTS_TELEMETRY_CACHE.clear()
    evaluator._INSIGHTS_PARTIAL_CACHE.clear()
    evaluator._INSIGHTS_HISTORY_CACHE.clear()
    evaluator._INSIGHTS_LAST_RESULT.clear()
    evaluator._INSIGHTS_REFRESH_FAILURES.clear()


def test_assets_historical_gaps_override_current_settings_even_on_cache_hits() -> None:
    def handler(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        if "assets:combined" in sql:
            return [
                dict(
                    kind="dim",
                    asset_type="JavaScript/CSS",
                    cache_status="MISS",
                    content_encoding_norm="uncompressed",
                    is_compressed=0,
                    is_compressible=1,
                    requests=2,
                    bytes=30000,
                    missing_ttl=1,
                    missing_encoding=1,
                    url="",
                    metric_float=0,
                    total_bytes=30000,
                    status=0,
                ),
                *[
                    dict(
                        kind=kind,
                        metric_float=0,
                        url="/app.js",
                        asset_type="JavaScript/CSS",
                        requests=2,
                        total_bytes=30000,
                        status=200,
                    )
                    for kind in ("large", "low_ttl")
                ],
            ]
        return []

    client = _FakeRealClickHouseClient(handler, materialized_cf=True)
    service = _service(client, "svc-mixed-assets")
    req = AssetsRequest(filters={}, start_time="2026-11-25T10:00:00Z", end_time="2026-11-25T11:00:00Z")
    for _ in range(2):
        result = hs_service.assets_aggregates(service, req, "2026-11-25T10:00:00Z", "2026-11-25T11:00:00Z")
        assert result.missing_fields == ["ttl", "resp_header_content_encoding"]
        assert result.asset_type_breakdown[0].compression_rate is None
        assert result.asset_type_breakdown[0].cache_hit_ratio == 0.0
        assert not result.large_uncompressed_assets and not result.low_ttl_assets and not result.compression_performance
    assert len(client.calls) == 1


def test_assets_memo_survives_ingest_invalidation_and_clears_on_all() -> None:
    from backend.repositories.utils.response_cache import invalidate_service_cache

    assert hs_service._memo.invalidate_on_ingest is False
    assert hs_service._memo.prewarmer is False
    client = _FakeRealClickHouseClient(lambda _sql, _params: [], materialized_cf=True)
    service = _service(client, "svc-assets-memo")
    req = AssetsRequest(filters={}, start_time="2026-11-25T10:00:00Z", end_time="2026-11-25T11:00:00Z")
    hs_service.assets_aggregates(service, req, "2026-11-25T10:00:00Z", "2026-11-25T11:00:00Z")
    assert len(client.calls) == 1
    invalidate_service_cache("svc-assets-memo", scope="ingest")
    hs_service.assets_aggregates(service, req, "2026-11-25T10:00:00Z", "2026-11-25T11:00:00Z")
    assert len(client.calls) == 1
    invalidate_service_cache("svc-assets-memo", scope="all")
    hs_service.assets_aggregates(service, req, "2026-11-25T10:00:00Z", "2026-11-25T11:00:00Z")
    assert len(client.calls) == 2


def test_asset_extension_uses_only_the_final_path_component() -> None:
    chdb = pytest.importorskip("chdb")
    sql = f"""
        {hs_service._EXT_WITH_CTE}
        SELECT _asset_ext, asset_type FROM values('id UInt8, url String',
            (1, '/dir.js/app.MJS#?v=photo.png'), (2, '/file.TAR.GZ?a=/style.css#x'),
            (3, '/foo.css/no-extension'), (4, '/img.png/'), (5, '/.JPG'), (6, '/v1/foo.'))
        ORDER BY id
    """
    assert str(chdb.query(sql, "TSV")).splitlines() == [
        "mjs\tJavaScript/CSS",
        "gz\tDocuments",
        "\tAPI/Dynamic",
        "\tAPI/Dynamic",
        "jpg\tImages",
        "\tAPI/Dynamic",
    ]


def test_assets_aggregates_uses_prewhere_explicit_columns_and_rewrites_cf() -> None:
    def _handler(sql: str, _params: dict[str, Any]) -> list[dict[str, Any]]:
        if "assets:combined" in sql:
            return [
                {
                    "kind": "dim",
                    "asset_type": "JavaScript/CSS",
                    "cache_status": "MISS",
                    "content_encoding_norm": "uncompressed",
                    "is_compressed": 0,
                    "is_compressible": 1,
                    "requests": 100,
                    "bytes": 2_000_000,
                }
            ]
        return []

    real_client = _FakeRealClickHouseClient(_handler, materialized_cf=True)
    svc_real = _service(real_client, "svc-ch-assets")
    req_unfiltered = AssetsRequest(filters={}, start_time="2026-11-25T10:00:00Z", end_time="2026-11-25T11:00:00Z")
    hs_service.assets_aggregates(svc_real, req_unfiltered, "2026-11-25T10:00:00Z", "2026-11-25T11:00:00Z")

    assert len(real_client.calls) == 1
    combined_sql = real_client.calls[0][0]
    assert "/* assets:combined */" in combined_sql
    assert "SELECT *" not in combined_sql
    assert combined_sql.count("FROM request_facts PREWHERE ") == 1
    assert "custom_fields[" not in combined_sql
    assert "_cf_cache" in combined_sql
    assert "_cf_resp_bytes" in combined_sql
    assert "_cf_resp_header_content_encoding" in combined_sql
    assert "_cf_ttl" in combined_sql
    assert "splitByChar(" not in combined_sql
    assert "_asset_ext IN ('js', 'mjs', 'css', 'svg', 'html', 'json')" in combined_sql
    assert "GROUP BY GROUPING SETS (" in combined_sql
    assert "ORDER BY kind ASC, rn ASC" in combined_sql
    assert "url != ''" in combined_sql

    # With filters on real CH, base clauses stay in PREWHERE and filter clauses go into WHERE.
    real_client.calls.clear()
    req_filtered = AssetsRequest(
        filters={"country": {"mode": "include", "values": ["US"]}},
        start_time="2026-11-25T10:05:00Z",
        end_time="2026-11-25T11:05:00Z",
    )
    hs_service.assets_aggregates(svc_real, req_filtered, "2026-11-25T10:05:00Z", "2026-11-25T11:05:00Z")
    filtered_sql = next(sql for sql, _, _ in real_client.calls if "assets:combined" in sql)
    grouped_raw_sql = filtered_sql.split("FROM request_facts PREWHERE ", 1)[1].rsplit(" GROUP BY GROUPING SETS", 1)[0]
    prewhere_part, where_part = grouped_raw_sql.rsplit(" WHERE ", 1)
    assert "url != ''" in prewhere_part
    assert "country" in where_part

    # Non-real client keeps WHERE without PREWHERE.
    fake_calls: list[str] = []
    mock_client = SimpleNamespace(
        execute=lambda sql, params=None: (fake_calls.append(sql), [])[1],
    )
    svc_mock = SimpleNamespace(service_id="svc-ch-mock", client=mock_client)
    hs_service.assets_aggregates(svc_mock, req_unfiltered, "2026-11-25T10:00:00Z", "2026-11-25T11:00:00Z")  # type: ignore[arg-type]
    assert len(fake_calls) == 2
    for sql in fake_calls:
        assert "FROM request_facts WHERE " in sql
        assert "PREWHERE" not in sql


def test_assets_combined_sql_runs_single_scan_in_chdb() -> None:
    import json

    chdb = pytest.importorskip("chdb")
    captured: list[str] = []
    client = _FakeRealClickHouseClient(lambda sql, _params: (captured.append(sql), [])[1], materialized_cf=True)
    svc = _service(client, "svc1")
    req = AssetsRequest(filters={}, start_time="2026-12-01T00:00:00Z", end_time="2026-12-01T06:00:00Z")
    hs_service.assets_aggregates(svc, req, "2026-12-01T00:00:00Z", "2026-12-01T06:00:00Z")
    assert len(captured) == 1
    sql = (
        captured[0]
        .replace("{service_id:String}", "'svc1'")
        .replace("{start_time:DateTime64(3)}", "toDateTime64('2026-12-01 00:00:00', 3, 'UTC')")
        .replace("{end_time:DateTime64(3)}", "toDateTime64('2026-12-01 06:00:00', 3, 'UTC')")
    )
    sess = chdb.session.Session()
    sess.query(
        "CREATE TABLE high_scale_batch_publications ("
        "service_id String, domain String, generation UInt64, batch_id UUID, "
        "publication_state String, manifest_version UInt64"
        ") ENGINE = MergeTree() ORDER BY (service_id, domain, generation, batch_id)"
    )
    sess.query(
        "CREATE TABLE request_facts ("
        "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
        "publication_state Enum8('pending' = 1, 'visible' = 2), url String, custom_fields Map(String, String), "
        "capture_v1 UInt32 DEFAULT 0, _cf_cache LowCardinality(String) DEFAULT '', _cf_resp_bytes String DEFAULT '', "
        "_cf_resp_header_content_encoding LowCardinality(String) DEFAULT '', _cf_status LowCardinality(String) DEFAULT '', "
        "_cf_ttl String DEFAULT '', _cf__fla_encoding_captured_v1 LowCardinality(String) DEFAULT ''"
        ") ENGINE = MergeTree() ORDER BY (service_id, toStartOfHour(event_timestamp), event_timestamp)"
    )
    bid = "11111111-1111-1111-1111-111111111111"
    sess.query(f"INSERT INTO high_scale_batch_publications VALUES ('svc1', 'request', 1, '{bid}', 'visible', 1)")
    sess.query(
        "INSERT INTO request_facts VALUES "
        f"('svc1', '2026-12-01 01:00:00', '{bid}', 'visible', '/a.js', map(), {ALL_CAPTURED}, 'MISS', '20000', '', '200', '100', '1'), "
        f"('svc1', '2026-12-01 01:05:00', '{bid}', 'visible', '/a.js', map(), {ALL_CAPTURED}, 'MISS-CLUSTER', '20000', 'BR', '200', 'bad', '1'), "
        f"('svc1', '2026-12-01 01:10:00', '{bid}', 'visible', '/b.js', map(), {ALL_CAPTURED}, 'MISS', '30000', '', '304', '60', '1'), "
        f"('svc1', '2026-12-01 01:15:00', '{bid}', 'visible', '/b.js', map(), 0, 'MISS', '30000', '', '200', '60', '0'), "
        f"('svc1', '2026-12-01 01:20:00', '{bid}', 'visible', '/api/x', map(), {ALL_CAPTURED}, 'MISS', '50000', '', '200', '10', '1'), "
        f"('svc1', '2026-12-01 01:25:00', '{bid}', 'visible', '', map(), {ALL_CAPTURED}, 'MISS', '50000', '', '200', '10', '1')"
    )
    explain = str(sess.query("EXPLAIN actions = 0 " + sql, "TSV"))
    assert explain.count("ReadFromMergeTree (") == 1
    assert re.search(r"ReadFromMergeTree \([^()\s]+\.request_facts\)", explain)
    rows = [json.loads(line) for line in str(sess.query(sql, "JSONEachRow")).splitlines() if line]
    large = [(r["url"], int(r["total_bytes"]), int(r["status"])) for r in rows if r["kind"] == "large"]
    low_ttl = [(r["url"], int(r["requests"]), float(r["metric_float"])) for r in rows if r["kind"] == "low_ttl"]
    assert large == [("/b.js", 30000, 200), ("/a.js", 20000, 200)]
    assert low_ttl == [("/a.js", 2, 100.0), ("/b.js", 2, 60.0)]
    assert any(int(r["missing_ttl"]) == 1 and int(r["missing_encoding"]) == 1 for r in rows if r["kind"] == "dim")


def test_assets_combined_sql_parity_with_cache_state_and_ttl_guards() -> None:
    import json

    from backend.core.cache_state import ch_outcome_in, classify

    chdb = pytest.importorskip("chdb")
    captured: list[str] = []
    client = _FakeRealClickHouseClient(lambda sql, _params: (captured.append(sql), [])[1], materialized_cf=True)
    svc = _service(client, "svc1")
    req = AssetsRequest(filters={}, start_time="2026-12-01T00:00:00Z", end_time="2026-12-01T06:00:00Z")
    hs_service.assets_aggregates(svc, req, "2026-12-01T00:00:00Z", "2026-12-01T06:00:00Z")
    assert len(captured) == 1
    combined_sql = captured[0]

    assert "replaceRegexpOne(" not in combined_sql
    assert "ttl_cnt" not in combined_sql
    assert "toFloat64(total_bytes)" not in combined_sql
    assert "toFloat64(requests)" not in combined_sql
    assert hs_service._STATIC_ASSET_EXTS not in combined_sql
    assert "startsWith(_asset_cache, 'MISS-')" in combined_sql
    assert "match(_asset_cache, '^MISS(?:-(?:CLUSTER|WAIT|REFRESH))+$')" in combined_sql
    assert "avg(_ttl_val)" in combined_sql
    assert "if(_is_low_ttl AND `_cf_ttl` != '', toFloat64OrNull(`_cf_ttl`)," in combined_sql
    assert "GROUP BY GROUPING SETS (" in combined_sql
    assert "ORDER BY kind ASC, rn ASC" in combined_sql
    assert "upper(trimBoth(" in combined_sql
    assert "asset_type != 'API/Dynamic'" in combined_sql
    assert "metric_float < 3600" in combined_sql

    cache_states = [
        "MISS",
        "miss",
        "  MISS  ",
        "\tmiss-cluster\r\n",
        "\vMISS-WAIT\f",
        "MISS-REFRESH",
        "MISS-WAIT-CLUSTER-REFRESH",
        "MISS-CLUSTER-CLUSTER",
        "MISS-",
        "MISS-FOO",
        "MISS-CLUSTER-FOO",
        "MISS -CLUSTER",
        "MISSHIT",
        "MISSX",
        "HIT",
        "HIT-CLUSTER",
        "PASS",
        "ERROR",
        "NONE",
        "",
        "\t",
        "\u00a0MISS",
    ]
    sess = chdb.session.Session()
    sess.query(
        "CREATE TABLE high_scale_batch_publications ("
        "service_id String, domain String, generation UInt64, batch_id UUID, "
        "publication_state String, manifest_version UInt64"
        ") ENGINE = MergeTree() ORDER BY (service_id, domain, generation, batch_id)"
    )
    sess.query(
        "CREATE TABLE request_facts ("
        "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
        "publication_state Enum8('pending' = 1, 'visible' = 2), url String, custom_fields Map(String, String), "
        "capture_v1 UInt32 DEFAULT 0, _cf_cache LowCardinality(String) DEFAULT '', _cf_resp_bytes String DEFAULT '', "
        "_cf_resp_header_content_encoding LowCardinality(String) DEFAULT '', _cf_status LowCardinality(String) DEFAULT '', "
        "_cf_ttl String DEFAULT '', _cf__fla_encoding_captured_v1 LowCardinality(String) DEFAULT ''"
        ") ENGINE = MergeTree() ORDER BY (service_id, toStartOfHour(event_timestamp), event_timestamp)"
    )
    bid = "11111111-1111-1111-1111-111111111111"
    sess.query(f"INSERT INTO high_scale_batch_publications VALUES ('svc1', 'request', 1, '{bid}', 'visible', 1)")

    def _esc(val: str) -> str:
        return (
            "'"
            + val.replace("\\", "\\\\")
            .replace("'", "\\'")
            .replace("\t", "\\t")
            .replace("\n", "\\n")
            .replace("\r", "\\r")
            .replace("\v", "\\v")
            .replace("\f", "\\f")
            + "'"
        )

    values_rows: list[str] = []
    for i, state in enumerate(cache_states):
        values_rows.append(
            f"('svc1', '2026-12-01 01:00:00', '{bid}', 'visible', '/state/{i}.js', map(), "
            f"{ALL_CAPTURED}, {_esc(state)}, '20000', '', '200', '120', '1')"
        )
    values_rows.extend(
        [
            f"('svc1', '2026-12-01 01:01:00', '{bid}', 'visible', '/bad-ttl.js', map(), {ALL_CAPTURED}, 'MISS', '15000', '', '200', 'bad', '1')",
            f"('svc1', '2026-12-01 01:02:00', '{bid}', 'visible', '/bad-ttl.js', map(), {ALL_CAPTURED}, 'MISS-CLUSTER', '15000', '', '200', '', '1')",
            f"('svc1', '2026-12-01 01:03:00', '{bid}', 'visible', '/zero-ttl.css', map(), {ALL_CAPTURED}, 'MISS-REFRESH', '12000', '', '200', '0', '1')",
            f"('svc1', '2026-12-01 01:04:00', '{bid}', 'visible', '/neg-ttl.png', map(), {ALL_CAPTURED}, 'MISS-WAIT', '12000', '', '200', '-5', '1')",
            f"('svc1', '2026-12-01 01:05:00', '{bid}', 'visible', '/edge-ttl.woff2', map(), {ALL_CAPTURED}, 'MISS', '12000', '', '200', '3599.9', '1')",
            f"('svc1', '2026-12-01 01:06:00', '{bid}', 'visible', '/high-ttl.pdf', map(), {ALL_CAPTURED}, 'MISS', '12000', '', '200', '3600', '1')",
            f"('svc1', '2026-12-01 01:07:00', '{bid}', 'visible', '/api/dynamic', map(), {ALL_CAPTURED}, 'MISS', '25000', '', '200', '10', '1')",
            f"('svc1', '2026-12-01 01:08:00', '{bid}', 'visible', '/gap.js', map(), 0, 'HIT', '20000', 'br', '304', '10', '0')",
            f"('svc1', '2026-12-01 01:09:00', '{bid}', 'visible', '/gap.js', map(), 0, 'HIT', '20000', 'br', '204', '10', '0')",
        ]
    )
    sess.query("INSERT INTO request_facts VALUES " + ", ".join(values_rows))

    sql = (
        combined_sql.replace("{service_id:String}", "'svc1'")
        .replace("{start_time:DateTime64(3)}", "toDateTime64('2026-12-01 00:00:00', 3, 'UTC')")
        .replace("{end_time:DateTime64(3)}", "toDateTime64('2026-12-01 06:00:00', 3, 'UTC')")
    )
    explain = str(sess.query("EXPLAIN actions = 0 " + sql, "TSV"))
    assert explain.count("ReadFromMergeTree (") == 1
    assert re.search(r"ReadFromMergeTree \([^()\s]+\.request_facts\)", explain)
    rows = [json.loads(line) for line in str(sess.query(sql, "JSONEachRow")).splitlines() if line]

    low_ttl_urls = {r["url"]: float(r["metric_float"]) for r in rows if r["kind"] == "low_ttl"}
    expected_state_urls = {
        f"/state/{i}.js": 120.0 for i, state in enumerate(cache_states) if classify(state).outcome == "miss"
    }
    assert low_ttl_urls == {
        **expected_state_urls,
        "/zero-ttl.css": 0.0,
        "/neg-ttl.png": -5.0,
        "/edge-ttl.woff2": 3599.9,
    }

    miss_check_sql = (
        f"SELECT _cf_cache, toUInt8({hs_service._asset_miss_sql('_asset_cache')}) AS fast_miss, "
        f"toUInt8({ch_outcome_in('_cf_cache', 'miss')}) AS ref_miss "
        f"FROM (SELECT _cf_cache, "
        f"if(trimBoth(_cf_cache, ' \\t\\n\\v\\f\\r') != '', upper(trimBoth(_cf_cache, ' \\t\\n\\v\\f\\r')), 'UNKNOWN') AS _asset_cache "
        f"FROM request_facts)"
    )
    miss_rows = [json.loads(line) for line in str(sess.query(miss_check_sql, "JSONEachRow")).splitlines() if line]
    assert all(r["fast_miss"] == r["ref_miss"] for r in miss_rows)

    gap_dims = [r for r in rows if r["kind"] == "dim" and r["content_encoding_norm"] == "br"]
    assert len(gap_dims) == 1
    assert int(gap_dims[0]["missing_ttl"]) == 2
    assert int(gap_dims[0]["missing_encoding"]) == 2

    large_urls = {(r["url"], int(r["status"])) for r in rows if r["kind"] == "large"}
    assert ("/gap.js", 304) not in large_urls
    assert ("/gap.js", 204) not in large_urls
    assert ("/bad-ttl.js", 200) in large_urls


def test_crawler_disparity_window_sampling_and_domain_without_www_referer(monkeypatch: pytest.MonkeyPatch) -> None:
    assert window_sample_stride(0.0) == 1
    assert window_sample_stride(12.0) == 1
    assert window_sample_stride(24.0) == 4
    assert window_sample_stride(48.0) == 6
    assert DETECTIONS["crawler_disparity"].window_sampled is True

    sql_24h_168h = _base_sql(
        DETECTIONS["crawler_disparity"], "crawler_disparity", baseline_hours=168.0, window_hours=24.0
    )
    assert (
        "((event_timestamp >= {window_start:DateTime64(3)} AND intDiv(toUnixTimestamp(event_timestamp), 300) % 4 = 0)"
        " OR (event_timestamp < {window_start:DateTime64(3)} AND intDiv(toUnixTimestamp(event_timestamp), 300) % 8 = 0))"
        in sql_24h_168h
    )
    assert "countIf(is_w) * 4 AS w_cnt" in sql_24h_168h
    assert "sumIf(bot_resp_bytes, is_w AND is_bot_ua) * 4 AS w_b" in sql_24h_168h
    assert "countIf(is_b) * 8 AS b_cnt" in sql_24h_168h
    assert "sumIf(bot_resp_bytes, is_b AND is_bot_ua) * 8 AS b_b" in sql_24h_168h
    assert "splitByChar('.', domainWithoutWWW(lower(domain(referer))))[1]" in sql_24h_168h
    assert "cutWWW(" not in sql_24h_168h
    assert "extract(referer," not in sql_24h_168h
    assert "__W_SCALE__" not in sql_24h_168h
    assert "__B_SCALE__" not in sql_24h_168h

    sql_12h_168h = _base_sql(
        DETECTIONS["crawler_disparity"], "crawler_disparity", baseline_hours=168.0, window_hours=12.0
    )
    assert (
        "AND (event_timestamp >= {window_start:DateTime64(3)} OR intDiv(toUnixTimestamp(event_timestamp), 300) % 8 = 0)"
        in sql_12h_168h
    )
    assert "countIf(is_w) AS w_cnt" in sql_12h_168h
    assert "sumIf(bot_resp_bytes, is_w AND is_bot_ua) AS w_b" in sql_12h_168h

    sql_24h_12h = _base_sql(
        DETECTIONS["crawler_disparity"], "crawler_disparity", baseline_hours=12.0, window_hours=24.0
    )
    assert (
        "AND (event_timestamp < {window_start:DateTime64(3)} OR intDiv(toUnixTimestamp(event_timestamp), 300) % 4 = 0)"
        in sql_24h_12h
    )
    assert "countIf(is_w) * 4 AS w_cnt" in sql_24h_12h
    assert "countIf(is_b) AS b_cnt" in sql_24h_12h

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
        return []

    client = _FakeRealClickHouseClient(_handler)
    evaluator.insights_endpoint(
        _service(client, "svc-ch-eval"),
        InsightsRequest(window_size_hrs=24, baseline_hours=168),
        None,
        None,
        force_refresh=True,
    )
    group_cand_q = next(q for q, _, _ in client.calls if "/* insight:group_candidates */" in q)
    branch_prefix = "SELECT 'crawler_disparity_candidates' AS _q, formatRow('JSONEachRow', *) AS _r FROM ("
    assert branch_prefix in group_cand_q
    crawler_q = group_cand_q.split(branch_prefix, 1)[1].split(") UNION ALL SELECT '", 1)[0]
    assert "sum(_sample_weight) AS _ua_cnt" in crawler_q
    assert "sum(_ua_cnt) * 4 AS w_crawls" in crawler_q


def test_batch_window_and_baseline_sampling_across_four_heavy_batches() -> None:
    present = set(ALL_FIELDS)
    combined_pred = (
        "((event_timestamp >= {window_start:DateTime64(3)} AND intDiv(toUnixTimestamp(event_timestamp), 300) % 4 = 0)"
        " OR (event_timestamp < {window_start:DateTime64(3)} AND intDiv(toUnixTimestamp(event_timestamp), 300) % 8 = 0))"
    )

    orig_default, _ = _build_origin_perf(
        {"origin_latency_spike", "timeout_split"}, present=present, rollup_span=None, filter_clause=""
    )
    assert "intDiv(toUnixTimestamp(event_timestamp)" not in orig_default
    assert "countIf(is_w) AS w_reqs" in orig_default
    assert "countIf(is_w AND oconnect_ms IS NOT NULL) AS ts_w_total" in orig_default

    orig_sampled, _ = _build_origin_perf(
        {"origin_latency_spike", "timeout_split"},
        present=present,
        rollup_span=None,
        filter_clause="",
        baseline_hours=168.0,
        window_hours=24.0,
    )
    assert combined_pred in orig_sampled
    assert "countIf(is_w) * 4 AS w_reqs" in orig_sampled
    assert "countIf(is_w AND oconnect_ms IS NOT NULL) * 4 AS ts_w_total" in orig_sampled
    assert "countIf(is_b AND oconnect_ms IS NOT NULL) * 8 AS ts_b_total" in orig_sampled

    nasn_default, _ = _build_network_asn(
        {"network_asn_health", "asn_metro_performance", "metro_delivery_degradation"},
        present=present,
        rollup_span=None,
        filter_clause="",
    )
    assert "intDiv(toUnixTimestamp(event_timestamp)" not in nasn_default
    assert "countIf(is_w) AS nah_w_total" in nasn_default

    nasn_sampled, _ = _build_network_asn(
        {"network_asn_health", "asn_metro_performance", "metro_delivery_degradation"},
        present=present,
        rollup_span=None,
        filter_clause="",
        baseline_hours=168.0,
        window_hours=24.0,
    )
    assert combined_pred in nasn_sampled
    assert "countIf(is_w) * 4 AS nah_w_total" in nasn_sampled
    assert "countIf(is_b) * 8 AS nah_b_total" in nasn_sampled
    assert "countIf(is_w AND tcp_rtt > 0 AND country = 'US') * 4 AS amp_w_total" in nasn_sampled
    assert "countIf(is_b AND tcp_rtt > 0 AND country = 'US') * 8 AS amp_b_total" in nasn_sampled
    assert "countIf(is_w AND delivery_rate > 0) * 4 AS mdd_w_total" in nasn_sampled
    assert "countIf(is_b AND delivery_rate > 0) * 8 AS mdd_b_total" in nasn_sampled

    url_default, _ = _build_url_perf(
        {"latency_regression", "payload_compression_regression"}, present=present, rollup_span=None, filter_clause=""
    )
    assert "intDiv(toUnixTimestamp(event_timestamp)" not in url_default
    assert "countIf(is_w AND elapsed IS NOT NULL) AS l_w_total" in url_default

    url_sampled, _ = _build_url_perf(
        {"latency_regression", "payload_compression_regression"},
        present=present,
        rollup_span=None,
        filter_clause="",
        baseline_hours=168.0,
        window_hours=24.0,
    )
    assert combined_pred in url_sampled
    assert "countIf(is_w AND elapsed IS NOT NULL) * 4 AS l_w_total" in url_sampled
    assert "countIf(is_b AND elapsed IS NOT NULL) * 8 AS l_b_total" in url_sampled

    lat_default, _ = _build_latency_dim(
        {"pop_latency_regression", "region_latency", "city_latency_regressions"},
        present=present,
        rollup_span=None,
        filter_clause="",
    )
    assert "intDiv(toUnixTimestamp(event_timestamp)" not in lat_default
    assert "countIf(is_w) AS w_total" in lat_default

    lat_sampled, _ = _build_latency_dim(
        {"pop_latency_regression", "region_latency", "city_latency_regressions"},
        present=present,
        rollup_span=None,
        filter_clause="",
        baseline_hours=168.0,
        window_hours=24.0,
    )
    assert combined_pred in lat_sampled
    assert "countIf(is_w) * 4 AS w_total" in lat_sampled
    assert "countIf(is_b) * 8 AS b_total" in lat_sampled


def test_ip_abuse_candidate_limit_2000_and_baseline_sampling() -> None:
    assert _IP_ABUSE_CANDIDATE_LIMIT == 2000
    present = {"ip", "url", "status", "edge_sid", "referer"}
    active = {"content_discovery", "credential_enumeration", "session_harvesting", "orphaned_deep_crawl"}

    cand_sql = _build_ip_abuse_candidates(active, present=present, rollup_span=None, filter_clause="")
    assert cand_sql.endswith("LIMIT 2001")

    batch = next(b for b in DETECTION_BATCHES if b.name == "ip_abuse")
    assert batch.parse_candidates is not None
    at_limit = [{"k": f"198.51.100.{i}", "c_cd": 1} for i in range(2000)]
    above_limit = [{"k": f"198.51.100.{i}", "c_cd": 1} for i in range(2001)]
    assert batch.parse_candidates(active, at_limit) == {
        "ip": [f"198.51.100.{i}" for i in range(2000)],
        "active": ["content_discovery"],
        "c_cd": [f"198.51.100.{i}" for i in range(2000)],
    }
    assert batch.parse_candidates(active, above_limit) == {"ip": None}
    assert batch.parse_candidates(active, [{"k": "198.51.100.1", "c_cd": 0}]) is None

    default_sql, _ = _build_ip_abuse(active, present=present, rollup_span=None, filter_clause="")
    assert "intDiv(toUnixTimestamp(event_timestamp)" not in default_sql
    assert "countIf(is_b AND url != '' AND status = '404') AS cd_b_404" in default_sql

    sampled_sql, _ = _build_ip_abuse(
        active,
        present=present,
        rollup_span=None,
        filter_clause="",
        baseline_hours=168.0,
        candidates={"ip": ["198.51.100.1"]},
        candidate_params={},
    )
    assert (
        "event_timestamp >= {window_start:DateTime64(3)} OR intDiv(toUnixTimestamp(event_timestamp), 300) % 8 = 0"
        in sampled_sql
    )
    assert "countIf(is_b AND url != '' AND status = '404') * 8 AS cd_b_404" in sampled_sql
    assert "status IN ('401', '403')) * 8 AS ce_b_denied" in sampled_sql
    assert " * 8 AS od_b_reqs" in sampled_sql
    assert "uniqCombinedIf(edge_sid, is_b AND edge_sid != '') AS sh_b_sessions" in sampled_sql


def test_shield_active_cache_and_network_quality_scatter_stride(monkeypatch: pytest.MonkeyPatch) -> None:
    assert "high_scale.network._SHIELD_ACTIVE_CACHE" in CacheRegistry.names()
    assert hs_network._SHIELD_ACTIVE_CACHE.maxsize == 128
    assert hs_network._SHIELD_ACTIVE_CACHE.ttl_seconds == 600.0

    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    end = datetime(2026, 11, 26, 0, 0, tzinfo=UTC)
    start_24h = end - timedelta(hours=24)
    start_7d = end - timedelta(days=7)

    def _shield_handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
        if "SELECT count() AS n" in sql:
            return [{"n": 1}]
        return [
            {"edge_pop": "SJC", "shield_pop": "IAD", "requests": 100, "p50_ms": 10.0, "p95_ms": 20.0, "p99_ms": 30.0}
        ]

    sh_client = _FakeRealClickHouseClient(_shield_handler)
    sh_svc = _service(sh_client, "svc-ch-shield")
    hs_network._shielding_analysis(sh_svc, start_24h, end, None)
    assert sum(1 for sql, _, _ in sh_client.calls if "SELECT count() AS n" in sql) == 1
    assert len(sh_client.calls) == 2

    hs_network._shielding_analysis(sh_svc, start_24h, end, None)
    assert sum(1 for sql, _, _ in sh_client.calls if "SELECT count() AS n" in sql) == 1
    assert len(sh_client.calls) == 3

    edge_only_client = _FakeRealClickHouseClient(lambda sql, _p: [{"n": 0}] if "SELECT count() AS n" in sql else [])
    edge_svc = _service(edge_only_client, "svc-ch-edge")
    res_edge = hs_network._shielding_analysis(edge_svc, start_24h, end, None)
    assert res_edge.has_data is False
    assert res_edge.edge_only is None
    hs_network._shielding_analysis(edge_svc, start_24h, end, None)
    assert sum(1 for sql, _, _ in edge_only_client.calls if "SELECT count() AS n" in sql) == 1

    cfg_edge_client = _FakeRealClickHouseClient(lambda sql, _p: [])
    cfg_edge_svc = _service(cfg_edge_client, "svc-ch-cfg-edge")
    monkeypatch.setattr(
        "backend.config.load_config", lambda sid: {"provisioning": {"edge_only": sid == "svc-ch-cfg-edge"}}
    )
    res_cfg_edge = hs_network._shielding_analysis(cfg_edge_svc, start_24h, end, None)
    assert res_cfg_edge.has_data is False
    assert res_cfg_edge.edge_only is True
    assert cfg_edge_client.calls == []

    rollup_rows = [
        {"dimension": "country", "label": "US", "rtt_ms": 20.0, "reqs": 100},
        {"dimension": "asn", "label": "13335", "rtt_ms": 20.0, "reqs": 100},
    ]
    q_client_50 = _FakeRealClickHouseClient(
        lambda sql, _p: (
            rollup_rows
            if "FROM network_minute_dimensions" in sql
            else [{"rtt_ms": 20.0, "ttfb_ms": 40.0, "cache_state": "HIT"}] * 50
        )
    )
    q_svc_50 = _service(q_client_50, "svc-ch-q50")
    res_q50 = hs_network.network_quality(q_svc_50, NetworkQualityRequest(), start_24h.isoformat(), end.isoformat())
    sc_calls_50 = [sql for sql, _, _ in q_client_50.calls if "AS ttfb_ms" in sql]
    assert len(sc_calls_50) == 1
    assert "line_ordinal" not in sc_calls_50[0]
    assert "UNION ALL" not in sc_calls_50[0]
    assert "multiIf(" in sc_calls_50[0] and "LIMIT 125 BY _sl" in sc_calls_50[0]
    assert "event_timestamp >= toDateTime(" in sc_calls_50[0]
    assert len(res_q50.scatter) == 50

    q_client_49 = _FakeRealClickHouseClient(
        lambda sql, _p: (
            rollup_rows
            if "FROM network_minute_dimensions" in sql
            else [{"rtt_ms": 20.0, "ttfb_ms": 40.0, "cache_state": "HIT"}] * 49
        )
    )
    q_svc_49 = _service(q_client_49, "svc-ch-q49")
    hs_network.network_quality(q_svc_49, NetworkQualityRequest(), start_24h.isoformat(), end.isoformat())
    sc_calls_49 = [sql for sql, _, _ in q_client_49.calls if "AS ttfb_ms" in sql]
    assert len(sc_calls_49) == 2
    assert "UNION ALL" not in sc_calls_49[0] and "multiIf(" in sc_calls_49[0]
    assert "LIMIT 125 BY _sl" in sc_calls_49[0] and "line_ordinal" not in sc_calls_49[0]
    assert "UNION ALL" not in sc_calls_49[1] and "LIMIT 125 BY _sl" not in sc_calls_49[1]
    assert "line_ordinal" not in sc_calls_49[1]

    q_client_7d = _FakeRealClickHouseClient(
        lambda sql, _p: (
            rollup_rows
            if "FROM network_minute_dimensions" in sql
            else [{"rtt_ms": 20.0, "ttfb_ms": 40.0, "cache_state": "HIT"}] * 50
        )
    )
    q_svc_7d = _service(q_client_7d, "svc-ch-q7d")
    hs_network.network_quality(q_svc_7d, NetworkQualityRequest(), start_7d.isoformat(), end.isoformat())
    sc_calls_7d = [sql for sql, _, _ in q_client_7d.calls if "AS ttfb_ms" in sql]
    assert len(sc_calls_7d) == 1
    assert "line_ordinal" not in sc_calls_7d[0]
    assert "UNION ALL" not in sc_calls_7d[0]
    assert "multiIf(" in sc_calls_7d[0] and "LIMIT 125 BY _sl" in sc_calls_7d[0]
    assert "event_timestamp >= toDateTime(" in sc_calls_7d[0]
