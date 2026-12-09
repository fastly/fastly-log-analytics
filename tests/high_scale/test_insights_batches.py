from __future__ import annotations

import json
import re
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest

from backend.core.catalog import LOG_FIELD_CATALOG
from backend.high_scale.insights import batches, evaluator, sql_queries
from backend.high_scale.insights.rollup import ROLLUP_SHAPES
from backend.high_scale.sampling import weight_clickhouse_counts
from backend.models.analytics import InsightsRequest
from backend.repositories.insights import registry

pytestmark = pytest.mark.no_postgres

ALL_FIELDS = [*(f["id"] for f in LOG_FIELD_CATALOG), "edge_sid"]
EVERY_CARD = {definition.id for definition in registry.get_all()}


@pytest.fixture(autouse=True)
def _enable_all_log_fields(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: ALL_FIELDS)
    monkeypatch.setattr("backend.utils.pop_utils.get_pop_lat_lon_map", lambda: {"SJC": (37.36, -121.93)})


class _BatchFakeClient:
    """Fake ClickHouse client that records every SQL query and returns canned rows per marker."""

    def __init__(
        self,
        rows: dict[str, list[dict[str, Any]]] | None = None,
        *,
        with_rollup: bool = False,
        fail: set[str] | None = None,
    ) -> None:
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self._rows = rows or {}
        self._with_rollup = with_rollup
        self._fail = fail or set()

    @staticmethod
    def _hours(start: datetime, end: datetime) -> list[int]:
        hour = int(start.timestamp()) // 3600 * 3600
        return list(range(hour, int(end.timestamp()) + 1, 3600))

    def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        params = params or {}
        self.calls.append((sql, params))
        marker = re.search(r"/\* insight:(\w+) \*/", sql)
        assert marker, f"Missing insight marker in SQL: {sql[:120]}"
        name = marker.group(1)
        if name in self._fail:
            raise RuntimeError(f"boom:{name}")
        if name == "history":
            row: dict[str, Any] = {
                "earliest": params["window_end"] - timedelta(hours=400),
                "window_total": 5000,
                "window_invalid_status": 0,
                "baseline_invalid_status": 0,
            }
            if self._with_rollup and "groupArray(hour)" in sql:
                hours = self._hours(params["baseline_start"], params["window_end"])
                row |= {"hours": hours, "hour_rows": [10] * len(hours), "hour_checksums": [str(h * 7) for h in hours]}
            return [row]
        if name == "fields":
            return [{"fields": ALL_FIELDS}]
        if name == "rollup_coverage" and self._with_rollup:
            hours = self._hours(params["coverage_start"], params["coverage_end"] - timedelta(seconds=1))
            return [
                {"shape": shape, "hour": str(h), "row_count": "10", "batch_checksum": str(h * 7)}
                for shape in ROLLUP_SHAPES
                for h in hours
            ]
        if name.endswith("_candidates"):
            base = name.removesuffix("_candidates")
            if base in self._fail:
                raise RuntimeError(f"boom:{name}")
            base_rows = self._rows.get(base, [])
            if base == "batch_fingerprint_spread":
                out: list[dict[str, Any]] = []
                for row in base_rows:
                    if row.get("fp_val"):
                        out.append({"kind": "fp", "k": row["fp_val"]})
                    if row.get("tls_ciphers_sha"):
                        out.append({"kind": "cipher", "k": row["tls_ciphers_sha"]})
                return out
            if base == "batch_network_asn":
                out_nasn: list[dict[str, Any]] = []
                for row in base_rows:
                    if row.get("asn_str"):
                        out_nasn.append({"kind": "asn", "k": str(row["asn_str"])})
                    if row.get("metro"):
                        out_nasn.append({"kind": "metro", "k": str(row["metro"])})
                return out_nasn
            if base == "batch_origin_perf":
                return [{"ok": 1}] if base_rows else []
            return [{"k": row.get("ip") or row.get("url") or "cand"} for row in base_rows]
        if name.startswith("group_"):
            tags = re.findall(r"SELECT '(\w+)' AS _q, formatRow\('JSONEachRow', \*\) AS _r", sql)
            if any(tag in self._fail for tag in tags):
                raise RuntimeError(f"boom:{name}")
            return [{"_q": tag, "_r": json.dumps(row)} for tag in tags for row in self._rows.get(tag, [])]
        return self._rows.get(name, [])

    def queries(self) -> dict[str, tuple[str, dict[str, Any]]]:
        return {re.search(r"/\* insight:(\w+) \*/", sql).group(1): (sql, params) for sql, params in self.calls}  # type: ignore[union-attr]


def _run(client: _BatchFakeClient, *, mask_ips: bool = False, window: float = 24.0, baseline: float = 168.0):
    service = SimpleNamespace(service_id="svc-ch-test", client=client)
    req = InsightsRequest(window_size_hrs=window, baseline_hours=baseline)
    return evaluator.insights_endpoint(service, req, None, None, mask_ips)  # type: ignore[arg-type]


def _cards(response: Any) -> dict[str, dict[str, Any]]:
    return {card["id"]: card for card in json.loads(response.model_dump_json(by_alias=True))["insights"]}


@pytest.mark.parametrize(
    ("window_invalid", "baseline_invalid"),
    [(99, 0), (0, 1), (None, 0), (0, None)],
)
def test_missing_status_is_not_a_clean_error_spike(window_invalid: int | None, baseline_invalid: int | None) -> None:
    class StatusClient(_BatchFakeClient):
        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            rows = super().execute(sql, params)
            if "/* insight:history */" in sql:
                rows[0].update(
                    window_total=100, window_invalid_status=window_invalid, baseline_invalid_status=baseline_invalid
                )
            return rows

    client = StatusClient()
    cards = _cards(_run(client))
    assert cards["error_spikes"]["severity"] == "info"
    assert cards["error_spikes"]["not_evaluated"] == {"reason": "value_coverage"}
    assert cards["origin_retries"]["severity"] == "clean"
    if window_invalid == 0:
        assert cards["image_optimization_opportunities"]["severity"] == "clean"
    sql = client.queries()["history"][0]
    assert "toInt32OrNull(custom_fields['status'])" in sql
    assert "isNull(toInt32OrNull(custom_fields['status']))" in sql and "<= 0" in sql
    assert "sum(h_win_invalid_status) AS window_invalid_status" in sql
    assert "sum(h_invalid_status - h_win_invalid_status) AS baseline_invalid_status" in sql
    assert "event_timestamp >= {window_start:DateTime64(3)}" in sql
    assert "error_spikes" not in client.queries()


def test_full_evaluation_consolidates_queries_by_at_least_half() -> None:
    client = _BatchFakeClient(with_rollup=True)
    cards = _cards(_run(client))
    assert set(cards) == EVERY_CARD
    assert all(card["severity"] == "clean" for card in cards.values())
    queries = client.queries()
    assert "group_raw_standalone" not in queries
    assert "group_rollup_batches" not in queries
    assert "group_rollup_standalone" not in queries
    assert "group_window_perf" not in queries
    assert len(client.calls) <= 27, f"Expected <= 27 ClickHouse queries, got {len(client.calls)}: {list(queries)}"
    assert evaluator._MULTIPLEX_GROUPS == ()
    assert evaluator._MAX_WORKERS == 2
    assert evaluator._BACKGROUND_MAX_WORKERS == 2
    assert evaluator._COLD_POOL._max_workers == 1


def test_rollup_groups_are_not_fused_when_falling_back_to_raw_facts() -> None:
    client = _BatchFakeClient(with_rollup=False)
    _run(client)
    queries = client.queries()
    assert "group_rollup_batches" not in queries
    assert "group_rollup_standalone" not in queries
    assert {"batch_misc", "batch_geo", "batch_asn", "batch_url_cache"} <= set(queries)
    assert {"error_spikes", "new_probe_urls", "ua_monoculture", "referer_monoculture", "waf_signal_spikes"} <= set(
        queries
    )


def test_candidate_precheck_skips_empty_pushes_prewhere_and_falls_back_above_500() -> None:
    empty_client = _BatchFakeClient(with_rollup=True)
    _run(empty_client)
    empty_queries = empty_client.queries()
    for bname in ("batch_ip_outlier", "batch_ip_abuse", "batch_fingerprint_spread", "batch_url_perf"):
        assert f"{bname}_candidates" in empty_queries
        assert bname not in empty_queries

    class _FewCandClient(_BatchFakeClient):
        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            marker = re.search(r"/\* insight:(\w+) \*/", sql)
            name = marker.group(1) if marker else ""
            if name == "batch_url_perf_candidates":
                self.calls.append((sql, params or {}))
                return [{"k": "/api/a"}, {"k": "/api/b"}]
            if name in ("batch_ip_outlier_candidates", "batch_ip_abuse_candidates"):
                self.calls.append((sql, params or {}))
                return [{"k": "198.51.100.1"}]
            if name == "batch_fingerprint_spread_candidates":
                self.calls.append((sql, params or {}))
                return [{"kind": "fp", "k": "t13_fp_1"}]
            return super().execute(sql, params)

    few_client = _FewCandClient(with_rollup=True)
    _run(few_client)
    few_q = few_client.queries()
    url_sql, url_params = few_q["batch_url_perf"]
    url_pre = re.search(r"\bPREWHERE\b(.*?)WHERE \(url != ''\)", url_sql)
    assert url_pre and "url IN JSONExtract({cand_url_0:String}, 'Array(String)')" in url_pre.group(1)
    assert "IN (SELECT url FROM" not in url_sql
    assert json.loads(url_params["cand_url_0"]) == ["/api/a", "/api/b"]

    ip_out_sql, ip_out_params = few_q["batch_ip_outlier"]
    ip_out_pre = re.search(r"\bPREWHERE\b(.*?)WHERE \(\(custom_fields\['req_header_bytes'\]", ip_out_sql)
    assert ip_out_pre and "client_ip IN JSONExtract({cand_ip_0:String}, 'Array(String)')" in ip_out_pre.group(1)
    assert "IN (SELECT client_ip" not in ip_out_sql
    assert json.loads(ip_out_params["cand_ip_0"]) == ["198.51.100.1"]

    ip_abuse_sql, ip_abuse_params = few_q["batch_ip_abuse"]
    ip_abuse_pre = re.search(r"\bPREWHERE\b(.*?)WHERE \(client_ip != ''\)", ip_abuse_sql)
    assert ip_abuse_pre and "client_ip IN JSONExtract({cand_ip_0:String}, 'Array(String)')" in ip_abuse_pre.group(1)
    assert "IN (SELECT client_ip" not in ip_abuse_sql
    assert json.loads(ip_abuse_params["cand_ip_0"]) == ["198.51.100.1"]

    fp_sql, fp_params = few_q["batch_fingerprint_spread"]
    fp_pre = re.search(r"\bPREWHERE\b(.*?)\)\s*SELECT\b", fp_sql)
    assert fp_pre and "IN JSONExtract({cand_fp_0:String}, 'Array(String)')" in fp_pre.group(1)
    assert "IN (SELECT custom_fields" not in fp_sql
    assert json.loads(fp_params["cand_fp_0"]) == ["t13_fp_1"]

    class _ManyCandClient(_BatchFakeClient):
        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            marker = re.search(r"/\* insight:(\w+) \*/", sql)
            name = marker.group(1) if marker else ""
            if name == "batch_url_perf_candidates":
                self.calls.append((sql, params or {}))
                return [{"k": f"/u/{i}"} for i in range(2001)]
            return super().execute(sql, params)

    many_client = _ManyCandClient(with_rollup=True)
    _run(many_client)
    many_sql, _ = many_client.queries()["batch_url_perf"]
    assert "WHERE url != '' " in many_sql
    assert "IN (SELECT url FROM" not in many_sql


def test_batched_rollup_queries_use_rollup_table_and_preserve_visibility_fence() -> None:
    client = _BatchFakeClient(with_rollup=True)
    _run(client)
    queries = client.queries()
    assert "group_rollup_batches" not in queries
    for batch_name, shape in {
        "batch_misc": "misc",
        "batch_geo": "geo",
        "batch_asn": "asn",
        "batch_url_cache": "url_cache",
    }.items():
        assert batch_name in queries
        sql, params = queries[batch_name]
        assert f"shape = '{shape}'" in sql
        assert "FROM request_insight_hourly" in sql
        assert "svc-ch-test" not in sql
        assert all(name in params for name in re.findall(r"\{(\w+):", sql))


@pytest.mark.no_postgres
def test_batched_rollup_raw_rows_use_canonical_rewriteable_sample_weight(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    client = _BatchFakeClient(with_rollup=True)
    client._enable_cf_rewrite_in_tests = True
    _run(client)
    sql, _ = client.queries()["batch_misc"]
    raw = sql.split("UNION ALL", 1)[0]
    assert "toFloat64OrNull(`_cf_sample_prob`)" in raw
    assert "1.0 / toFloat64OrNull(`_cf_sample_prob`)" in raw
    assert not re.search(r"(?<![_'])\bsample_prob\b", raw)


def test_batch_misc_extracts_all_six_detectors_with_exact_semantics() -> None:
    rows = {
        "batch_misc": [
            {
                "g_ost": 1,
                "g_p_type": 1,
                "g_method": 1,
                "g_c_type": 1,
                "ost_str": "",
                "p_type": "",
                "method": "",
                "c_type": "",
                "c_speed": "",
                "w_cnt": 1000,
                "b_cnt": 5000,
                "w_hits": 200,
                "w_cacheable": 1000,
                "b_hits": 4000,
                "b_cacheable": 5000,
                "w_quic": 100,
                "w_transport_total": 1000,
                "b_quic": 3500,
                "b_transport_total": 5000,
            },
            {
                "g_ost": 0,
                "g_p_type": 1,
                "g_method": 1,
                "g_c_type": 1,
                "ost_str": "200",
                "p_type": "",
                "method": "",
                "c_type": "",
                "c_speed": "",
                "w_cnt": 900,
                "b_cnt": 4990,
                "w_hits": 0,
                "w_cacheable": 0,
                "b_hits": 0,
                "b_cacheable": 0,
                "w_quic": 0,
                "w_transport_total": 0,
                "b_quic": 0,
                "b_transport_total": 0,
            },
            {
                "g_ost": 0,
                "g_p_type": 1,
                "g_method": 1,
                "g_c_type": 1,
                "ost_str": "503",
                "p_type": "",
                "method": "",
                "c_type": "",
                "c_speed": "",
                "w_cnt": 100,
                "b_cnt": 10,
                "w_hits": 0,
                "w_cacheable": 0,
                "b_hits": 0,
                "b_cacheable": 0,
                "w_quic": 0,
                "w_transport_total": 0,
                "b_quic": 0,
                "b_transport_total": 0,
            },
            {
                "g_ost": 1,
                "g_p_type": 0,
                "g_method": 1,
                "g_c_type": 1,
                "ost_str": "",
                "p_type": "",
                "method": "",
                "c_type": "",
                "c_speed": "",
                "w_cnt": 700,
                "b_cnt": 4900,
                "w_hits": 0,
                "w_cacheable": 0,
                "b_hits": 0,
                "b_cacheable": 0,
                "w_quic": 0,
                "w_transport_total": 0,
                "b_quic": 0,
                "b_transport_total": 0,
            },
            {
                "g_ost": 1,
                "g_p_type": 0,
                "g_method": 1,
                "g_c_type": 1,
                "ost_str": "",
                "p_type": "vpn",
                "method": "",
                "c_type": "",
                "c_speed": "",
                "w_cnt": 300,
                "b_cnt": 100,
                "w_hits": 0,
                "w_cacheable": 0,
                "b_hits": 0,
                "b_cacheable": 0,
                "w_quic": 0,
                "w_transport_total": 0,
                "b_quic": 0,
                "b_transport_total": 0,
            },
            {
                "g_ost": 1,
                "g_p_type": 1,
                "g_method": 0,
                "g_c_type": 1,
                "ost_str": "",
                "p_type": "",
                "method": "GET",
                "c_type": "",
                "c_speed": "",
                "w_cnt": 700,
                "b_cnt": 4950,
                "w_hits": 0,
                "w_cacheable": 0,
                "b_hits": 0,
                "b_cacheable": 0,
                "w_quic": 0,
                "w_transport_total": 0,
                "b_quic": 0,
                "b_transport_total": 0,
            },
            {
                "g_ost": 1,
                "g_p_type": 1,
                "g_method": 0,
                "g_c_type": 1,
                "ost_str": "",
                "p_type": "",
                "method": "POST",
                "c_type": "",
                "c_speed": "",
                "w_cnt": 300,
                "b_cnt": 50,
                "w_hits": 0,
                "w_cacheable": 0,
                "b_hits": 0,
                "b_cacheable": 0,
                "w_quic": 0,
                "w_transport_total": 0,
                "b_quic": 0,
                "b_transport_total": 0,
            },
            {
                "g_ost": 1,
                "g_p_type": 1,
                "g_method": 1,
                "g_c_type": 0,
                "ost_str": "",
                "p_type": "",
                "method": "",
                "c_type": "mobile",
                "c_speed": "4g",
                "w_cnt": 600,
                "b_cnt": 200,
                "w_hits": 0,
                "w_cacheable": 0,
                "b_hits": 0,
                "b_cacheable": 0,
                "w_quic": 0,
                "w_transport_total": 0,
                "b_quic": 0,
                "b_transport_total": 0,
            },
            {
                "g_ost": 1,
                "g_p_type": 1,
                "g_method": 1,
                "g_c_type": 0,
                "ost_str": "",
                "p_type": "",
                "method": "",
                "c_type": "cable",
                "c_speed": "broadband",
                "w_cnt": 400,
                "b_cnt": 4800,
                "w_hits": 0,
                "w_cacheable": 0,
                "b_hits": 0,
                "b_cacheable": 0,
                "w_quic": 0,
                "w_transport_total": 0,
                "b_quic": 0,
                "b_transport_total": 0,
            },
        ]
    }
    cards = _cards(_run(_BatchFakeClient(rows)))
    for insight_id in (
        "cache_hit_cliff",
        "http3_fallback",
        "origin_error_rate",
        "proxy_surge",
        "method_drift",
        "connection_type_mix",
    ):
        assert cards[insight_id]["severity"] != "clean", insight_id
        assert len(cards[insight_id]["items"]) >= 1, insight_id


def test_batch_geo_and_asn_extract_members_accurately(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("backend.core.fos_client.get_asn_names", lambda _sid, _asns: {7922: "Comcast"})
    rows: dict[str, list[dict[str, Any]]] = {
        "batch_geo": [
            {"g_city": 1, "country": "ZZ", "city": "", "region": "", "w_cnt": 15, "b_cnt": 0, "w_err": 0, "b_err": 0},
            {
                "g_city": 0,
                "country": "US",
                "city": "Denver",
                "region": "CO",
                "w_cnt": 100,
                "b_cnt": 0,
                "w_err": 40,
                "b_err": 0,
            },
        ],
        "batch_asn": [
            {
                "asn": 7922,
                "w_cnt": 90,
                "b_cnt": 0,
                "w_total_all": 120,
                "b_total_all": 1000,
                "w_hosting": 60,
                "w_p_total": 90,
                "b_hosting": 0,
                "b_p_total": 0,
            },
        ],
    }
    cards = _cards(_run(_BatchFakeClient(rows)))
    assert cards["new_country_traffic"]["items"][0]["label"] == "ZZ"
    assert cards["new_city_traffic"]["items"][0]["label"] == "Denver, CO, United States"
    assert cards["city_surges"]["items"][0]["label"] == "Denver, CO, United States"
    assert cards["city_error_spikes"]["items"][0]["label"] == "Denver, CO, United States"
    assert cards["asn_concentration"]["items"][0]["label"] == "AS7922 (Comcast)"
    assert cards["new_asn_traffic"]["items"][0]["label"] == "AS7922 (Comcast)"
    assert cards["asn_hosting_shift"]["items"][0]["label"] == "AS7922 (Comcast)"


def test_batch_failure_marks_only_batch_members_as_error() -> None:
    client = _BatchFakeClient(fail={"batch_url_cache"})
    cards = _cards(_run(client))
    assert cards["cache_collapse"]["severity"] == "error"
    assert cards["cacheability_regression"]["severity"] == "error"
    assert cards["error_spikes"]["severity"] == "clean"
    assert cards["asn_concentration"]["severity"] == "clean"


def test_single_enabled_member_falls_back_to_standalone_query(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: ["timestamp", "url", "country", "ip"])
    client = _BatchFakeClient()
    cards = _cards(_run(client))
    queries = client.queries()
    all_sql = "\n".join(sql for sql, _ in queries.values())
    assert "new_country_traffic" in cards
    assert "new_country_traffic" in queries or "SELECT 'new_country_traffic' AS _q" in all_sql
    assert "batch_geo" not in queries and "SELECT 'batch_geo' AS _q" not in all_sql


def test_origin_retries_batch_orders_equal_averages_by_url_before_limit() -> None:
    rows = [{"url": f"/a{i:02}", "ret_cnt": 8, "ret_avg": 2.34, "ret_max": 3} for i in reversed(range(17))]
    rows.append({"url": "/excluded", "ret_cnt": 4, "ret_avg": 9.0, "ret_max": 9})
    result = batches._extract_window_url(rows, {"origin_retries"}, window_hours=1, baseline_hours=1)
    assert result["origin_retries"] == [(f"/a{i:02}", 8, 2.34, 3) for i in range(10)]


def test_origin_retries_batch_places_empty_before_null_at_the_limit() -> None:
    rows = [
        {"url": None, "ret_cnt": 5, "ret_avg": 1.0, "ret_max": 1},
        {"url": "", "ret_cnt": 5, "ret_avg": 1.0, "ret_max": 2},
        *[{"url": f"/{i}", "ret_cnt": 5, "ret_avg": 2.0, "ret_max": 2} for i in range(9)],
    ]
    result = batches._extract_window_url(rows, {"origin_retries"}, window_hours=1, baseline_hours=1)
    assert result["origin_retries"][-1] == ("", 5, 1.0, 2)


def test_origin_retries_standalone_sql_uses_the_catalog_limit_and_tie_break() -> None:
    from backend.core.insight_definitions import INSIGHT_DEFINITIONS

    definition = next(item for item in INSIGHT_DEFINITIONS if item["id"] == "origin_retries")
    sql = sql_queries.DETECTIONS["origin_retries"].sql
    assert definition["result_limit"] == 10
    assert f"LIMIT {definition['result_limit']}" in sql
    assert "ORDER BY avg_retries DESC, coalesce(url, '') ASC, isNull(url) ASC" in sql


def test_remaining_batches_extract_and_shape_cards(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("backend.core.fos_client.get_asn_names", lambda _sid, _asns: {7922: "Comcast"})
    rows: dict[str, list[dict[str, Any]]] = {
        "batch_url_cache": [
            {
                "url": "/static/app.js",
                "c_w_rate": 0.1,
                "c_b_rate": 0.9,
                "c_w_total": 100,
                "c_b_total": 500,
                "p_w_rate": 0.8,
                "p_b_rate": 0.05,
                "p_w_total": 100,
                "p_b_total": 500,
            }
        ],
        "batch_window_url": [
            {
                "url": "/hero.png",
                "tl_p99": 900.0,
                "tl_p50": 50.0,
                "tl_ratio": 18.0,
                "tl_total": 40,
                "ttl_avg": 600.0,
                "ttl_hits": 0.5,
                "ttl_age": 12.0,
                "ttl_cnt": 25,
                "img_cnt": 20,
                "img_bytes": 2 * 1024 * 1024,
                "img_avg_kb": 102.4,
                "img_mob": 0.6,
                "ret_cnt": 8,
                "ret_avg": 1.5,
                "ret_max": 3,
            }
        ],
        "batch_latency_dim": [
            {
                "g_pop": 0,
                "g_reg": 1,
                "g_city": 1,
                "pop": "SJC",
                "w_p95": 400.0,
                "b_p95": 100.0,
                "w_total": 30,
                "b_total": 100,
            },
            {
                "g_pop": 1,
                "g_reg": 0,
                "g_city": 1,
                "server_region": "US-West",
                "w_p95": 400.0,
                "b_p95": 100.0,
                "w_total": 30,
                "b_total": 100,
                "ottfb_p95": 250.0,
            },
            {
                "g_pop": 1,
                "g_reg": 1,
                "g_city": 0,
                "city": "Denver",
                "region": "CO",
                "country": "US",
                "w_p95": 900.0,
                "b_p95": 100.0,
                "w_total": 20,
                "b_total": 100,
            },
        ],
        "batch_url_perf": [
            {
                "url": "/api/feed.json",
                "l_w_p95": 800.0,
                "l_b_p95": 100.0,
                "l_w_total": 20,
                "l_b_total": 100,
                "c_w_rate": 0.9,
                "c_b_rate": 0.05,
                "c_w_total": 30,
                "c_b_total": 100,
            }
        ],
        "batch_ip_outlier": [
            {
                "ip": "198.51.100.9",
                "max_bytes": 9000,
                "avg_bytes": 4000.0,
                "rs_w_total": 10,
                "rs_b_p95": 1000.0,
                "rs_b_total": 50,
                "max_reqs": 300,
                "avg_reqs": 120.0,
                "ca_w_total": 10,
                "ca_b_p95": 20.0,
                "ca_b_total": 50,
            }
        ],
        "batch_ip_abuse": [
            {
                "ip": "198.51.100.10",
                "cd_w_404": 40,
                "cd_w_total": 45,
                "cd_w_distinct": 30,
                "cd_b_404": 0,
                "ce_w_denied": 30,
                "ce_w_attempts": 35,
                "ce_w_paths": 3,
                "ce_b_denied": 0,
                "sh_w_sessions": 30,
                "sh_w_reqs": 60,
                "sh_b_sessions": 0,
                "od_w_reqs": 80,
                "od_w_distinct": 20,
                "od_b_reqs": 5,
            }
        ],
        "batch_origin_perf": [
            {
                "g_url": 1,
                "w_url": "",
                "w_p95": 600.0,
                "b_p95": 100.0,
                "w_reqs": 100,
                "url_p95_ms": 600.0,
                "w_conn": 200.0,
                "b_conn": 30.0,
                "w_read": 400.0,
                "b_read": 70.0,
                "ts_w_total": 100,
                "ts_b_total": 200,
            },
            {
                "g_url": 0,
                "w_url": "/slow",
                "w_p95": 650.0,
                "b_p95": 100.0,
                "w_reqs": 50,
                "url_p95_ms": 650.0,
                "w_conn": 200.0,
                "b_conn": 30.0,
                "w_read": 450.0,
                "b_read": 70.0,
                "ts_w_total": 50,
                "ts_b_total": 200,
            },
        ],
        "batch_network_asn": [
            {
                "g_asn": 0,
                "g_metro": 1,
                "asn_str": "7922",
                "metro": "",
                "w_ploss": 0.05,
                "b_ploss": 0.001,
                "w_jitter": 50000.0,
                "b_jitter": 5000.0,
                "w_retrans": 2.0,
                "b_retrans": 0.1,
                "nah_w_total": 100,
                "nah_b_total": 200,
            },
            {
                "g_asn": 0,
                "g_metro": 0,
                "asn_str": "7922",
                "metro": "501",
                "amp_w_med": 120.0,
                "amp_b_med": 30.0,
                "amp_w_total": 50,
                "amp_b_total": 100,
            },
            {
                "g_asn": 1,
                "g_metro": 0,
                "asn_str": "",
                "metro": "501",
                "mdd_w_med": 100000.0,
                "mdd_b_med": 500000.0,
                "mdd_w_total": 50,
                "mdd_b_total": 100,
            },
        ],
        "batch_fingerprint_spread": [
            {
                "g_fp": 0,
                "g_cipher": 1,
                "fp_val": "t13d1516h2_abc_def",
                "tls_ciphers_sha": "",
                "w_ips": 40,
                "w_reqs": 200,
                "b_ips": 0,
                "res_w_ips": 35,
                "res_w_asns": 6,
                "res_w_reqs": 180,
                "res_b_ips": 0,
                "res_b_asns": 1,
            },
            {
                "g_fp": 1,
                "g_cipher": 0,
                "fp_val": "",
                "tls_ciphers_sha": "deadbeef1234",
                "w_ips": 20,
                "w_reqs": 150,
                "b_ips": 0,
            },
        ],
        "batch_beaconing": [
            {
                "g_ip": 0,
                "entity": "198.51.100.11",
                "n_gaps": 29,
                "n_events": 30,
                "avg_interval": 10.0,
                "stddev_interval": 0.2,
                "cv_corr": 0.02,
                "modal_frac": 0.9,
                "diversity": 1,
                "span_s": 300,
                "mode_gap": 10,
            },
            {
                "g_ip": 1,
                "entity": "t13d1516h2_abc_def",
                "n_gaps": 29,
                "n_events": 30,
                "avg_interval": 10.0,
                "stddev_interval": 0.2,
                "cv_corr": 0.02,
                "modal_frac": 0.9,
                "diversity": 4,
                "span_s": 300,
                "mode_gap": 10,
            },
        ],
    }
    cards = _cards(_run(_BatchFakeClient(rows)))
    for insight_id in (
        "cache_collapse",
        "cacheability_regression",
        "tail_latency",
        "cache_ttl_mismatch",
        "image_optimization_opportunities",
        "origin_retries",
        "pop_latency_regression",
        "region_latency",
        "city_latency_regressions",
        "latency_regression",
        "payload_compression_regression",
        "request_size_anomaly",
        "connection_abuse",
        "content_discovery",
        "credential_enumeration",
        "session_harvesting",
        "orphaned_deep_crawl",
        "origin_latency_spike",
        "timeout_split",
        "network_asn_health",
        "asn_metro_performance",
        "metro_delivery_degradation",
        "botnet_grouping",
        "cipher_spread",
        "residential_fingerprint_dispersion",
        "repeated_patterns",
        "repeated_patterns_fp",
    ):
        assert cards[insight_id]["items"], f"{insight_id} expected non-empty items"
        assert cards[insight_id]["severity"] != "error", insight_id


@pytest.mark.no_postgres
def test_sample_probability_weights_near_threshold_shared_detector() -> None:
    sql, _ = batches._build_misc(
        {"origin_error_rate"},
        present={"ost", "sample_prob"},
        rollup_span=None,
        filter_clause="",
        baseline_hours=12,
        baseline_start=datetime(2026, 12, 1, tzinfo=UTC),
        window_start=datetime(2026, 12, 1, 12, tzinfo=UTC),
        window_end=datetime(2026, 12, 1, 13, tzinfo=UTC),
    )
    assert "sample_prob" in sql
    assert "1.0 /" in sql

    rows = [
        {
            "g_ost": 0,
            "g_p_type": 1,
            "g_method": 1,
            "g_c_type": 1,
            "ost_str": "503",
            "p_type": "",
            "method": "",
            "c_type": "",
            "c_speed": "",
            "w_cnt": 4,
            "b_cnt": 1,
        },
        {
            "g_ost": 0,
            "g_p_type": 1,
            "g_method": 1,
            "g_c_type": 1,
            "ost_str": "200",
            "p_type": "",
            "method": "",
            "c_type": "",
            "c_speed": "",
            "w_cnt": 396,
            "b_cnt": 399,
        },
    ]
    extracted = batches._extract_misc(rows, {"origin_error_rate"}, window_hours=1, baseline_hours=12)
    assert extracted["origin_error_rate"] == [(503, 4, 400, 400, 4, 1)]


@pytest.mark.no_postgres
def test_standalone_insight_counts_use_projected_sample_weight() -> None:
    detection = sql_queries.DETECTIONS["waf_signal_spikes"]
    sql = sql_queries._base_sql(detection, "waf_signal_spikes")
    weighted = weight_clickhouse_counts(sql)

    assert " AS _sample_weight" in weighted
    assert "sumIf(_sample_weight, is_w)" in weighted
    assert "sumIf(_sample_weight, is_b)" in weighted
    assert "sumIf(if(" not in weighted


def test_non_rollup_detector_groups_overlap_rollup_coverage_read() -> None:
    import threading

    barrier = threading.Barrier(2, timeout=2.0)
    non_rollup_started = threading.Event()

    class _OverlapClient(_BatchFakeClient):
        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            marker = re.search(r"/\* insight:(\w+) \*/", sql)
            name = marker.group(1) if marker else ""
            if name == "rollup_coverage":
                barrier.wait()
            elif name == "batch_window_url" and not non_rollup_started.is_set():
                non_rollup_started.set()
                barrier.wait()
            return super().execute(sql, params)

    client = _OverlapClient(with_rollup=True)
    cards = _cards(_run(client))
    assert set(cards) == EVERY_CARD
    assert non_rollup_started.is_set()
    assert not barrier.broken


def test_cache_collapse_detail_runs_three_queries_concurrently() -> None:
    import threading

    from backend.models.analytics import CacheCollapseDetailRequest

    barrier = threading.Barrier(3, timeout=2.0)

    class _DetailClient:
        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            barrier.wait()
            if "insight:cache_collapse_rates" in sql:
                return [
                    {
                        "w_hits": 10,
                        "w_miss": 90,
                        "w_pass": 0,
                        "w_total": 100,
                        "b_hits": 90,
                        "b_miss": 10,
                        "b_pass": 0,
                        "b_total": 100,
                    }
                ]
            return []

    service = SimpleNamespace(service_id="svc-ch-test", client=_DetailClient())
    req = CacheCollapseDetailRequest(url="/api/slow", window_size_hrs=24, baseline_hours=168)
    resp = evaluator.cache_collapse_detail_endpoint(service, req, None, None)  # type: ignore[arg-type]
    assert resp.url == "/api/slow"


def test_cold_wait_seconds_is_bounded_below_p95_budget() -> None:
    assert 0 < evaluator._COLD_WAIT_SECONDS <= 2.5


def test_background_insights_refresh_caps_concurrency_and_uses_tdigest(monkeypatch: pytest.MonkeyPatch) -> None:
    from backend.high_scale.insights import batches as hs_batches

    outlier_batch = next(b for b in hs_batches.DETECTION_BATCHES if b.name == "ip_outlier")
    sql, _ = outlier_batch.build_sql(
        {"request_smuggling_headers", "connection_abuse"},
        present={"ip", "req_header_bytes", "conn_requests"},
        rollup_span=None,
        filter_clause="",
    )
    assert "quantileTDigestIf(0.95)" in sql
    assert "quantileExactInclusiveIf" not in sql

    assert 0 < evaluator._BACKGROUND_MAX_WORKERS <= evaluator._MAX_WORKERS
    seen_workers: list[int] = []

    def fake_evaluate(*args: Any, max_workers: int = evaluator._MAX_WORKERS, **kwargs: Any):
        seen_workers.append(max_workers)
        return (
            {
                "insights": [],
                "window_start": "2026-09-14T00:00:00+00:00",
                "window_end": "2026-09-15T00:00:00+00:00",
                "baseline_start": "2026-09-07T00:00:00+00:00",
                "baseline_end": "2026-09-14T00:00:00+00:00",
                "computed_at": "2026-09-15T00:00:00+00:00",
                "window_hours": 24.0,
                "baseline_hours": 168.0,
                "window_total_requests": 0,
            },
            False,
        )

    from backend.high_scale.ingest_controller import HighScaleService

    monkeypatch.setattr(evaluator, "_evaluate", fake_evaluate)
    svc = HighScaleService(
        service_id="svc-bg-workers",
        client=SimpleNamespace(),  # type: ignore[arg-type]
        cursor_secret=b"secret",
        request_watermark=None,
    )
    req = SimpleNamespace(window_size_hrs=24.0, baseline_hours=168.0, filters=None)
    evaluator.insights_endpoint(svc, req, None, None, force_refresh=True)
    assert seen_workers == [evaluator._BACKGROUND_MAX_WORKERS]


def test_impossible_distance_uses_selective_prewhere_and_prunes_impossible_rtt() -> None:
    from backend.high_scale.insights.sql_queries import _base_sql, impossible_distance

    pops = {"SJC": (37.36, -121.93)}
    det_edge = impossible_distance(pops, "ja4", edge_only=True)
    assert det_edge.prewhere
    assert "{window_start" not in det_edge.prewhere and "{window_end" not in det_edge.prewhere
    assert "lower(" not in det_edge.prewhere
    assert "lower(" not in det_edge.row_filter

    sql_plain = _base_sql(det_edge, "impossible_distance")
    pre_plain = re.search(r"FROM request_facts PREWHERE (.*?) WHERE ", sql_plain)
    assert pre_plain, sql_plain
    pre_clause = pre_plain.group(1)
    assert "custom_fields['edge'] IN ('1', 'true', 'True', 'TRUE')" in pre_clause
    assert "custom_fields['ja4'] != ''" in pre_clause
    assert "custom_fields['pop'] != ''" in pre_clause
    assert "custom_fields['tcp_rtt'] != ''" in pre_clause
    assert "custom_fields['lat'] != ''" in pre_clause
    assert "custom_fields['lon'] != ''" in pre_clause
    assert "toFloat64OrNull(custom_fields['tcp_rtt']) > 0" in pre_clause
    assert "toFloat64OrNull(custom_fields['tcp_rtt']) <= 100100" in pre_clause
    assert "`_cf_" not in sql_plain

    sql_cf = _base_sql(det_edge, "impossible_distance", use_cf=True)
    assert "custom_fields[" not in sql_cf
    pre_cf = re.search(r"FROM request_facts PREWHERE (.*?) WHERE ", sql_cf)
    assert pre_cf, sql_cf
    for col in ("`_cf_edge`", "`_cf_ja4`", "`_cf_pop`", "`_cf_tcp_rtt`", "`_cf_lat`", "`_cf_lon`"):
        assert col in pre_cf.group(1)
    for col in ("`_cf_pop`", "`_cf_city`", "`_cf_ja4`", "`_cf_edge`"):
        assert col in sql_cf

    det_no_edge = impossible_distance(pops, "ja3", edge_only=False)
    assert "edge" not in det_no_edge.prewhere
    assert "custom_fields['ja3'] != ''" in det_no_edge.prewhere


def test_materialized_cf_columns_used_across_insights_and_cache_collapse_when_enabled() -> None:
    from backend.models.analytics import CacheCollapseDetailRequest

    plain_client = _BatchFakeClient(with_rollup=True)
    _run(plain_client)
    for name, (sql, _params) in plain_client.queries().items():
        if name not in ("fields", "rollup_coverage"):
            assert "`_cf_" not in sql, f"Unexpected _cf_ in {name} when disabled"

    cf_client = _BatchFakeClient(with_rollup=True)
    cf_client._enable_cf_rewrite_in_tests = True  # type: ignore[attr-defined]
    service = SimpleNamespace(service_id="svc-ch-test", client=cf_client)
    req = InsightsRequest(window_size_hrs=24.0, baseline_hours=168.0, filters={"cache": ["MISS"]})
    evaluator.insights_endpoint(service, req, None, None)  # type: ignore[arg-type]

    cf_queries = cf_client.queries()
    assert "fields" in cf_queries
    assert "mapKeys(custom_fields)" in cf_queries["fields"][0]
    assert "custom_fields[" not in cf_queries["fields"][0]
    assert f"LIMIT {evaluator._FIELD_SAMPLE_ROWS}" in cf_queries["fields"][0]
    assert "`_cf_sample_prob`" in cf_queries["history"][0]

    for name, (sql, _params) in cf_queries.items():
        if name in ("fields", "rollup_coverage"):
            continue
        assert "custom_fields[" not in sql, f"Unrewritten custom_fields in {name}: {sql}"

    cf_rollup_client = _BatchFakeClient(with_rollup=True)
    cf_rollup_client._enable_cf_rewrite_in_tests = True  # type: ignore[attr-defined]
    evaluator.insights_endpoint(
        SimpleNamespace(service_id="svc-ch-rollup-cf", client=cf_rollup_client),  # type: ignore[arg-type]
        InsightsRequest(window_size_hrs=24.0, baseline_hours=168.0),
        None,
        None,
    )
    rollup_history_sql = cf_rollup_client.queries()["history"][0]
    assert "`_cf_sample_prob`" in rollup_history_sql
    assert "custom_fields[" not in rollup_history_sql

    assert "group_raw_standalone" not in cf_queries
    all_cf_sql = "\n".join(
        sql for name, (sql, _params) in cf_queries.items() if name not in ("fields", "rollup_coverage")
    )
    for expected in ("`_cf_ja4`", "`_cf_lat`", "`_cf_lon`", "`_cf_tcp_rtt`", "`_cf_pop`", "`_cf_ua`", "`_cf_cache`"):
        assert expected in all_cf_sql

    detail_calls: list[str] = []

    class _DetailCFClient:
        _enable_cf_rewrite_in_tests = True

        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            detail_calls.append(sql)
            if "insight:cache_collapse_rates" in sql:
                return [
                    {
                        "w_hits": 10,
                        "w_miss": 90,
                        "w_pass": 0,
                        "w_total": 100,
                        "b_hits": 90,
                        "b_miss": 10,
                        "b_pass": 0,
                        "b_total": 100,
                    }
                ]
            return []

    detail_svc = SimpleNamespace(service_id="svc-ch-test", client=_DetailCFClient())
    evaluator.cache_collapse_detail_endpoint(
        detail_svc,  # type: ignore[arg-type]
        CacheCollapseDetailRequest(url="/api/slow", window_size_hrs=24, baseline_hours=168),
        None,
        None,
    )
    assert len(detail_calls) == 3
    for sql in detail_calls:
        assert "custom_fields[" not in sql.replace("custom_fields['ts_ms']", "")
        assert "`_cf_cache`" in sql
        assert "FROM request_facts PREWHERE " in sql
    misses_sql = next(s for s in detail_calls if "insight:cache_collapse_misses" in s)
    assert "custom_fields['ts_ms']" in misses_sql
    assert "`_cf_pop`" in misses_sql and "`_cf_status`" in misses_sql


@pytest.mark.no_postgres
def test_geo_and_asn_batches_apply_pk_stride_sampling_and_worker_cap() -> None:
    from backend.high_scale.insights.batches import _build_asn, _build_geo

    assert evaluator._MAX_WORKERS == 2

    end = datetime(2026, 11, 26, 12, 0, tzinfo=UTC)
    w_start = end - timedelta(hours=1)
    b_start = end - timedelta(days=7)
    rollup_span = (b_start + timedelta(hours=24), w_start)

    geo_sql, geo_src = _build_geo(
        {"new_country_traffic", "city_surges"},
        present={"country", "city", "region"},
        rollup_span=rollup_span,
        filter_clause="",
        baseline_hours=168.0,
        window_hours=1.0,
        baseline_start=b_start,
        window_start=w_start,
        window_end=end,
    )
    asn_sql, asn_src = _build_asn(
        {"asn_concentration", "new_asn_traffic"},
        present={"asn"},
        rollup_span=rollup_span,
        filter_clause="",
        baseline_hours=168.0,
        window_hours=1.0,
        baseline_start=b_start,
        window_start=w_start,
        window_end=end,
    )

    for sql, src in ((geo_sql, geo_src), (asn_sql, asn_src)):
        assert src == "mixed"
        raw_part, rollup_part = sql.split("UNION ALL", 1)
        assert "toDateTime(" in raw_part
        assert "if(event_timestamp < {window_start:DateTime64(3)}, toFloat64(8), toFloat64(1))" in raw_part
        assert "1.0 / toFloat64OrNull(custom_fields['sample_prob'])" in raw_part
        assert "toDateTime(" not in rollup_part

    geo_unbound, _ = _build_geo(
        {"new_country_traffic"},
        present={"country"},
        rollup_span=None,
        filter_clause="",
        baseline_hours=168.0,
        window_hours=1.0,
    )
    asn_unbound, _ = _build_asn(
        {"new_asn_traffic"},
        present={"asn"},
        rollup_span=None,
        filter_clause="",
        baseline_hours=168.0,
        window_hours=1.0,
    )
    for sql in (geo_unbound, asn_unbound):
        assert "intDiv(toUnixTimestamp(event_timestamp), 300) % 8 = 0" in sql
        assert "toFloat64(8)" in sql
        assert "1.0 / toFloat64OrNull(custom_fields['sample_prob'])" in sql


def test_all_insights_raw_fact_and_rollup_queries_never_reference_unprojected_columns(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from backend.high_scale.insights.sql_queries import COLUMNS

    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: [*ALL_FIELDS, "edge"])

    request_facts_physical = frozenset(
        {
            "batch_id",
            "client_ip",
            "cmcd",
            "country",
            "custom_fields",
            "event_id",
            "event_timestamp",
            "generation",
            "ingest_timestamp",
            "line_ordinal",
            "publication_state",
            "service_id",
            "url",
        }
    )
    rollup_physical = frozenset(
        {
            "batch_id",
            "bucket_start",
            "country",
            "publication_state",
            "request_count",
            "service_id",
            "shape",
            "url",
        }
    )
    logical_only_columns = frozenset(COLUMNS) - {"timestamp"} - request_facts_physical
    subquery_re = re.compile(
        r"\bSELECT\b(?P<proj>.+?)\bFROM\s+(?P<table>request_facts|request_insight_hourly)\b(?P<tail>.*?)(?=\)\s*[,]|\)\s+GROUP\b|\)\s+ORDER\b|\)\s+HAVING\b|\)\s+LIMIT\b|\)\s+WHERE\b|\)\s+ARRAY\b|\)\s+AS\b|\bUNION\s+ALL\b|$)",
        re.IGNORECASE | re.DOTALL,
    )

    def _strip_sql_noise(sql_fragment: str) -> str:
        # Remove single-quoted ClickHouse literals, {param:Type} placeholders, and custom_fields['...'] keys.
        cleaned = re.sub(r"'(?:\\.|''|[^'\\])*'", " '' ", sql_fragment)
        cleaned = re.sub(r"\{[a-zA-Z0-9_]+:[^}]+\}", " _param_ ", cleaned)
        cleaned = re.sub(r"`_cf_[a-zA-Z0-9_]+`", " _cf_col_ ", cleaned)
        return cleaned

    def _split_top_level_select(tail: str) -> str:
        depth = 0
        for idx, ch in enumerate(tail):
            if ch == "(":
                depth += 1
            elif ch == ")":
                if depth == 0:
                    return tail[:idx]
                depth -= 1
        return tail

    candidate_rows: dict[str, list[dict[str, Any]]] = {
        "batch_url_perf": [{"url": "/api/a"}],
        "batch_ip_outlier": [{"ip": "198.51.100.1"}],
        "batch_ip_abuse": [{"ip": "198.51.100.2"}],
        "batch_origin_perf": [{"ok": 1}],
        "batch_network_asn": [{"asn_str": "13335", "metro": "501"}],
        "batch_fingerprint_spread": [{"fp_val": "t13_fp_1", "tls_ciphers_sha": "cipher_1"}],
    }

    for with_rollup in (False, True):
        for use_cf in (False, True):
            evaluator._INSIGHTS_CACHE.clear()
            evaluator._INSIGHTS_TELEMETRY_CACHE.clear()
            evaluator._INSIGHTS_PARTIAL_CACHE.clear()
            evaluator._INSIGHTS_HISTORY_CACHE.clear()
            evaluator._INSIGHTS_COVERAGE_CACHE.clear()
            evaluator._INSIGHTS_LAST_RESULT.clear()
            evaluator._INSIGHTS_REFRESH_FAILURES.clear()

            client = _BatchFakeClient(rows=candidate_rows, with_rollup=with_rollup)
            client._enable_cf_rewrite_in_tests = use_cf  # type: ignore[attr-defined]
            service = SimpleNamespace(service_id=f"svc-cols-{with_rollup}-{use_cf}", client=client)
            req = InsightsRequest(window_size_hrs=24.0, baseline_hours=168.0)
            resp = evaluator.insights_endpoint(service, req, None, None, False)  # type: ignore[arg-type]
            cards = _cards(resp)
            assert set(cards) == EVERY_CARD

            for name, (sql, _params) in client.queries().items():
                if name == "batch_window_url":
                    assert re.search(r"\bstatus\s*=\s*200\b", sql) is None, (
                        f"batch_window_url must not emit bare `status = 200` (use_cf={use_cf}): {sql}"
                    )
                    expected_status = (
                        "toInt32OrNull(`_cf_status`) = 200"
                        if use_cf
                        else "toInt32OrNull(custom_fields['status']) = 200"
                    )
                    assert expected_status in sql, (
                        f"batch_window_url missing `{expected_status}` (use_cf={use_cf}): {sql}"
                    )

                for match in subquery_re.finditer(sql):
                    table = match.group("table")
                    proj_raw = match.group("proj")
                    # Take the innermost SELECT if another SELECT preceded an outer subquery.
                    if "SELECT" in proj_raw.upper():
                        proj_raw = re.split(r"\bSELECT\b", proj_raw, flags=re.IGNORECASE)[-1]
                    tail_raw = _split_top_level_select(match.group("tail"))
                    proj_clean = _strip_sql_noise(proj_raw)
                    tail_clean = _strip_sql_noise(tail_raw)
                    aliases = set(re.findall(r"\bAS\s+([a-zA-Z_][a-zA-Z0-9_]*)\b", proj_clean, re.IGNORECASE))
                    proj_exprs = re.sub(r"\bAS\s+[a-zA-Z_][a-zA-Z0-9_]*\b", "", proj_clean, flags=re.IGNORECASE)
                    tail_no_sub = re.sub(r"\(\s*SELECT\b.*", "", tail_clean, flags=re.IGNORECASE | re.DOTALL)
                    words = set(re.findall(r"\b([a-z_][a-z0-9_]*)\b", f"{proj_exprs} {tail_no_sub}"))
                    allowed = request_facts_physical if table == "request_facts" else rollup_physical
                    bad = sorted((words & logical_only_columns) - allowed - aliases)
                    assert not bad, f"{name} ({table}, use_cf={use_cf}) references unprojected columns {bad}: {sql}"
