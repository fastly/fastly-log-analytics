from __future__ import annotations

import json
import re
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from backend.core.clickhouse.params import _parameter
from backend.high_scale.capture import ALL_CAPTURED, capture_mask, insight_capture_mask
from backend.high_scale.insights import batches, evaluator, sql_queries
from backend.high_scale.insights.rollup import ROLLUP_SHAPES
from backend.high_scale.sampling import weight_clickhouse_counts
from backend.models.analytics import InsightsRequest
from backend.repositories.insights import registry
from tests.high_scale._ch_test_helpers import ALL_FIELDS

pytestmark = pytest.mark.no_postgres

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
                "captured": ALL_CAPTURED,
                "insight_mask": insight_capture_mask(ALL_FIELDS),
            }
            if self._with_rollup and "groupArray(hour)" in sql:
                hours = self._hours(params["baseline_start"], params["window_end"])
                row |= {"hours": hours, "hour_rows": [10] * len(hours), "hour_checksums": [str(h * 7) for h in hours]}
            return [row]
        if name == "rollup_coverage" and self._with_rollup:
            hours = self._hours(params["coverage_start"], params["coverage_end"] - timedelta(seconds=1))
            return [
                {"shape": shape, "hour": str(h), "row_count": "10", "batch_checksum": str(h * 7)}
                for shape in ROLLUP_SHAPES
                for h in hours
            ]
        if name == "new_probe_urls_window":
            return [{"url": "/.env"}]
        if name == "new_probe_urls_prior":
            return []
        if name in ("error_spikes_window", "error_spikes_window_qual"):
            return [{"url": "/err"}]
        if name == "crawler_disparity_referral_matches":
            return [{"_k": "ref", "val": "https://gptbot.example/"}]
        if name == "batch_latency_dim_window":
            return self._rows.get("batch_latency_dim", [])
        if name == "batch_latency_dim_baseline":
            return self._rows.get("batch_latency_dim", [])
        if name in ("batch_geo_window", "batch_geo_baseline"):
            return self._rows.get("batch_geo", [])
        if name == "batch_url_cache_window":
            return [
                {
                    "url": r["url"],
                    "c_w_hit": float(r.get("c_w_rate") or 0.0) * float(r.get("c_w_total") or 0.0),
                    "c_w_total": r.get("c_w_total", 0),
                    "p_w_pass": float(r.get("p_w_rate") or 0.0) * float(r.get("p_w_total") or 0.0),
                    "p_w_total": r.get("p_w_total", 0),
                }
                if "c_w_hit" not in r
                else r
                for r in self._rows.get("batch_url_cache", [])
            ]
        if name == "batch_url_cache_baseline":
            return [
                {
                    "url": r["url"],
                    "c_b_hit": float(r.get("c_b_rate") or 0.0) * float(r.get("c_b_total") or 0.0),
                    "c_b_total": r.get("c_b_total", 0),
                    "p_b_pass": float(r.get("p_b_rate") or 0.0) * float(r.get("p_b_total") or 0.0),
                    "p_b_total": r.get("p_b_total", 0),
                }
                if "c_b_hit" not in r
                else r
                for r in self._rows.get("batch_url_cache", [])
            ]
        if name.startswith("group_"):
            fused_lat_url = "if(dim = 3, 'batch_url_perf_candidates', 'batch_latency_dim_window') AS _q" in sql
            matches = list(
                re.finditer(
                    r"SELECT '(\w+)' AS _q, formatRow\('JSONEachRow', \*\) AS _r FROM \((.*?)\)(?= UNION ALL SELECT '|$)",
                    sql,
                    re.DOTALL,
                )
            )
            tags = [m.group(1) for m in matches]
            if fused_lat_url:
                tags.extend(["batch_latency_dim_window", "batch_url_perf_candidates"])
            if any(tag in self._fail for tag in tags):
                raise RuntimeError(f"boom:{name}")
            out_g: list[dict[str, Any]] = []
            has_override = type(self).execute is not _BatchFakeClient.execute
            if fused_lat_url:
                for tag in ("batch_latency_dim_window", "batch_url_perf_candidates"):
                    if has_override:
                        saved_calls = list(self.calls)
                        try:
                            rows_g = self.execute(f"/* insight:{tag} */ {sql}", params)
                        finally:
                            self.calls = saved_calls
                    elif tag.endswith("_candidates"):
                        rows_g = self._candidate_rows(tag.removesuffix("_candidates"))
                    else:
                        rows_g = self._rows.get("batch_latency_dim", [])
                    for row in rows_g:
                        out_g.append({"_q": tag, "_r": json.dumps(row)})
            for m in matches:
                tag, branch_sql = m.group(1), m.group(2)
                if has_override:
                    saved_calls = list(self.calls)
                    try:
                        rows_g = self.execute(f"/* insight:{tag} */ {branch_sql}", params)
                    finally:
                        self.calls = saved_calls
                elif tag.endswith("_candidates"):
                    rows_g = self._candidate_rows(tag.removesuffix("_candidates"))
                elif tag == "batch_latency_dim_window":
                    rows_g = self._rows.get("batch_latency_dim", [])
                else:
                    rows_g = self._rows.get(tag, [])
                for row in rows_g:
                    out_g.append({"_q": tag, "_r": json.dumps(row)})
            return out_g
        if name.endswith("_candidates"):
            return self._candidate_rows(name.removesuffix("_candidates"))
        if name == "compression_snapshot" and name not in self._rows:
            return [
                {
                    "proof": 1,
                    "url": "",
                    "scanned": 100,
                    "missing_encoding": 0,
                    "invalid_values": 0,
                    "invalid_sampling": 0,
                    "min_sample_prob": 1.0,
                    "w_total": 0.0,
                    "b_total": 0.0,
                    "w_rate": None,
                    "b_rate": None,
                }
            ]
        return self._rows.get(name, [])

    def _candidate_rows(self, base: str) -> list[dict[str, Any]]:
        if base in self._fail:
            raise RuntimeError(f"boom:{base}_candidates")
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
        if base == "batch_window_url":
            return [
                {
                    **row,
                    "tl_cand": 1 if int(row.get("tl_total") or 0) > 0 else 0,
                    "img_cand": 1 if int(row.get("img_bytes") or 0) > 0 else 0,
                }
                for row in base_rows
            ]
        if base == "batch_origin_perf":
            return [{"ok": 1}] if base_rows else []
        return [{"k": row.get("ip") or row.get("url") or "cand"} for row in base_rows]

    def queries(self) -> dict[str, tuple[str, dict[str, Any]]]:
        out: dict[str, tuple[str, dict[str, Any]]] = {}
        for sql, params in self.calls:
            if "/* hs_network:window_rows */" in sql or "/* hs_network:window_rows_plan */" in sql:
                continue
            name = re.search(r"/\* insight:(\w+) \*/", sql).group(1)  # type: ignore[union-attr]
            out[name] = (sql, params)
            if name.startswith("group_"):
                if "if(dim = 3, 'batch_url_perf_candidates', 'batch_latency_dim_window') AS _q" in sql:
                    fused_branch = sql.split(" UNION ALL SELECT '", 1)[0]
                    out["batch_url_perf_candidates"] = (
                        f"/* insight:batch_url_perf_candidates */ {fused_branch}",
                        params,
                    )
                    out["batch_latency_dim_window"] = (f"/* insight:batch_latency_dim_window */ {fused_branch}", params)
                for match in re.finditer(
                    r"SELECT '(\w+)' AS _q, formatRow\('JSONEachRow', \*\) AS _r FROM \((.*?)\)(?= UNION ALL SELECT '|$)",
                    sql,
                    re.DOTALL,
                ):
                    out[match.group(1)] = (f"/* insight:{match.group(1)} */ {match.group(2)}", params)
        return out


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
    assert sql.count("toInt32OrNull(custom_fields['status'])") == 1
    assert "isNull(toInt32OrNull(custom_fields['status']) AS _st)" in sql and "_st <= 0" in sql
    assert "EXISTS" not in sql
    assert "sum(h_win_invalid_status) AS window_invalid_status" in sql
    assert "sum(h_invalid_status - h_win_invalid_status) AS baseline_invalid_status" in sql
    assert "event_timestamp >= {window_start:DateTime64(3)}" in sql
    assert "error_spikes" not in client.queries()


def test_uncaptured_history_cannot_report_new_traffic_or_a_clean_baseline(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("backend.core.fos_client.get_asn_names", lambda *_: {})

    class MissingSources(_BatchFakeClient):
        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            rows = super().execute(sql, params)
            if "/* insight:history */" in sql:
                rows[0].update(captured=0, window_captured=ALL_CAPTURED)
            return rows

    client = MissingSources(
        {
            "batch_geo": [
                dict(g_city=1, country="US", w_cnt=5, b_cnt=0),
                dict(g_city=0, city="Denver", region="CO", country="US", w_cnt=5, b_cnt=0),
            ],
            "batch_asn": [dict(asn=64500, w_cnt=25, b_cnt=0)],
        }
    )
    cards = _cards(_run(client))
    for name in (
        "new_country_traffic",
        "new_city_traffic",
        "new_asn_traffic",
        "origin_latency_spike",
        "timeout_split",
        "region_latency",
        "network_asn_health",
        "crawler_disparity",
        "error_spikes",
        "latency_regression",
    ):
        assert cards[name]["severity"] == "info" and cards[name]["items"] == []
        assert cards[name]["not_evaluated"] == {"reason": "source_coverage"}
    assert cards["tail_latency"]["severity"] == "clean"
    assert "batch_geo" not in client.queries()
    assert "batch_origin_perf_candidates" not in client.queries()
    assert "groupBitAnd(capture_v1)" in client.queries()["history"][0]


def test_beacon_mode_uses_smaller_tied_gap_without_rescanning_per_distinct_gap() -> None:
    from chdb.session import Session

    from tests.high_scale._ch_test_helpers import EmbeddedInsightClient
    from tests.high_scale.test_schema import SERVICE, _Fixture

    start = datetime(2025, 1, 9, tzinfo=UTC)
    fx = _Fixture()
    rows = [
        fx.request(start + timedelta(seconds=s), ua="Browser", ja4="fp")
        for s in (0, 6, 11, 17, 22, 28, 33, 39, 44, 50, 55, 61, 66)
    ]
    rows.extend(
        fx.request(start + timedelta(seconds=s), ip="203.0.113.2", ua="Browser", ja4="fp2")
        for s in (0, 5, 11, 17, 23, 29, 35, 41, 47, 53, 59, 65, 71)
    )
    fx.insert("request_facts", "request", rows)
    batch, _ = batches._build_beaconing(
        {"repeated_patterns", "repeated_patterns_fp"}, present={"ja4"}, rollup_span=None, filter_clause=""
    )
    params = {
        "service_id": SERVICE,
        "window_start": start,
        "window_end": start + timedelta(hours=1),
        "bot_ua_regex": "Bot",
    }
    with Session() as db:
        db.query("SET session_timezone='UTC'; SET date_time_input_format='best_effort'; SET max_threads=1")
        db.query(fx.seed)
        client = EmbeddedInsightClient(db)
        for sql, entity, expected in (
            (batch, "entity", {"203.0.113.1": 5, "203.0.113.2": 6, "fp": 5, "fp2": 6}),
            (
                sql_queries._base_sql(sql_queries.DETECTIONS["repeated_patterns"], "repeated_patterns"),
                "ip",
                {"203.0.113.1": 5, "203.0.113.2": 6},
            ),
        ):
            result = client.execute(sql, params)
            assert {row[entity]: int(row["mode_gap"]) for row in result} == expected
            assert all(float(row["modal_frac"]) == 1 for row in result)
            assert "countEqual(gaps_arr" not in sql


def test_window_only_checks_use_window_evidence_even_without_baseline() -> None:
    class RecentClient(_BatchFakeClient):
        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            rows = super().execute(sql, params)
            if "/* insight:history */" in sql:
                assert params
                rows[0].update(
                    earliest=params["window_start"],
                    captured=0,
                    window_captured=ALL_CAPTURED ^ capture_mask("ua"),
                )
            return rows

    client = RecentClient()
    cards = _cards(_run(client))
    assert cards["tail_latency"]["severity"] == "clean"
    for name in ("image_optimization_opportunities", "repeated_patterns", "repeated_patterns_fp"):
        assert cards[name]["not_evaluated"] == {"reason": "source_coverage"}
    assert "Requires 168h" in cards["latency_regression"]["summary"]
    assert "fields" not in client.queries()


def test_missing_fingerprint_does_not_mix_cross_period_sources() -> None:
    class Fingerprints(_BatchFakeClient):
        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            rows = super().execute(sql, params)
            if "/* insight:history */" in sql:
                rows[0].update(
                    insight_mask=insight_capture_mask(set(ALL_FIELDS) - {"ja3", "ja4"}),
                    window_captured=ALL_CAPTURED,
                    window_mask=insight_capture_mask(set(ALL_FIELDS) - {"ja4"}),
                )
            return rows

    client = Fingerprints()
    cards = _cards(_run(client))
    assert cards["botnet_grouping"]["not_evaluated"] == {"reason": "source_coverage"}
    assert cards["residential_fingerprint_dispersion"]["not_evaluated"] == {"reason": "source_coverage"}
    assert cards["repeated_patterns_fp"]["severity"] == "clean"
    for marker in ("batch_beaconing", "impossible_distance"):
        sql = client.queries()[marker][0]
        assert "custom_fields['ja3']" in sql and "custom_fields['ja4']" not in sql


def test_disabled_grouping_keys_do_not_reuse_stored_history(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: set(ALL_FIELDS) - {"region", "url"})
    cards = _cards(_run(_BatchFakeClient()))
    for name in ("new_city_traffic", "origin_retries", "origin_latency_spike", "cache_ttl_mismatch"):
        assert cards[name]["not_evaluated"] == {"reason": "source_coverage"}
    assert cards["new_country_traffic"]["severity"] == "clean"


def test_window_rows_alone_cannot_prove_an_equal_length_baseline() -> None:
    class WindowOnly(_BatchFakeClient):
        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            rows = super().execute(sql, params)
            if "/* insight:history */" in sql:
                assert params
                rows[0]["earliest"] = params["window_start"]
            return rows

    client = WindowOnly()
    cards = _cards(_run(client, baseline=24))
    assert "Requires 24h" in cards["new_country_traffic"]["summary"]
    assert cards["new_country_traffic"]["not_evaluated"] == {"reason": "source_coverage"}
    assert cards["tail_latency"]["severity"] == "clean"


def test_mixed_origin_capture_does_not_contaminate_complete_region_latency() -> None:
    class PartialOrigin(_BatchFakeClient):
        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            rows = super().execute(sql, params)
            if "/* insight:history */" in sql:
                rows[0]["captured"] = ALL_CAPTURED ^ capture_mask("ottfb")
            return rows

    region = dict(
        g_pop=1,
        g_reg=0,
        g_city=1,
        server_region="US-West",
        w_p95=400,
        b_p95=100,
        w_total=30,
        b_total=100,
        ottfb_p95=250,
    )
    cards = _cards(_run(PartialOrigin({"batch_latency_dim": [region]})))
    assert cards["origin_latency_spike"]["not_evaluated"] == {"reason": "source_coverage"}
    assert cards["timeout_split"]["not_evaluated"] == {"reason": "source_coverage"}
    assert cards["region_latency"]["items"][0]["meta"].get("ottfb_p95_ms") is None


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
    # Includes settled_hours + baseline + window rollup_repair_markers/coverage pre-checks and 2-phase new_probe_urls.
    assert len(client.calls) <= 25, f"Expected <= 25 ClickHouse queries, got {len(client.calls)}: {list(queries)}"
    assert {name for name, _ in evaluator._MULTIPLEX_GROUPS} == {
        "group_fact_window",
        "group_fact_baseline",
        "group_candidates",
    }
    assert evaluator._MAX_WORKERS == 2
    assert evaluator._BACKGROUND_MAX_WORKERS == 2
    assert evaluator._COLD_POOL._max_workers == 1


def test_rollup_groups_are_not_fused_when_falling_back_to_raw_facts() -> None:
    client = _BatchFakeClient(with_rollup=False)
    _run(client)
    queries = client.queries()
    assert "group_rollup_batches" not in queries
    assert "group_rollup_standalone" not in queries
    assert {"batch_misc", "batch_geo_window", "batch_asn", "batch_url_cache_window"} <= set(queries)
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
    url_pre, url_where = url_sql.split(" PREWHERE ", 1)[1].split(" WHERE ", 1)
    assert "custom_fields['elapsed'] != ''" in url_pre
    assert "cand_url" not in url_pre
    assert "url IN JSONExtract({cand_url_0:String}, 'Array(String)')" in url_where
    assert "IN (SELECT url FROM" not in url_sql
    assert json.loads(url_params["cand_url_0"]) == ["/api/a", "/api/b"]

    ip_out_sql, ip_out_params = few_q["batch_ip_outlier"]
    ip_out_pre = re.search(r"\bPREWHERE\b(.*?)WHERE .*?\(\(custom_fields\['req_header_bytes'\]", ip_out_sql)
    assert ip_out_pre and "client_ip IN JSONExtract({cand_ip_0:String}, 'Array(String)')" in ip_out_pre.group(1)
    assert "batch_id" not in ip_out_pre.group(1)
    assert "IN (SELECT client_ip" not in ip_out_sql
    assert json.loads(ip_out_params["cand_ip_0"]) == ["198.51.100.1"]

    ip_abuse_sql, ip_abuse_params = few_q["batch_ip_abuse"]
    ip_abuse_pre = re.search(r"\bPREWHERE\b(.*?)WHERE .*?\(\(?client_ip != ''", ip_abuse_sql)
    assert ip_abuse_pre and "client_ip IN JSONExtract({cand_ip_0:String}, 'Array(String)')" in ip_abuse_pre.group(1)
    assert "batch_id" not in ip_abuse_pre.group(1)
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
    client = _BatchFakeClient(
        {
            "batch_geo": [
                {"g_city": 1, "country": "ZZ", "city": "", "region": "", "w_cnt": 5, "b_cnt": 0, "w_err": 0, "b_err": 0}
            ],
            "batch_url_cache": [{"url": "/a", "c_w_hit": 0, "c_w_total": 10, "p_w_pass": 0, "p_w_total": 10}],
        },
        with_rollup=True,
    )
    _run(client)
    queries = client.queries()
    assert "group_rollup_batches" not in queries
    for batch_name, shape in {
        "batch_misc": "misc",
        "batch_geo_baseline": "geo",
        "batch_asn": "asn",
        "batch_url_cache_baseline": "url_cache",
    }.items():
        assert batch_name in queries
        sql, params = queries[batch_name]
        assert f"shape = '{shape}'" in sql
        assert "FROM request_insight_hourly" in sql
        assert "svc-ch-test" not in sql
        assert all(name in params for name in re.findall(r"\{(\w+):", sql))
    for win_name in ("batch_geo_window", "batch_url_cache_window"):
        assert win_name in queries
        sql, params = queries[win_name]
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
    client = _BatchFakeClient(fail={"batch_url_cache_window"})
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


def test_cache_ttl_batch_uses_raw_averages_for_eligibility() -> None:
    base = {"ttl_cnt": 10, "ttl_avg_raw": 60.0, "ttl_hits_raw": 1.0, "ttl_avg": 60.0, "ttl_hits": 1.0, "ttl_age": 10.0}
    rows = [
        {**base, "url": "/ttl", "ttl_avg_raw": 60.4},
        {**base, "url": "/hits", "ttl_avg_raw": 61.0, "ttl_hits_raw": 1.99, "ttl_avg": 61.0, "ttl_hits": 2.0},
        {**base, "url": "/threshold"},
    ]
    result = batches._extract_window_url(rows, {"cache_ttl_mismatch"}, window_hours=1, baseline_hours=1)
    assert result["cache_ttl_mismatch"] == [
        ("/hits", 61.0, 2.0, 10.0, 10),
        ("/ttl", 60.0, 1.0, 10.0, 10),
    ]


def test_cache_ttl_batch_ranks_by_raw_ttl_before_limiting() -> None:
    base = {"ttl_cnt": 10, "ttl_hits_raw": 1.0, "ttl_avg": 100.0, "ttl_hits": 1.0, "ttl_age": 10.0}
    rows = [{**base, "url": f"/{i}", "ttl_avg_raw": 100 + i / 100} for i in range(22)]
    result = batches._extract_window_url(rows, {"cache_ttl_mismatch"}, window_hours=1, baseline_hours=1)
    assert [row[0] for row in result["cache_ttl_mismatch"]] == [f"/{i}" for i in range(21, 1, -1)]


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
                "ttl_avg_raw": 600.0,
                "ttl_hits_raw": 0.5,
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
            }
        ],
        "compression_snapshot": [
            {
                "proof": 1,
                "url": "",
                "scanned": 130,
                "missing_encoding": 0,
                "invalid_values": 0,
                "invalid_sampling": 0,
                "min_sample_prob": 1.0,
                "w_total": 0.0,
                "b_total": 0.0,
                "w_rate": None,
                "b_rate": None,
            },
            {
                "proof": 0,
                "url": "/api/feed.json",
                "scanned": 130,
                "missing_encoding": 0,
                "invalid_values": 0,
                "invalid_sampling": 0,
                "min_sample_prob": 1.0,
                "w_total": 30.0,
                "b_total": 100.0,
                "w_rate": 0.9,
                "b_rate": 0.05,
            },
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
            elif name == "group_fact_window" and not non_rollup_started.is_set():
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
    from backend.high_scale.insights.sql_queries import _base_sql, impossible_distance, split_visible_fact_clauses

    pops = {"SJC": (37.36, -121.93), "BAD95": (95.0, 0.0), "BADNAN": (float("nan"), 0.0)}
    det_edge = impossible_distance(pops, "ja4", edge_only=True)
    assert det_edge.prewhere
    assert "{window_start" not in det_edge.prewhere and "{window_end" not in det_edge.prewhere
    assert "lower(" not in det_edge.prewhere
    assert "lower(" not in det_edge.row_filter

    pk_v1, fence_v1 = split_visible_fact_clauses("request", table="request_facts")
    sql_plain = _base_sql(det_edge, "impossible_distance")
    pre_plain = re.search(r"FROM request_facts PREWHERE (.*?) WHERE (.*?)\)\s*,\s*grouped AS", sql_plain)
    assert pre_plain, sql_plain
    pre_clause, where_clause = pre_plain.group(1), pre_plain.group(2)
    assert pre_clause.startswith(pk_v1)
    assert "batch_id" not in pre_clause and "high_scale_batch_publications" not in pre_clause
    assert fence_v1 in where_clause
    assert (
        pre_clause.index("service_id={service_id:String}")
        < pre_clause.index("event_timestamp >= {window_start:DateTime64(3)}")
        < pre_clause.index("event_timestamp < {window_end:DateTime64(3)}")
        < pre_clause.index("custom_fields['edge'] IN ('1', 'true', 'True', 'TRUE')")
    )
    assert "custom_fields['ja4'] != ''" in pre_clause
    assert "custom_fields['pop'] IN ('SJC')" in pre_clause
    assert "BAD95" not in pre_clause and "BADNAN" not in pre_clause
    assert "custom_fields['tcp_rtt'] != ''" in pre_clause
    assert "custom_fields['lat'] != ''" in pre_clause
    assert "custom_fields['lon'] != ''" in pre_clause
    assert "(toFloat64OrNull(custom_fields['tcp_rtt']) AS _tcp_rtt) > 0 AND _tcp_rtt <= 100100" in pre_clause
    assert "toFloat64OrNull(custom_fields['lat']) BETWEEN -90 AND 90" in pre_clause
    assert "toFloat64OrNull(custom_fields['lon']) BETWEEN -180 AND 180" in pre_clause
    assert pre_clause.count("toFloat64OrNull(") == 3
    assert "`_cf_" not in sql_plain

    sql_cf = _base_sql(det_edge, "impossible_distance", use_cf=True)
    assert "custom_fields[" not in sql_cf
    pre_cf = re.search(r"FROM request_facts PREWHERE (.*?) WHERE ", sql_cf)
    assert pre_cf, sql_cf
    for col in ("`_cf_edge`", "`_cf_ja4`", "`_cf_pop`", "`_cf_tcp_rtt`", "`_cf_lat`", "`_cf_lon`"):
        assert col in pre_cf.group(1)
    assert "`_cf_pop` IN ('SJC')" in pre_cf.group(1)
    assert "(toFloat64OrNull(`_cf_tcp_rtt`) AS _tcp_rtt) > 0 AND _tcp_rtt <= 100100" in pre_cf.group(1)
    assert "toFloat64OrNull(`_cf_lat`) BETWEEN -90 AND 90" in pre_cf.group(1)
    assert "toFloat64OrNull(`_cf_lon`) BETWEEN -180 AND 180" in pre_cf.group(1)
    assert pre_cf.group(1).count("toFloat64OrNull(") == 3
    for col in ("`_cf_pop`", "`_cf_city`", "`_cf_ja4`", "`_cf_edge`"):
        assert col in sql_cf

    pk_v2, fence_v2 = split_visible_fact_clauses("request", table="request_facts_v2")
    sql_v2 = _base_sql(det_edge, "impossible_distance", use_cf=True, table="request_facts_v2")
    pre_v2_m = re.search(r"FROM request_facts_v2 PREWHERE (.*?) WHERE (.*?)\)\s*,\s*grouped AS", sql_v2)
    assert pre_v2_m, sql_v2
    pre_v2, where_v2 = pre_v2_m.group(1), pre_v2_m.group(2)
    assert pre_v2.startswith(pk_v2)
    assert "batch_id" not in pre_v2 and "high_scale_batch_publications" not in pre_v2
    assert fence_v2 == where_v2
    assert "isNotNull(`_cf_tcp_rtt`)" not in pre_v2
    assert "isNotNull(`_cf_lat`)" not in pre_v2
    assert "isNotNull(`_cf_lon`)" not in pre_v2
    assert "`_cf_edge` = 1" in pre_v2
    assert "`_cf_pop` IN ('SJC')" in pre_v2
    assert "`_cf_tcp_rtt` > 0 AND `_cf_tcp_rtt` <= 100100" in pre_v2
    assert "`_cf_lat` BETWEEN -90 AND 90" in pre_v2
    assert "`_cf_lon` BETWEEN -180 AND 180" in pre_v2
    assert "multiIf" not in where_v2

    det_all_bad = impossible_distance({"BAD95": (95.0, 0.0), "BADNAN": (float("nan"), 0.0)}, "ja4", edge_only=True)
    assert "0 = 1" in det_all_bad.prewhere

    det_no_edge = impossible_distance(pops, "ja3", edge_only=False)
    assert "edge" not in det_no_edge.prewhere
    assert "custom_fields['ja3'] != ''" in det_no_edge.prewhere


@pytest.mark.parametrize("use_v2", [False, True], ids=["v1", "v2"])
@pytest.mark.parametrize("edge_only", [True, False], ids=["edge", "all"])
@pytest.mark.parametrize("analyzer", [0, 1], ids=["an0", "an1"])
def test_r73_impossible_distance_pk_prewhere_and_bounds_chdb_parity(
    use_v2: bool, edge_only: bool, analyzer: int
) -> None:
    import json

    from chdb.session import Session

    from backend.high_scale.insights.sql_queries import _base_sql, impossible_distance

    table = "request_facts_v2" if use_v2 else "request_facts"
    w_start = datetime(2026, 12, 30, 10, 0, tzinfo=UTC)
    w_end = w_start + timedelta(hours=1)
    b_vis = "11111111-1111-1111-1111-111111111111"
    b_pend = "22222222-2222-2222-2222-222222222222"
    pops = {
        "SJC": (37.36, -121.93),
        "NP": (90.0, 0.0),
        "SP": (-90.0, -180.0),
        "BAD95": (95.0, 0.0),
        "BADNAN": (float("nan"), 0.0),
    }
    det = impossible_distance(pops, "ja4", edge_only=edge_only)
    new_sql = _base_sql(
        det,
        "impossible_distance",
        use_cf=use_v2,
        window_hours=1.0,
        window_start=w_start,
        window_end=w_end,
        weight_counts=True,
        table=table,
    )
    lat_expr = "`_cf_lat`" if use_v2 else "toFloat64OrNull(custom_fields['lat'])"
    lon_expr = "`_cf_lon`" if use_v2 else "toFloat64OrNull(custom_fields['lon'])"
    rtt_expr = "toFloat64(`_cf_tcp_rtt`)" if use_v2 else "toFloat64OrNull(custom_fields['tcp_rtt'])"
    pop_expr = "`_cf_pop`" if use_v2 else "custom_fields['pop']"
    fp_expr = "`_cf_ja4`" if use_v2 else "custom_fields['ja4']"
    edge_filter = (
        (" AND `_cf_edge` = 1" if use_v2 else " AND custom_fields['edge'] IN ('1', 'true', 'True', 'TRUE')")
        if edge_only
        else ""
    )
    vis_filter = "" if use_v2 else " AND publication_state='visible'"
    ref_sql = (
        f"WITH base AS (SELECT {fp_expr} AS fp, {pop_expr} AS pop, {lat_expr} AS lat, {lon_expr} AS lon, "
        f"{rtt_expr} AS tcp_rtt FROM {table} "
        f"WHERE service_id={{service_id:String}}{vis_filter} "
        "AND batch_id IN (SELECT batch_id FROM high_scale_batch_publications "
        "WHERE service_id={service_id:String} AND domain='request' AND publication_state='visible') "
        "AND event_timestamp >= {window_start:DateTime64(3)} AND event_timestamp < {window_end:DateTime64(3)} "
        "AND lat IS NOT NULL AND lon IS NOT NULL AND lat BETWEEN -90 AND 90 AND lon BETWEEN -180 AND 180 "
        f"AND tcp_rtt IS NOT NULL AND tcp_rtt > 0 AND tcp_rtt <= 100100 AND fp != ''{edge_filter}), "
        "wp AS (SELECT fp, pop, lat, lon, tcp_rtt, "
        "transform(pop, ['BAD95', 'BADNAN', 'NP', 'SJC', 'SP'], [95.0, nan, 90.0, 37.36, -90.0], 999.0) AS pop_lat, "
        "transform(pop, ['BAD95', 'BADNAN', 'NP', 'SJC', 'SP'], [0.0, 0.0, 0.0, -121.93, -180.0], 999.0) AS pop_lon, "
        "round((tcp_rtt / 2.0 / 1e6) * 200000 * 2, 1) AS max_km FROM base WHERE pop_lat <= 90.0), "
        "d AS (SELECT fp, max_km, round(2 * 6371 * asin(sqrt("
        "pow(sin(radians(lat - pop_lat) / 2), 2) + cos(radians(lat)) * cos(radians(pop_lat)) "
        "* pow(sin(radians(lon - pop_lon) / 2), 2))), 1) AS distance_km FROM wp) "
        "SELECT fp, count() AS hits FROM d WHERE distance_km > max_km GROUP BY fp HAVING hits >= 2 ORDER BY fp"
    )

    with Session() as db:
        db.query(f"SET session_timezone='UTC'; SET max_threads=1; SET enable_analyzer={analyzer}")
        db.query(
            "CREATE TABLE high_scale_batch_publications ("
            "service_id String, domain String, generation UInt64, batch_id UUID, "
            "publication_state String, manifest_version UInt64"
            ") ENGINE = MergeTree() ORDER BY (service_id, domain, generation, batch_id)"
        )
        db.query(
            "INSERT INTO high_scale_batch_publications VALUES "
            f"('svc1', 'request', 1, '{b_vis}', 'visible', 1), ('svc1', 'request', 1, '{b_pend}', 'pending', 1)"
        )
        if use_v2:
            db.query(
                "CREATE TABLE request_facts_v2 ("
                "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
                "client_ip Nullable(IPv6), country LowCardinality(String), custom_fields Map(String, String), "
                "`_cf_edge` Nullable(UInt8), `_cf_tcp_rtt` Nullable(UInt32), `_cf_lat` Nullable(Float64), "
                "`_cf_lon` Nullable(Float64), `_cf_sample_prob` Nullable(Float64), `_cf_ja4` LowCardinality(String), "
                "`_cf_pop` LowCardinality(String), `_cf_city` LowCardinality(String)"
                ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)"
            )
        else:
            db.query(
                "CREATE TABLE request_facts ("
                "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
                "publication_state Enum8('pending'=1, 'visible'=2), client_ip String, "
                "country LowCardinality(String), custom_fields Map(String, String)"
                ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)"
            )

        rows: list[str] = []
        sec = 0

        def _add(
            fp: str,
            pop: str,
            lat: str | None,
            lon: str | None,
            rtt: str | None,
            edge: str | None,
            *,
            bid: str = b_vis,
            svc: str = "svc1",
            ts_off: int = 0,
        ) -> None:
            nonlocal sec
            for _ in range(2):
                ts = (w_start + timedelta(seconds=ts_off + sec)).strftime("%Y-%m-%d %H:%M:%S.000")
                sec += 1
                if use_v2:
                    e2 = "1" if edge in ("1", "true", "True", "TRUE") else ("0" if edge in ("0", "false") else "NULL")

                    def _f2(v: str | None) -> str:
                        if v is None or v == "":
                            return "NULL"
                        if v in ("NaN", "inf", "-inf"):
                            return "nan" if v == "NaN" else v
                        try:
                            float(v)
                            return v
                        except ValueError:
                            return "NULL"

                    r2 = rtt if (rtt is not None and rtt.isdigit()) else "NULL"
                    rows.append(
                        f"('{svc}', '{ts}', '{bid}', toIPv6('::ffff:203.0.113.5'), 'GB', map(), "
                        f"{e2}, {r2}, {_f2(lat)}, {_f2(lon)}, NULL, '{fp}', '{pop}', 'C')"
                    )
                else:
                    pub = "visible" if bid == b_vis else "pending"
                    cf = [f"'ja4', '{fp}'", f"'pop', '{pop}'", "'city', 'C'"]
                    if lat is not None:
                        cf.append(f"'lat', '{lat}'")
                    if lon is not None:
                        cf.append(f"'lon', '{lon}'")
                    if rtt is not None:
                        cf.append(f"'tcp_rtt', '{rtt}'")
                    if edge is not None:
                        cf.append(f"'edge', '{edge}'")
                    rows.append(f"('{svc}', '{ts}', '{bid}', '{pub}', '203.0.113.5', 'GB', map({', '.join(cf)}))")

        _add("ok_edge", "SJC", "51.5", "-0.1", "1000", "1")
        _add("shield_0", "SJC", "51.5", "-0.1", "1000", "0")
        _add("edge_null", "SJC", "51.5", "-0.1", "1000", None)
        _add("lat_np", "SJC", "90.0", "180.0", "1000", "1")
        _add("lat_sp", "SJC", "-90.0", "-180.0", "1000", "1")
        _add("lat_hi", "SJC", "90.0001", "0.0", "1000", "1")
        _add("lon_lo", "SJC", "0.0", "-180.0001", "1000", "1")
        _add("lat_nan", "SJC", "NaN", "0.0", "1000", "1")
        _add("lon_inf", "SJC", "0.0", "inf", "1000", "1")
        _add("lat_null", "SJC", None, "0.0", "1000", "1")
        _add("rtt_null", "SJC", "51.5", "-0.1", None, "1")
        _add("rtt_zero", "SJC", "51.5", "-0.1", "0", "1")
        _add("rtt_over", "SJC", "51.5", "-0.1", "100101", "1")
        _add("pop_np", "NP", "-37.0", "0.0", "1000", "1")
        _add("pop_sp", "SP", "37.0", "0.0", "1000", "1")
        _add("pop_bad95", "BAD95", "0.0", "0.0", "1000", "1")
        _add("pop_badnan", "BADNAN", "0.0", "0.0", "1000", "1")
        _add("pop_unk", "UNK", "51.5", "-0.1", "1000", "1")
        _add("pop_empty", "", "51.5", "-0.1", "1000", "1")
        _add("pend_batch", "SJC", "51.5", "-0.1", "1000", "1", bid=b_pend)
        _add("other_svc", "SJC", "51.5", "-0.1", "1000", "1", svc="svc2")
        _add("outside_win", "SJC", "51.5", "-0.1", "1000", "1", ts_off=-7200)
        db.query(f"INSERT INTO {table} VALUES " + ", ".join(rows))

        bound = {
            "service_id": "svc1",
            "window_start": f"{w_start.timestamp():.3f}",
            "window_end": f"{w_end.timestamp():.3f}",
        }
        got = {
            (r["fp"], int(float(r["hits"]))) for r in json.loads(str(db.query(new_sql, "JSON", params=bound)))["data"]
        }
        ref = {
            (r["fp"], int(float(r["hits"]))) for r in json.loads(str(db.query(ref_sql, "JSON", params=bound)))["data"]
        }
        assert got == ref
        expected_fps = {"ok_edge", "lat_np", "lat_sp", "pop_np", "pop_sp"}
        if not edge_only:
            expected_fps |= {"shield_0", "edge_null"}
        assert {fp for fp, _ in got} == expected_fps

        plan = str(db.query(f"EXPLAIN actions=1 {new_sql}", "TabSeparated", params=bound)).replace("\\'", "'")
        pre_lines = [ln for ln in plan.splitlines() if "Prewhere filter column:" in ln]
        assert any(
            "service_id = 'svc1'" in ln and "event_timestamp >=" in ln and "batch_id" not in ln for ln in pre_lines
        )
        assert any("IN ('NP', 'SJC', 'SP')" in ln for ln in pre_lines)

        bad_det = impossible_distance({"BAD95": (95.0, 0.0), "BADNAN": (float("nan"), 0.0)}, "ja4", edge_only=edge_only)
        bad_sql = _base_sql(
            bad_det,
            "impossible_distance",
            use_cf=use_v2,
            window_hours=1.0,
            window_start=w_start,
            window_end=w_end,
            weight_counts=True,
            table=table,
        )
        assert json.loads(str(db.query(bad_sql, "JSON", params=bound)))["data"] == []


def test_impossible_distance_and_repeated_patterns_prewhere_chdb_parity() -> None:
    from chdb.session import Session

    from backend.high_scale.insights.sql_queries import DETECTIONS, _base_sql, impossible_distance
    from tests.high_scale._ch_test_helpers import EmbeddedInsightClient
    from tests.high_scale.test_schema import SERVICE, _Fixture

    rp_sql = _base_sql(DETECTIONS["repeated_patterns"], "repeated_patterns")
    rp_base = rp_sql.split(", cand AS", 1)[0]
    rp_pre, rp_where = rp_base.split("FROM request_facts PREWHERE ", 1)[1].rsplit(" WHERE ", 1)
    assert "client_ip != ''" in rp_pre
    assert "event_timestamp >=" in rp_pre
    assert "client_ip != ''" not in rp_where
    assert "match(ua, {bot_ua_regex:String})" in rp_where

    start = datetime(2025, 1, 9, tzinfo=UTC)
    fx = _Fixture()
    rows = [
        fx.request(start + timedelta(seconds=s), ip="203.0.113.10", ua="Browser", ja4="fp_keep")
        for s in range(0, 65, 5)
    ]
    rows.extend(
        fx.request(start + timedelta(seconds=s), ip="", ua="Browser", ja4="fp_empty_ip") for s in range(0, 65, 5)
    )
    for fp, rtt in (
        ("fp_ok", "100"),
        ("fp_max", "100100"),
        ("fp_sub", "5e-324"),
        ("fp_zero", "0"),
        ("fp_neg", "-5"),
        ("fp_over", "100100.1"),
        ("fp_bad", "abc"),
        ("fp_nan", "NaN"),
        ("fp_inf", "inf"),
    ):
        for i in range(2):
            rows.append(
                fx.request(
                    start + timedelta(seconds=i),
                    ip="203.0.113.20",
                    pop="SJC",
                    lat="51.5",
                    lon="-0.1",
                    tcp_rtt=rtt,
                    ja4=fp,
                    edge="true",
                )
            )
    fx.insert("request_facts", "request", rows)
    imp_sql = _base_sql(impossible_distance({"SJC": (37.36, -121.93)}, "ja4", edge_only=True), "impossible_distance")
    params = {
        "service_id": SERVICE,
        "window_start": start,
        "window_end": start + timedelta(hours=1),
        "bot_ua_regex": "Bot",
    }
    with Session() as db:
        db.query("SET session_timezone='UTC'; SET date_time_input_format='best_effort'; SET max_threads=1")
        db.query(fx.seed)
        client = EmbeddedInsightClient(db)
        rp_rows = client.execute(rp_sql, params)
        assert [row["ip"] for row in rp_rows] == ["203.0.113.10"]
        imp_rows = client.execute(imp_sql, params)
        assert {row["fp"] for row in imp_rows} == {"fp_ok", "fp_sub"}
        det_pre = impossible_distance({"SJC": (37.36, -121.93)}, "ja4", edge_only=True).prewhere
        old_pre = det_pre.replace(
            "(toFloat64OrNull(custom_fields['tcp_rtt']) AS _tcp_rtt) > 0 AND _tcp_rtt <= 100100",
            "toFloat64OrNull(custom_fields['tcp_rtt']) > 0 AND toFloat64OrNull(custom_fields['tcp_rtt']) <= 100100",
        )
        new_fps = {
            r["fp"]
            for r in client.execute(
                f"SELECT DISTINCT custom_fields['ja4'] AS fp FROM request_facts PREWHERE {det_pre}", params
            )
        }
        old_fps = {
            r["fp"]
            for r in client.execute(
                f"SELECT DISTINCT custom_fields['ja4'] AS fp FROM request_facts PREWHERE {old_pre}", params
            )
        }
        assert new_fps == old_fps == {"fp_ok", "fp_max", "fp_sub"}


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
    assert "fields" not in cf_queries
    assert "`_cf_sample_prob`" in cf_queries["history"][0]

    for name, (sql, _params) in cf_queries.items():
        if name == "rollup_coverage":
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
        assert "custom_fields[" not in sql
        assert "`_cf_cache`" in sql
        assert "FROM request_facts PREWHERE " in sql
    misses_sql = next(s for s in detail_calls if "insight:cache_collapse_misses" in s)
    assert "`_cf_ts_ms`" in misses_sql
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
                if name in ("batch_window_url", "batch_window_url_candidates"):
                    assert re.search(r"\bstatus\s*=\s*200\b", sql) is None, (
                        f"{name} must not emit bare `status = 200` (use_cf={use_cf}): {sql}"
                    )
                    expected_status = (
                        "toInt32OrNull(`_cf_status`) = 200"
                        if use_cf
                        else "toInt32OrNull(custom_fields['status']) = 200"
                    )
                    assert expected_status in sql, f"{name} missing `{expected_status}` (use_cf={use_cf}): {sql}"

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


@pytest.mark.no_postgres
def test_ip_abuse_candidates_prefilter_materialized_columns_and_stride_long_windows() -> None:
    from backend.core.clickhouse.client import rewrite_materialized_cf_sql

    end = datetime(2026, 12, 10, 0, 0, tzinfo=UTC)
    start = end - timedelta(hours=48)
    sql = batches._build_ip_abuse_candidates(
        {"content_discovery", "credential_enumeration", "session_harvesting", "orphaned_deep_crawl"},
        present=set(ALL_FIELDS),
        rollup_span=None,
        filter_clause="",
        window_hours=48.0,
        window_start=start,
        window_end=end,
    )
    rewritten = rewrite_materialized_cf_sql(sql)
    prewhere = re.search(r"\bPREWHERE\b(.*?) WHERE ", rewritten)
    assert prewhere is not None
    assert "`_cf_status` IN ('404', '401', '403')" in prewhere.group(1)
    assert "`_cf_edge_sid` != ''" in prewhere.group(1)
    assert "`_cf_referer` IN ('', '-')" in prewhere.group(1)
    assert "`_cf_status` IN ('401', '403')" in rewritten
    assert "`_cf_status` = '404'" in rewritten
    assert "custom_fields" not in rewritten
    assert "c_cd" in rewritten and "c_ce" in rewritten and "c_sh" in rewritten and "c_od" in rewritten
    # 48h window triggers window_sample_stride(48.0) > 1 (granule-skipping PK intervals + scaled HAVING counts).
    w_stride = batches._window_sample_stride(48.0)
    assert w_stride > 1
    expected_sample = batches.build_pk_time_sample_clause(
        w_stride=w_stride, window_only=True, window_start=start, window_end=end
    )
    assert expected_sample
    assert expected_sample in sql
    assert f"* {w_stride}" in sql


@pytest.mark.no_postgres
def test_build_ip_abuse_keeps_materialized_prefilter_only_on_baseline_when_candidates_present_and_guards_map_contains() -> (
    None
):
    from backend.core.clickhouse.client import rewrite_materialized_cf_sql

    end = datetime(2026, 12, 10, 0, 0, tzinfo=UTC)
    window_start = end - timedelta(hours=24)
    baseline_start = end - timedelta(days=8)
    params: dict[str, Any] = {}
    # When candidate flags indicate only content_discovery matched on an unsampled window (w_stride == 1),
    # the window scan omits mapContains and match(url) and skips baseline SQL.
    sql, source = batches._build_ip_abuse(
        {"content_discovery", "credential_enumeration", "session_harvesting", "orphaned_deep_crawl"},
        present=set(ALL_FIELDS),
        rollup_span=None,
        filter_clause="",
        window_hours=12.0,
        baseline_hours=168.0,
        candidates={"ip": ["192.0.2.10"], "active": ["content_discovery"]},
        candidate_params=params,
        baseline_start=baseline_start,
        window_start=window_start,
        window_end=end,
    )
    assert source == "fact"
    rewritten = rewrite_materialized_cf_sql(sql)
    assert "mapContains(custom_fields, 'referer')" not in rewritten
    assert "auth_regex" not in rewritten
    assert "{baseline_start:DateTime64(3)}" not in rewritten
    assert "_cf_status" in rewritten and "`_cf_status` = '404'" not in rewritten

    # Baseline enrichment runs only after window qualification, with BOTH client_ip IN and LowCardinality PREWHERE.
    base_spec = batches._build_ip_abuse_baseline(
        {"content_discovery", "credential_enumeration", "session_harvesting", "orphaned_deep_crawl"},
        [
            {
                "ip": "192.0.2.10",
                "cd_w_404": 25,
                "cd_w_total": 30,
                "cd_w_distinct": 20,
                "od_w_reqs": 55,
                "od_w_distinct": 12,
            }
        ],
        filter_clause="",
        baseline_hours=168.0,
        baseline_start=baseline_start,
        window_start=window_start,
    )
    assert base_spec is not None
    base_sql, base_params = base_spec
    base_rewritten = rewrite_materialized_cf_sql(base_sql, base_params)
    assert "/* insight:batch_ip_abuse_baseline */" in base_rewritten
    assert "qual_ip_0" in base_params
    assert "mapContains" not in base_rewritten
    assert "bitAnd(capture_v1, 32768) != 0" in base_rewritten
    assert "od_b_legacy_rows" in base_rewritten
    base_pre = re.search(r"\bPREWHERE\b(.*?) WHERE ", base_rewritten)
    assert base_pre is not None
    base_where = base_rewritten.split(" WHERE ", 1)[1]
    assert "batch_id" not in base_pre.group(1) and "high_scale_batch_publications" not in base_pre.group(1)
    assert "batch_id" in base_where or "high_scale_batch_publications" in base_where
    assert "client_ip IN JSONExtract({qual_ip_0:String}" in base_pre.group(1)
    assert "`_cf_status` = '404'" in base_pre.group(1)
    assert "`_cf_referer` IN ('', '-')" in base_pre.group(1)
    assert "* 8 AS cd_b_404" in base_rewritten
    assert "* 8 AS od_b_reqs" in base_rewritten

    class _QualifyingIpAbuseClient(_BatchFakeClient):
        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            marker = re.search(r"/\* insight:(\w+) \*/", sql)
            name = marker.group(1) if marker else ""
            if name == "batch_ip_abuse_candidates":
                self.calls.append((sql, params or {}))
                return [{"k": "192.0.2.10", "c_cd": 1, "c_ce": 0, "c_sh": 0, "c_od": 0}]
            if name == "batch_ip_abuse":
                self.calls.append((sql, params or {}))
                return [{"ip": "192.0.2.10", "cd_w_404": 30, "cd_w_total": 35, "cd_w_distinct": 20, "cd_b_404": 0}]
            if name == "batch_ip_abuse_baseline":
                self.calls.append((sql, params or {}))
                return [{"ip": "192.0.2.10", "cd_b_404": 64}]
            return super().execute(sql, params)

    qual_client = _QualifyingIpAbuseClient(with_rollup=True)
    qual_resp = _run(qual_client)
    qual_queries = qual_client.queries()
    assert "batch_ip_abuse_baseline" in qual_queries
    assert "batch_ip_abuse_legacy_referer" not in qual_queries
    assert "batch_ip_abuse_baseline_legacy_referer" not in qual_queries
    cd_card = next(c for c in qual_resp.insights if c.id == "content_discovery")
    assert len(cd_card.items) == 1
    assert cd_card.items[0].baseline_val == 64


@pytest.mark.no_postgres
def test_ip_abuse_uses_string_status_multisearch_capture_v1_and_targeted_legacy_followup() -> None:
    from pathlib import Path

    from backend.core.clickhouse.client import rewrite_materialized_cf_sql
    from backend.repositories.insights.shaping import AUTH_PATHS

    end = datetime(2026, 12, 10, 0, 0, tzinfo=UTC)
    window_start = end - timedelta(hours=24)
    baseline_start = end - timedelta(days=8)
    all_detectors = {"content_discovery", "credential_enumeration", "session_harvesting", "orphaned_deep_crawl"}

    cand_sql = batches._build_ip_abuse_candidates(
        all_detectors,
        present=set(ALL_FIELDS),
        rollup_span=None,
        filter_clause="",
        window_hours=24.0,
        window_start=window_start,
        window_end=end,
    )
    cand_rewritten = rewrite_materialized_cf_sql(cand_sql)
    assert "mapContains" not in cand_rewritten
    assert "toInt32OrNull" not in cand_rewritten
    assert "multiSearchAnyCaseInsensitive(url, [" in cand_rewritten
    for token in AUTH_PATHS:
        assert f"'{token}'" in cand_rewritten
    assert "match(url, {auth_regex:String})" not in cand_rewritten

    sh_od_params: dict[str, Any] = {}
    sh_od_sql, _ = batches._build_ip_abuse(
        all_detectors,
        present=set(ALL_FIELDS),
        rollup_span=None,
        filter_clause="",
        window_hours=12.0,
        baseline_hours=168.0,
        candidates={"ip": ["192.0.2.10"], "active": ["session_harvesting", "orphaned_deep_crawl"]},
        candidate_params=sh_od_params,
        baseline_start=baseline_start,
        window_start=window_start,
        window_end=end,
    )
    sh_od_rewritten = rewrite_materialized_cf_sql(sh_od_sql, sh_od_params)
    assert "mapContains" not in sh_od_rewritten
    assert "toInt32OrNull" not in sh_od_rewritten
    sh_od_pre = re.search(r"\bPREWHERE\b(.*?) WHERE .*?\(?client_ip != ''", sh_od_rewritten)
    assert sh_od_pre is not None
    assert "batch_id" not in sh_od_pre.group(1)
    assert "`_cf_edge_sid` != ''" in sh_od_pre.group(1)
    assert "`_cf_referer` IN ('', '-')" in sh_od_pre.group(1)

    ce_params: dict[str, Any] = {}
    ce_sql, _ = batches._build_ip_abuse(
        all_detectors,
        present=set(ALL_FIELDS),
        rollup_span=None,
        filter_clause="",
        window_hours=12.0,
        baseline_hours=168.0,
        candidates={"ip": ["192.0.2.10"], "active": ["credential_enumeration", "session_harvesting"]},
        candidate_params=ce_params,
        baseline_start=baseline_start,
        window_start=window_start,
        window_end=end,
    )
    ce_rewritten = rewrite_materialized_cf_sql(ce_sql, ce_params)
    assert "mapContains" not in ce_rewritten
    assert "toInt32OrNull" not in ce_rewritten
    assert "multiSearchAnyCaseInsensitive(url, [" in ce_rewritten
    ce_pre = re.search(r"\bPREWHERE\b(.*?) WHERE .*?\(?client_ip != ''", ce_rewritten)
    assert ce_pre is not None
    assert "batch_id" not in ce_pre.group(1)
    assert "401" not in ce_pre.group(1) and "403" not in ce_pre.group(1)
    ce_where = re.search(r"WHERE .*?\(\(?client_ip != ''(.*?)\)\s*SELECT\b", ce_rewritten)
    assert ce_where is not None and "`_cf_edge_sid` != ''" in ce_where.group(1)

    class _LegacyIpAbuseClient(_BatchFakeClient):
        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            marker = re.search(r"/\* insight:(\w+) \*/", sql)
            name = marker.group(1) if marker else ""
            if name == "batch_ip_abuse_candidates":
                self.calls.append((sql, params or {}))
                return [{"k": "192.0.2.77", "c_cd": 0, "c_ce": 0, "c_sh": 0, "c_od": 1}]
            if name == "batch_ip_abuse":
                self.calls.append((sql, params or {}))
                return [
                    {
                        "ip": "192.0.2.77",
                        "od_w_reqs": 40,
                        "od_w_distinct": 8,
                        "od_w_legacy_rows": 15,
                        "od_w_possible_distinct": 12,
                        "od_b_reqs": 0,
                        "od_b_legacy_rows": 0,
                    }
                ]
            if name == "batch_ip_abuse_legacy_referer":
                self.calls.append((sql, params or {}))
                return [{"ip": "192.0.2.77", "od_w_reqs": 55, "od_w_distinct": 12}]
            if name == "batch_ip_abuse_baseline":
                self.calls.append((sql, params or {}))
                return [{"ip": "192.0.2.77", "od_b_reqs": 20, "od_b_legacy_rows": 4}]
            if name == "batch_ip_abuse_baseline_legacy_referer":
                self.calls.append((sql, params or {}))
                return [{"ip": "192.0.2.77", "od_b_legacy_confirmed": 4}]
            return super().execute(sql, params)

    leg_client = _LegacyIpAbuseClient(with_rollup=True)
    leg_resp = _run(leg_client)
    leg_q = leg_client.queries()
    assert "batch_ip_abuse_legacy_referer" in leg_q
    assert "batch_ip_abuse_baseline_legacy_referer" in leg_q
    win_leg_sql = rewrite_materialized_cf_sql(leg_q["batch_ip_abuse_legacy_referer"][0])
    assert "mapContains(custom_fields, 'referer')" in win_leg_sql
    assert "capture_v1 = 0" in win_leg_sql
    base_leg_sql = rewrite_materialized_cf_sql(leg_q["batch_ip_abuse_baseline_legacy_referer"][0])
    assert "mapContains(custom_fields, 'referer')" in base_leg_sql
    assert "capture_v1 = 0" in base_leg_sql
    od_card = next(c for c in leg_resp.insights if c.id == "orphaned_deep_crawl")
    assert len(od_card.items) == 1
    assert od_card.items[0].current_val == 55
    assert od_card.items[0].baseline_val == 24

    class _UnsplitIpAbuseClient(_BatchFakeClient):
        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            marker = re.search(r"/\* insight:(\w+) \*/", sql)
            name = marker.group(1) if marker else ""
            if name == "batch_ip_abuse_candidates":
                self.calls.append((sql, params or {}))
                return [{"k": f"192.0.2.{i}", "c_od": 1} for i in range(2001)]
            if name == "batch_ip_abuse":
                self.calls.append((sql, params or {}))
                return [{"ip": "192.0.2.77", "od_w_reqs": 55, "od_w_distinct": 12, "od_b_reqs": 20}]
            return super().execute(sql, params)

    unsplit_client = _UnsplitIpAbuseClient(with_rollup=True)
    _run(unsplit_client)
    assert "batch_ip_abuse_baseline" not in unsplit_client.queries()

    schema_sql = (Path(__file__).resolve().parents[2] / "backend/high_scale/sql/request_schema.sql").read_text(
        encoding="utf-8"
    )
    assert "INDEX idx_client_ip client_ip TYPE bloom_filter(0.01) GRANULARITY 4" in schema_sql
    assert "ALTER TABLE" not in schema_sql


def test_insights_row_count_sampling_exact_21m_and_cache_miss(monkeypatch: pytest.MonkeyPatch) -> None:
    from backend.high_scale import dashboard as hs_dashboard
    from backend.repositories.utils.response_cache import client_cache_token

    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: [*ALL_FIELDS, "edge"])
    monkeypatch.setattr(
        "backend.utils.pop_utils.get_pop_lat_lon_map",
        lambda: {"SJC": (37.36, -121.93), "IAD": (38.94, -77.46)},
    )
    hs_dashboard._header_metrics_cache._cache.clear()

    det = sql_queries.impossible_distance({"SJC": (37.36, -121.93)}, "ja4", edge_only=True)
    assert det.window_sampled is True

    end = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
    start_1h = end - timedelta(hours=1)
    start_24h = end - timedelta(hours=24)

    def _seed(client: Any, sid: str, *, total_rows: int, earliest: datetime, latest: datetime) -> None:
        hs_dashboard._header_metrics_cache.set(
            (sid, client_cache_token(client)),
            {
                "request": {
                    "total_rows": total_rows,
                    "earliest_log_at": earliest.isoformat(),
                    "latest_log_at": latest.isoformat(),
                }
            },
        )

    class _RealBatchFakeClient(_BatchFakeClient):
        def __init__(self) -> None:
            super().__init__()
            self._http = SimpleNamespace(_transport=object())

    def _run_window(
        client: _RealBatchFakeClient, sid: str, *, window_hours: float
    ) -> dict[str, tuple[str, dict[str, Any]]]:
        evaluator._INSIGHTS_CACHE.clear()
        evaluator._INSIGHTS_TELEMETRY_CACHE.clear()
        evaluator._INSIGHTS_PARTIAL_CACHE.clear()
        evaluator._INSIGHTS_HISTORY_CACHE.clear()
        evaluator._INSIGHTS_COVERAGE_CACHE.clear()
        evaluator._INSIGHTS_LAST_RESULT.clear()
        evaluator._INSIGHTS_REFRESH_FAILURES.clear()
        svc = SimpleNamespace(service_id=sid, client=client)
        w_start = end - timedelta(hours=window_hours)
        req = InsightsRequest(window_size_hrs=window_hours, baseline_hours=168.0)
        evaluator.insights_endpoint(svc, req, w_start.isoformat(), end.isoformat(), False)  # type: ignore[arg-type]
        return client.queries()

    try:
        # (a) <= 1.5M est rows stays exact (stride=1) across all 3 insight paths
        exact_client = _RealBatchFakeClient()
        _seed(exact_client, "svc-ins-row-exact-1h", total_rows=28_800_000, earliest=start_24h, latest=end)
        exact_q = _run_window(exact_client, "svc-ins-row-exact-1h", window_hours=1.0)
        assert "toDateTime(" not in exact_q["impossible_distance"][0]
        assert "sum(_sample_weight) AS _grp_w" in exact_q["impossible_distance"][0]
        assert "sum(_grp_w) AS hits" in exact_q["impossible_distance"][0]
        assert "toDateTime(" not in exact_q["batch_window_url_candidates"][0]
        assert "quantilesTDigest" not in exact_q["batch_window_url_candidates"][0]
        assert "custom_fields['ua']" not in exact_q["batch_window_url_candidates"][0]
        assert "countIf(_img_ok) AS img_cnt" in exact_q["batch_window_url_candidates"][0]
        assert "batch_window_url" not in exact_q
        assert "GROUP BY GROUPING SETS ((ip), (ja4))" in exact_q["batch_beaconing"][0]
        assert "cityHash64(" not in exact_q["batch_beaconing"][0]

        # <= 1.5M est rows in 24h also keeps impossible_distance exact (matches network.py <=86400s rule)
        exact_24h_client = _RealBatchFakeClient()
        _seed(exact_24h_client, "svc-ins-row-exact-24h", total_rows=1_000_000, earliest=start_24h, latest=end)
        exact_24h_q = _run_window(exact_24h_client, "svc-ins-row-exact-24h", window_hours=24.0)
        assert "toDateTime(" not in exact_24h_q["impossible_distance"][0]
        assert "sum(_sample_weight) AS _grp_w" in exact_24h_q["impossible_distance"][0]
        assert "sum(_grp_w) AS hits" in exact_24h_q["impossible_distance"][0]

        # (b) 21M est rows in 1h escalates to stride=20
        dense_client = _RealBatchFakeClient()
        _seed(dense_client, "svc-ins-row-21m-1h", total_rows=504_000_000, earliest=start_24h, latest=end)
        dense_q = _run_window(dense_client, "svc-ins-row-21m-1h", window_hours=1.0)

        imp_sql = dense_q["impossible_distance"][0]
        imp_wins = _RANGE_RE_INS.findall(imp_sql)
        assert imp_wins
        assert sum(int(b) - int(a) for a, b in imp_wins) == 180
        assert "sum(_sample_weight) AS _grp_w" in imp_sql
        assert "sum(_grp_w) * 20 AS hits" in imp_sql

        win_sql = dense_q["batch_window_url_candidates"][0]
        win_wins = _RANGE_RE_INS.findall(win_sql)
        assert win_wins and all(w == win_wins[0] for w in win_wins)
        assert int(win_wins[0][1]) - int(win_wins[0][0]) == 180
        assert "toFloat64(20)" in win_sql
        assert "sumIf(n, _tl_ok) AS tl_cnt" in win_sql
        assert "sumIf(n, _ttl_ok) AS ttl_cnt" in win_sql
        assert "sumIf(n, _img_ok) AS img_cnt" in win_sql
        assert "sumIf(_img_rb * n, _img_ok) AS img_bytes" in win_sql
        assert "sumIf(n, _ret_ok) AS ret_cnt" in win_sql
        assert "quantilesTDigest" not in win_sql
        assert "custom_fields['ua']" not in win_sql

        bcn_sql = dense_q["batch_beaconing"][0]
        assert "event_timestamp >= toDateTime(" in bcn_sql
        assert "line_ordinal %" not in bcn_sql
        assert "cityHash64(client_ip) % 20 = 0" in bcn_sql
        assert "cityHash64(custom_fields['ja4']) % 20 = 0" in bcn_sql
        assert "ARRAY JOIN" not in bcn_sql
        assert "GROUP BY GROUPING SETS ((m_ip), (m_fp))" in bcn_sql

        # (c) Cache miss falls back cleanly to existing behavior
        miss_1h_q = _run_window(_RealBatchFakeClient(), "svc-ins-row-miss-1h", window_hours=1.0)
        assert "toDateTime(" not in miss_1h_q["impossible_distance"][0]
        assert "sum(_sample_weight) AS _grp_w" in miss_1h_q["impossible_distance"][0]
        assert "sum(_grp_w) AS hits" in miss_1h_q["impossible_distance"][0]
        assert "toDateTime(" not in miss_1h_q["batch_window_url_candidates"][0]
        assert "countIf(_img_ok) AS img_cnt" in miss_1h_q["batch_window_url_candidates"][0]
        assert "GROUP BY GROUPING SETS ((ip), (ja4))" in miss_1h_q["batch_beaconing"][0]

        miss_24h_q = _run_window(_RealBatchFakeClient(), "svc-ins-row-miss-24h", window_hours=24.0)
        miss_24h_wins = _RANGE_RE_INS.findall(miss_24h_q["impossible_distance"][0])
        assert miss_24h_wins
        assert "sum(_sample_weight) AS _grp_w" in miss_24h_q["impossible_distance"][0]
        assert "sum(_grp_w) * 4 AS hits" in miss_24h_q["impossible_distance"][0]

        # Direct _base_sql check for weight_counts=False vs weight_counts=True
        imp_unweighted = sql_queries._base_sql(
            det,
            "impossible_distance",
            window_hours=1.0,
            window_start=start_1h,
            window_end=end,
            weight_counts=False,
            constant_sample_weight=True,
            row_sample_stride=20,
        )
        assert "count() AS _grp_w" in imp_unweighted
        assert "sum(_grp_w) * 20 AS hits" in imp_unweighted
    finally:
        hs_dashboard._header_metrics_cache._cache.clear()


_RANGE_RE_INS = re.compile(
    r"event_timestamp >= toDateTime\((\d+), 'UTC'\) AND event_timestamp < toDateTime\((\d+), 'UTC'\)"
)


def test_insights_row_count_sampling_chdb_equivalence() -> None:
    from chdb.session import Session

    from tests.high_scale._ch_test_helpers import EmbeddedInsightClient
    from tests.high_scale.test_schema import SERVICE, _Fixture

    # Pick a 5-minute block aligned to % 20 == 0 so fallback modulo sampling selects these rows deterministically.
    base_ts = int(datetime(2026, 12, 20, 11, 0, tzinfo=UTC).timestamp())
    start = datetime.fromtimestamp(base_ts - ((base_ts // 300) % 20) * 300, tz=UTC)
    end = start + timedelta(hours=1)
    fx = _Fixture()

    # 1. impossible_distance: 2 flagged rows with sample_prob=0.5 => weighted hits = 4 * stride
    for i in range(2):
        fx.insert(
            "request_facts",
            "request",
            [
                fx.request(
                    start + timedelta(seconds=10 + i),
                    ip="203.0.113.20",
                    pop="SJC",
                    lat="51.5",
                    lon="-0.1",
                    tcp_rtt="7500",
                    ja4="fp_imp_weight",
                    edge="true",
                    sample_prob="0.5",
                )
            ],
        )

    # 2. batch_window_url: verify all 4 detectors scale counts/bytes by stride * (1 / sample_prob)
    fx.insert(
        "request_facts",
        "request",
        [
            fx.request(
                start + timedelta(seconds=30 + i),
                url="/assets/hero.png",
                status="200",
                elapsed="500000" if i == 0 else "10000",
                ttl="3600",
                hits="0",
                age="10",
                resp_bytes="100000",
                ua="Mozilla/5.0 iPhone",
                oretries="2",
                sample_prob="0.5",
            )
            for i in range(2)
        ],
    )

    with Session() as db:
        db.query("SET session_timezone='UTC'; SET date_time_input_format='best_effort'; SET max_threads=1")
        helper = EmbeddedInsightClient(db)

        def _pick_hash(prefix: str, *, want_zero: bool, stride: int = 20) -> str:
            for idx in range(500):
                val = f"{prefix}{idx}"
                r = helper.execute(f"SELECT toUInt64(cityHash64('{val}') % {stride}) AS m", {})
                if (int(r[0]["m"]) == 0) == want_zero:
                    return val
            raise AssertionError(f"Could not find hash match for {prefix}, want_zero={want_zero}")

        ip_keep = _pick_hash("198.51.100.", want_zero=True)
        ip_drop_a = _pick_hash("198.51.101.", want_zero=False)
        ip_drop_b = _pick_hash("198.51.102.", want_zero=False)
        fp_keep = _pick_hash("ja4_keep_", want_zero=True)
        fp_drop = _pick_hash("ja4_drop_", want_zero=False)

        beacon_offsets = [i * 10 for i in range(15)]
        beacon_rows: list[dict[str, Any]] = []
        # Selected IP with NON-selected fp (must appear in g_ip=0, must NOT leak into g_ip=1)
        for sec in beacon_offsets:
            beacon_rows.append(
                fx.request(
                    start + timedelta(seconds=sec),
                    ip=ip_keep,
                    ua="CustomAgent/1.0",
                    ja4=fp_drop,
                )
            )
        # Selected fp rotating across two NON-selected IPs + empty IP (must appear in g_ip=1 with diversity=3)
        for idx, sec in enumerate(beacon_offsets):
            rotating_ip = (ip_drop_a, ip_drop_b, "")[idx % 3]
            beacon_rows.append(
                fx.request(
                    start + timedelta(seconds=sec + 1),
                    ip=rotating_ip,
                    ua="CustomAgent/2.0",
                    ja4=fp_keep,
                )
            )
        fx.insert("request_facts", "request", beacon_rows)
        db.query(fx.seed)
        client = EmbeddedInsightClient(db)

        params = {
            "service_id": SERVICE,
            "window_start": start,
            "window_end": end,
            "bot_ua_regex": "Bot",
        }

        # impossible_distance: weighted count with stride=20 vs stride=1 (window_start/end omitted to keep the 2 test rows in range)
        det = sql_queries.impossible_distance({"SJC": (37.36, -121.93)}, "ja4", edge_only=True)
        imp_exact = client.execute(
            sql_queries._base_sql(det, "impossible_distance", weight_counts=True, row_sample_stride=1),
            params,
        )
        imp_scaled = client.execute(
            sql_queries._base_sql(det, "impossible_distance", weight_counts=True, row_sample_stride=20),
            params,
        )
        assert imp_exact[0]["hits"] == 4.0
        assert imp_scaled[0]["hits"] == 80.0
        assert imp_scaled[0]["worst_excess_km"] == imp_exact[0]["worst_excess_km"]

        # batch_window_url: weighted counts/bytes with stride=20 (no PK slice args so both test rows stay in scope)
        win_active = {
            "tail_latency",
            "cache_ttl_mismatch",
            "image_optimization_opportunities",
            "origin_retries",
        }
        win_sql_exact, _ = batches._build_window_url(
            win_active, present=set(ALL_FIELDS), rollup_span=None, filter_clause="", row_sample_stride=1
        )
        win_sql_scaled, _ = batches._build_window_url(
            win_active, present=set(ALL_FIELDS), rollup_span=None, filter_clause="", row_sample_stride=20
        )
        assert client.execute(win_sql_exact, params) == []  # below thresholds at stride=1
        win_rows = client.execute(win_sql_scaled, params)
        assert len(win_rows) == 1
        row = win_rows[0]
        assert row["url"] == "/assets/hero.png"
        assert row["tl_total"] == 80.0  # 2 rows * (1/0.5) * 20
        assert row["ttl_cnt"] == 80.0
        assert row["ttl_avg_raw"] == 3600.0
        assert row["ttl_hits_raw"] == 0.0
        assert row["ttl_age"] == 10.0
        assert row["img_cnt"] == 80.0
        assert row["img_bytes"] == 8_000_000.0  # 2 * 100_000 * (1/0.5) * 20
        assert row["img_mob"] == 1.0
        assert row["ret_cnt"] == 80.0
        assert row["ret_avg"] == 2.0
        assert row["ret_max"] == 2

        # batch_beaconing: exact per-entity stats for both selected IP and selected rotating/empty-IP fp, zero cross-leak
        bcn_exact_sql, _ = batches._build_beaconing(
            {"repeated_patterns", "repeated_patterns_fp"},
            present={"ja4"},
            rollup_span=None,
            filter_clause="",
            row_sample_stride=1,
        )
        bcn_sampled_sql, _ = batches._build_beaconing(
            {"repeated_patterns", "repeated_patterns_fp"},
            present={"ja4"},
            rollup_span=None,
            filter_clause="",
            row_sample_stride=20,
        )
        exact_rows = {(int(r["g_ip"]), r["entity"]): r for r in client.execute(bcn_exact_sql, params)}
        sampled_rows = {(int(r["g_ip"]), r["entity"]): r for r in client.execute(bcn_sampled_sql, params)}
        assert set(sampled_rows) == {(0, ip_keep), (1, fp_keep)}
        assert (0, ip_drop_a) not in sampled_rows
        assert (1, fp_drop) not in sampled_rows
        for key in ((0, ip_keep), (1, fp_keep)):
            assert sampled_rows[key] == exact_rows[key]
        assert int(sampled_rows[(1, fp_keep)]["diversity"]) == 3


def test_remaining_insights_row_count_sampling_exact_and_21m(monkeypatch: pytest.MonkeyPatch) -> None:
    from backend.high_scale import dashboard as hs_dashboard
    from backend.repositories.utils.response_cache import client_cache_token

    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: [*ALL_FIELDS, "edge"])
    hs_dashboard._header_metrics_cache._cache.clear()

    end = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
    start_1h = end - timedelta(hours=1)
    start_24h = end - timedelta(hours=24)

    def _seed(client: Any, sid: str, *, total_rows: int, earliest: datetime, latest: datetime) -> None:
        hs_dashboard._header_metrics_cache.set(
            (sid, client_cache_token(client)),
            {
                "request": {
                    "total_rows": total_rows,
                    "earliest_log_at": earliest.isoformat(),
                    "latest_log_at": latest.isoformat(),
                }
            },
        )

    class _RealBatchFakeClient(_BatchFakeClient):
        def __init__(self, *, with_crawler_row: bool = True) -> None:
            rows: dict[str, list[dict[str, Any]]] = {
                "batch_origin_perf": [{"ok": 1}],
                "low_and_slow": [{"ip": "198.51.100.1"}],
            }
            if with_crawler_row:
                rows["crawler_disparity_candidates"] = [{"bot_stem": "gptbot", "w_crawls": 100}]
                rows["crawler_disparity_bots"] = [
                    {
                        "bot_stem": "gptbot",
                        "raw_tok": "gptbot",
                        "ua_dom": "",
                        "w_crawls": 100,
                        "b_crawls": 0,
                        "w_bytes": 1000,
                        "b_bytes": 0,
                    }
                ]
            super().__init__(rows=rows)
            self._http = SimpleNamespace(_transport=object())

        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            if "/* insight:shield_has_rows */" in sql:
                self.calls.append((sql, params or {}))
                return [{"has_shield": 1}]
            if "/* insight:crawler_disparity_candidates */" in sql:
                self.calls.append((sql, params or {}))
                return self._rows.get("crawler_disparity_candidates", [])
            if "/* insight:low_and_slow_candidates */" in sql:
                self.calls.append((sql, params or {}))
                return [{"ip": row["ip"]} for row in self._rows.get("low_and_slow", []) if row.get("ip")]
            return super().execute(sql, params)

    def _run_window(
        client: _RealBatchFakeClient,
        sid: str,
        *,
        window_hours: float,
        baseline_hours: float = 12.0,
    ) -> dict[str, tuple[str, dict[str, Any]]]:
        evaluator._INSIGHTS_CACHE.clear()
        evaluator._INSIGHTS_TELEMETRY_CACHE.clear()
        evaluator._INSIGHTS_PARTIAL_CACHE.clear()
        evaluator._INSIGHTS_HISTORY_CACHE.clear()
        evaluator._INSIGHTS_COVERAGE_CACHE.clear()
        evaluator._INSIGHTS_LAST_RESULT.clear()
        evaluator._INSIGHTS_REFRESH_FAILURES.clear()
        svc = SimpleNamespace(service_id=sid, client=client)
        b_start = end - timedelta(hours=window_hours + baseline_hours)
        req = InsightsRequest(window_size_hrs=window_hours, baseline_hours=baseline_hours)
        evaluator.insights_endpoint(svc, req, b_start.isoformat(), end.isoformat(), False)  # type: ignore[arg-type]
        return client.queries()

    try:
        # (a) <= 1.5M est rows in 1h stays exact (stride=1) across all 5 targets
        exact_client = _RealBatchFakeClient()
        _seed(exact_client, "svc-rem-row-exact-1h", total_rows=28_800_000, earliest=start_24h, latest=end)
        exact_q = _run_window(exact_client, "svc-rem-row-exact-1h", window_hours=1.0)

        shield_exact = exact_q["shield_path_degradation"][0]
        assert "toDateTime(" not in shield_exact
        assert "sumIf(_sample_weight, is_w) AS w_cnt" in shield_exact

        crawler_exact_cand = exact_q["crawler_disparity_candidates"][0]
        crawler_exact_bots = exact_q["crawler_disparity_bots"][0]
        crawler_exact_refs = exact_q["crawler_disparity_referrals"][0]
        crawler_exact_site = (
            exact_q["crawler_disparity_site_totals"][0].split("AS site_resp_total")[0].rsplit("greatest(", 1)[1]
        )
        assert "toDateTime(" not in crawler_exact_cand
        assert "toDateTime(" not in crawler_exact_refs
        assert "toDateTime(" not in crawler_exact_site
        assert "sum(_sample_weight)" in crawler_exact_cand
        assert "sum(_ua_cnt) AS w_crawls" in crawler_exact_cand
        assert "sumIf(_sample_weight, is_w) AS w_crawls" in crawler_exact_bots
        assert "sumIf(bot_resp_bytes, is_w) AS w_bytes" in crawler_exact_bots

        low_exact = exact_q["low_and_slow"][0]
        assert "toDateTime(" not in low_exact
        assert "cityHash64(" not in low_exact

        lat_exact = exact_q["batch_latency_dim_window"][0]
        assert "toDateTime(" not in lat_exact
        assert "count() AS w_total" in lat_exact
        assert "ottfb" not in lat_exact

        orig_exact = exact_q["batch_origin_perf"][0]
        assert "toDateTime(" not in orig_exact
        assert "countIf(is_w) AS w_reqs" in orig_exact
        assert "countIf(is_w AND oconnect_ms IS NOT NULL) AS ts_w_total" in orig_exact

        # (b) <= 1.5M est rows in 24h keeps shield_path_degradation & crawler_disparity exact
        exact_24h_client = _RealBatchFakeClient()
        _seed(exact_24h_client, "svc-rem-row-exact-24h", total_rows=1_000_000, earliest=start_24h, latest=end)
        exact_24h_q = _run_window(exact_24h_client, "svc-rem-row-exact-24h", window_hours=24.0)
        assert "toDateTime(" not in exact_24h_q["shield_path_degradation"][0]
        assert "sumIf(_sample_weight, is_w) AS w_cnt" in exact_24h_q["shield_path_degradation"][0]
        assert "sumIf(_sample_weight, is_w) AS w_crawls" in exact_24h_q["crawler_disparity_bots"][0]
        assert "sumIf(bot_resp_bytes, is_w) AS w_bytes" in exact_24h_q["crawler_disparity_bots"][0]

        # Empty crawler result skips bots, referrals, and site_totals scans.
        empty_crawler_client = _RealBatchFakeClient(with_crawler_row=False)
        _seed(empty_crawler_client, "svc-rem-row-empty-crawler", total_rows=1_000_000, earliest=start_24h, latest=end)
        empty_crawler_q = _run_window(empty_crawler_client, "svc-rem-row-empty-crawler", window_hours=24.0)
        assert "crawler_disparity_bots" not in empty_crawler_q
        assert "crawler_disparity_referrals" not in empty_crawler_q
        assert "crawler_disparity_site_totals" not in empty_crawler_q

        # (c) 21M est rows in 1h escalates to stride=20 across all 5 targets
        dense_client = _RealBatchFakeClient()
        _seed(dense_client, "svc-rem-row-21m-1h", total_rows=504_000_000, earliest=start_24h, latest=end)
        dense_q = _run_window(dense_client, "svc-rem-row-21m-1h", window_hours=1.0)

        shield_sql = dense_q["shield_path_degradation"][0]
        assert "shield_logs" not in shield_sql
        shield_base = shield_sql.split("grp AS (")[0]
        shield_base_wins = _RANGE_RE_INS.findall(shield_base)
        assert shield_base_wins
        assert sum(int(b) - int(a) for a, b in shield_base_wins) == 43380
        assert "sumIf(_sample_weight, is_w) * 20 AS w_cnt" in shield_sql

        crawler_cand_sql = dense_q["crawler_disparity_candidates"][0]
        crawler_bots_sql = dense_q["crawler_disparity_bots"][0]
        crawler_refs_sql = dense_q["crawler_disparity_referrals"][0]
        crawler_site = dense_q["crawler_disparity_site_totals"][0]
        crawler_site_wins = _RANGE_RE_INS.findall(crawler_site)
        assert crawler_site_wins
        assert sum(int(b) - int(a) for a, b in crawler_site_wins) == 180
        assert ") * 20, 1)" in crawler_site
        assert "sum(_sample_weight)" in crawler_cand_sql
        assert "sum(_ua_cnt) * 20 AS w_crawls" in crawler_cand_sql
        assert "sumIf(_sample_weight, is_w) * 20 AS w_crawls" in crawler_bots_sql
        assert "sumIf(bot_resp_bytes, is_w) * 20 AS w_bytes" in crawler_bots_sql
        assert "toDateTime(" in crawler_refs_sql

        low_sql = dense_q["low_and_slow"][0]
        assert "event_timestamp >= toDateTime(" in low_sql
        assert "intDiv(toUnixTimestamp(event_timestamp)" not in low_sql
        assert "cityHash64(client_ip) % 20 = 0" in low_sql

        lat_sql = dense_q["batch_latency_dim_window"][0]
        lat_wins = _RANGE_RE_INS.findall(lat_sql)
        assert len(lat_wins) == 3 and len(set(lat_wins)) == 1
        assert int(lat_wins[0][1]) - int(lat_wins[0][0]) == 180
        assert "ARRAY JOIN" not in lat_sql
        assert "IN (SELECT custom_fields['city']" not in lat_sql
        assert "count() * 20 AS w_total" in lat_sql
        assert "ottfb" not in lat_sql

        orig_sql = dense_q["batch_origin_perf"][0]
        orig_wins = _RANGE_RE_INS.findall(orig_sql)
        assert orig_wins
        assert sum(int(b) - int(a) for a, b in orig_wins) == 43380
        assert "countIf(is_w) * 20 AS w_reqs" in orig_sql
        assert "countIf(is_w AND oconnect_ms IS NOT NULL) * 20 AS ts_w_total" in orig_sql

        # (d) Direct checks: max(window_stride, row_sample_stride) and unweighted standalone paths
        lat_max_20, _ = batches._build_latency_dim(
            {"pop_latency_regression", "region_latency"},
            present=set(ALL_FIELDS),
            rollup_span=None,
            filter_clause="",
            window_hours=24.0,
            row_sample_stride=20,
        )
        assert "countIf(is_w) * 20 AS w_total" in lat_max_20
        assert "CAST(NULL AS Nullable(Float64)) AS ottfb_p95" in lat_max_20
        ottfb_20 = batches._build_region_latency_ottfb(
            ["us-east"], filter_clause="", window_hours=24.0, row_sample_stride=20
        )
        assert ottfb_20 is not None and "HAVING count() * 20 >= 20" in ottfb_20[0]

        lat_max_12, _ = batches._build_latency_dim(
            {"pop_latency_regression", "region_latency"},
            present=set(ALL_FIELDS),
            rollup_span=None,
            filter_clause="",
            window_hours=168.0,
            row_sample_stride=5,
        )
        assert "countIf(is_w) * 12 AS w_total" in lat_max_12

        orig_max_20, _ = batches._build_origin_perf(
            {"origin_latency_spike"},
            present=set(ALL_FIELDS),
            rollup_span=None,
            filter_clause="",
            window_hours=24.0,
            row_sample_stride=20,
        )
        assert "countIf(is_w) * 20 AS w_reqs" in orig_max_20
        assert "countIf(is_w AND oconnect_ms IS NOT NULL) * 20 AS ts_w_total" in orig_max_20

        shield_unweighted = sql_queries._base_sql(
            sql_queries.DETECTIONS["shield_path_degradation"],
            "shield_path_degradation",
            window_hours=1.0,
            window_start=start_1h,
            window_end=end,
            weight_counts=False,
            constant_sample_weight=True,
            row_sample_stride=20,
        )
        assert "countIf(is_w) * 20 AS w_cnt" in shield_unweighted

        crawler_unweighted = sql_queries._base_sql(
            sql_queries.DETECTIONS["crawler_disparity"],
            "crawler_disparity",
            window_hours=1.0,
            window_start=start_1h,
            window_end=end,
            weight_counts=False,
            constant_sample_weight=True,
            row_sample_stride=20,
        )
        assert "countIf(is_w) * 20 AS w_cnt" in crawler_unweighted

        low_168 = sql_queries._base_sql(
            sql_queries.DETECTIONS["low_and_slow"],
            "low_and_slow",
            baseline_hours=168.0,
            window_hours=1.0,
            baseline_start=start_1h - timedelta(hours=168),
            window_start=start_1h,
            window_end=end,
            row_sample_stride=20,
        )
        assert "cityHash64(client_ip) % 20 = 0" in low_168
        assert "baseline_start" not in low_168
        assert "event_timestamp >= {window_start:DateTime64(3)}" in low_168
    finally:
        hs_dashboard._header_metrics_cache._cache.clear()


def test_remaining_insights_row_count_sampling_chdb_equivalence() -> None:
    from chdb.session import Session

    from tests.high_scale._ch_test_helpers import EmbeddedInsightClient
    from tests.high_scale.test_schema import SERVICE, _Fixture

    # Align start to a 5-minute block divisible by 20 so fallback modulo sampling selects window rows deterministically.
    base_ts = int(datetime(2026, 12, 20, 11, 0, tzinfo=UTC).timestamp())
    start = datetime.fromtimestamp(base_ts - ((base_ts // 300) % 20) * 300, tz=UTC)
    end = start + timedelta(hours=1)
    b_start = start - timedelta(hours=12)
    fx = _Fixture()

    # 1. shield_path_degradation: 2 edge rows in window with sample_prob=0.4 (weight=2.5 => 5.0 exact, 100.0 at stride=20)
    shield_rows: list[dict[str, Any]] = []
    for i in range(5):
        rid = f"sb-rid-{i}"
        ts = b_start + timedelta(minutes=10 + i)
        shield_rows.append(fx.request(ts, "/item", pop="LAX", edge="1", rid=rid, prid="", ottfb="30000"))
        shield_rows.append(fx.request(ts, "/item", pop="SJC", edge="0", rid=f"ss-b-{i}", prid=rid, ottfb="20000"))
    for i in range(2):
        rid = f"sw-rid-{i}"
        ts = start + timedelta(seconds=10 + i)
        shield_rows.append(
            fx.request(ts, "/item", pop="LAX", edge="1", rid=rid, prid="", ottfb="270000", sample_prob="0.4")
        )
        shield_rows.append(
            fx.request(ts, "/item", pop="SJC", edge="0", rid=f"ss-w-{i}", prid=rid, ottfb="20000", sample_prob="0.4")
        )
    fx.insert("request_facts", "request", shield_rows)

    # 2. crawler_disparity: 7 bot rows with sample_prob=0.5 (guard passes: 7*2*4=56>=50; exact w_cnt=14<50, stride=20 => 280)
    fx.insert(
        "request_facts",
        "request",
        [
            fx.request(
                start + timedelta(seconds=20 + i),
                "/doc",
                ua="GPTBot/1.0 (+https://openai.com/gptbot)",
                resp_bytes="1000",
                sample_prob="0.5",
            )
            for i in range(7)
        ],
    )

    # 3. batch_latency_dim: 50 baseline rows, 2 window rows at start (modulo-aligned) + 1 at live tail (PK slice)
    lat_rows = (
        [
            fx.request(b_start + timedelta(minutes=20 + i), "/lat", server_region="us-east-1", elapsed="100000")
            for i in range(50)
        ]
        + [
            fx.request(
                start + timedelta(seconds=30 + i),
                "/lat",
                server_region="us-east-1",
                elapsed="500000",
                ottfb="250000",
            )
            for i in range(2)
        ]
        + [
            fx.request(
                end - timedelta(seconds=30),
                "/lat",
                server_region="us-east-1",
                elapsed="500000",
                ottfb="250000",
            )
        ]
    )
    fx.insert("request_facts", "request", lat_rows)

    # 4. batch_origin_perf: 1 baseline row + 1 window row with ottfb & oconnect_ms
    fx.insert(
        "request_facts",
        "request",
        [
            fx.request(b_start + timedelta(minutes=30), "/orig", ottfb="50000", oconnect_ms="10"),
            fx.request(start + timedelta(seconds=40), "/orig", ottfb="300000", oconnect_ms="20"),
        ],
    )

    with Session() as db:
        db.query("SET session_timezone='UTC'; SET date_time_input_format='best_effort'; SET max_threads=1")
        helper = EmbeddedInsightClient(db)

        def _pick_hash(prefix: str, *, want_zero: bool, stride: int = 20) -> str:
            for idx in range(500):
                val = f"{prefix}{idx}"
                r = helper.execute(f"SELECT toUInt64(cityHash64('{val}') % {stride}) AS m", {})
                if (int(r[0]["m"]) == 0) == want_zero:
                    return val
            raise AssertionError(f"Could not find hash match for {prefix}, want_zero={want_zero}")

        # 5. low_and_slow: entity-hash parity for exact per-IP hits, distinct_paths, span_s, rps
        ip_keep = _pick_hash("198.51.110.", want_zero=True)
        ip_drop = _pick_hash("198.51.111.", want_zero=False)
        probe_urls = ["/.env", "/.git/config", "/wp-admin"]
        low_rows: list[dict[str, Any]] = []
        for ip in (ip_keep, ip_drop):
            for idx in range(6):
                low_rows.append(fx.request(start + timedelta(seconds=idx * 240), probe_urls[idx % 3], ip=ip))
        fx.insert("request_facts", "request", low_rows)
        db.query(fx.seed)
        client = EmbeddedInsightClient(db)

        params = {
            "service_id": SERVICE,
            "baseline_start": b_start,
            "window_start": start,
            "window_end": end,
            "baseline_hours": 12.0,
            "window_hours": 1.0,
            "probe_regex": r"(\.env|\.git|wp-admin)",
        }

        # shield_path_degradation (window_start/end omitted in _base_sql so fallback modulo selects our 2 rows)
        shield_exact = client.execute(
            sql_queries._base_sql(
                sql_queries.DETECTIONS["shield_path_degradation"],
                "shield_path_degradation",
                weight_counts=True,
                row_sample_stride=1,
            ),
            params,
        )
        shield_scaled = client.execute(
            sql_queries._base_sql(
                sql_queries.DETECTIONS["shield_path_degradation"],
                "shield_path_degradation",
                weight_counts=True,
                row_sample_stride=20,
            ),
            params,
        )
        assert float(shield_exact[0]["w_cnt"]) == pytest.approx(5.0)
        assert float(shield_scaled[0]["w_cnt"]) == pytest.approx(100.0)
        assert float(shield_scaled[0]["b_p50"]) == pytest.approx(10.0)
        assert float(shield_scaled[0]["w_p50"]) == pytest.approx(250.0)

        # crawler_disparity
        crawler_exact = client.execute(
            sql_queries._base_sql(
                sql_queries.DETECTIONS["crawler_disparity"],
                "crawler_disparity",
                weight_counts=True,
                row_sample_stride=1,
            ),
            params,
        )
        crawler_scaled = client.execute(
            sql_queries._base_sql(
                sql_queries.DETECTIONS["crawler_disparity"],
                "crawler_disparity",
                weight_counts=True,
                row_sample_stride=20,
            ),
            params,
        )
        assert crawler_exact == []
        assert len(crawler_scaled) == 1
        assert float(crawler_scaled[0]["w_crawls"]) == pytest.approx(280.0)
        assert float(crawler_scaled[0]["w_bytes"]) == pytest.approx(140_000.0)

        # batch_latency_dim drops ottfb from the main scan; region_latency_ottfb fetches it on regressed regions.
        lat_exact_sql, _ = batches._build_latency_dim(
            {"region_latency"}, present=set(ALL_FIELDS), rollup_span=None, filter_clause="", row_sample_stride=1
        )
        lat_scaled_sql, _ = batches._build_latency_dim(
            {"region_latency"}, present=set(ALL_FIELDS), rollup_span=None, filter_clause="", row_sample_stride=20
        )
        assert client.execute(lat_exact_sql, params) == []
        lat_rows_out = client.execute(lat_scaled_sql, params)
        assert len(lat_rows_out) == 1
        assert lat_rows_out[0]["server_region"] == "us-east-1"
        assert int(lat_rows_out[0]["w_total"]) == 40
        assert int(lat_rows_out[0]["b_total"]) == 50
        assert lat_rows_out[0]["ottfb_p95"] is None
        ottfb_spec = batches._build_region_latency_ottfb(
            ["us-east-1"],
            filter_clause="",
            window_start=start,
            window_end=end,
            row_sample_stride=20,
        )
        assert ottfb_spec is not None
        ottfb_out = client.execute(ottfb_spec[0], {**params, **ottfb_spec[1]})
        assert len(ottfb_out) == 1 and float(ottfb_out[0]["ottfb_p95"]) == pytest.approx(250.0)

        # batch_origin_perf (split overall + window-only url query)
        orig_exact_sql, _ = batches._build_origin_perf(
            {"origin_latency_spike"},
            present=set(ALL_FIELDS),
            rollup_span=None,
            filter_clause="",
            row_sample_stride=1,
        )
        orig_scaled_sql, _ = batches._build_origin_perf(
            {"origin_latency_spike"},
            present=set(ALL_FIELDS),
            rollup_span=None,
            filter_clause="",
            row_sample_stride=20,
        )
        orig_urls_exact_sql, _ = batches._build_origin_perf_urls(filter_clause="", row_sample_stride=1)
        orig_urls_scaled_sql, _ = batches._build_origin_perf_urls(filter_clause="", row_sample_stride=20)
        orig_exact_rows = {
            (int(r["g_url"]), r["w_url"]): r
            for r in client.execute(orig_exact_sql, params) + client.execute(orig_urls_exact_sql, params)
        }
        orig_scaled_rows = {
            (int(r["g_url"]), r["w_url"]): r
            for r in client.execute(orig_scaled_sql, params) + client.execute(orig_urls_scaled_sql, params)
        }
        assert set(orig_exact_rows) == {(1, "")}
        assert set(orig_scaled_rows) == {(1, ""), (0, "/orig"), (0, "/lat"), (0, "/item")}
        assert int(orig_scaled_rows[(1, "")]["w_reqs"]) == 140
        assert int(orig_scaled_rows[(1, "")]["ts_w_total"]) == 20
        assert int(orig_scaled_rows[(1, "")]["ts_b_total"]) == 1
        assert int(orig_scaled_rows[(0, "/orig")]["w_reqs"]) == 20
        assert int(orig_scaled_rows[(0, "/orig")]["ts_w_total"]) == 0
        assert int(orig_scaled_rows[(0, "/orig")]["ts_b_total"]) == 0
        assert int(orig_scaled_rows[(0, "/lat")]["w_reqs"]) == 40
        assert int(orig_scaled_rows[(0, "/item")]["w_reqs"]) == 80

        # low_and_slow: exact per-IP parity with zero thinning
        low_exact_sql = sql_queries._base_sql(
            sql_queries.DETECTIONS["low_and_slow"],
            "low_and_slow",
            baseline_hours=12.0,
            window_hours=1.0,
            baseline_start=b_start,
            window_start=start,
            window_end=end,
            weight_counts=True,
            row_sample_stride=1,
        )
        low_sampled_sql = sql_queries._base_sql(
            sql_queries.DETECTIONS["low_and_slow"],
            "low_and_slow",
            baseline_hours=12.0,
            window_hours=1.0,
            baseline_start=b_start,
            window_start=start,
            window_end=end,
            weight_counts=True,
            row_sample_stride=20,
        )
        low_exact_rows = {r["ip"]: r for r in client.execute(low_exact_sql, params)}
        low_sampled_rows = {r["ip"]: r for r in client.execute(low_sampled_sql, params)}
        assert set(low_exact_rows) == {ip_keep, ip_drop}
        assert set(low_sampled_rows) == {ip_keep}
        assert low_sampled_rows[ip_keep] == low_exact_rows[ip_keep]


def test_final_insights_row_count_sampling_exact_and_21m(monkeypatch: pytest.MonkeyPatch) -> None:
    from backend.high_scale import dashboard as hs_dashboard
    from backend.high_scale.insights import rollup
    from backend.repositories.utils.response_cache import client_cache_token

    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: [*ALL_FIELDS, "edge"])
    hs_dashboard._header_metrics_cache._cache.clear()

    end = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
    start_1h = end - timedelta(hours=1)
    start_24h = end - timedelta(hours=24)

    def _seed(client: Any, sid: str, *, total_rows: int, earliest: datetime, latest: datetime) -> None:
        hs_dashboard._header_metrics_cache.set(
            (sid, client_cache_token(client)),
            {
                "request": {
                    "total_rows": total_rows,
                    "earliest_log_at": earliest.isoformat(),
                    "latest_log_at": latest.isoformat(),
                }
            },
        )

    class _FinalBatchFakeClient(_BatchFakeClient):
        def __init__(self) -> None:
            super().__init__(
                rows={
                    "batch_ip_abuse": [{"ip": "198.51.100.1"}],
                    "batch_ip_outlier": [{"ip": "198.51.100.1"}],
                    "batch_fingerprint_spread": [{"fp_val": "ja4_keep", "tls_ciphers_sha": "cipher_keep"}],
                    "batch_network_asn": [{"asn_str": "64500"}],
                }
            )
            self._http = SimpleNamespace(_transport=object())

    def _run_window(
        client: _FinalBatchFakeClient,
        sid: str,
        *,
        window_hours: float,
        baseline_hours: float = 12.0,
    ) -> dict[str, tuple[str, dict[str, Any]]]:
        evaluator._INSIGHTS_CACHE.clear()
        evaluator._INSIGHTS_TELEMETRY_CACHE.clear()
        evaluator._INSIGHTS_PARTIAL_CACHE.clear()
        evaluator._INSIGHTS_HISTORY_CACHE.clear()
        evaluator._INSIGHTS_COVERAGE_CACHE.clear()
        evaluator._INSIGHTS_LAST_RESULT.clear()
        evaluator._INSIGHTS_REFRESH_FAILURES.clear()
        svc = SimpleNamespace(service_id=sid, client=client)
        b_start = end - timedelta(hours=window_hours + baseline_hours)
        req = InsightsRequest(window_size_hrs=window_hours, baseline_hours=baseline_hours)
        evaluator.insights_endpoint(svc, req, b_start.isoformat(), end.isoformat(), False)  # type: ignore[arg-type]
        return client.queries()

    try:
        # (a) <= 1.5M est rows in 1h stays exact (stride=1) across all 7 targets
        exact_client = _FinalBatchFakeClient()
        _seed(exact_client, "svc-final-row-exact-1h", total_rows=28_800_000, earliest=start_24h, latest=end)
        exact_q = _run_window(exact_client, "svc-final-row-exact-1h", window_hours=1.0)
        for key in (
            "batch_ip_abuse_candidates",
            "batch_ip_outlier_candidates",
            "batch_fingerprint_spread_candidates",
            "batch_network_asn_candidates",
            "batch_network_asn",
            "error_spikes",
            "new_probe_urls",
        ):
            sql = exact_q[key][0]
            assert "cityHash64(" not in sql or key.startswith("batch_fingerprint_spread"), key
            assert " % 20 = 0" not in sql, key
            assert " * 20" not in sql, key
        assert "countIf(is_w) * " not in exact_q["new_probe_urls"][0]
        assert "sumIf(_sample_weight, is_w) * " not in exact_q["error_spikes"][0]
        exact_gfb = exact_q["group_fact_baseline"][0]
        assert "origin_ip_failure" in exact_gfb
        assert "GROUPING SETS" not in exact_gfb
        assert " * 20) AS _oip_reqs" not in exact_gfb
        assert "(sum(_sw)) AS _oip_reqs" in exact_gfb

        # (b) 21M+ est rows in 1h applies row_sample_stride=20 across all 7 targets
        big_client = _FinalBatchFakeClient()
        _seed(big_client, "svc-final-row-21m-1h", total_rows=504_000_000, earliest=start_24h, latest=end)
        big_q = _run_window(big_client, "svc-final-row-21m-1h", window_hours=1.0)

        ip_abuse_cand = big_q["batch_ip_abuse_candidates"][0]
        assert "client_ip != '' AND cityHash64(client_ip) % 20 = 0" in ip_abuse_cand
        assert ip_abuse_cand.index("cityHash64(client_ip) % 20 = 0") > ip_abuse_cand.index("PREWHERE")

        ip_out_cand = big_q["batch_ip_outlier_candidates"][0]
        assert "client_ip != '' AND cityHash64(client_ip) % 20 = 0" in ip_out_cand

        fp_cand = big_q["batch_fingerprint_spread_candidates"][0]
        assert "cityHash64(custom_fields['ja4']) % 20 = 0" in fp_cand
        assert "cityHash64(custom_fields['tls_ciphers_sha']) % 20 = 0" in fp_cand

        nah_cand = big_q["batch_network_asn_candidates"][0]
        nah_sql = big_q["batch_network_asn"][0]
        assert "countIf(is_nah) * 20 AS nah_cnt" in nah_cand
        assert "g_asn = 0 AND g_metro = 1 AND nah_cnt >= 50" in nah_cand
        assert "countIf(is_w) * 20 AS nah_w_total" in nah_sql

        err_win_sql = big_q["error_spikes_window"][0]
        err_sql = big_q["error_spikes"][0]
        assert "toDateTime(" in err_win_sql and "'UTC')" in err_win_sql
        assert "err_w_urls" not in err_sql
        assert "'/err'" in err_sql
        assert "sumIf(_sample_weight, is_w AND status >= 500) * 20 AS w_errors" in err_sql
        assert "sumIf(_sample_weight, is_w) * 20 AS w_total" in err_sql
        assert "sumIf(_sample_weight, is_b) AS b_total" in err_sql
        assert "__W_SCALE__" not in err_sql

        probe_win_sql = big_q["new_probe_urls_window"][0]
        probe_sql = big_q["new_probe_urls"][0]
        assert "toDateTime(" in probe_win_sql and "'UTC')" in probe_win_sql
        assert "probe_w_urls" not in probe_sql
        assert "'/.env'" in probe_sql
        assert "sumIf(_sample_weight, is_w) * 20 AS w_cnt" in probe_sql
        assert "sumIf(_sample_weight, is_b) AS b_cnt" in probe_sql

        assert "__W_SCALE__" not in probe_sql

        big_gfb = big_q["group_fact_baseline"][0]
        assert "origin_ip_failure" in big_gfb
        assert "(sum(_sw) * 20) AS _oip_reqs" in big_gfb
        assert "__W_SCALE__" not in big_gfb

        # (c) Rollup path for error_spikes & new_probe_urls strips __W_SCALE__ and weights window rows only
        err_rollup_exact = rollup.rollup_base_sql(sql_queries.DETECTIONS["error_spikes"], "error_spikes", "url_status")
        assert "__W_SCALE__" not in err_rollup_exact
        assert "toFloat64(20)" not in err_rollup_exact

        err_rollup_sampled = rollup.rollup_base_sql(
            sql_queries.DETECTIONS["error_spikes"],
            "error_spikes",
            "url_status",
            row_sample_stride=20,
            window_start=start_1h,
            window_end=end,
        )
        assert "__W_SCALE__" not in err_rollup_sampled
        assert "if(event_timestamp >= {window_start:DateTime64(3)}, toFloat64(20), toFloat64(1))" in err_rollup_sampled
        assert "event_timestamp < {window_start:DateTime64(3)} OR " in err_rollup_sampled

        probe_rollup_sampled = rollup.rollup_base_sql(
            sql_queries.DETECTIONS["new_probe_urls"],
            "new_probe_urls",
            "url_status",
            row_sample_stride=20,
            window_start=start_1h,
            window_end=end,
        )
        assert "__W_SCALE__" not in probe_rollup_sampled
        assert (
            "if(event_timestamp >= {window_start:DateTime64(3)}, toFloat64(20), toFloat64(1))" in probe_rollup_sampled
        )
        assert probe_rollup_sampled.count("event_timestamp < {window_start:DateTime64(3)} OR ") == 2

        # (d) Fallback (no-candidates) branches still apply entity-hash filters
        ip_abuse_fb, _ = batches._build_ip_abuse(
            {"content_discovery"},
            present=set(ALL_FIELDS),
            rollup_span=None,
            filter_clause="",
            row_sample_stride=20,
        )
        assert ip_abuse_fb.count("client_ip != '' AND cityHash64(client_ip) % 20 = 0") == 2

        ip_out_fb, _ = batches._build_ip_outlier(
            {"request_size_anomaly"},
            present=set(ALL_FIELDS),
            rollup_span=None,
            filter_clause="",
            row_sample_stride=20,
        )
        assert ip_out_fb.count("client_ip != '' AND cityHash64(client_ip) % 20 = 0") == 2
        assert "INNER JOIN win AS w ON b.raw_ip = w.raw_ip" in ip_out_fb

        fp_fb, _ = batches._build_fingerprint_spread(
            {"botnet_grouping", "cipher_spread"},
            present=set(ALL_FIELDS),
            rollup_span=None,
            filter_clause="",
            row_sample_stride=20,
        )
        assert fp_fb.count("cityHash64(custom_fields['ja4']) % 20 = 0") == 3
        assert fp_fb.count("cityHash64(custom_fields['tls_ciphers_sha']) % 20 = 0") == 3

        # (e) Direct 24h window with <= 1.5M est rows keeps error_spikes/new_probe_urls/origin_ip_failure exact
        exact_24h_client = _FinalBatchFakeClient()
        _seed(exact_24h_client, "svc-final-row-exact-24h", total_rows=1_000_000, earliest=start_24h, latest=end)
        exact_24h_q = _run_window(exact_24h_client, "svc-final-row-exact-24h", window_hours=24.0)
        assert "sumIf(_sample_weight, is_w) * " not in exact_24h_q["error_spikes"][0]
        assert "sumIf(_sample_weight, is_w) * " not in exact_24h_q["new_probe_urls"][0]
        assert "(sum(_sw)) AS _oip_reqs" in exact_24h_q["group_fact_baseline"][0]
    finally:
        hs_dashboard._header_metrics_cache._cache.clear()


def test_final_insights_row_count_sampling_chdb_equivalence() -> None:
    from chdb.session import Session

    from backend.high_scale.insights import rollup
    from tests.high_scale._ch_test_helpers import EmbeddedInsightClient
    from tests.high_scale.test_schema import SERVICE, _Fixture

    base_ts = int(datetime(2026, 12, 20, 11, 0, tzinfo=UTC).timestamp())
    start = datetime.fromtimestamp(base_ts - ((base_ts // 300) % 20) * 300, tz=UTC)
    end = start + timedelta(hours=1)
    b_start = start - timedelta(hours=12)
    fx = _Fixture()

    with Session() as db:
        db.query("SET session_timezone='UTC'; SET date_time_input_format='best_effort'; SET max_threads=1")
        helper = EmbeddedInsightClient(db)

        def _pick_hash(prefix: str, *, want_zero: bool, stride: int = 20) -> str:
            for idx in range(500):
                val = f"{prefix}{idx}"
                r = helper.execute(f"SELECT toUInt64(cityHash64('{val}') % {stride}) AS m", {})
                if (int(r[0]["m"]) == 0) == want_zero:
                    return val
            raise AssertionError(f"Could not find hash match for {prefix}, want_zero={want_zero}")

        ip_keep = _pick_hash("203.0.113.", want_zero=True)
        ip_drop = _pick_hash("198.51.100.", want_zero=False)
        fp_keep = _pick_hash("ja4_fkeep_", want_zero=True)
        fp_drop = _pick_hash("ja4_fdrop_", want_zero=False)
        cipher_keep = _pick_hash("cip_keep_", want_zero=True)
        cipher_drop = _pick_hash("cip_drop_", want_zero=False)

        rows: list[dict[str, Any]] = []
        # 1. ip_abuse (content_discovery): 20 distinct 404s each for ip_keep and ip_drop
        for ip in (ip_keep, ip_drop):
            for i in range(20):
                rows.append(
                    fx.request(
                        start + timedelta(seconds=10 + i),
                        ip=ip,
                        url=f"/missing/{i}",
                        status="404",
                    )
                )
        # 2. ip_outlier (request_size_anomaly): baseline p95=100, window max=1000 (>=3 rows)
        for ip in (ip_keep, ip_drop):
            rows.append(fx.request(start - timedelta(minutes=30), ip=ip, req_header_bytes="100"))
            for i in range(3):
                rows.append(
                    fx.request(
                        start + timedelta(seconds=40 + i),
                        ip=ip,
                        req_header_bytes="1000",
                    )
                )
        # 3. fingerprint_spread (botnet_grouping + cipher_spread): 6 distinct IPs each in window
        for fp, cip in ((fp_keep, cipher_keep), (fp_drop, cipher_drop)):
            for i in range(6):
                rows.append(
                    fx.request(
                        start + timedelta(seconds=60 + i),
                        ip=f"192.0.2.{i + 1}",
                        ja4=fp,
                        tls_ciphers_sha=cip,
                    )
                )
        # 4. network_asn_health: 50 window + 100 baseline rows on ASN 64500 with high packet loss
        for i in range(100):
            rows.append(
                fx.request(
                    start - timedelta(minutes=20) + timedelta(seconds=i),
                    asn="64500",
                    ploss="0.001",
                    rtt_var="1000",
                    retrans="0.01",
                )
            )
        for i in range(50):
            rows.append(
                fx.request(
                    start + timedelta(seconds=100 + i),
                    asn="64500",
                    ploss="0.05",
                    rtt_var="1000",
                    retrans="0.01",
                )
            )
        # 5. error_spikes: /api/boom has 4/4 500s in window (sample_prob=0.5) and 0/12 500s in baseline
        for i in range(12):
            rows.append(fx.request(start - timedelta(minutes=45) + timedelta(seconds=i), url="/api/boom", status="200"))
        for i in range(4):
            rows.append(
                fx.request(start + timedelta(seconds=160 + i), url="/api/boom", status="500", sample_prob="0.5")
            )
        # 6. new_probe_urls: /.env is brand new; /wp-login.php appeared 30m before window (must be excluded)
        rows.append(fx.request(start - timedelta(minutes=30), url="/wp-login.php", status="404"))
        rows.append(fx.request(start + timedelta(seconds=170), url="/wp-login.php", status="404"))
        for i in range(2):
            rows.append(fx.request(start + timedelta(seconds=175 + i), url="/.env", status="404", sample_prob="0.5"))
        # 7. origin_ip_failure: 10.0.0.1 has 100% 500s (sample_prob=0.5), 10.0.0.2/3 have 0%
        for i in range(5):
            rows.append(fx.request(start + timedelta(seconds=180 + i), oip="10.0.0.1", ost="502", sample_prob="0.5"))
            rows.append(fx.request(start + timedelta(seconds=190 + i), oip="10.0.0.2", ost="200", sample_prob="0.5"))
            rows.append(fx.request(start + timedelta(seconds=200 + i), oip="10.0.0.3", ost="200", sample_prob="0.5"))

        fx.insert("request_facts", "request", rows)
        rollup_cols = (
            "service_id String, bucket_start DateTime64(3), shape String, "
            "batch_id String, publication_state String, url String, country String, "
            "cf_status String, cf_cache String, cf_transport String, cf_ost String, "
            "cf_p_type String, cf_method String, cf_c_type String, cf_c_speed String, "
            "cf_city String, cf_region String, cf_asn String, cf_ua String, "
            "cf_referer String, cf_waf_sig String, request_count Float64, row_count UInt64"
        )
        db.query(
            f"CREATE TABLE request_insight_hourly_v2 ({rollup_cols}) "
            "ENGINE = MergeTree() ORDER BY (service_id, shape, bucket_start)"
        )
        db.query(
            f"CREATE TABLE request_insight_hourly_v2_repair ({rollup_cols}, repair_generation UInt64, source_checksum String) "
            "ENGINE = ReplacingMergeTree(repair_generation) ORDER BY (service_id, shape, bucket_start, batch_id)"
        )
        db.query(
            "CREATE TABLE request_insight_hourly_v2_repair_marker ("
            "service_id String, bucket_start DateTime64(3), batch_id String, "
            "repair_generation UInt64, source_checksum String, built_at UInt64 DEFAULT 0"
            ") ENGINE = ReplacingMergeTree(repair_generation) ORDER BY (service_id, bucket_start, batch_id)"
        )
        db.query(fx.seed)
        client = EmbeddedInsightClient(db)
        params: dict[str, Any] = {
            "service_id": SERVICE,
            "baseline_start": b_start,
            "window_start": start,
            "window_end": end,
            "baseline_hours": 12.0,
            "window_hours": 1.0,
            "rollup_start": start - timedelta(hours=2),
            "rollup_end": start - timedelta(hours=2),
            "probe_regex": r"(\.env|wp-login\.php)",
        }

        # 1. ip_abuse: exact per-IP parity with entity-hash sampling
        ia_exact_cand = batches._build_ip_abuse_candidates(
            {"content_discovery"}, present=set(ALL_FIELDS), rollup_span=None, filter_clause="", row_sample_stride=1
        )
        ia_samp_cand = batches._build_ip_abuse_candidates(
            {"content_discovery"}, present=set(ALL_FIELDS), rollup_span=None, filter_clause="", row_sample_stride=20
        )
        assert {r["k"] for r in client.execute(ia_exact_cand, params)} == {ip_keep, ip_drop}
        assert {r["k"] for r in client.execute(ia_samp_cand, params)} == {ip_keep}
        ia_exact_sql, _ = batches._build_ip_abuse(
            {"content_discovery"}, present=set(ALL_FIELDS), rollup_span=None, filter_clause="", row_sample_stride=1
        )
        ia_samp_sql, _ = batches._build_ip_abuse(
            {"content_discovery"}, present=set(ALL_FIELDS), rollup_span=None, filter_clause="", row_sample_stride=20
        )
        ia_exact_rows = {r["ip"]: r for r in client.execute(ia_exact_sql, params)}
        ia_samp_rows = {r["ip"]: r for r in client.execute(ia_samp_sql, params)}
        assert set(ia_exact_rows) == {ip_keep, ip_drop}
        assert set(ia_samp_rows) == {ip_keep}
        assert ia_samp_rows[ip_keep] == ia_exact_rows[ip_keep]

        # 2. ip_outlier: exact per-IP parity with entity-hash sampling
        io_exact_cand = batches._build_ip_outlier_candidates(
            {"request_size_anomaly"}, present=set(ALL_FIELDS), rollup_span=None, filter_clause="", row_sample_stride=1
        )
        io_samp_cand = batches._build_ip_outlier_candidates(
            {"request_size_anomaly"}, present=set(ALL_FIELDS), rollup_span=None, filter_clause="", row_sample_stride=20
        )
        assert {r["k"] for r in client.execute(io_exact_cand, params)} == {ip_keep, ip_drop}
        assert {r["k"] for r in client.execute(io_samp_cand, params)} == {ip_keep}
        io_exact_sql, _ = batches._build_ip_outlier(
            {"request_size_anomaly"}, present=set(ALL_FIELDS), rollup_span=None, filter_clause="", row_sample_stride=1
        )
        io_samp_sql, _ = batches._build_ip_outlier(
            {"request_size_anomaly"}, present=set(ALL_FIELDS), rollup_span=None, filter_clause="", row_sample_stride=20
        )
        io_exact_rows = {r["ip"]: r for r in client.execute(io_exact_sql, params)}
        io_samp_rows = {r["ip"]: r for r in client.execute(io_samp_sql, params)}
        assert set(io_exact_rows) == {ip_keep, ip_drop}
        assert set(io_samp_rows) == {ip_keep}
        assert io_samp_rows[ip_keep] == io_exact_rows[ip_keep]

        # 3. fingerprint_spread: exact per-fp / per-cipher parity with entity-hash sampling
        fp_exact_cand = batches._build_fingerprint_spread_candidates(
            {"botnet_grouping", "cipher_spread"},
            present=set(ALL_FIELDS),
            rollup_span=None,
            filter_clause="",
            row_sample_stride=1,
        )
        fp_samp_cand = batches._build_fingerprint_spread_candidates(
            {"botnet_grouping", "cipher_spread"},
            present=set(ALL_FIELDS),
            rollup_span=None,
            filter_clause="",
            row_sample_stride=20,
        )
        assert {(r["kind"], r["k"]) for r in client.execute(fp_exact_cand, params)} == {
            ("fp", fp_keep),
            ("fp", fp_drop),
            ("cipher", cipher_keep),
            ("cipher", cipher_drop),
        }
        assert {(r["kind"], r["k"]) for r in client.execute(fp_samp_cand, params)} == {
            ("fp", fp_keep),
            ("cipher", cipher_keep),
        }
        fp_exact_sql, _ = batches._build_fingerprint_spread(
            {"botnet_grouping", "cipher_spread"},
            present=set(ALL_FIELDS),
            rollup_span=None,
            filter_clause="",
            row_sample_stride=1,
        )
        fp_samp_sql, _ = batches._build_fingerprint_spread(
            {"botnet_grouping", "cipher_spread"},
            present=set(ALL_FIELDS),
            rollup_span=None,
            filter_clause="",
            row_sample_stride=20,
        )
        fp_exact_rows = {
            (int(r["g_fp"]), r["fp_val"], r["tls_ciphers_sha"]): r for r in client.execute(fp_exact_sql, params)
        }
        fp_samp_rows = {
            (int(r["g_fp"]), r["fp_val"], r["tls_ciphers_sha"]): r for r in client.execute(fp_samp_sql, params)
        }
        assert set(fp_exact_rows) == {
            (0, fp_keep, ""),
            (0, fp_drop, ""),
            (1, "", cipher_keep),
            (1, "", cipher_drop),
        }
        assert set(fp_samp_rows) == {(0, fp_keep, ""), (1, "", cipher_keep)}
        for k in fp_samp_rows:
            assert fp_samp_rows[k] == fp_exact_rows[k]

        # 4. network_asn_health: scaled window counts with preserved loss rate
        nah_exact_sql, _ = batches._build_network_asn(
            {"network_asn_health"}, present=set(ALL_FIELDS), rollup_span=None, filter_clause="", row_sample_stride=1
        )
        nah_samp_sql, _ = batches._build_network_asn(
            {"network_asn_health"}, present=set(ALL_FIELDS), rollup_span=None, filter_clause="", row_sample_stride=20
        )
        nah_exact = client.execute(nah_exact_sql, params)[0]
        nah_samp = client.execute(nah_samp_sql, params)[0]
        assert int(nah_samp["nah_w_total"]) == int(nah_exact["nah_w_total"]) * 20
        assert int(nah_samp["nah_b_total"]) == int(nah_exact["nah_b_total"])
        assert float(nah_samp["w_ploss"]) == pytest.approx(float(nah_exact["w_ploss"]))

        # 5. error_spikes: scaled weighted window counts, exact rates and baseline (both _base_sql & rollup_base_sql)
        err_exact_sql = sql_queries._base_sql(
            sql_queries.DETECTIONS["error_spikes"], "error_spikes", weight_counts=True, row_sample_stride=1
        )
        err_samp_sql = sql_queries._base_sql(
            sql_queries.DETECTIONS["error_spikes"], "error_spikes", weight_counts=True, row_sample_stride=20
        )
        err_exact = client.execute(err_exact_sql, params)[0]
        err_samp = client.execute(err_samp_sql, params)[0]
        assert float(err_exact["w_errors"]) == pytest.approx(8.0)
        assert float(err_samp["w_errors"]) == pytest.approx(160.0)
        assert float(err_samp["w_total"]) == pytest.approx(160.0)
        assert float(err_samp["w_rate"]) == pytest.approx(1.0)
        assert float(err_samp["b_total"]) == pytest.approx(float(err_exact["b_total"]))

        err_r_exact = client.execute(
            rollup.rollup_base_sql(sql_queries.DETECTIONS["error_spikes"], "error_spikes", "url_status"), params
        )[0]
        err_r_samp = client.execute(
            rollup.rollup_base_sql(
                sql_queries.DETECTIONS["error_spikes"], "error_spikes", "url_status", row_sample_stride=20
            ),
            params,
        )[0]
        assert float(err_r_samp["w_errors"]) == pytest.approx(float(err_r_exact["w_errors"]) * 20)
        assert float(err_r_samp["b_total"]) == pytest.approx(float(err_r_exact["b_total"]))

        # 6. new_probe_urls: scaled weighted window count, exact 2h-lookback exclusion (both _base_sql & rollup)
        probe_exact_sql = sql_queries._base_sql(
            sql_queries.DETECTIONS["new_probe_urls"], "new_probe_urls", weight_counts=True, row_sample_stride=1
        )
        probe_samp_sql = sql_queries._base_sql(
            sql_queries.DETECTIONS["new_probe_urls"], "new_probe_urls", weight_counts=True, row_sample_stride=20
        )
        probe_exact_rows = client.execute(probe_exact_sql, params)
        probe_samp_rows = client.execute(probe_samp_sql, params)
        assert [r["url"] for r in probe_exact_rows] == ["/.env"]
        assert [r["url"] for r in probe_samp_rows] == ["/.env"]
        assert float(probe_samp_rows[0]["w_cnt"]) == pytest.approx(float(probe_exact_rows[0]["w_cnt"]) * 20)
        assert float(probe_samp_rows[0]["b_cnt"]) == pytest.approx(0.0)

        probe_r_samp = client.execute(
            rollup.rollup_base_sql(
                sql_queries.DETECTIONS["new_probe_urls"], "new_probe_urls", "url_status", row_sample_stride=20
            ),
            params,
        )
        assert [r["url"] for r in probe_r_samp] == ["/.env"]
        assert float(probe_r_samp[0]["w_cnt"]) == pytest.approx(float(probe_exact_rows[0]["w_cnt"]) * 20)

        # 7. origin_ip_failure: scaled weighted requests with exact error_pct and median_rate
        oip_exact_sql = sql_queries._base_sql(
            sql_queries.DETECTIONS["origin_ip_failure"], "origin_ip_failure", weight_counts=True, row_sample_stride=1
        )
        oip_samp_sql = sql_queries._base_sql(
            sql_queries.DETECTIONS["origin_ip_failure"], "origin_ip_failure", weight_counts=True, row_sample_stride=20
        )
        oip_exact = client.execute(oip_exact_sql, params)[0]
        oip_samp = client.execute(oip_samp_sql, params)[0]
        assert oip_exact["oip"] == "10.0.0.1"
        assert oip_samp["oip"] == "10.0.0.1"
        assert float(oip_exact["requests"]) == pytest.approx(10.0)
        assert float(oip_samp["requests"]) == pytest.approx(200.0)
        assert float(oip_samp["error_pct"]) == pytest.approx(float(oip_exact["error_pct"]))
        assert float(oip_samp["median_rate"]) == pytest.approx(float(oip_exact["median_rate"]))


def test_beaconing_prefilters_candidates_and_ip_outlier_guards_empty_and_2000_limit() -> None:
    from backend.high_scale.insights.batches import (
        _IP_OUTLIER_CANDIDATE_LIMIT,
        DETECTION_BATCHES,
        _build_beaconing,
        _build_ip_outlier,
        _build_ip_outlier_candidates,
    )

    for stride in (1, 4):
        b_sql, _ = _build_beaconing(
            {"repeated_patterns", "repeated_patterns_fp"},
            present={"ja4"},
            rollup_span=None,
            filter_clause="",
            row_sample_stride=stride,
        )
        assert "cand AS (" not in b_sql
        assert "UNION ALL" not in b_sql
        assert b_sql.count("FROM base") == 1
        assert "n_events >= 13 AND span_s >= 12 AND length(gaps_arr) >= 12" in b_sql

    assert _IP_OUTLIER_CANDIDATE_LIMIT == 20000
    cand_sql = _build_ip_outlier_candidates(
        {"request_size_anomaly", "connection_abuse"},
        present={"ip", "req_header_bytes", "conn_requests"},
        rollup_span=None,
        filter_clause="",
    )
    assert "LIMIT 20001" in cand_sql
    ip_batch = next(b for b in DETECTION_BATCHES if b.name == "ip_outlier")
    assert ip_batch.parse_candidates is not None
    at_limit = [{"k": f"198.51.100.{i}"} for i in range(20000)]
    above_limit = [{"k": f"198.51.100.{i}"} for i in range(20001)]
    assert len(ip_batch.parse_candidates({"request_size_anomaly"}, at_limit)["ip"]) == 20000  # type: ignore[index,arg-type]
    assert ip_batch.parse_candidates({"request_size_anomaly"}, above_limit) == {"ip": None}

    empty_sql, _ = _build_ip_outlier(
        {"request_size_anomaly", "connection_abuse"},
        present={"ip", "req_header_bytes", "conn_requests"},
        rollup_span=None,
        filter_clause="",
        candidates={"ip": []},
        candidate_params={},
    )
    assert "0 = 1" in empty_sql
    assert "win_ips" not in empty_sql

    fallback_sql, _ = _build_ip_outlier(
        {"request_size_anomaly", "connection_abuse"},
        present={"ip", "req_header_bytes", "conn_requests"},
        rollup_span=None,
        filter_clause="",
        candidates={"ip": None},
        candidate_params={},
    )
    assert "win_cands AS (" not in fallback_sql
    assert "WITH win AS (" in fallback_sql
    assert "quantileTDigestIf(0.95)" in fallback_sql
    assert "client_ip != ''" in fallback_sql

    from chdb.session import Session

    from tests.high_scale._ch_test_helpers import EmbeddedInsightClient
    from tests.high_scale.test_schema import SERVICE, _Fixture

    w_start = datetime(2026, 12, 20, 11, 0, tzinfo=UTC)
    w_end = w_start + timedelta(hours=1)
    b_start = w_start - timedelta(hours=12)
    fx = _Fixture()
    rows = [
        fx.request(w_start - timedelta(minutes=30), ip="203.0.113.10", req_header_bytes="100"),
        *[fx.request(w_start + timedelta(seconds=i), ip="203.0.113.10", req_header_bytes="1000") for i in range(3)],
        fx.request(w_start - timedelta(minutes=30), ip="", req_header_bytes="100"),
        *[fx.request(w_start + timedelta(seconds=10 + i), ip="", req_header_bytes="1000") for i in range(3)],
        fx.request(w_start - timedelta(minutes=30), ip="198.51.100.20", req_header_bytes="100"),
        *[
            fx.request(w_start + timedelta(seconds=20 + i), ip="198.51.100.20", req_header_bytes="1000")
            for i in range(2)
        ],
    ]
    fx.insert("request_facts", "request", rows)
    with Session() as db:
        db.query("SET session_timezone='UTC'; SET date_time_input_format='best_effort'; SET max_threads=1")
        db.query(fx.seed)
        ch = EmbeddedInsightClient(db)
        params: dict[str, Any] = {
            "service_id": SERVICE,
            "baseline_start": b_start,
            "window_start": w_start,
            "window_end": w_end,
            "baseline_hours": 12.0,
            "window_hours": 1.0,
        }
        cand_params: dict[str, Any] = {}
        cand_sql, _ = _build_ip_outlier(
            {"request_size_anomaly", "connection_abuse"},
            present={"ip", "req_header_bytes", "conn_requests"},
            rollup_span=None,
            filter_clause="",
            candidates={"ip": ["203.0.113.10"]},
            candidate_params=cand_params,
        )
        fb_rows = ch.execute(fallback_sql, params)
        cand_rows = ch.execute(cand_sql, {**params, **cand_params})
        assert [r["ip"] for r in fb_rows] == ["203.0.113.10"]
        assert fb_rows == cand_rows


def test_insight_prewhere_candidate_and_guard_optimizations() -> None:
    from backend.high_scale.insights.batches import _build_beaconing, _build_network_asn, _build_window_url
    from backend.high_scale.insights.rollup import coverage_sql_for_spans

    now = datetime(2026, 12, 24, 3, 0, tzinfo=UTC)
    w_start = now - timedelta(hours=24)
    b_start = w_start - timedelta(hours=168)

    # Standalone outlier detections push window-only candidate subqueries into PREWHERE;
    # network_asn_health scans base once with empty-string guards instead of a second ASN pre-scan.
    for iid in ("request_size_anomaly", "connection_abuse", "orphaned_deep_crawl"):
        rendered = sql_queries._base_sql(
            sql_queries.DETECTIONS[iid],
            iid,
            baseline_hours=168.0,
            window_hours=24.0,
            baseline_start=b_start,
            window_start=w_start,
            window_end=now,
        )
        assert "__CAND_FILTER__" not in rendered
        prewhere_part = rendered.split("PREWHERE ", 1)[1].split(" WHERE ", 1)[0]
        assert "IN (SELECT " in prewhere_part or "IN (SELECT " in rendered.split("PREWHERE ", 1)[1]
        if iid == "orphaned_deep_crawl":
            assert "startsWith(url, '/')" in rendered
            assert "countSubstrings(url, '/') >= 3" in rendered
            assert "position(url, '.') = 0" in rendered
            assert "LIKE '/%/%/%'" not in rendered
    nah_sql = sql_queries._base_sql(
        sql_queries.DETECTIONS["network_asn_health"],
        "network_asn_health",
        baseline_hours=168.0,
        window_hours=24.0,
        baseline_start=b_start,
        window_start=w_start,
        window_end=now,
    )
    assert "__CAND_FILTER__" not in nah_sql
    assert "custom_fields['asn'] IN (" not in nah_sql
    assert "if(custom_fields['ploss'] != ''" in nah_sql
    assert "if(custom_fields['rtt_var'] != ''" in nah_sql
    assert "if(custom_fields['retrans'] != ''" in nah_sql

    # low_and_slow is window-only and evaluates scope, time bounds, and client_ip sample in PREWHERE
    # before ZSTD url substring scanning in WHERE.
    ls_sql = sql_queries._base_sql(
        sql_queries.DETECTIONS["low_and_slow"],
        "low_and_slow",
        baseline_hours=168.0,
        window_hours=24.0,
        baseline_start=b_start,
        window_start=w_start,
        window_end=now,
        row_sample_stride=4,
    )
    ls_pre, ls_where = ls_sql.split("PREWHERE ", 1)[1].split(" WHERE (", 1)
    assert "service_id=" in ls_pre
    assert "event_timestamp >= {window_start:DateTime64(3)}" in ls_pre
    assert "baseline_start" not in ls_pre
    assert "multiSearchAnyCaseInsensitive(url," not in ls_pre
    assert "client_ip != '' AND cityHash64(client_ip) % 4 = 0" in ls_pre
    assert "multiSearchAnyCaseInsensitive(url," in ls_where

    # Sampled batch_beaconing pushes hash predicate into PREWHERE and scans base once.
    bcn_sql, _ = _build_beaconing(
        {"repeated_patterns", "repeated_patterns_fp"},
        present={"ja4"},
        rollup_span=None,
        filter_clause="",
        row_sample_stride=20,
    )
    bcn_pre = bcn_sql.split("PREWHERE ", 1)[1].split(" WHERE (", 1)[0]
    assert "cityHash64(client_ip) % 20 = 0) OR (" in bcn_pre
    assert "cand AS (" not in bcn_sql
    assert bcn_sql.count("FROM base") == 1
    assert "ARRAY JOIN" not in bcn_sql
    assert "GROUP BY GROUPING SETS ((m_ip), (m_fp))" in bcn_sql

    # batch_window_url guards empty/zero numeric fields and gates resp_bytes/ua behind _IMG_COND.
    win_sql, _ = _build_window_url(
        {"tail_latency", "cache_ttl_mismatch", "image_optimization_opportunities", "origin_retries"},
        present={"url", "elapsed", "ttl", "hits", "age", "status", "resp_bytes", "ua", "oretries"},
        rollup_span=None,
        filter_clause="",
        window_start=w_start,
        window_end=now,
    )
    assert "custom_fields['elapsed'] != ''" in win_sql
    assert "custom_fields['ttl'] NOT IN ('', '0')" in win_sql
    assert "custom_fields['oretries'] NOT IN ('', '0')" in win_sql
    assert "custom_fields['resp_bytes'] != ''" in win_sql
    assert "UNION ALL" in win_sql

    # batch_network_asn gates metric parsing per detector candidate set.
    cand_p: dict[str, Any] = {}
    nasn_sql, _ = _build_network_asn(
        {"network_asn_health", "metro_delivery_degradation"},
        present={"asn", "ploss", "rtt_var", "retrans", "metro", "delivery_rate"},
        rollup_span=None,
        filter_clause="",
        baseline_hours=168.0,
        window_hours=24.0,
        candidates={
            "asn": ["64500"],
            "metro": ["501"],
            "nah_asn": ["64500"],
            "amp_asn": [],
            "amp_metro": [],
            "mdd_metro": ["501"],
        },
        candidate_params=cand_p,
        baseline_start=b_start,
        window_start=w_start,
        window_end=now,
    )
    assert "cand_nah_asn_0" in cand_p and "cand_mdd_metro_0" in cand_p
    assert "cand_asn_0" not in cand_p and "cand_metro_0" not in cand_p
    assert "WITH raw AS (SELECT " in nasn_sql and ", base AS (SELECT " in nasn_sql
    raw_select = nasn_sql.split("WITH raw AS (SELECT ", 1)[1].split(" FROM request_facts", 1)[0]
    assert raw_select.count("cand_nah_asn_0") == 1
    assert raw_select.count("cand_mdd_metro_0") == 1
    assert "if(is_nah AND _ploss != '', toFloat64OrNull(_ploss), NULL) AS ploss" in nasn_sql
    assert "if(is_nah AND _rtt_var != '', toFloat64OrNull(_rtt_var), NULL) AS rtt_var" in nasn_sql
    assert "if(is_nah AND _retrans != '', toFloat64OrNull(_retrans), NULL) AS retrans" in nasn_sql
    assert "if(is_mdd, toFloat64OrZero(_delivery_rate), 0.0) AS delivery_rate" in nasn_sql
    assert ":Array(String)}" not in nasn_sql
    for v in cand_p.values():
        _parameter(v)

    # coverage_sql_for_spans pre-aggregates batch_id and emits range OR only for multi-span reads.
    cov_1 = coverage_sql_for_spans([(1000, 4600)])
    assert "GROUP BY shape, hour, batch_id" in cov_1
    assert "toDateTime(" in cov_1
    cov_2 = coverage_sql_for_spans([(1000, 4600), (8200, 11800)])
    assert "GROUP BY shape, hour, batch_id" in cov_2
    assert "toDateTime(1000" in cov_2 and "toDateTime(8200" in cov_2


def test_r22_network_asn_and_latency_dim_sql_shape() -> None:
    from backend.high_scale.insights.batches import _build_latency_dim, _build_network_asn

    b_start = datetime(2026, 11, 20, 0, 0, tzinfo=UTC)
    w_start = datetime(2026, 11, 27, 0, 0, tzinfo=UTC)
    now = datetime(2026, 11, 28, 0, 0, tzinfo=UTC)
    present = {
        "asn",
        "metro",
        "ploss",
        "rtt_var",
        "retrans",
        "tcp_rtt",
        "country",
        "delivery_rate",
        "elapsed",
        "ottfb",
        "pop",
        "server_region",
        "city",
        "region",
    }

    # All 3 network_asn detectors with bounded detailed candidates evaluate JSONExtract once per row in raw.
    all_params: dict[str, Any] = {}
    all_sql, _ = _build_network_asn(
        {"network_asn_health", "asn_metro_performance", "metro_delivery_degradation"},
        present=present,
        rollup_span=None,
        filter_clause="",
        baseline_hours=168.0,
        window_hours=24.0,
        candidates={
            "asn": ["15169", "7922"],
            "metro": ["501", "502"],
            "nah_asn": ["15169"],
            "amp_asn": ["7922"],
            "amp_metro": ["501"],
            "mdd_metro": ["502"],
        },
        candidate_params=all_params,
        baseline_start=b_start,
        window_start=w_start,
        window_end=now,
    )
    assert set(all_params) == {"cand_nah_asn_0", "cand_amp_asn_0", "cand_amp_metro_0", "cand_mdd_metro_0"}
    assert ":Array(String)}" not in all_sql
    for v in all_params.values():
        _parameter(v)
    raw_select = all_sql.split("WITH raw AS (SELECT ", 1)[1].split(" FROM request_facts", 1)[0]
    for pname in ("cand_nah_asn_0", "cand_amp_asn_0", "cand_amp_metro_0", "cand_mdd_metro_0"):
        assert raw_select.count(pname) == 1
    assert "if(dim IN (0, 1), _asn_eff, toLowCardinality('')) AS asn_str" in all_sql
    assert "if(dim IN (1, 2), _metro_eff, toLowCardinality('')) AS metro" in all_sql
    assert "if(is_amp, toFloat64OrZero(_tcp_rtt), 0.0) AS tcp_rtt" in all_sql
    assert "if(is_mdd, toFloat64OrZero(_delivery_rate), 0.0) AS delivery_rate" in all_sql
    assert "GROUPING SETS" not in all_sql
    assert "ARRAY JOIN [toUInt8(0), toUInt8(1), toUInt8(2)] AS dim" in all_sql
    assert "quantileTDigestIf(" not in all_sql
    assert "quantileIf(0.95)(rtt_var, dim = 0 AND is_w) AS w_jitter" in all_sql
    assert "quantileIf(0.50)(p50_val, dim > 0 AND is_w) AS _p50_w" in all_sql
    assert "quantileIf(0.50)(p50_val, dim > 0 AND is_b) AS _p50_b" in all_sql
    assert "countIf(is_w) * 4 AS _w_total" in all_sql
    assert "countIf(is_b) * 8 AS _b_total" in all_sql
    assert "_w_total AS nah_w_total" in all_sql
    assert "_w_total AS amp_w_total" in all_sql
    assert "_w_total AS mdd_w_total" in all_sql
    assert "PREWHERE " in all_sql

    # Combined asn overflow with bounded per-detector lists still avoids win_asns and keeps HAVING guards.
    ov_params: dict[str, Any] = {}
    ov_sql, _ = _build_network_asn(
        {"network_asn_health", "asn_metro_performance", "metro_delivery_degradation"},
        present=present,
        rollup_span=None,
        filter_clause="",
        baseline_hours=168.0,
        window_hours=24.0,
        candidates={
            "asn": None,
            "metro": ["501", "502"],
            "nah_asn": ["15169"],
            "amp_asn": ["7922"],
            "amp_metro": ["501"],
            "mdd_metro": ["502"],
        },
        candidate_params=ov_params,
        baseline_start=b_start,
        window_start=w_start,
        window_end=now,
    )
    assert "GROUP BY custom_fields['asn']" not in ov_sql
    assert "if(dim IN (0, 1), _asn_eff, toLowCardinality('')) AS asn_str" in ov_sql
    assert "asn_str IN JSONExtract({cand_nah_asn_0:String}, 'Array(String)')" in ov_sql
    assert "asn_str IN JSONExtract({cand_amp_asn_0:String}, 'Array(String)')" in ov_sql

    # Detector-level overflow falls back to win_asns while bounded metro still uses flags.
    part_params: dict[str, Any] = {}
    part_sql, _ = _build_network_asn(
        {"network_asn_health", "asn_metro_performance", "metro_delivery_degradation"},
        present=present,
        rollup_span=None,
        filter_clause="",
        baseline_hours=168.0,
        window_hours=24.0,
        candidates={
            "asn": None,
            "metro": ["501", "502"],
            "nah_asn": None,
            "amp_asn": None,
            "amp_metro": ["501"],
            "mdd_metro": ["502"],
        },
        candidate_params=part_params,
        baseline_start=b_start,
        window_start=w_start,
        window_end=now,
    )
    assert "if(_asn != '' AND _asn IN (" in part_sql
    assert "if(dim IN (1, 2), _metro_eff, toLowCardinality('')) AS metro" in part_sql
    assert "is_nah AND _asn_eff != ''" in part_sql
    assert "is_amp AND tcp_rtt > 0 AND _asn_eff != ''" in part_sql
    assert ":Array(String)}" not in part_sql

    # Single active detector with bounded detailed candidates skips raw CTE and JSONExtract in SELECT.
    for det, cands, expected_col in (
        (
            "network_asn_health",
            {"asn": ["15169"], "metro": [], "nah_asn": ["15169"], "amp_asn": [], "amp_metro": [], "mdd_metro": []},
            "if(custom_fields['ploss'] != '', toFloat64OrNull(custom_fields['ploss']), NULL) AS ploss",
        ),
        (
            "asn_metro_performance",
            {
                "asn": ["7922"],
                "metro": ["501"],
                "nah_asn": [],
                "amp_asn": ["7922"],
                "amp_metro": ["501"],
                "mdd_metro": [],
            },
            "toFloat64OrNull(custom_fields['tcp_rtt']) AS tcp_rtt",
        ),
        (
            "metro_delivery_degradation",
            {"asn": [], "metro": ["502"], "nah_asn": [], "amp_asn": [], "amp_metro": [], "mdd_metro": ["502"]},
            "toFloat64OrNull(custom_fields['delivery_rate']) AS delivery_rate",
        ),
    ):
        one_params: dict[str, Any] = {}
        one_sql, _ = _build_network_asn(
            {det},
            present=present,
            rollup_span=None,
            filter_clause="",
            baseline_hours=168.0,
            window_hours=24.0,
            candidates=cands,
            candidate_params=one_params,
            baseline_start=b_start,
            window_start=w_start,
            window_end=now,
        )
        assert "WITH raw AS (" not in one_sql
        one_select = one_sql.split("WITH base AS (SELECT ", 1)[1].split(" FROM request_facts", 1)[0]
        assert "JSONExtract(" not in one_select
        assert expected_col in one_select
        assert ":Array(String)}" not in one_sql

    # latency_dim uses constant UInt8 ARRAY JOIN, pure-LC guard ahead of elapsed, and drops ottfb from main scan.
    lat_all, _ = _build_latency_dim(
        {"pop_latency_regression", "region_latency", "city_latency_regressions"},
        present=present,
        rollup_span=None,
        filter_clause="",
        baseline_hours=168.0,
        window_hours=24.0,
    )
    assert "GROUPING SETS ((pop), (server_region), (city, region_raw, country_raw))" in lat_all
    assert "arrayFilter(" not in lat_all
    assert "quantileTDigestIf(" not in lat_all
    assert "custom_fields['ottfb']" not in lat_all
    assert "CAST(NULL AS Nullable(Float64)) AS ottfb_p95" in lat_all
    assert (
        "(custom_fields['pop'] != '' OR custom_fields['server_region'] != '' OR custom_fields['city'] != '') "
        "AND custom_fields['elapsed'] != ''"
    ) in lat_all
    assert "grouping(pop) AS g_pop" in lat_all
    assert (
        "HAVING multiIf("
        "grouping(pop) = 0, pop != '' AND w_total >= 20 AND b_total >= 50, "
        "grouping(server_region) = 0, server_region != '' AND w_total >= 20 AND b_total >= 50, "
        "grouping(city) = 0, city != '' AND w_total >= 10 AND b_total >= 50, 0)" in lat_all
    )
    city_win_sub = (
        lat_all.split("win_cities", 1)[0]
        if "win_cities" in lat_all
        else lat_all.split("GROUP BY custom_fields['city']", 1)[0]
    )
    assert "custom_fields['city'] != ''" in city_win_sub
    assert "quantileIf(0.95)(assumeNotNull(elapsed), is_w) / 1000.0 AS w_p95" in lat_all
    assert "quantileIf(0.95)(assumeNotNull(elapsed), is_b) / 1000.0 AS b_p95" in lat_all
    assert ":Array(String)}" not in lat_all

    lat_two, _ = _build_latency_dim(
        {"pop_latency_regression", "region_latency"},
        present=present,
        rollup_span=None,
        filter_clause="",
    )
    assert "GROUPING SETS ((pop), (server_region))" in lat_two

    lat_reg, _ = _build_latency_dim({"region_latency"}, present=present, rollup_span=None, filter_clause="")
    assert "ARRAY JOIN" not in lat_reg and "WHERE server_region != '' GROUP BY server_region" in lat_reg
    assert "custom_fields['ottfb']" not in lat_reg
    assert "CAST(NULL AS Nullable(Float64)) AS ottfb_p95" in lat_reg
    assert "quantileTDigestIf(" not in lat_reg
    assert "quantileIf(0.95)(assumeNotNull(elapsed), is_w) / 1000.0 AS w_p95" in lat_reg

    lat_city, _ = _build_latency_dim({"city_latency_regressions"}, present=present, rollup_span=None, filter_clause="")
    assert "ARRAY JOIN" not in lat_city and "WHERE city != '' GROUP BY city, region, country" in lat_city
    assert "quantileIf(0.95)(assumeNotNull(elapsed), is_w) / 1000.0 AS w_p95" in lat_city


def test_r23_hs_insight_tier2_sql_shape() -> None:
    from backend.high_scale.insights.batches import (
        _build_beaconing,
        _build_origin_perf,
        _build_url_perf,
        _build_url_perf_candidates,
    )

    orig_sql, _ = _build_origin_perf(
        {"origin_latency_spike", "timeout_split"},
        present={"ottfb", "url", "oconnect_ms"},
        rollup_span=None,
        filter_clause="",
        baseline_hours=168.0,
    )
    assert "round(w_p95, 1) AS url_p95_ms" in orig_sql
    assert orig_sql.count("quantileTDigestIf(0.95)(ottfb, is_w)") == 1
    assert "UNION ALL" not in orig_sql
    assert "url AS url" not in orig_sql and "AS url," not in orig_sql
    orig_urls_sql, _ = batches._build_origin_perf_urls(filter_clause="")
    assert "ORDER BY url_p95_ms DESC LIMIT 10" in orig_urls_sql
    assert "oconnect_ms" not in orig_urls_sql

    guarded_gaps = (
        "if(n_events >= 13, arraySlice(arrayDifference(arraySort(groupUniqArray(sec))), 2), "
        "CAST([], 'Array(Int64)')) AS gaps_arr"
    )
    for stride in (1, 20):
        bcn_sql, _ = _build_beaconing(
            {"repeated_patterns", "repeated_patterns_fp"},
            present={"ja4"},
            rollup_span=None,
            filter_clause="",
            row_sample_stride=stride,
        )
        assert guarded_gaps in bcn_sql

    url_present = {"url", "elapsed"}
    url_cand_sql = _build_url_perf_candidates(
        {"latency_regression"}, present=url_present, rollup_span=None, filter_clause=""
    )
    assert "AND (custom_fields['elapsed'] != '') WHERE " in url_cand_sql
    assert "AND (url != '')" in url_cand_sql.split(" WHERE ", 1)[1]

    url_fallback_sql, _ = _build_url_perf(
        {"latency_regression"}, present=url_present, rollup_span=None, filter_clause="", candidates={"url": None}
    )
    assert "AND (custom_fields['elapsed'] != '') WHERE " in url_fallback_sql
    assert "AND (url != '')" in url_fallback_sql.split(" WHERE ", 1)[1]
    assert "WHERE url != '' " in url_fallback_sql.split("FROM base", 1)[1]

    c_params: dict[str, Any] = {}
    url_pre_sql, _ = _build_url_perf(
        {"latency_regression"},
        present=url_present,
        rollup_span=None,
        filter_clause="",
        candidates={"url": ["/api/v1"]},
        candidate_params=c_params,
    )
    url_pre, url_where = url_pre_sql.split(" PREWHERE ", 1)[1].split(" WHERE ", 1)
    assert "custom_fields['elapsed'] != ''" in url_pre
    assert "cand_url" not in url_pre
    assert "AND (url != '' AND url IN JSONExtract({cand_url_0:String}, 'Array(String)'))" in url_where
    assert "WHERE url != '' " not in url_pre_sql.split("FROM base", 1)[1]

    assert sql_queries._STALE_CHROME_WIN_FILTER.count("extract(") == 1
    assert "AS _chrome_ver) != '' AND toInt32OrZero(_chrome_ver) < 131" in sql_queries._STALE_CHROME_WIN_FILTER
    b_start = datetime(2026, 11, 20, 0, 0, tzinfo=UTC)
    w_start = datetime(2026, 11, 27, 0, 0, tzinfo=UTC)
    now = datetime(2026, 11, 28, 0, 0, tzinfo=UTC)
    stale_sql = sql_queries._base_sql(
        sql_queries.DETECTIONS["stale_browser_version"],
        "stale_browser_version",
        baseline_hours=168.0,
        window_hours=24.0,
        baseline_start=b_start,
        window_start=w_start,
        window_end=now,
    )
    stale_pre, stale_where = stale_sql.split("FROM request_facts PREWHERE ", 1)[1].split(" WHERE ", 1)
    assert "AS _chrome_ver) != '' AND toInt32OrZero(_chrome_ver) < 131" in stale_pre
    assert "by_ua AS (" not in stale_sql
    assert "GROUP BY cv HAVING" in stale_sql
    assert "extract(ua," not in stale_sql
    assert "multiSearchAnyCaseInsensitive(ua, ['bot', 'crawler', 'spider'])" not in stale_sql
    assert "_chrome_ver IN (SELECT extract(" not in stale_sql
    assert "chrome_version != ''" not in stale_where
    assert "toInt32OrZero(chrome_version)" not in stale_where


def test_r46_hs_insights_queries_shape_and_chdb_parity() -> None:
    from chdb.session import Session

    from backend.high_scale.insights.batches import _build_latency_dim, _build_network_asn
    from tests.high_scale._ch_test_helpers import EmbeddedInsightClient
    from tests.high_scale.test_schema import SERVICE, _Fixture

    now = datetime(2026, 12, 25, 12, 0, tzinfo=UTC)
    w_start = now - timedelta(hours=1)
    b_start = w_start - timedelta(hours=2)

    # 1. SQL shape invariants for crawler_disparity and low_and_slow.
    crawler_sql = sql_queries._base_sql(
        sql_queries.DETECTIONS["crawler_disparity"],
        "crawler_disparity",
        baseline_hours=2.0,
        window_hours=1.0,
        baseline_start=b_start,
        window_start=w_start,
        window_end=now,
    )
    assert (
        "if(NOT is_bot_ua AND ip != '', multiSearchAnyCaseInsensitive(ua, ['-user', '-externalfetcher']), 0) AS is_ref_ua"
        in crawler_sql
    )
    assert "multiSearchAnyCaseInsensitive(custom_fields['ua'], " in crawler_sql
    assert ") AS is_bot_ua" in crawler_sql
    assert "toLowCardinality(if(is_bot_ua AND raw_tok != ''," in crawler_sql
    assert "toLowCardinality(if(ua_ref_tok != '', ua_ref_tok," in crawler_sql
    assert "WHERE bot_stem != '' OR ref_stem != ''" in crawler_sql
    assert "GROUP BY GROUPING SETS ((bot_stem), (ref_stem, is_w))" in crawler_sql
    assert "(NOT is_w) AS is_b" in crawler_sql.split("with_bots AS (", 1)[1].split("expanded AS (", 1)[0]
    assert "WHERE (custom_fields['ua'] != '')" not in crawler_sql.split(", pre AS (", 1)[0]

    ls_sql_exact = sql_queries._base_sql(
        sql_queries.DETECTIONS["low_and_slow"],
        "low_and_slow",
        baseline_hours=2.0,
        window_hours=1.0,
        baseline_start=b_start,
        window_start=w_start,
        window_end=now,
        weight_counts=False,
        constant_sample_weight=True,
        row_sample_stride=1,
    )
    ls_base_sel, ls_rest = ls_sql_exact.split(" FROM request_facts PREWHERE ", 1)
    ls_pre, ls_where = ls_rest.split(" WHERE (", 1)
    assert "_sample_weight" not in ls_base_sel
    assert " AS is_b" not in ls_base_sel and " AS is_w" not in ls_base_sel
    assert "client_ip != ''" in ls_pre
    assert "ip != ''" not in ls_where

    # 2. chdb parity across all 4 queries.
    fx = _Fixture()
    rows: list[dict[str, Any]] = []

    # crawler_disparity: 55 window GPTBot crawls (55 KB), 1 baseline GPTBot crawl, 1 window + 1 baseline referral via referer,
    # 1 window referral via -user UA, plus dead rows with no bot stem and no referer domain.
    for i in range(110):
        rows.append(
            fx.request(
                w_start + timedelta(seconds=i + 1),
                "/doc",
                ua="GPTBot/1.0 (+https://openai.com/gptbot)",
                resp_bytes="1000",
                ip=f"198.51.100.{i % 5 + 1}",
            )
        )
    rows.append(
        fx.request(
            b_start + timedelta(minutes=10),
            "/doc",
            ua="GPTBot/1.0 (+https://openai.com/gptbot)",
            resp_bytes="2000",
            ip="198.51.100.99",
        )
    )
    rows.append(
        fx.request(
            w_start + timedelta(minutes=5),
            "/landing",
            ua="Mozilla/5.0",
            referer="https://openai.com/search",
            ip="203.0.113.10",
        )
    )
    rows.append(
        fx.request(
            b_start + timedelta(minutes=20),
            "/landing",
            ua="Mozilla/5.0",
            referer="https://openai.com/old",
            ip="203.0.113.11",
        )
    )
    rows.append(
        fx.request(
            b_start + timedelta(minutes=25),
            "/landing",
            ua="GPT-User/1.0",
            referer="",
            ip="203.0.113.12",
        )
    )
    rows.append(
        fx.request(
            w_start + timedelta(minutes=6),
            "/dead",
            ua="CustomAgent-User/1.0",
            referer="-",
            ip="",
        )
    )
    rows.append(
        fx.request(
            w_start + timedelta(minutes=7),
            "/dead",
            ua="Mozilla/5.0",
            referer="/relative",
            ip="203.0.113.13",
        )
    )

    # batch_latency_dim: pop/region/city regressions + baseline-only city + empty dims.
    for i in range(50):
        rows.append(
            fx.request(
                b_start + timedelta(minutes=1 + i),
                "/lat",
                pop="IAD",
                server_region="us-east",
                city="Ashburn",
                region="VA",
                country="US",
                elapsed="100000",
            )
        )
        rows.append(
            fx.request(
                b_start + timedelta(minutes=1 + i),
                "/lat",
                pop="",
                server_region="",
                city="OldCity",
                region="TX",
                country="US",
                elapsed="100000",
            )
        )
    for i in range(25):
        rows.append(
            fx.request(
                w_start + timedelta(seconds=10 + i),
                "/lat",
                pop="IAD",
                server_region="us-east",
                city="Ashburn",
                region="VA",
                country="US",
                elapsed="700000",
                ottfb="250000",
            )
        )

    # batch_network_asn: nah (ASN 15169 with valid 0.0 baseline ploss/retrans), amp (ASN 7922, metro 501, US),
    # mdd (metro 502), plus non-US amp row and zero/invalid tcp_rtt & delivery_rate rows that must be dropped.
    for i in range(100):
        rows.append(
            fx.request(
                b_start + timedelta(seconds=i + 1),
                "/n",
                asn="15169",
                ploss="0",
                rtt_var="1000",
                retrans="0",
                country="US",
            )
        )
    for i in range(55):
        rows.append(
            fx.request(
                w_start + timedelta(seconds=i + 1),
                "/n",
                asn="15169",
                ploss="0.05",
                rtt_var="5000",
                retrans="1.0",
                country="US",
            )
        )
    for i in range(50):
        rows.append(
            fx.request(
                b_start + timedelta(seconds=200 + i),
                "/a",
                asn="7922",
                metro="501",
                tcp_rtt="20000",
                country="US",
            )
        )
    for i in range(25):
        rows.append(
            fx.request(
                w_start + timedelta(seconds=200 + i),
                "/a",
                asn="7922",
                metro="501",
                tcp_rtt="60000",
                country="US",
            )
        )
    rows.extend(
        [
            fx.request(w_start + timedelta(seconds=300), "/a", asn="7922", metro="501", tcp_rtt="0", country="US"),
            fx.request(w_start + timedelta(seconds=301), "/a", asn="7922", metro="501", tcp_rtt="bad", country="US"),
            fx.request(w_start + timedelta(seconds=302), "/a", asn="7922", metro="501", tcp_rtt="900000", country="CA"),
        ]
    )
    for i in range(50):
        rows.append(
            fx.request(b_start + timedelta(seconds=400 + i), "/m", metro="502", delivery_rate="100000", country="US")
        )
    for i in range(25):
        rows.append(
            fx.request(w_start + timedelta(seconds=400 + i), "/m", metro="502", delivery_rate="20000", country="US")
        )
    rows.extend(
        [
            fx.request(w_start + timedelta(seconds=500), "/m", metro="502", delivery_rate="0", country="US"),
            fx.request(w_start + timedelta(seconds=501), "/m", metro="502", delivery_rate="bad", country="US"),
        ]
    )

    # low_and_slow: valid prober + empty-IP probe rows that PREWHERE must exclude.
    for i, path in enumerate(("/admin/1", "/.env", "/.git/config", "/wp-login.php", "/phpmyadmin/")):
        rows.append(fx.request(w_start + timedelta(minutes=i * 5), path, ip="198.51.120.7"))
        rows.append(fx.request(w_start + timedelta(minutes=i * 5), path, ip=""))

    fx.insert("request_facts", "request", rows)
    present = set(ALL_FIELDS)
    params = {
        "service_id": SERVICE,
        "baseline_start": b_start,
        "window_start": w_start,
        "window_end": now,
        "baseline_hours": 2.0,
        "window_hours": 1.0,
    }

    with Session() as db:
        db.query("SET session_timezone='UTC'; SET date_time_input_format='best_effort'; SET max_threads=1")
        db.query(fx.seed)
        client = EmbeddedInsightClient(db)

        crawler_out = client.execute(crawler_sql, params)
        assert len(crawler_out) == 1
        assert crawler_out[0]["label"] == "gptbot"
        assert float(crawler_out[0]["w_crawls"]) == pytest.approx(110.0)
        assert float(crawler_out[0]["w_referrals"]) == pytest.approx(1.0)
        assert float(crawler_out[0]["w_bytes"]) == pytest.approx(110_000.0)
        assert float(crawler_out[0]["baseline_crawls_per_referral"]) == pytest.approx(0.5)

        lat_sql, _ = _build_latency_dim(
            {"pop_latency_regression", "region_latency", "city_latency_regressions"},
            present=present,
            rollup_span=None,
            filter_clause="",
            baseline_hours=2.0,
            window_hours=1.0,
            baseline_start=b_start,
            window_start=w_start,
            window_end=now,
        )
        lat_out = {(int(r["g_pop"]), int(r["g_reg"]), int(r["g_city"])): r for r in client.execute(lat_sql, params)}
        assert set(lat_out) == {(0, 1, 1), (1, 0, 1), (1, 1, 0)}
        assert lat_out[(0, 1, 1)]["pop"] == "IAD" and lat_out[(0, 1, 1)]["ottfb_p95"] is None
        assert lat_out[(1, 0, 1)]["server_region"] == "us-east"
        assert lat_out[(1, 0, 1)]["ottfb_p95"] is None
        ottfb_spec = batches._build_region_latency_ottfb(
            ["us-east"], filter_clause="", window_hours=1.0, window_start=w_start, window_end=now
        )
        assert ottfb_spec is not None
        ottfb_rows = client.execute(ottfb_spec[0], {**params, **ottfb_spec[1]})
        assert len(ottfb_rows) == 1 and float(ottfb_rows[0]["ottfb_p95"]) == pytest.approx(250.0)
        assert lat_out[(1, 1, 0)]["city"] == "Ashburn" and lat_out[(1, 1, 0)]["ottfb_p95"] is None

        # Test all 3 dims + all 2-dim subsets + overflow win_asns fallback in batch_network_asn.
        for active_set, expected_keys in (
            (
                {"network_asn_health", "asn_metro_performance", "metro_delivery_degradation"},
                {(0, 1, "15169", ""), (0, 0, "7922", "501"), (1, 0, "", "502")},
            ),
            ({"network_asn_health", "asn_metro_performance"}, {(0, 1, "15169", ""), (0, 0, "7922", "501")}),
            ({"network_asn_health", "metro_delivery_degradation"}, {(0, 1, "15169", ""), (1, 0, "", "502")}),
            ({"asn_metro_performance", "metro_delivery_degradation"}, {(0, 0, "7922", "501"), (1, 0, "", "502")}),
        ):
            c_params: dict[str, Any] = {}
            cands = {
                "asn": ["15169", "7922"],
                "metro": ["501", "502"],
                "nah_asn": ["15169"] if "network_asn_health" in active_set else [],
                "amp_asn": ["7922"] if "asn_metro_performance" in active_set else [],
                "amp_metro": ["501"] if "asn_metro_performance" in active_set else [],
                "mdd_metro": ["502"] if "metro_delivery_degradation" in active_set else [],
            }
            nasn_sql, _ = _build_network_asn(
                active_set,
                present=present,
                rollup_span=None,
                filter_clause="",
                baseline_hours=2.0,
                window_hours=1.0,
                candidates=cands,
                candidate_params=c_params,
                baseline_start=b_start,
                window_start=w_start,
                window_end=now,
            )
            got = {
                (int(r["g_asn"]), int(r["g_metro"]), str(r["asn_str"]), str(r["metro"])): r
                for r in client.execute(nasn_sql, {**params, **c_params})
            }
            assert set(got) == expected_keys
            if (0, 1, "15169", "") in got:
                assert int(got[(0, 1, "15169", "")]["nah_w_total"]) == 55
                assert int(got[(0, 1, "15169", "")]["nah_b_total"]) == 100
                assert float(got[(0, 1, "15169", "")]["b_ploss"]) == pytest.approx(0.0)
                assert float(got[(0, 1, "15169", "")]["w_ploss"]) == pytest.approx(0.05)
            if (0, 0, "7922", "501") in got:
                assert int(got[(0, 0, "7922", "501")]["amp_w_total"]) == 25
                assert int(got[(0, 0, "7922", "501")]["amp_b_total"]) == 50
                assert float(got[(0, 0, "7922", "501")]["amp_w_med"]) == pytest.approx(60.0)
            if (1, 0, "", "502") in got:
                assert int(got[(1, 0, "", "502")]["mdd_w_total"]) == 25
                assert int(got[(1, 0, "", "502")]["mdd_b_total"]) == 50
                assert float(got[(1, 0, "", "502")]["mdd_w_med"]) == pytest.approx(20000.0)

        ov_params: dict[str, Any] = {}
        ov_sql, _ = _build_network_asn(
            {"network_asn_health", "asn_metro_performance", "metro_delivery_degradation"},
            present=present,
            rollup_span=None,
            filter_clause="",
            baseline_hours=2.0,
            window_hours=1.0,
            candidates={
                "asn": None,
                "metro": None,
                "nah_asn": None,
                "amp_asn": None,
                "amp_metro": None,
                "mdd_metro": None,
            },
            candidate_params=ov_params,
            baseline_start=b_start,
            window_start=w_start,
            window_end=now,
        )
        ov_got = {
            (int(r["g_asn"]), int(r["g_metro"]), str(r["asn_str"]), str(r["metro"]))
            for r in client.execute(ov_sql, {**params, **ov_params})
        }
        assert ov_got == {(0, 1, "15169", ""), (0, 0, "7922", "501"), (1, 0, "", "502")}

        low_out = client.execute(ls_sql_exact, params)
        assert [r["ip"] for r in low_out] == ["198.51.120.7"]
        assert int(low_out[0]["hits"]) == 5


def test_r53_hs_insight_query_optimizations(monkeypatch: pytest.MonkeyPatch) -> None:
    from backend.high_scale.insights.batches import (
        _build_ip_outlier,
        _build_ip_outlier_candidates,
        _build_latency_dim,
        _build_network_asn,
        _build_network_asn_candidates,
    )

    present = set(ALL_FIELDS)

    # 1. batch_ip_outlier: max(conn_requests) >= 50 and ip_not_empty in PREWHERE when stride == 1 (v1 and v2).
    for flag, ip_pred, conn_expr in (
        ("false", "client_ip != ''", "toInt64OrNull(custom_fields['conn_requests'])"),
        ("true", "isNotNull(client_ip)", "`_cf_conn_requests`"),
    ):
        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", flag)
        cand_sql = _build_ip_outlier_candidates(
            {"request_size_anomaly", "connection_abuse"},
            present=present,
            rollup_span=None,
            filter_clause="",
        )
        cand_pre, cand_rest = cand_sql.split("event_timestamp < {window_end:DateTime64(3)}", 1)[1].split(" WHERE ", 1)
        assert f"AND ({ip_pred})" in cand_pre
        assert ip_pred not in cand_rest.split(" GROUP BY ", 1)[0]
        assert "(ca_w_total >= 5 AND max_reqs >= 50)" in cand_sql
        assert f"{conn_expr} AS _ca_val" in cand_sql and cand_sql.count(f"{conn_expr} AS _ca_val") == 1
        assert "maxIf(_ca_val, _ca_val > 0) AS max_reqs" in cand_sql

        fb_sql, _ = _build_ip_outlier(
            {"request_size_anomaly", "connection_abuse"},
            present=present,
            rollup_span=None,
            filter_clause="",
            candidates={"ip": None},
        )
        fb_win, fb_base = fb_sql.split(") SELECT ", 1)
        rs_guard = "isNotNull(`_cf_req_header_bytes`)" if flag == "true" else "custom_fields['req_header_bytes'] != ''"
        for branch in (fb_win, fb_base):
            branch_pre = branch.split(" PREWHERE ", 1)[1].split(" WHERE ", 1)[0]
            assert f"AND {ip_pred}" in branch_pre
            assert branch_pre.index(rs_guard) < branch_pre.index(ip_pred)
        assert "HAVING rs_w_total >= 3 OR (ca_w_total >= 5 AND max_reqs >= 50)" in fb_win
        assert "INNER JOIN win AS w ON b.raw_ip = w.raw_ip" in fb_base

    # 2. batch_latency_dim: skips win_cities second scan and enforces tuple counts via HAVING.
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "false")
    lat_sql, _ = _build_latency_dim(
        {"pop_latency_regression", "region_latency", "city_latency_regressions"},
        present=present,
        rollup_span=None,
        filter_clause="",
    )
    assert "IN (SELECT custom_fields['city']" not in lat_sql
    assert "city_ok" not in lat_sql
    assert "grouping(city) = 0, city != '' AND w_total >= 10 AND b_total >= 50" in lat_sql

    # 3. batch_network_asn_candidates pushes minimal non-empty predicate into PREWHERE,
    # and _win_asns_sql / _win_metros_sql use PREWHERE (v1 and v2).
    for flag, asn_pred, metro_pred in (
        ("false", "custom_fields['asn'] != ''", "custom_fields['metro'] != ''"),
        ("true", "isNotNull(`_cf_asn`)", "isNotNull(`_cf_metro`)"),
    ):
        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", flag)
        for active_set, expected_pre in (
            (
                {"network_asn_health", "asn_metro_performance", "metro_delivery_degradation"},
                f"({asn_pred} OR {metro_pred})",
            ),
            ({"network_asn_health", "asn_metro_performance"}, f"({asn_pred})"),
            ({"network_asn_health", "metro_delivery_degradation"}, f"({asn_pred} OR {metro_pred})"),
            ({"asn_metro_performance", "metro_delivery_degradation"}, f"({metro_pred})"),
        ):
            nasn_cand = _build_network_asn_candidates(
                active_set,
                present=present,
                rollup_span=None,
                filter_clause="",
            )
            nasn_pre = nasn_cand.split("event_timestamp < {window_end:DateTime64(3)}", 1)[1].split(" WHERE ", 1)[0]
            assert nasn_pre.endswith(f"AND {expected_pre}")

        nasn_sql, _ = _build_network_asn(
            {"network_asn_health", "asn_metro_performance", "metro_delivery_degradation"},
            present=present,
            rollup_span=None,
            filter_clause="",
        )
        assert f"AND ({asn_pred}) WHERE " in nasn_sql
        assert f"AND ({metro_pred}) WHERE " in nasn_sql
        assert f"WHERE ({asn_pred}) GROUP BY " not in nasn_sql
        assert f"WHERE ({metro_pred}) GROUP BY " not in nasn_sql

    # 4. crawler_disparity filters g_bot = 0 rows before ARRAY JOIN while keeping zero-referral bots.
    crawler_sql = sql_queries._base_sql(sql_queries.DETECTIONS["crawler_disparity"], "crawler_disparity")
    with_bots_seg, after_wb = crawler_sql.split("with_bots AS (", 1)[1].split("expanded AS (", 1)
    assert "row_number() OVER () AS rn" in with_bots_seg
    assert "min(g_ref) OVER () AS min_g_ref" in with_bots_seg
    expanded_seg = after_wb.split("combined AS (", 1)[0]
    assert (
        "FROM (SELECT g_ref, ref_stem, ref_cons, is_w, is_b, ip_state, bots FROM with_bots "
        "WHERE length(bots) > 0 AND (g_ref = 0 OR (min_g_ref = 1 AND rn = 1))) AS wb ARRAY JOIN bots AS b"
    ) in expanded_seg


def test_r56_hs_insight_top5_optimizations(monkeypatch: pytest.MonkeyPatch) -> None:
    from backend.high_scale.insights.batches import (
        _build_ip_outlier_baseline,
        _build_ip_outlier_candidates,
        _build_ip_outlier_finalists,
        _build_latency_dim,
        _build_network_asn_candidates,
        _build_network_asn_phase2_specs,
        _build_region_latency_ottfb,
        _ip_outlier_finalists,
        _merge_ip_outlier_phase3,
        _merge_network_asn_phase2,
        _parse_ip_outlier_candidates,
    )

    present = set(ALL_FIELDS)
    now = datetime(2026, 12, 26, 12, 0, tzinfo=UTC)
    w_start = now - timedelta(hours=24)
    b_start = w_start - timedelta(hours=168)

    # 1. low_and_slow 2-phase SQL (v1 and v2 with url_is_probe).
    for flag, has_probe, expected_ip_pre in (
        ("false", False, "client_ip != ''"),
        ("true", True, "url_is_probe = 1 AND isNotNull(client_ip)"),
    ):
        table = "request_facts_v2" if flag == "true" else "request_facts"
        ls_c = sql_queries.low_and_slow_candidates_sql(table=table, has_url_is_probe=has_probe)
        assert "LIMIT 2001" in ls_c
        assert "toUnixTimestamp(max(event_timestamp)) - toUnixTimestamp(min(event_timestamp))) >= 600" in ls_c
        assert "< 0.2" not in ls_c
        assert expected_ip_pre in ls_c
        if flag == "false":
            assert "url" not in ls_c
        ls_p2 = sql_queries.low_and_slow_sql(
            "client_ip IN JSONExtract({cand_ls_ip_0:String}, 'Array(String)')",
            table=table,
            has_url_is_probe=has_probe,
        )
        assert "toUnixTimestamp(event_timestamp) AS sec" not in ls_p2
        assert "toInt64(toUnixTimestamp(max(event_timestamp)) - toUnixTimestamp(min(event_timestamp)))" in ls_p2
        if has_probe:
            assert "url_is_probe = 1" in ls_p2
        assert sql_queries._PROBE_PREWHERE in ls_p2.split(" WHERE (", 1)[1]

    # 2. low_and_slow v2 two-phase short-circuit + fallback when >2000 candidates; v1 skips Phase 1.
    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: ALL_FIELDS)
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true")
    monkeypatch.setattr(evaluator, "_has_url_is_probe", lambda _client, table: table == "request_facts_v2")

    class _R56Client(_BatchFakeClient):
        def __init__(self, ls_cands: list[dict[str, Any]], lat_rows: list[dict[str, Any]] | None = None) -> None:
            rows: dict[str, list[dict[str, Any]]] = {}
            if lat_rows is not None:
                rows["batch_latency_dim"] = lat_rows
            super().__init__(rows=rows)
            self._ls_cands = ls_cands

        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            if "/* insight:low_and_slow_candidates */" in sql:
                self.calls.append((sql, params or {}))
                return self._ls_cands
            return super().execute(sql, params)

    empty_ls_client = _R56Client([], lat_rows=[])
    evaluator._evaluate(
        SimpleNamespace(service_id="svc-r56-empty", client=empty_ls_client),  # type: ignore[arg-type]
        24.0,
        168.0,
        None,
        now.isoformat(),
        False,
        "",
        {},
        frozenset(ALL_FIELDS),
        bypass_history_cache=True,
    )
    empty_q = empty_ls_client.queries()
    assert "low_and_slow_candidates" in empty_q and "low_and_slow" not in empty_q
    assert "region_latency_ottfb" not in empty_q

    ov_ls_client = _R56Client([{"ip": f"198.51.100.{i % 250}"} for i in range(2001)])
    evaluator._evaluate(
        SimpleNamespace(service_id="svc-r56-ov", client=ov_ls_client),  # type: ignore[arg-type]
        24.0,
        168.0,
        None,
        now.isoformat(),
        False,
        "",
        {},
        frozenset(ALL_FIELDS),
        bypass_history_cache=True,
    )
    assert "client_ip IN arrayFilter(" not in ov_ls_client.queries()["low_and_slow"][0]
    assert "IN JSONExtract(" not in ov_ls_client.queries()["low_and_slow"][0]

    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "false")
    v1_ls_client = _R56Client([{"ip": "198.51.100.1"}])
    evaluator._evaluate(
        SimpleNamespace(service_id="svc-r56-v1", client=v1_ls_client),  # type: ignore[arg-type]
        24.0,
        168.0,
        None,
        now.isoformat(),
        False,
        "",
        {},
        frozenset(ALL_FIELDS),
        bypass_history_cache=True,
    )
    v1_q = v1_ls_client.queries()
    assert "low_and_slow_candidates" not in v1_q
    assert f" WHERE ({sql_queries._PROBE_PREWHERE})" in v1_q["low_and_slow"][0]

    # 3. latency_dim pure-LC guard precedes elapsed; omits win_cities; ottfb follow-up only when regressed.
    for flag, lc_guard, el_guard in (
        (
            "false",
            "(custom_fields['pop'] != '' OR custom_fields['server_region'] != '' OR custom_fields['city'] != '')",
            "custom_fields['elapsed'] != ''",
        ),
        (
            "true",
            "(custom_fields['pop'] != '' OR custom_fields['server_region'] != '' OR custom_fields['city'] != '')",
            "isNotNull(`_cf_elapsed`)",
        ),
    ):
        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", flag)
        lat_sql, _ = _build_latency_dim(
            {"pop_latency_regression", "region_latency", "city_latency_regressions"},
            present=present,
            rollup_span=None,
            filter_clause="",
            baseline_hours=168.0,
            window_hours=24.0,
            baseline_start=b_start,
            window_start=w_start,
            window_end=now,
        )
        assert f"{lc_guard} AND {el_guard}" in lat_sql
        assert "ottfb" not in lat_sql.split("CAST(NULL AS Nullable(Float64)) AS ottfb_p95", 1)[0]
        assert "IN (SELECT custom_fields['city']" not in lat_sql
        assert _build_region_latency_ottfb([], filter_clause="") is None
        ottfb_spec = _build_region_latency_ottfb(["us-east"], filter_clause="", window_hours=24.0)
        assert ottfb_spec is not None and "/* insight:region_latency_ottfb */" in ottfb_spec[0]

    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "false")
    reg_client = _R56Client(
        [],
        lat_rows=[
            {
                "g_pop": 1,
                "g_reg": 0,
                "g_city": 1,
                "pop": "",
                "server_region": "us-east",
                "city": "",
                "region": "",
                "country": "",
                "w_p95": 500.0,
                "b_p95": 100.0,
                "w_total": 30,
                "b_total": 60,
                "ottfb_p95": None,
            }
        ],
    )
    evaluator._evaluate(
        SimpleNamespace(service_id="svc-r56-reg", client=reg_client),  # type: ignore[arg-type]
        24.0,
        168.0,
        None,
        now.isoformat(),
        False,
        "",
        {},
        frozenset(ALL_FIELDS),
        bypass_history_cache=True,
    )
    assert "region_latency_ottfb" in reg_client.queries()

    # 4. history query aggregates by (hour_bucket, batch_id) and preserves caller/default max_threads.
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    monkeypatch.setattr("backend.high_scale.insights.evaluator.is_real_clickhouse_client", lambda _c: True)

    class _SettingsClient:
        def __init__(self) -> None:
            self.hist_settings: list[Any] = []
            self.hist_sql: str = ""

        def execute(
            self, sql: str, params: dict[str, Any] | None = None, *, settings: dict[str, str] | None = None
        ) -> list[dict[str, Any]]:
            if "/* insight:history */" in sql:
                self.hist_sql = sql
                self.hist_settings.append(settings)
                return [{"earliest": None, "window_total": 0, "hours": []}]
            return []

    for q_settings, expected_mt in ((None, None), ({"max_threads": "8"}, "8"), ({"max_threads": "3"}, "3")):
        sc = _SettingsClient()
        evaluator._evaluate(
            SimpleNamespace(service_id=f"svc-r56-mt-{expected_mt}", client=sc),  # type: ignore[arg-type]
            1.0,
            24.0,
            None,
            now.isoformat(),
            False,
            "",
            {},
            frozenset(ALL_FIELDS),
            query_settings=q_settings,
            bypass_history_cache=True,
        )
        assert ") GROUP BY hour_bucket)" in sc.hist_sql
        assert "GROUP BY hour_bucket, batch_id" not in sc.hist_sql
        assert "sum(cityHash64(batch_id)) AS h_checksum" in sc.hist_sql
        assert sc.hist_settings[0].get("optimize_aggregation_in_order") == "1"
        assert sc.hist_settings[0].get("max_threads") == expected_mt

    # 5. batch_ip_outlier 3-phase: w_stride scaling, empty detector column skipping, exact tail filter, Phase 3.
    for flag, rs_col, ca_col in (
        ("false", "req_header_bytes", "conn_requests"),
        ("true", "_cf_req_header_bytes", "_cf_conn_requests"),
    ):
        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", flag)
        io_c = _build_ip_outlier_candidates(
            {"request_size_anomaly", "connection_abuse"},
            present=present,
            rollup_span=None,
            filter_clause="",
            window_hours=24.0,
            window_start=w_start,
            window_end=now,
        )
        assert "countIf(" in io_c and ") * 4 AS rs_w_total" in io_c and ") * 4 AS ca_w_total" in io_c
        rs_only_win = [{"k": "198.51.100.1", "rs_w_total": 4, "max_bytes": 900.0, "avg_bytes": 500.0}]
        parsed_rs = _parse_ip_outlier_candidates({"request_size_anomaly", "connection_abuse"}, rs_only_win)
        assert parsed_rs is not None and parsed_rs["rs_ips"] == ["198.51.100.1"] and parsed_rs["ca_ips"] == []
        rs_b = _build_ip_outlier_baseline(
            {"request_size_anomaly", "connection_abuse"},
            rs_only_win,
            filter_clause="",
            baseline_hours=168.0,
            baseline_start=b_start,
            window_start=w_start,
        )
        assert rs_b is not None
        assert rs_col in rs_b[0] and ca_col not in rs_b[0]
        assert "quantile" not in rs_b[0] and "TDigest" not in rs_b[0]
        assert _ip_outlier_finalists(
            {"request_size_anomaly", "connection_abuse"},
            rs_only_win,
            [{"ip": "198.51.100.1", "rs_b_total": 20, "rs_b_hi": 2}],
        ) == ([], [])
        rs_fin, ca_fin = _ip_outlier_finalists(
            {"request_size_anomaly", "connection_abuse"},
            rs_only_win,
            [{"ip": "198.51.100.1", "rs_b_total": 20, "rs_b_hi": 1}],
        )
        assert rs_fin == ["198.51.100.1"] and ca_fin == []
        fin_spec = _build_ip_outlier_finalists(
            rs_fin, ca_fin, filter_clause="", baseline_hours=168.0, baseline_start=b_start, window_start=w_start
        )
        assert fin_spec is not None and "quantileExactIf(0.95)" in fin_spec[0] and ca_col not in fin_spec[0]
        merged_io = _merge_ip_outlier_phase3(
            rs_only_win, [{"ip": "198.51.100.1", "rs_b_p95": 100.0, "rs_b_total": 20}], rs_fin, ca_fin
        )
        assert merged_io[0]["max_bytes"] == 900.0 and merged_io[0]["rs_b_p95"] == 100.0

    # 6. batch_network_asn 2-phase: mdd median in Phase 1, native UInt32/UInt32 v2, exact (asn, metro) zip, split nah.
    win_nasn = [
        {
            "kind": "nah_asn",
            "k": "15169",
            "k2": "",
            "w_total": 60,
            "w_ploss": 0.05,
            "w_jitter": 100.0,
            "w_retrans": 0.1,
        },
        {"kind": "amp", "k": "7922", "k2": "501", "w_total": 25, "amp_w_med": 80.0},
        {"kind": "mdd_metro", "k": "502", "w_total": 30, "mdd_w_med": 20000.0},
    ]
    for flag in ("false", "true"):
        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", flag)
        cand_nasn = _build_network_asn_candidates(
            {"network_asn_health", "asn_metro_performance", "metro_delivery_degradation"},
            present=present,
            rollup_span=None,
            filter_clause="",
            window_hours=24.0,
            window_start=w_start,
            window_end=now,
        )
        assert "quantileIf(0.50)(delivery_rate, is_mdd) AS mdd_rate" in cand_nasn
        specs, ov = _build_network_asn_phase2_specs(
            {"network_asn_health", "asn_metro_performance", "metro_delivery_degradation"},
            win_nasn,
            filter_clause="",
            baseline_hours=168.0,
            baseline_start=b_start,
            window_start=w_start,
        )
        assert not ov and set(specs) == {"combined"}
        comb_sql, _ = specs["combined"]
        assert "/* insight:batch_network_asn_baseline */" in comb_sql
        assert "GROUP BY GROUPING SETS" not in comb_sql
        assert comb_sql.count("UNION ALL") == 2
        assert comb_sql.count("high_scale_batch_publications") == 3
        assert "WITH vis AS (" not in comb_sql and ", vis AS (" not in comb_sql
        assert "ARRAY JOIN _dims AS d" not in comb_sql
        assert "ploss" in comb_sql
        if flag == "true":
            assert "`_cf_rtt_var`" not in comb_sql and "`_cf_retrans`" not in comb_sql
        else:
            assert "custom_fields['rtt_var']" not in comb_sql and "custom_fields['retrans']" not in comb_sql
        assert "quantileTDigest" not in comb_sql
        assert "quantileIf(0.50)" not in comb_sql
        assert "amp_b_le" in comb_sql
        assert "mdd_b_ge" in comb_sql
        assert "LEFT JOIN" not in comb_sql
        assert "INNER JOIN" not in comb_sql
        assert "arrayZip(" not in comb_sql
        assert "transform(" not in comb_sql
        assert "event_timestamp < {window_start:DateTime64(3)}" in comb_sql
        if flag == "true":
            assert "toString(" not in comb_sql
            assert "'Array(UInt32)'" in comb_sql and ":UInt32}" in comb_sql and ":UInt16}" not in comb_sql
            comb_arms = comb_sql.split(" UNION ALL ")
            assert len(comb_arms) == 3
            for arm in comb_arms:
                arm_pre, arm_where = arm.split(" PREWHERE ", 1)[1].split(" WHERE ", 1)
                assert "batch_id" not in arm_pre and (
                    "batch_id" in arm_where or "high_scale_batch_publications" in arm_where
                )
            assert "country = 'US'" in comb_arms[1].split(" PREWHERE ", 1)[1].split(" WHERE ", 1)[0]
            assert "`_cf_tcp_rtt` > 0" in comb_arms[1].split(" PREWHERE ", 1)[1].split(" WHERE ", 1)[0]
            assert "`_cf_delivery_rate` > 0" in comb_arms[2].split(" PREWHERE ", 1)[1].split(" WHERE ", 1)[0]
        else:
            comb_arms = comb_sql.split(" UNION ALL ")
            assert len(comb_arms) == 3
            for arm in comb_arms:
                arm_pre, arm_where = arm.split(" PREWHERE ", 1)[1].split(" WHERE ", 1)
                assert "tcp_rtt" not in arm_pre and "delivery_rate" not in arm_pre
                assert "batch_id" not in arm_pre and (
                    "batch_id" in arm_where or "high_scale_batch_publications" in arm_where
                )
            assert "custom_fields['tcp_rtt'] != ''" in comb_sql and "custom_fields['delivery_rate'] != ''" in comb_sql
    amp_fin, mdd_fin = batches._network_asn_finalists(
        {
            "combined": [
                {"d": 1, "asn_str": "7922", "metro": "501", "amp_b_le": 30, "b_total": 60},
                {"d": 2, "asn_str": "", "metro": "502", "mdd_b_ge": 35, "b_total": 60},
            ]
        }
    )
    assert amp_fin == [("7922", "501")] and mdd_fin == ["502"]
    fin_spec = batches._build_network_asn_finalists(
        amp_fin, mdd_fin, filter_clause="", baseline_hours=168.0, baseline_start=b_start, window_start=w_start
    )
    assert fin_spec is not None and "quantileIf(0.50)(tcp_rtt, is_amp)" in fin_spec[0]
    merged_nasn = _merge_network_asn_phase2(
        win_nasn,
        {
            "combined": [
                {
                    "d": 0,
                    "asn_str": "15169",
                    "metro": "",
                    "b_ploss": 0.0,
                    "b_jitter": None,
                    "b_retrans": None,
                    "b_total": 120,
                },
                {"d": 1, "asn_str": "7922", "metro": "501", "amp_b_med": 40.0, "b_total": 60},
                {"d": 2, "asn_str": "", "metro": "502", "mdd_b_med": 50000.0, "b_total": 60},
            ],
        },
    )
    assert len(merged_nasn) == 3


@pytest.mark.no_postgres
def test_build_geo_branch_preagg_chdb_parity(tmp_path: Path, request: pytest.FixtureRequest) -> None:
    import json

    from chdb.session import Session

    from backend.high_scale.insights.batches import _base_cte, _build_geo
    from backend.high_scale.insights.sql_queries import COLUMNS, _column_expr
    from tests.high_scale.conftest import clickhouse_single_node_ddl

    session = Session(str(tmp_path / "t_geo_preagg"))
    request.addfinalizer(session.close)
    session.query("CREATE DATABASE IF NOT EXISTS t_geo_preagg")
    session.query("USE t_geo_preagg")
    for stmt in clickhouse_single_node_ddl():
        session.query(stmt)

    b_clean = "00000000-0000-0000-0000-000000000001"
    b_rep = "00000000-0000-0000-0000-000000000002"
    b_tomb = "00000000-0000-0000-0000-000000000003"
    b_orph = "00000000-0000-0000-0000-000000000004"
    b_pend = "00000000-0000-0000-0000-000000000005"

    for i, bid in enumerate((b_clean, b_rep, b_tomb, b_orph), 1):
        session.query(
            "INSERT INTO high_scale_batch_publications "
            "(batch_id, service_id, domain, generation, batch_digest, expected_rows, visible_rows, quorum_acked, publication_state, manifest_version) "
            f"VALUES ('{bid}', 'svc1', 'request', 1, 'd', 1, 1, 1, 'visible', {i})"
        )
    session.query(
        "INSERT INTO high_scale_batch_publications "
        "(batch_id, service_id, domain, generation, batch_digest, expected_rows, visible_rows, quorum_acked, publication_state, manifest_version) "
        f"VALUES ('{b_pend}', 'svc1', 'request', 1, 'd', 1, 1, 1, 'pending', 1)"
    )

    cols = "service_id, bucket_start, shape, batch_id, publication_state, url, country, cf_status, cf_city, cf_region, request_count, row_count"
    session.query(
        f"INSERT INTO request_insight_hourly_v2 ({cols}) VALUES "
        f"('svc1', '2026-12-27 09:00:00', 'geo', '{b_clean}', 'visible', '', 'US', '200', 'NYC', 'NY', 40.0, 40), "
        f"('svc1', '2026-12-27 09:00:00', 'geo', '{b_clean}', 'visible', '', 'US', '500', 'NYC', 'NY', 1.0, 1), "
        f"('svc1', '2026-12-27 09:00:00', 'geo', '{b_clean}', 'visible', '', 'US', '', 'NYC', 'NY', 10.0, 10), "
        f"('svc1', '2026-12-27 09:00:00', 'geo', '{b_clean}', 'visible', '', '', '200', 'GhostCity', '', 2.0, 2), "
        f"('svc1', '2026-12-27 09:00:00', 'geo', '{b_clean}', 'visible', '', 'CA', '200', '', '', 5.0, 5), "
        f"('svc1', '2026-12-27 09:00:00', 'geo', '{b_clean}', 'visible', '', '', '500', '', '', 3.0, 3), "
        f"('svc1', '2026-12-27 10:00:00', 'geo', '{b_rep}', 'visible', '', 'DE', '200', 'Berlin', 'BE', 99.0, 99), "
        f"('svc1', '2026-12-27 10:00:00', 'geo', '{b_tomb}', 'visible', '', 'FR', '200', 'Paris', 'IF', 88.0, 88), "
        f"('svc1', '2026-12-27 10:00:00', 'geo', '{b_orph}', 'visible', '', 'GB', '404', 'London', 'LN', 5.0, 5), "
        f"('svc1', '2026-12-27 10:00:00', 'geo', '{b_pend}', 'visible', '', 'JP', '200', 'Tokyo', 'TY', 50.0, 50), "
        f"('svc1', '2026-12-27 11:00:00', 'geo', '{b_clean}', 'visible', '', 'FR', '200', 'Paris', 'IF', 12.0, 12), "
        f"('svc1', '2026-12-27 11:00:00', 'geo', '{b_clean}', 'visible', '', 'US', '502', 'NYC', 'NY', 8.0, 8), "
        f"('svc1', '2026-12-27 11:00:00', 'geo', '{b_clean}', 'visible', '', 'US', 'abc', 'NYC', 'NY', 3.0, 3), "
        f"('svc1', '2026-12-27 11:00:00', 'geo', '{b_clean}', 'visible', '', '', '500', 'GhostCity', '', 10.0, 10)"
    )
    rcols = cols + ", repair_generation, source_checksum"
    session.query(
        f"INSERT INTO request_insight_hourly_v2_repair ({rcols}) VALUES "
        f"('svc1', '2026-12-27 10:00:00', 'geo', '{b_rep}', 'visible', '', 'DE', '200', 'Berlin', 'BE', 60.0, 60, 1, 'c1'), "
        f"('svc1', '2026-12-27 10:00:00', 'geo', '{b_rep}', 'visible', '', 'DE', '500', 'Berlin', 'BE', 2.0, 2, 2, 'c2'), "
        f"('svc1', '2026-12-27 10:00:00', 'geo', '{b_rep}', 'visible', '', 'DE', '500', 'Berlin', 'BE', 2.0, 2, 2, 'c2')"
    )
    session.query(
        "INSERT INTO request_insight_hourly_v2_repair_marker "
        "(service_id, bucket_start, batch_id, repair_generation, source_checksum) VALUES "
        f"('svc1', '2026-12-27 10:00:00', '{b_rep}', 1, 'c1'), "
        f"('svc1', '2026-12-27 10:00:00', '{b_rep}', 2, 'c2'), "
        f"('svc1', '2026-12-27 10:00:00', '{b_tomb}', 1, 'c1'), "
        f"('svc1', '2026-12-27 10:00:00', '{b_tomb}', 2, 'absent')"
    )
    session.query(
        "INSERT INTO request_facts "
        "(service_id, event_id, event_timestamp, ingest_timestamp, source_object_key, source_object_version, line_ordinal, transform_version, batch_id, publication_state, country, client_ip, url, custom_fields) VALUES "
        f"('svc1', '00000000-0000-0000-0000-000000000801', '2026-12-27 12:05:00.000', '2026-12-27 12:06:00.000', 'k', 'v1', 1, '1', '{b_clean}', 'visible', 'JP', '1.2.3.4', '/a', map('city','Tokyo','region','TY','status','200','sample_prob','0.25')), "
        f"('svc1', '00000000-0000-0000-0000-000000000802', '2026-12-27 12:10:00.000', '2026-12-27 12:11:00.000', 'k', 'v1', 2, '1', '{b_clean}', 'visible', 'JP', '1.2.3.4', '/a', map('city','Tokyo','region','TY','status','500','sample_prob','0.5')), "
        f"('svc1', '00000000-0000-0000-0000-000000000803', '2026-12-27 12:15:00.000', '2026-12-27 12:16:00.000', 'k', 'v1', 3, '1', '{b_clean}', 'visible', 'US', '1.2.3.4', '/a', map('city','NYC','region','NY','status','notint','sample_prob','1')), "
        f"('svc1', '00000000-0000-0000-0000-000000000804', '2026-12-27 12:20:00.000', '2026-12-27 12:21:00.000', 'k', 'v1', 4, '1', '{b_clean}', 'visible', 'US', '1.2.3.4', '/a', map('city','NYC','region','NY','status','503','sample_prob','0.5')), "
        f"('svc1', '00000000-0000-0000-0000-000000000805', '2026-12-27 12:25:00.000', '2026-12-27 12:26:00.000', 'k', 'v1', 5, '1', '{b_clean}', 'visible', 'DE', '1.2.3.4', '/a', map('city','Berlin','region','BE','status','200','sample_prob','0.1')), "
        f"('svc1', '00000000-0000-0000-0000-000000000806', '2026-12-27 12:30:00.000', '2026-12-27 12:31:00.000', 'k', 'v1', 6, '1', '{b_clean}', 'visible', '', '1.2.3.4', '/a', map('city','GhostCity','region','','status','500','sample_prob','1')), "
        f"('svc1', '00000000-0000-0000-0000-000000000807', '2026-12-27 12:35:00.000', '2026-12-27 12:36:00.000', 'k', 'v1', 7, '1', '{b_clean}', 'visible', 'AU', '1.2.3.4', '/a', map('city','','region','','status','200','sample_prob','0.25')), "
        f"('svc1', '00000000-0000-0000-0000-000000000808', '2026-12-27 09:30:00.000', '2026-12-27 09:31:00.000', 'k', 'v1', 8, '1', '{b_clean}', 'visible', 'US', '1.2.3.4', '/a', map('city','NYC','region','NY','status','200','sample_prob','1'))"
    )

    b_start = datetime(2026, 12, 27, 9, 0, tzinfo=UTC)
    w_start = datetime(2026, 12, 27, 11, 0, tzinfo=UTC)
    w_end = datetime(2026, 12, 27, 13, 0, tzinfo=UTC)
    b_span = (b_start, w_start)
    w_span = (w_start, datetime(2026, 12, 27, 12, 0, tzinfo=UTC))
    repl = {
        "{service_id:String}": "'svc1'",
        "{baseline_start:DateTime64(3)}": "toDateTime64('2026-12-27 09:00:00.000', 3, 'UTC')",
        "{rollup_start:DateTime64(3)}": "toDateTime64('2026-12-27 09:00:00.000', 3, 'UTC')",
        "{rollup_end:DateTime64(3)}": "toDateTime64('2026-12-27 11:00:00.000', 3, 'UTC')",
        "{w_rollup_start:DateTime64(3)}": "toDateTime64('2026-12-27 11:00:00.000', 3, 'UTC')",
        "{w_rollup_end:DateTime64(3)}": "toDateTime64('2026-12-27 12:00:00.000', 3, 'UTC')",
        "{window_start:DateTime64(3)}": "toDateTime64('2026-12-27 11:00:00.000', 3, 'UTC')",
        "{window_end:DateTime64(3)}": "toDateTime64('2026-12-27 13:00:00.000', 3, 'UTC')",
        "{baseline_hours:Float64}": "2.0",
        "{window_hours:Float64}": "2.0",
    }

    def _bind(sql: str) -> str:
        for key, val in repl.items():
            sql = sql.replace(key, val)
        return sql

    def _run(sql: str, analyzer: int, nulls: int) -> list[dict[str, Any]]:
        session.query(f"SET enable_analyzer = {analyzer}")
        session.query(f"SET join_use_nulls = {nulls}")
        raw = session.query(_bind(sql), "JSONEachRow").bytes().decode().strip()
        return sorted(
            (json.loads(line) for line in raw.splitlines() if line),
            key=lambda r: (r["g_city"], r["country"], r["city"], r["region"]),
        )

    def _unwrapped_geo(
        active: set[str],
        *,
        bs: tuple[datetime, datetime] | None,
        ws: tuple[datetime, datetime] | None,
        flt: str,
    ) -> str:
        has_country = "new_country_traffic" in active
        city_ids = active & {"city_surges", "city_error_spikes", "new_city_traffic"}
        proj = [("country", COLUMNS["country"])]
        rproj = [("country", COLUMNS["country"])]
        if city_ids:
            proj.extend([("city", COLUMNS["city"]), ("region", COLUMNS["region"])])
            rproj.extend([("city", COLUMNS["city"]), ("region", COLUMNS["region"])])
        if "city_error_spikes" in active:
            proj.append(("status", _column_expr("status", "request_facts")))
            rproj.append(("status", COLUMNS["status"]))
        cte, _ = _base_cte(
            "geo",
            proj,
            rollup_shape="geo",
            rollup_span=bs,
            window_rollup_span=ws,
            rollup_projections=rproj,
            filter_clause=flt,
            weighted=True,
            baseline_start=b_start,
            window_start=w_start,
            window_end=w_end,
            baseline_hours=2.0,
        )
        use_sets = has_country and bool(city_ids)
        g_city = "grouping(city)" if use_sets else ("toUInt8(0)" if city_ids else "toUInt8(1)")
        city_sel = "city, region" if city_ids else "'' AS city, '' AS region"
        err_sel = (
            "sumIf(n, is_w AND status >= 400) AS w_err, sumIf(n, is_b AND status >= 400) AS b_err"
            if "city_error_spikes" in active
            else "toUInt64(0) AS w_err, toUInt64(0) AS b_err"
        )
        group_by = (
            "GROUP BY GROUPING SETS ((country), (city, region, country))"
            if use_sets
            else ("GROUP BY city, region, country" if city_ids else "GROUP BY country")
        )
        having_parts: list[str] = []
        if has_country:
            having_parts.append("(g_city = 1 AND country != '' AND w_cnt >= 3 AND b_cnt = 0)")
        cc: list[str] = []
        if "new_city_traffic" in active:
            cc.append("(w_cnt >= 5 AND b_cnt = 0)")
        if "city_surges" in active:
            cc.append(
                "(w_cnt >= 20 AND w_cnt > b_cnt / greatest({baseline_hours:Float64}, 1.0) * {window_hours:Float64} * 3)"
            )
        if "city_error_spikes" in active:
            cc.append(
                "(w_cnt >= 10 AND w_err * 1.0 / nullIf(w_cnt, 0) >= 0.10 "
                "AND (b_cnt < 50 OR w_err * 1.0 / nullIf(w_cnt, 0) >= b_err * 1.0 / nullIf(b_cnt, 0) * 3 + 0.05))"
            )
        if cc:
            having_parts.append(f"(g_city = 0 AND city != '' AND ({' OR '.join(cc)}))")
        return (
            f"{cte} SELECT {g_city} AS g_city, country, {city_sel}, "
            f"sumIf(n, is_w) AS w_cnt, sumIf(n, is_b) AS b_cnt, {err_sel} "
            f"FROM base {group_by} HAVING {' OR '.join(having_parts)}"
        )

    subsets = [
        {"new_country_traffic"},
        {"city_surges"},
        {"city_error_spikes"},
        {"new_city_traffic"},
        {"new_country_traffic", "city_surges", "city_error_spikes", "new_city_traffic"},
    ]
    cases = [
        (None, None, ""),
        (b_span, None, ""),
        (None, w_span, ""),
        (b_span, w_span, ""),
        (None, None, "country != 'AU'"),
    ]
    for active in subsets:
        for bs, ws, flt in cases:
            expected_sql = _unwrapped_geo(active, bs=bs, ws=ws, flt=flt)
            actual_sql, _ = _build_geo(
                active,
                present={"country", "city", "region", "status"},
                rollup_span=bs,
                window_rollup_span=ws,
                filter_clause=flt,
                baseline_start=b_start,
                window_start=w_start,
                window_end=w_end,
                baseline_hours=2.0,
                window_hours=2.0,
            )
            assert "GROUP BY country" in actual_sql
            for analyzer in (0, 1):
                for nulls in (0, 1):
                    assert _run(actual_sql, analyzer, nulls) == _run(expected_sql, analyzer, nulls), (
                        active,
                        bs,
                        ws,
                        flt,
                        analyzer,
                        nulls,
                    )

    full_sql, _ = _build_geo(
        subsets[-1],
        present={"country", "city", "region", "status"},
        rollup_span=b_span,
        window_rollup_span=w_span,
        filter_clause="",
        baseline_start=b_start,
        window_start=w_start,
        window_end=w_end,
        baseline_hours=2.0,
        window_hours=2.0,
    )
    session.query("SET enable_analyzer = 1")
    plan = session.query("EXPLAIN actions=1 " + _bind(full_sql), "TSV").bytes().decode()
    assert plan.count("Prewhere filter column:") == 7, plan
    assert plan.count("tuple(bucket_start, batch_id) IN") == 2, plan
    assert plan.count("FINAL: 1") == 2, plan
    assert len(_run(full_sql, 1, 0)) == 7


def test_r79_latency_dim_collapses_rejected_cities_and_assumes_not_null(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Any
) -> None:
    import json
    from datetime import UTC, datetime, timedelta

    chdb_session = pytest.importorskip("chdb.session")
    from backend.high_scale.insights.batches import _build_latency_dim

    now = datetime(2026, 12, 27, 12, 0, tzinfo=UTC)
    w_start = now - timedelta(hours=1)
    b_start = w_start - timedelta(hours=2)
    bid = "11111111-1111-1111-1111-111111111111"
    present = {"pop", "server_region", "city", "region", "country", "elapsed"}
    active = {"pop_latency_regression", "region_latency", "city_latency_regressions"}

    for flag, city_expr, reg_expr, ctry_expr in (
        ("false", "custom_fields['city']", "custom_fields['region']", "country"),
        ("true", "custom_fields['city']", "custom_fields['region']", "country"),
    ):
        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", flag)
        lat_sql, _ = _build_latency_dim(
            active,
            present=present,
            rollup_span=None,
            filter_clause="",
            baseline_hours=2.0,
            window_hours=1.0,
            baseline_start=b_start,
            window_start=w_start,
            window_end=now,
        )
        assert "quantileTDigestIf(" not in lat_sql
        assert "quantileIf(0.95)(assumeNotNull(elapsed), is_w) / 1000.0 AS w_p95" in lat_sql
        assert "quantileIf(0.95)(assumeNotNull(elapsed), is_b) / 1000.0 AS b_p95" in lat_sql
        assert f"{city_expr} AS city" in lat_sql
        assert f"{reg_expr} AS region_raw" in lat_sql
        assert f"{ctry_expr} AS country_raw" in lat_sql
        assert "city_ok" not in lat_sql
        assert "IN (SELECT custom_fields['city']" not in lat_sql
        assert "IN (SELECT " not in lat_sql.split(", expanded AS (", 1)[1]

    with chdb_session.Session(path=str(tmp_path / "chdb_lat")) as db:
        db.query("SET session_timezone = 'UTC'")
        db.query(
            "CREATE TABLE high_scale_batch_publications ("
            "service_id String, domain String, generation UInt64, batch_id UUID, "
            "publication_state String, manifest_version UInt64"
            ") ENGINE = MergeTree() ORDER BY (service_id, domain, generation, batch_id)"
        )
        db.query(f"INSERT INTO high_scale_batch_publications VALUES ('svc1', 'request', 1, '{bid}', 'visible', 1)")
        db.query(
            "CREATE TABLE request_facts ("
            "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
            "publication_state Enum8('pending' = 1, 'visible' = 2), country LowCardinality(String), "
            "custom_fields Map(String, String)"
            ") ENGINE = MergeTree() ORDER BY (service_id, toStartOfHour(event_timestamp), event_timestamp)"
        )
        db.query(
            "CREATE TABLE request_facts_v2 ("
            "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
            "publication_state Enum8('pending' = 1, 'visible' = 2), country LowCardinality(String), "
            "custom_fields Map(String, String), `_cf_elapsed` Nullable(Float64)"
            ") ENGINE = MergeTree() ORDER BY (service_id, toStartOfHour(event_timestamp), event_timestamp)"
        )

        w_ts = "2026-12-27 11:30:00.000"
        b_ts = "2026-12-27 10:00:00.000"
        rows_data: list[tuple[str, str, str, str, str, str, str]] = []
        # Accepted city + pop + region regression.
        for _ in range(50):
            rows_data.append((b_ts, "US", "IAD", "us-east", "Ashburn", "VA", "100000"))
        for _ in range(20):
            rows_data.append((w_ts, "US", "IAD", "us-east", "Ashburn", "VA", "800000"))
        # Rejected cities (< 10 window rows) and baseline-only cities across distinct (region, country).
        for idx in range(5):
            rows_data.append((b_ts, f"C{idx}", "SFO", "us-west", f"Small{idx}", f"R{idx}", "100000"))
            rows_data.append((w_ts, f"C{idx}", "SFO", "us-west", f"Small{idx}", f"R{idx}", "900000"))
        for idx in range(50):
            rows_data.append((b_ts, f"B{idx % 6}", "LAX", "us-west", f"BaseOnly{idx % 6}", f"BR{idx % 6}", "100000"))

        v1_vals = [
            f"('svc1', '{ts}', '{bid}', 'visible', '{ctry}', "
            f"map('pop', '{pop}', 'server_region', '{sreg}', 'city', '{city}', 'region', '{reg}', 'elapsed', '{el}'))"
            for ts, ctry, pop, sreg, city, reg, el in rows_data
        ]
        v2_vals = [
            f"('svc1', '{ts}', '{bid}', 'visible', '{ctry}', "
            f"map('pop', '{pop}', 'server_region', '{sreg}', 'city', '{city}', 'region', '{reg}', 'elapsed', '{el}'), {el})"
            for ts, ctry, pop, sreg, city, reg, el in rows_data
        ]
        db.query("INSERT INTO request_facts VALUES " + ", ".join(v1_vals))
        db.query("INSERT INTO request_facts_v2 VALUES " + ", ".join(v2_vals))

        params = {
            "service_id": "svc1",
            "baseline_start": b_start.strftime("%Y-%m-%d %H:%M:%S.000"),
            "window_start": w_start.strftime("%Y-%m-%d %H:%M:%S.000"),
            "window_end": now.strftime("%Y-%m-%d %H:%M:%S.000"),
        }
        for flag in ("false", "true"):
            monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", flag)
            lat_sql, _ = _build_latency_dim(
                active,
                present=present,
                rollup_span=None,
                filter_clause="",
                baseline_hours=2.0,
                window_hours=1.0,
                baseline_start=b_start,
                window_start=w_start,
                window_end=now,
            )
            city_only_sql, _ = _build_latency_dim(
                {"city_latency_regressions"},
                present=present,
                rollup_span=None,
                filter_clause="",
                baseline_hours=2.0,
                window_hours=1.0,
                baseline_start=b_start,
                window_start=w_start,
                window_end=now,
            )
            for analyzer in (0, 1):
                for sql in (lat_sql, city_only_sql):
                    out = str(
                        db.query(f"{sql} SETTINGS enable_analyzer={analyzer}", "JSONEachRow", params=params)
                    ).strip()
                    parsed = [json.loads(line) for line in out.splitlines() if line.strip()]
                    city_rows = [r for r in parsed if int(r["g_city"]) == 0]
                    assert len(city_rows) == 1
                    assert (city_rows[0]["city"], city_rows[0]["region"], city_rows[0]["country"]) == (
                        "Ashburn",
                        "VA",
                        "US",
                    )
                    if sql is lat_sql:
                        assert {(int(r["g_pop"]), int(r["g_reg"]), int(r["g_city"])) for r in parsed} == {
                            (0, 1, 1),
                            (1, 0, 1),
                            (1, 1, 0),
                        }


def test_r79_detection_batch_min_members_for_ip_outlier_and_network_asn() -> None:
    from types import SimpleNamespace

    from backend.high_scale.insights.batches import DETECTION_BATCHES, plan_execution

    by_name = {b.name: b for b in DETECTION_BATCHES}
    assert by_name["network_asn"].min_members == 1
    assert by_name["ip_outlier"].min_members == 1
    assert by_name["latency_dim"].min_members == 2
    assert by_name["url_perf"].min_members == 2

    def _pair(det_id: str) -> tuple[Any, Any]:
        return (SimpleNamespace(id=det_id), SimpleNamespace())

    batches, standalone = plan_execution([_pair("network_asn_health")], {"asn"})
    assert [(b.name, [d.id for d, _ in m]) for b, m in batches] == [("network_asn", ["network_asn_health"])]
    assert standalone == []

    batches, standalone = plan_execution([_pair("request_size_anomaly")], {"ip", "req_header_bytes"})
    assert [(b.name, [d.id for d, _ in m]) for b, m in batches] == [("ip_outlier", ["request_size_anomaly"])]
    assert standalone == []

    batches, standalone = plan_execution([_pair("pop_latency_regression")], {"pop", "elapsed"})
    assert batches == []
    assert [d.id for d, _ in standalone] == ["pop_latency_regression"]

    batches, standalone = plan_execution([_pair("latency_regression")], {"url", "elapsed"})
    assert [(b.name, [d.id for d, _ in m]) for b, m in batches] == [("url_perf", ["latency_regression"])]
    assert standalone == []


@pytest.mark.parametrize("enable_analyzer", [0, 1])
def test_r17_latency_dim_and_ip_outlier_chdb_parity(monkeypatch: pytest.MonkeyPatch, enable_analyzer: int) -> None:
    import json as _json
    import re as _re
    import uuid as _uuid

    from chdb.session import Session

    from backend.high_scale.insights.batches import _build_ip_outlier, _build_latency_dim

    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true")
    now = datetime(2026, 12, 28, 12, 0, tzinfo=UTC)
    w_start = now - timedelta(hours=1)
    b_start = w_start - timedelta(hours=24)
    b_vis = str(_uuid.UUID(int=1))
    b_pend = str(_uuid.UUID(int=2))

    def _render(sql: str, params: dict[str, Any]) -> str:
        def _sub(m: _re.Match[str]) -> str:
            val = params[m.group(1)]
            if isinstance(val, datetime):
                return f"toDateTime64('{val.astimezone(UTC).strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]}', 3, 'UTC')"
            return "'" + str(val).replace("'", "\\'") + "'"

        return _re.sub(r"\{([a-zA-Z_][a-zA-Z0-9_]*):[^}]+\}", _sub, sql)

    db = Session()
    db_name = f"r17_insights_{_uuid.uuid4().hex[:10]}"
    db.query(f"CREATE DATABASE {db_name}")
    db.query(f"USE {db_name}")
    try:
        db.query(f"SET enable_analyzer = {enable_analyzer}")
        db.query(
            "CREATE TABLE high_scale_batch_publications ("
            "batch_id UUID, service_id LowCardinality(String), domain LowCardinality(String), "
            "generation String, manifest_version UInt64, publication_state LowCardinality(String)"
            ") ENGINE = MergeTree() ORDER BY (service_id, domain, generation, batch_id)"
        )
        db.query(
            "CREATE TABLE request_facts_v2 ("
            "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), "
            "batch_id UUID, publication_state LowCardinality(String), "
            "client_ip Nullable(IPv6), country LowCardinality(String), "
            "`_cf_pop` LowCardinality(String), `_cf_server_region` LowCardinality(String), "
            "`_cf_city` LowCardinality(String), `_cf_region` LowCardinality(String), "
            "`_cf_elapsed` Nullable(Float64), `_cf_req_header_bytes` Nullable(Int32), "
            "`_cf_conn_requests` Nullable(Int32)"
            ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)"
        )
        db.query(
            "INSERT INTO high_scale_batch_publications VALUES "
            f"(toUUID('{b_vis}'), 'svc-r17', 'request', 'g1', 1, 'visible'), "
            f"(toUUID('{b_pend}'), 'svc-r17', 'request', 'g1', 1, 'pending')"
        )
        rows: list[str] = []

        def _add(
            ts: datetime,
            bid: str,
            ip: str | None,
            country: str,
            pop: str,
            sreg: str,
            city: str,
            reg: str,
            elapsed: float | None,
            rs: int | None,
            ca: int | None,
        ) -> None:
            ts_s = ts.strftime("%Y-%m-%d %H:%M:%S.000")
            ip_s = f"toIPv6('{ip}')" if ip is not None else "NULL"
            el_s = "NULL" if elapsed is None else str(elapsed)
            rs_s = "NULL" if rs is None else str(rs)
            ca_s = "NULL" if ca is None else str(ca)
            rows.append(
                f"('svc-r17', toDateTime64('{ts_s}', 3, 'UTC'), toUUID('{bid}'), 'visible', "
                f"{ip_s}, '{country}', '{pop}', '{sreg}', '{city}', '{reg}', {el_s}, {rs_s}, {ca_s})"
            )

        # City latency: Springfield/IL passes (10 win slow, 50 base fast); Springfield/OH shares city name
        # but has only 2 win rows (must be dropped); NullEl/TX has 10 win rows with 5 NULL elapsed (dropped);
        # Ghost/CA is baseline-only (dropped); pop IAD with city='' still regresses.
        for i in range(50):
            _add(
                b_start + timedelta(minutes=i),
                b_vis,
                "10.0.0.1",
                "US",
                "IAD",
                "NA",
                "Springfield",
                "IL",
                100_000,
                100,
                5,
            )
            _add(
                b_start + timedelta(minutes=i),
                b_vis,
                "10.0.0.1",
                "US",
                "JFK",
                "EU",
                "Springfield",
                "OH",
                100_000,
                100,
                5,
            )
            _add(b_start + timedelta(minutes=i), b_vis, "10.0.0.1", "US", "LAX", "AP", "NullEl", "TX", 100_000, 100, 5)
            _add(b_start + timedelta(minutes=i), b_vis, "10.0.0.1", "US", "ORD", "SA", "Ghost", "CA", 100_000, 100, 5)
        for i in range(10):
            _add(
                w_start + timedelta(minutes=i),
                b_vis,
                "10.0.0.1",
                "US",
                "IAD",
                "NA",
                "Springfield",
                "IL",
                800_000,
                100,
                5,
            )
            _add(
                w_start + timedelta(minutes=i),
                b_vis,
                "10.0.0.1",
                "US",
                "LAX",
                "AP",
                "NullEl",
                "TX",
                800_000 if i < 5 else None,
                100,
                5,
            )
        for i in range(2):
            _add(
                w_start + timedelta(minutes=i),
                b_vis,
                "10.0.0.1",
                "US",
                "JFK",
                "EU",
                "Springfield",
                "OH",
                900_000,
                100,
                5,
            )
        for i in range(20):
            _add(w_start + timedelta(minutes=i), b_vis, None, "US", "SJC", "OC", "", "", 900_000, 100, 5)
        for i in range(50):
            _add(b_start + timedelta(minutes=i), b_vis, None, "US", "SJC", "OC", "", "", 100_000, 100, 5)

        # IP outlier (stride=1 overflow):
        # 10.1.0.1: 3 visible win rows (huge rs) + 5 base rows (small rs) -> included.
        # 10.1.0.2: 2 visible win rows (huge rs) + 5 base rows (small rs) -> excluded (< 3).
        # 10.1.0.3: 2 visible + 3 pending win rows (huge rs) + 5 base rows (small rs) -> excluded (fence).
        # 10.1.0.4: 4 visible win rows (ca=100) + 5 base rows (ca=5) -> excluded for ca-only (< 5).
        # 10.1.0.5: 5 visible win rows (ca=100) + 5 base rows (ca=5) -> included for ca-only (>= 5).
        for ip, vis_w, pend_w, rs_w, ca_w in (
            ("10.1.0.1", 3, 0, 5000, 1),
            ("10.1.0.2", 2, 0, 5000, 1),
            ("10.1.0.3", 2, 3, 5000, 1),
            ("10.1.0.4", 4, 0, 0, 100),
            ("10.1.0.5", 5, 0, 0, 100),
        ):
            for i in range(5):
                _add(b_start + timedelta(minutes=i), b_vis, ip, "US", "DFW", "NA", "", "", None, 100, 5)
            for i in range(vis_w):
                _add(w_start + timedelta(minutes=i), b_vis, ip, "US", "DFW", "NA", "", "", None, rs_w, ca_w)
            for i in range(pend_w):
                _add(w_start + timedelta(minutes=i), b_pend, ip, "US", "DFW", "NA", "", "", None, rs_w, ca_w)

        db.query("INSERT INTO request_facts_v2 VALUES " + ", ".join(rows))
        params = {"service_id": "svc-r17", "baseline_start": b_start, "window_start": w_start, "window_end": now}

        from backend.high_scale.insights.sql_queries import rewrite_materialized_cf

        lat_sql, _ = _build_latency_dim(
            {"pop_latency_regression", "region_latency", "city_latency_regressions"},
            present={"pop", "server_region", "city", "region", "country", "elapsed"},
            rollup_span=None,
            filter_clause="",
            baseline_hours=24.0,
            window_hours=1.0,
            baseline_start=b_start,
            window_start=w_start,
            window_end=now,
            row_sample_stride=1,
        )
        assert "IN (SELECT custom_fields['city']" not in lat_sql
        assert "city_ok" not in lat_sql
        expanded_sql = lat_sql.split("expanded AS (", 1)[1].split("SELECT g_pop, g_reg", 1)[0]
        assert "w_total >= 20 AND b_total >= 50" in expanded_sql
        assert "w_total >= 10 AND b_total >= 50" in expanded_sql
        lat_rewritten = rewrite_materialized_cf(lat_sql, params, use_cf=True, table="request_facts_v2")
        lat_rows = list(_json.loads(str(db.query(_render(lat_rewritten, params), "JSON")))["data"])
        cities = {(r["city"], r["region"], r["country"]) for r in lat_rows if int(r["g_city"]) == 0}
        assert cities == {("Springfield", "IL", "US")}
        pops = {r["pop"] for r in lat_rows if int(r["g_pop"]) == 0}
        assert pops == {"SJC"}

        ip_both_sql, _ = _build_ip_outlier(
            {"request_size_anomaly", "connection_abuse"},
            present={"ip", "req_header_bytes", "conn_requests"},
            rollup_span=None,
            filter_clause="",
            baseline_hours=24.0,
            window_hours=1.0,
            candidates={"ip": None},
            baseline_start=b_start,
            window_start=w_start,
            window_end=now,
            row_sample_stride=1,
        )
        assert "INNER JOIN win AS w ON b.raw_ip = w.raw_ip" in ip_both_sql
        ip_both_win, ip_both_base = ip_both_sql.split(") SELECT ", 1)
        for branch in (ip_both_win, ip_both_base):
            branch_pre, branch_where = branch.split(" PREWHERE ", 1)[1].split(" WHERE ", 1)
            assert "batch_id" not in branch_pre
            assert "batch_id" in branch_where or "high_scale_batch_publications" in branch_where
        assert ip_both_win.count("ifNull(toInt64(`_cf_req_header_bytes`), toInt64(0))") == 1
        assert ip_both_base.count("ifNull(toInt64(`_cf_req_header_bytes`), toInt64(0))") == 1
        assert ip_both_win.count("toInt64(`_cf_conn_requests`)") == 1
        assert ip_both_base.count("toInt64(`_cf_conn_requests`)") == 1
        ip_both_rw = rewrite_materialized_cf(ip_both_sql, params, use_cf=True, table="request_facts_v2")
        ip_both_rows = list(_json.loads(str(db.query(_render(ip_both_rw, params), "JSON")))["data"])
        assert {str(r["ip"]) for r in ip_both_rows} == {"10.1.0.1", "10.1.0.5"}

        ip_ca_sql, _ = _build_ip_outlier(
            {"connection_abuse"},
            present={"ip", "conn_requests"},
            rollup_span=None,
            filter_clause="",
            baseline_hours=24.0,
            window_hours=1.0,
            candidates={"ip": None},
            baseline_start=b_start,
            window_start=w_start,
            window_end=now,
            row_sample_stride=1,
        )
        assert "HAVING (ca_w_total >= 5 AND max_reqs >= 50)" in ip_ca_sql
        ip_ca_rw = rewrite_materialized_cf(ip_ca_sql, params, use_cf=True, table="request_facts_v2")
        ip_ca_rows = list(_json.loads(str(db.query(_render(ip_ca_rw, params), "JSON")))["data"])
        assert {str(r["ip"]) for r in ip_ca_rows} == {"10.1.0.5"}
    finally:
        db.query("USE default")
        db.query(f"DROP DATABASE IF EXISTS {db_name}")


def test_network_asn_baseline_vectorized_lookup_chdb_parity(monkeypatch: pytest.MonkeyPatch, tmp_path: Any) -> None:
    import json as _json

    chdb_session = pytest.importorskip("chdb.session")
    from backend.high_scale.insights import batches
    from backend.high_scale.insights.batches import _build_network_asn_phase2_specs, _chunked_json_zip_sql

    now = datetime(2026, 12, 28, 12, 0, tzinfo=UTC)
    w_start = now - timedelta(hours=1)
    b_start = w_start - timedelta(hours=2)
    b_vis = "11111111-1111-1111-1111-111111111111"
    b_pend = "22222222-2222-2222-2222-222222222222"

    def _run_q(
        db: Any, sql: str, params: dict[str, Any], *, analyzer: int, join_use_nulls: int
    ) -> list[dict[str, Any]]:
        bound = {k: f"{v.timestamp():.3f}" if isinstance(v, datetime) else str(v) for k, v in params.items()}
        raw = str(
            db.query(
                f"{sql} SETTINGS enable_analyzer={analyzer}, join_use_nulls={join_use_nulls}",
                "JSON",
                params=bound,
            )
        )
        return list(_json.loads(raw)["data"])

    def _legacy_sql(
        active: set[str],
        win_rows: list[dict[str, Any]],
        *,
        is_v2: bool,
    ) -> tuple[str, dict[str, Any]]:
        table = "request_facts_v2" if is_v2 else "request_facts"
        params: dict[str, Any] = {}
        amp_map: dict[tuple[Any, Any], float] = {}
        mdd_map: dict[Any, float] = {}
        nah_asns: list[Any] = []
        for r in win_rows:
            if r["kind"] == "nah_asn":
                v: Any = int(r["k"]) if is_v2 else str(r["k"])
                if v not in nah_asns:
                    nah_asns.append(v)
            elif r["kind"] == "amp" and float(r["amp_w_med"]) > 20.0:
                wm = float(r["amp_w_med"])
                t = min(wm / 1.5, wm - 20.0) * 1000.0 * (1.0 + 1e-6)
                pk: tuple[Any, Any] = (int(r["k"]), int(r["k2"])) if is_v2 else (str(r["k"]), str(r["k2"]))
                if pk not in amp_map or t > amp_map[pk]:
                    amp_map[pk] = t
            elif r["kind"] == "mdd_metro" and float(r["mdd_w_med"]) > 0.0:
                wm = float(r["mdd_w_med"])
                t = 2.0 * wm * (1.0 - 1e-6)
                mk: Any = int(r["k"]) if is_v2 else str(r["k"])
                if mk not in mdd_map or t < mdd_map[mk]:
                    mdd_map[mk] = t
        base_range = (
            "PREWHERE service_id = {service_id:String} "
            "AND event_timestamp >= {baseline_start:DateTime64(3)} "
            "AND event_timestamp < {window_start:DateTime64(3)}"
        )
        fence = (
            "WHERE batch_id NOT IN (SELECT batch_id FROM high_scale_batch_publications "
            "WHERE service_id = {service_id:String} AND domain = 'request' "
            "GROUP BY batch_id HAVING argMax(publication_state, manifest_version) != 'visible')"
        )
        amp_rows = [(a, m, t) for (a, m), t in amp_map.items()]
        mdd_rows = [(m, t) for m, t in mdd_map.items()]
        if active == {"asn_metro_performance"}:
            at = ("UInt32", "UInt32") if is_v2 else ("String", "String")
            pz = _chunked_json_zip_sql([(a, m) for a, m, _ in amp_rows], "l_ap", params, ch_types=at)
            tz = _chunked_json_zip_sql(amp_rows, "l_at", params, ch_types=(*at, "Float64"))
            if is_v2:
                pred = (
                    "country = 'US' AND isNotNull(`_cf_asn`) AND isNotNull(`_cf_metro`) "
                    f"AND (assumeNotNull(`_cf_asn`), assumeNotNull(`_cf_metro`)) IN {pz}"
                )
                rc = "assumeNotNull(`_cf_asn`) AS asn_str, assumeNotNull(`_cf_metro`) AS metro, toFloat64(`_cf_tcp_rtt`) AS tcp_rtt"
                extra_w = " AND isNotNull(`_cf_tcp_rtt`) AND `_cf_tcp_rtt` > 0"
            else:
                pred = (
                    "country = 'US' AND custom_fields['asn'] != '' AND custom_fields['metro'] != '' "
                    f"AND (custom_fields['asn'], custom_fields['metro']) IN {pz}"
                )
                rc = "custom_fields['asn'] AS asn_str, custom_fields['metro'] AS metro, toFloat64OrNull(custom_fields['tcp_rtt']) AS tcp_rtt"
                extra_w = " AND custom_fields['tcp_rtt'] != '' AND toFloat64OrNull(custom_fields['tcp_rtt']) > 0"
            sql = (
                f"SELECT b.asn_str AS asn_str, b.metro AS metro, countIf(b.tcp_rtt <= t.amp_t) AS amp_b_le, "
                f"count() AS amp_b_total FROM (SELECT {rc} FROM {table} {base_range} AND {pred} {fence}{extra_w}) AS b "
                f"INNER JOIN (SELECT p.1 AS asn_str, p.2 AS metro, p.3 AS amp_t FROM (SELECT arrayJoin({tz}) AS p)) AS t "
                "ON b.asn_str = t.asn_str AND b.metro = t.metro "
                "GROUP BY b.asn_str, b.metro HAVING amp_b_total >= 50"
            )
            return sql, params
        if active == {"metro_delivery_degradation"}:
            mt = "UInt32" if is_v2 else "String"
            params["l_mm"] = _json.dumps([m for m, _ in mdd_rows])
            tz = _chunked_json_zip_sql(mdd_rows, "l_mt", params, ch_types=(mt, "Float64"))
            if is_v2:
                pred = f"isNotNull(`_cf_metro`) AND assumeNotNull(`_cf_metro`) IN JSONExtract({{l_mm:String}}, 'Array({mt})')"
                rc = "assumeNotNull(`_cf_metro`) AS metro, toFloat64(`_cf_delivery_rate`) AS delivery_rate"
                extra_w = " AND isNotNull(`_cf_delivery_rate`) AND `_cf_delivery_rate` > 0"
            else:
                pred = f"custom_fields['metro'] IN JSONExtract({{l_mm:String}}, 'Array({mt})')"
                rc = "custom_fields['metro'] AS metro, toFloat64OrNull(custom_fields['delivery_rate']) AS delivery_rate"
                extra_w = (
                    " AND custom_fields['delivery_rate'] != '' AND toFloat64OrNull(custom_fields['delivery_rate']) > 0"
                )
            sql = (
                f"SELECT b.metro AS metro, countIf(b.delivery_rate >= t.mdd_t) AS mdd_b_ge, count() AS mdd_b_total "
                f"FROM (SELECT {rc} FROM {table} {base_range} AND {pred} {fence}{extra_w}) AS b "
                f"INNER JOIN (SELECT p.1 AS metro, p.2 AS mdd_t FROM (SELECT arrayJoin({tz}) AS p)) AS t "
                "ON b.metro = t.metro GROUP BY b.metro HAVING mdd_b_total >= 50"
            )
            return sql, params
        at = ("UInt32", "UInt32") if is_v2 else ("String", "String")
        mt = "UInt32" if is_v2 else "String"
        params["l_nah"] = _json.dumps(nah_asns)
        params["l_mm"] = _json.dumps([m for m, _ in mdd_rows])
        pz = _chunked_json_zip_sql([(a, m) for a, m, _ in amp_rows], "l_ap", params, ch_types=at)
        atz = _chunked_json_zip_sql(amp_rows, "l_at", params, ch_types=(*at, "Float64"))
        mtz = _chunked_json_zip_sql(mdd_rows, "l_mt", params, ch_types=(mt, "Float64"))
        za, zm = ("toUInt32(0)", "toUInt32(0)") if is_v2 else ("''", "''")
        if is_v2:
            nah_p = (
                "((isNotNull(`_cf_asn`) AND assumeNotNull(`_cf_asn`) IN "
                "JSONExtract({l_nah:String}, 'Array(UInt32)')) AS is_nah)"
            )
            amp_p = (
                "((country = 'US' AND isNotNull(`_cf_asn`) AND isNotNull(`_cf_metro`) "
                f"AND (assumeNotNull(`_cf_asn`), assumeNotNull(`_cf_metro`)) IN {pz}) AS _amp_match)"
            )
            mdd_p = (
                "((isNotNull(`_cf_metro`) AND assumeNotNull(`_cf_metro`) IN "
                "JSONExtract({l_mm:String}, 'Array(UInt32)')) AS _mdd_match)"
            )
            rc = (
                "ifNull(`_cf_asn`, toUInt32(0)) AS asn_raw, ifNull(`_cf_metro`, toUInt32(0)) AS metro_raw, is_nah, "
                "if(is_nah, `_cf_ploss`, NULL) AS ploss, "
                "if(_amp_match, toFloat64(`_cf_tcp_rtt`), NULL) AS tcp_rtt, toUInt8(ifNull(tcp_rtt > 0, 0)) AS is_amp, "
                "if(_mdd_match, toFloat64(`_cf_delivery_rate`), NULL) AS delivery_rate, toUInt8(ifNull(delivery_rate > 0, 0)) AS is_mdd, "
                f"if(is_nah, asn_raw, {za}) AS nah_k, if(is_amp, asn_raw, {za}) AS amp_asn, "
                f"if(is_amp, metro_raw, {zm}) AS amp_metro, if(is_mdd, metro_raw, {zm}) AS mdd_m"
            )
        else:
            nah_p = "((custom_fields['asn'] IN JSONExtract({l_nah:String}, 'Array(String)')) AS is_nah)"
            amp_p = (
                "((country = 'US' AND custom_fields['asn'] != '' AND custom_fields['metro'] != '' "
                f"AND (custom_fields['asn'], custom_fields['metro']) IN {pz}) AS _amp_match)"
            )
            mdd_p = "((custom_fields['metro'] IN JSONExtract({l_mm:String}, 'Array(String)')) AS _mdd_match)"
            rc = (
                "custom_fields['asn'] AS asn_raw, custom_fields['metro'] AS metro_raw, is_nah, "
                "if(is_nah AND custom_fields['ploss'] != '', toFloat64OrNull(custom_fields['ploss']), NULL) AS ploss, "
                "if(_amp_match AND custom_fields['tcp_rtt'] != '', toFloat64OrNull(custom_fields['tcp_rtt']), NULL) AS tcp_rtt, "
                "toUInt8(ifNull(tcp_rtt > 0, 0)) AS is_amp, "
                "if(_mdd_match AND custom_fields['delivery_rate'] != '', toFloat64OrNull(custom_fields['delivery_rate']), NULL) AS delivery_rate, "
                "toUInt8(ifNull(delivery_rate > 0, 0)) AS is_mdd, "
                f"if(is_nah, asn_raw, {za}) AS nah_k, if(is_amp, asn_raw, {za}) AS amp_asn, "
                f"if(is_amp, metro_raw, {zm}) AS amp_metro, if(is_mdd, metro_raw, {zm}) AS mdd_m"
            )
        sql = (
            "SELECT multiIf(grouping(nah_k) = 0, toUInt8(0), grouping(amp_asn) = 0, toUInt8(1), toUInt8(2)) AS d, "
            f"multiIf(d = 0, nah_k, d = 1, amp_asn, {za}) AS asn_str, "
            f"multiIf(d = 1, amp_metro, d = 2, mdd_m, {zm}) AS metro, "
            "if(d = 0, avgIf(ploss, is_nah), NULL) AS b_ploss, "
            "CAST(NULL AS Nullable(Float64)) AS b_jitter, "
            "CAST(NULL AS Nullable(Float64)) AS b_retrans, "
            "if(d = 1, countIf(is_amp AND ifNull(tcp_rtt <= _at._amp_t, 0)), toUInt64(0)) AS amp_b_le, "
            "if(d = 2, countIf(is_mdd AND ifNull(delivery_rate >= _mt._mdd_t, 0)), toUInt64(0)) AS mdd_b_ge, "
            "multiIf(grouping(nah_k) = 0, countIf(is_nah), grouping(amp_asn) = 0, countIf(is_amp), countIf(is_mdd)) AS b_total "
            f"FROM (SELECT {rc} FROM {table} {base_range} AND ({nah_p} OR {amp_p} OR {mdd_p}) {fence}) AS b "
            f"LEFT JOIN (SELECT p.1 AS _ja, p.2 AS _jm, p.3 AS _amp_t FROM (SELECT arrayJoin({atz}) AS p)) AS _at "
            "ON b.asn_raw = _at._ja AND b.metro_raw = _at._jm "
            f"LEFT JOIN (SELECT p.1 AS _mm, p.2 AS _mdd_t FROM (SELECT arrayJoin({mtz}) AS p)) AS _mt "
            "ON b.metro_raw = _mt._mm "
            "GROUP BY GROUPING SETS ((nah_k), (amp_asn, amp_metro), (mdd_m)) "
            f"HAVING (grouping(nah_k) = 0 AND nah_k != {za} AND b_total >= 100) "
            f"OR (grouping(amp_asn) = 0 AND amp_asn != {za} AND amp_metro != {zm} AND b_total >= 50) "
            f"OR (grouping(mdd_m) = 0 AND mdd_m != {zm} AND b_total >= 50)"
        )
        return sql, params

    def _norm(rows: list[dict[str, Any]]) -> list[dict[str, Any]]:
        return sorted(rows, key=lambda r: (int(r.get("d", 0)), str(r.get("asn_str", "")), str(r.get("metro", ""))))

    with chdb_session.Session(path=str(tmp_path / "chdb_nasn_vec")) as db:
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
        db.query(
            "CREATE TABLE request_facts ("
            "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
            "publication_state Enum8('pending' = 1, 'visible' = 2), country LowCardinality(String), "
            "custom_fields Map(String, String)"
            ") ENGINE = MergeTree() ORDER BY (service_id, toStartOfHour(event_timestamp), event_timestamp)"
        )
        db.query(
            "CREATE TABLE request_facts_v2 ("
            "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
            "publication_state Enum8('pending' = 1, 'visible' = 2), country LowCardinality(String), "
            "custom_fields Map(String, String), "
            "`_cf_asn` Nullable(UInt32), `_cf_metro` Nullable(UInt32), `_cf_ploss` Nullable(Float64), "
            "`_cf_rtt_var` Nullable(Float64), `_cf_retrans` Nullable(Float64), "
            "`_cf_tcp_rtt` Nullable(UInt32), `_cf_delivery_rate` Nullable(UInt32)"
            ") ENGINE = MergeTree() ORDER BY (service_id, toStartOfHour(event_timestamp), event_timestamp)"
        )

        v1_rows: list[str] = []
        v2_rows: list[str] = []
        b_ts = "2026-12-28 10:00:00.000"

        def _add(
            bid: str,
            state: str,
            ctry: str,
            asn: int | None,
            metro: int | None,
            ploss: float | None,
            tcp_rtt: int | str | None,
            drate: int | str | None,
        ) -> None:
            cf = {}
            if asn is not None:
                cf["asn"] = str(asn)
            if metro is not None:
                cf["metro"] = str(metro)
            if ploss is not None:
                cf["ploss"] = str(ploss)
            if tcp_rtt is not None:
                cf["tcp_rtt"] = str(tcp_rtt)
            if drate is not None:
                cf["delivery_rate"] = str(drate)
            cf_sql = "map(" + ", ".join(f"'{k}', '{v}'" for k, v in cf.items()) + ")"
            v1_rows.append(f"('svc1', '{b_ts}', '{bid}', '{state}', '{ctry}', {cf_sql})")

            def _nv(x: Any) -> str:
                return "NULL" if x is None or isinstance(x, str) else str(x)

            v2_rows.append(
                f"('svc1', '{b_ts}', '{bid}', '{state}', '{ctry}', {cf_sql}, "
                f"{_nv(asn)}, {_nv(metro)}, {_nv(ploss)}, NULL, NULL, {_nv(tcp_rtt)}, {_nv(drate)})"
            )

        # ASN 15169 (100 visible rows): 50 overlap with metro 502 (below/above thresholds) + 50 metro None.
        for i in range(50):
            _add(b_vis, "visible", "US", 15169, 502, 0.01, 40000 if i < 20 else 40001, 39999 if i < 15 else 40000)
        for _ in range(50):
            _add(b_vis, "visible", "US", 15169, None, 0.02, None, None)
        # Same ASN as amp pair (15169) with non-matching metro (503) and vice versa (7922, 502).
        for _ in range(30):
            _add(b_vis, "visible", "US", 15169, 503, 0.0, 1000, 100000)
        for _ in range(30):
            _add(b_vis, "visible", "US", 7922, 502, 0.0, 1000, 100000)
        # Second amp pair (7922, 501): 50 valid rows straddling threshold 53333.386..., plus 0/'bad'/CA.
        for i in range(50):
            _add(b_vis, "visible", "US", 7922, 501, None, 53333 if i < 33 else 53334, None)
        _add(b_vis, "visible", "US", 7922, 501, None, 0, None)
        _add(b_vis, "visible", "US", 7922, 501, None, "bad", None)
        _add(b_vis, "visible", "CA", 7922, 501, None, 1000, None)
        # Pending rows must be ignored everywhere.
        for _ in range(25):
            _add(b_pend, "pending", "US", 15169, 502, 0.9, 1, 999999)
        # Third mdd metro (503) with NULL asn and boundary delivery rates, plus non-matching metro 999.
        for i in range(25):
            _add(b_vis, "visible", "US", None, 503, None, None, 19999 if i < 10 else 20000)
        _add(b_vis, "visible", "US", None, 503, None, None, 0)
        _add(b_vis, "visible", "US", None, 503, None, None, "bad")
        for _ in range(60):
            _add(b_vis, "visible", "US", None, 999, None, None, 999999)

        db.query("INSERT INTO request_facts VALUES " + ", ".join(v1_rows))
        db.query("INSERT INTO request_facts_v2 VALUES " + ", ".join(v2_rows))

        base_params = {"service_id": "svc1", "baseline_start": b_start, "window_start": w_start}
        win_single = [
            {"kind": "nah_asn", "k": "15169", "w_total": 60, "w_ploss": 0.05, "w_jitter": 0.0, "w_retrans": 0.0},
            {"kind": "amp", "k": "15169", "k2": "502", "w_total": 30, "amp_w_med": 60.0},
            {"kind": "mdd_metro", "k": "502", "w_total": 30, "mdd_w_med": 20000.0},
        ]
        win_multi = [
            *win_single,
            {"kind": "amp", "k": "7922", "k2": "501", "w_total": 30, "amp_w_med": 80.0},
            {"kind": "mdd_metro", "k": "503", "w_total": 30, "mdd_w_med": 10000.0},
        ]
        win_skipped = [
            {"kind": "amp", "k": "15169", "k2": "502", "w_total": 30, "amp_w_med": 20.0},
            {"kind": "mdd_metro", "k": "502", "w_total": 30, "mdd_w_med": 0.0},
        ]

        all_det = {"network_asn_health", "asn_metro_performance", "metro_delivery_degradation"}
        for v2_flag in ("false", "true"):
            is_v2 = v2_flag == "true"
            monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", v2_flag)
            empty_specs, empty_ov = _build_network_asn_phase2_specs(
                all_det, win_skipped, filter_clause="", baseline_hours=2.0, baseline_start=b_start, window_start=w_start
            )
            assert empty_specs == {} and empty_ov == set()

            for label, wr, active, max_wire in (
                ("comb_single", win_single, all_det, 65536),
                ("comb_multi", win_multi, all_det, 65536),
                ("comb_multi_chunked", win_multi, all_det, 8),
                ("amp_single", win_single, {"asn_metro_performance"}, 65536),
                ("amp_multi", win_multi, {"asn_metro_performance"}, 65536),
                ("mdd_single", win_single, {"metro_delivery_degradation"}, 65536),
                ("mdd_multi", win_multi, {"metro_delivery_degradation"}, 65536),
            ):
                monkeypatch.setattr(batches, "_CANDIDATE_JSON_MAX_WIRE_BYTES", max_wire)
                specs, ov = _build_network_asn_phase2_specs(
                    active, wr, filter_clause="", baseline_hours=2.0, baseline_start=b_start, window_start=w_start
                )
                assert not ov and len(specs) == 1
                new_sql, new_params = next(iter(specs.values()))
                assert "LEFT JOIN" not in new_sql and "INNER JOIN" not in new_sql
                for pname in new_params:
                    assert new_sql.count(pname) == 1, f"{label}: {pname}"
                if "single" in label:
                    assert "transform(" not in new_sql and "arrayZip(" not in new_sql
                else:
                    assert "transform(" in new_sql
                    if "amp" in label or "comb" in label:
                        if is_v2:
                            assert "arrayZip(" not in new_sql
                            assert "bitShiftLeft(" in new_sql and "'Array(UInt64)'" in new_sql
                        else:
                            assert "amp_b_p_" not in new_sql
                            if max_wire > 8:
                                assert new_sql.count("arrayZip(") == 1
                            else:
                                assert "arrayConcat(arrayZip(" in new_sql
                if max_wire == 8:
                    assert "arrayConcat(" in new_sql
                old_sql, old_params = _legacy_sql(active, wr, is_v2=is_v2)
                for analyzer in (0, 1):
                    for jn in (0, 1):
                        got = _norm(
                            _run_q(db, new_sql, {**base_params, **new_params}, analyzer=analyzer, join_use_nulls=jn)
                        )
                        exp = _norm(
                            _run_q(db, old_sql, {**base_params, **old_params}, analyzer=analyzer, join_use_nulls=jn)
                        )
                        assert len(got) == len(exp), f"{label} v2={is_v2} a={analyzer} jn={jn}: {got} != {exp}"
                        for gr, er in zip(got, exp, strict=True):
                            assert gr == pytest.approx(er, rel=1e-12, abs=1e-15), (
                                f"{label} v2={is_v2} a={analyzer} jn={jn}: {gr} != {er}"
                            )
                        assert len(got) > 0, f"{label} returned empty result"


def test_r28_network_asn_baseline_packed_keys_int_thresholds_and_chdb_parity(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Any
) -> None:
    import json as _json

    chdb_session = pytest.importorskip("chdb.session")
    from backend.high_scale.insights import batches

    now = datetime(2026, 12, 28, 12, 0, tzinfo=UTC)
    w_start = now - timedelta(hours=1)
    b_start = w_start - timedelta(hours=2)
    b_vis = "11111111-1111-1111-1111-111111111111"
    all_det = {"network_asn_health", "asn_metro_performance", "metro_delivery_degradation"}
    win_rows = [
        {
            "kind": "nah_asn",
            "k": "15169",
            "w_total": 60,
            "w_ploss": 0.05,
            "w_jitter": 25000.0,
            "w_retrans": 2.0,
        },
        {"kind": "amp", "k": "15169", "k2": "502", "w_total": 30, "amp_w_med": 60.0},
        {"kind": "amp", "k": "7922", "k2": "501", "w_total": 30, "amp_w_med": 20.0005},
        {"kind": "mdd_metro", "k": "502", "w_total": 30, "mdd_w_med": 20000.0},
        {"kind": "mdd_metro", "k": "826047", "w_total": 30, "mdd_w_med": 10000.0},
        {"kind": "amp", "k": "9999", "k2": "500", "w_total": 30, "amp_w_med": float("inf")},
        {"kind": "mdd_metro", "k": "505", "w_total": 30, "mdd_w_med": float("nan")},
    ]

    # v2 SQL contract: packed UInt64 keys, zero arrayZip, no redundant toFloat64, no transform in outer SELECT.
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true")
    v2_specs, v2_ov = batches._build_network_asn_phase2_specs(
        all_det, win_rows, filter_clause="", baseline_hours=2.0, baseline_start=b_start, window_start=w_start
    )
    assert not v2_ov and set(v2_specs) == {"combined"}
    v2_sql, v2_params = v2_specs["combined"]
    assert "arrayZip(" not in v2_sql
    assert "bitOr(bitShiftLeft(toUInt64(assumeNotNull(`_cf_asn`)), 32), toUInt64(assumeNotNull(`_cf_metro`)))" in v2_sql
    assert "'Array(UInt64)'" in v2_sql
    assert "amp_b_p_" not in v2_sql
    assert "toFloat64(`_cf_tcp_rtt`)" not in v2_sql
    assert "toFloat64(`_cf_delivery_rate`)" not in v2_sql
    assert "toFloat64(`_cf_rtt_var`)" not in v2_sql
    assert "toFloat64(`_cf_retrans`)" not in v2_sql
    assert "AS amp_b_le" in v2_sql and "AS mdd_b_ge" in v2_sql
    v2_arms = v2_sql.split(" UNION ALL ")
    assert len(v2_arms) == 3
    nah_pre = v2_arms[0].split(" PREWHERE ", 1)[1].split(" WHERE ", 1)[0]
    amp_pre = v2_arms[1].split(" PREWHERE ", 1)[1].split(" WHERE ", 1)[0]
    mdd_pre = v2_arms[2].split(" PREWHERE ", 1)[1].split(" WHERE ", 1)[0]
    assert (
        "nah_b_m7_asn" in nah_pre
        and "country" not in nah_pre
        and "_cf_tcp_rtt" not in nah_pre
        and "_cf_delivery_rate" not in nah_pre
    )
    assert "`_cf_tcp_rtt` > 0" in amp_pre and "country = 'US'" in amp_pre and "transform(" in amp_pre
    assert amp_pre.index("isNotNull(`_cf_tcp_rtt`) AND `_cf_tcp_rtt` > 0") < amp_pre.index("transform(")
    assert "`_cf_delivery_rate` > 0" in mdd_pre and "transform(" in mdd_pre
    assert mdd_pre.index("isNotNull(`_cf_delivery_rate`) AND `_cf_delivery_rate` > 0") < mdd_pre.index("transform(")
    for pname in v2_params:
        assert v2_sql.count(pname) == 1, pname

    # Single-detector v2 paths also drop redundant toFloat64 casts and move null/zero checks into PREWHERE before transform.
    for det_id, banned, required_pre in (
        ("network_asn_health", ("toFloat64(`_cf_rtt_var`)", "toFloat64(`_cf_retrans`)"), "isNotNull(`_cf_asn`)"),
        (
            "asn_metro_performance",
            ("toFloat64(`_cf_tcp_rtt`)", "arrayZip("),
            "isNotNull(`_cf_tcp_rtt`) AND `_cf_tcp_rtt` > 0",
        ),
        (
            "metro_delivery_degradation",
            ("toFloat64(`_cf_delivery_rate`)",),
            "isNotNull(`_cf_delivery_rate`) AND `_cf_delivery_rate` > 0",
        ),
    ):
        s_specs, s_ov = batches._build_network_asn_phase2_specs(
            {det_id}, win_rows, filter_clause="", baseline_hours=2.0, baseline_start=b_start, window_start=w_start
        )
        assert not s_ov and set(s_specs) == {det_id}
        s_sql, s_params = s_specs[det_id]
        s_pre = s_sql.split(" PREWHERE ", 1)[1].split(" WHERE ", 1)[0]
        assert required_pre in s_pre, f"{det_id}: {s_pre}"
        if "transform(" in s_pre:
            assert s_pre.index(required_pre) < s_pre.index("transform("), f"{det_id}: {s_pre}"
        for b_frag in banned:
            assert b_frag not in s_sql, f"{det_id}: {b_frag}"
        for pname in s_params:
            assert s_sql.count(pname) == 1, f"{det_id}: {pname}"

    # Huge mdd threshold (> 2**53) falls back cleanly to Float64 without losing precision.
    huge_mdd = [
        {"kind": "mdd_metro", "k": "502", "w_total": 30, "mdd_w_med": 1e16},
        {"kind": "mdd_metro", "k": "503", "w_total": 30, "mdd_w_med": 10000.0},
    ]
    h_specs, _ = batches._build_network_asn_phase2_specs(
        {"metro_delivery_degradation"},
        huge_mdd,
        filter_clause="",
        baseline_hours=2.0,
        baseline_start=b_start,
        window_start=w_start,
    )
    h_sql, _ = h_specs["metro_delivery_degradation"]
    assert "'Array(Float64)'" in h_sql

    # v1 SQL contract: WITH + UInt16 dict-mapped IDs, single arrayZip, integer delivery_rate parsing, >65535 metro safe.
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "false")
    v1_specs, v1_ov = batches._build_network_asn_phase2_specs(
        all_det, win_rows, filter_clause="", baseline_hours=2.0, baseline_start=b_start, window_start=w_start
    )
    assert not v1_ov and set(v1_specs) == {"combined"}
    v1_sql, v1_params = v1_specs["combined"]
    assert v1_sql.startswith("/* insight:batch_network_asn_baseline */ WITH ")
    assert v1_sql.count("arrayZip(") == 1
    assert "amp_b_p_" not in v1_sql
    assert "toUInt64OrZero(" in v1_sql
    assert "'Array(UInt16)'" in v1_sql
    assert "transform(" not in v1_sql.split("FROM (SELECT ", 1)[0]
    for pname in v1_params:
        assert v1_sql.count(pname) == 1, pname

    with chdb_session.Session(path=str(tmp_path / "chdb_r28_nasn")) as db:
        db.query("SET session_timezone = 'UTC'")
        db.query(
            "CREATE TABLE high_scale_batch_publications ("
            "service_id String, domain String, generation UInt64, batch_id UUID, "
            "publication_state String, manifest_version UInt64"
            ") ENGINE = MergeTree() ORDER BY (service_id, domain, generation, batch_id)"
        )
        db.query(f"INSERT INTO high_scale_batch_publications VALUES ('svc1', 'request', 1, '{b_vis}', 'visible', 1)")
        db.query(
            "CREATE TABLE request_facts ("
            "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
            "publication_state Enum8('pending' = 1, 'visible' = 2), country LowCardinality(String), "
            "custom_fields Map(String, String)"
            ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)"
        )
        db.query(
            "CREATE TABLE request_facts_v2 ("
            "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
            "publication_state Enum8('pending' = 1, 'visible' = 2), country LowCardinality(String), "
            "custom_fields Map(String, String), "
            "`_cf_asn` Nullable(UInt32), `_cf_metro` Nullable(UInt32), `_cf_ploss` Nullable(Float64), "
            "`_cf_rtt_var` Nullable(UInt32), `_cf_retrans` Nullable(UInt64), "
            "`_cf_tcp_rtt` Nullable(UInt32), `_cf_delivery_rate` Nullable(UInt64)"
            ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)"
        )
        b_ts = "2026-12-28 10:00:00.000"
        v1_vals: list[str] = []
        v2_vals: list[str] = []

        def _ins(
            asn: int | None,
            metro: int | None,
            ploss: str | None,
            rtt_var: int | None,
            retrans: int | None,
            tcp_rtt: int | None,
            drate: int | str | None,
        ) -> None:
            cf = {}
            if asn is not None:
                cf["asn"] = str(asn)
            if metro is not None:
                cf["metro"] = str(metro)
            if ploss is not None:
                cf["ploss"] = ploss
            if rtt_var is not None:
                cf["rtt_var"] = str(rtt_var)
            if retrans is not None:
                cf["retrans"] = str(retrans)
            if tcp_rtt is not None:
                cf["tcp_rtt"] = str(tcp_rtt)
            if drate is not None:
                cf["delivery_rate"] = str(drate)
            cf_sql = "map(" + ", ".join(f"'{k}', '{v}'" for k, v in cf.items()) + ")"
            v1_vals.append(f"('svc1', '{b_ts}', '{b_vis}', 'visible', 'US', {cf_sql})")
            pl_sql = "NULL" if ploss is None or ploss == "bad" else ploss
            dr_sql = "NULL" if drate is None or isinstance(drate, str) else str(drate)
            v2_vals.append(
                f"('svc1', '{b_ts}', '{b_vis}', 'visible', 'US', {cf_sql}, "
                f"{'NULL' if asn is None else asn}, {'NULL' if metro is None else metro}, "
                f"{pl_sql}, {'NULL' if rtt_var is None else rtt_var}, "
                f"{'NULL' if retrans is None else retrans}, "
                f"{'NULL' if tcp_rtt is None else tcp_rtt}, {dr_sql})"
            )

        # nah 15169 (100 rows: 50 valid ploss/rtt_var/retrans + 50 with invalid ploss string on v1).
        for i in range(50):
            _ins(15169, 502, "0.02", 1000 + i * 10, 1, 40000 if i < 20 else 40001, 39999 if i < 15 else 40000)
        for _ in range(50):
            _ins(15169, None, "bad", None, None, None, None)
        # amp (7922, 501) with sub-microsecond threshold (0.5us -> floor+1=1, all tcp_rtt>0 fail <= 0.5, count stays 50).
        for _ in range(50):
            _ins(7922, 501, None, None, None, 1, None)
        # Metro 826047 (> 65535) with 50 rows straddling 20000 * (1 - 1e-6) = 19999.98.
        for i in range(50):
            _ins(None, 826047, None, None, None, None, 19999 if i < 12 else 20000)

        db.query("INSERT INTO request_facts VALUES " + ", ".join(v1_vals))
        db.query("INSERT INTO request_facts_v2 VALUES " + ", ".join(v2_vals))

        base_params = {"service_id": "svc1", "baseline_start": b_start, "window_start": w_start}
        for analyzer in (0, 1):
            v1_bound = {
                k: f"{v.timestamp():.3f}" if isinstance(v, datetime) else str(v)
                for k, v in {**base_params, **v1_params}.items()
            }
            v1_out = _json.loads(
                str(db.query(f"{v1_sql} SETTINGS enable_analyzer={analyzer}", "JSON", params=v1_bound))
            )["data"]
            by_key_v1 = {(int(r["d"]), str(r["asn_str"]), str(r["metro"])): r for r in v1_out}
            assert set(by_key_v1) == {
                (0, "15169", ""),
                (1, "15169", "502"),
                (1, "7922", "501"),
                (2, "", "826047"),
                (2, "", "502"),
            }
            assert by_key_v1[(0, "15169", "")]["b_ploss"] == pytest.approx(0.02)
            assert by_key_v1[(0, "15169", "")]["b_retrans"] == pytest.approx(1.0)
            assert int(by_key_v1[(1, "15169", "502")]["amp_b_le"]) == 20
            assert int(by_key_v1[(1, "7922", "501")]["amp_b_le"]) == 0
            assert int(by_key_v1[(1, "7922", "501")]["b_total"]) == 50
            assert int(by_key_v1[(2, "", "502")]["mdd_b_ge"]) == 35
            assert int(by_key_v1[(2, "", "826047")]["mdd_b_ge"]) == 38

            v2_bound = {
                k: f"{v.timestamp():.3f}" if isinstance(v, datetime) else str(v)
                for k, v in {**base_params, **v2_params}.items()
            }
            v2_out = _json.loads(
                str(db.query(f"{v2_sql} SETTINGS enable_analyzer={analyzer}", "JSON", params=v2_bound))
            )["data"]
            by_key_v2 = {(int(r["d"]), str(r["asn_str"]), str(r["metro"])): r for r in v2_out}
            assert set(by_key_v2) == {
                (0, "15169", "0"),
                (1, "15169", "502"),
                (1, "7922", "501"),
                (2, "0", "502"),
                (2, "0", "826047"),
            }
            assert by_key_v2[(0, "15169", "0")]["b_ploss"] == pytest.approx(0.02)
            assert by_key_v2[(0, "15169", "0")]["b_retrans"] == pytest.approx(1.0)
            assert int(by_key_v2[(1, "15169", "502")]["amp_b_le"]) == 20
            assert int(by_key_v2[(1, "7922", "501")]["amp_b_le"]) == 0
            assert int(by_key_v2[(1, "7922", "501")]["b_total"]) == 50
            assert int(by_key_v2[(2, "0", "502")]["mdd_b_ge"]) == 35
            assert int(by_key_v2[(2, "0", "826047")]["mdd_b_ge"]) == 38

    assert batches._pack_asn_metro_u64(0xFFFFFFFF, 826047) == (0xFFFFFFFF << 32) | 826047
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true")
    fin_res = batches._build_network_asn_finalists(
        [("15169", "826047")],
        ["826047"],
        filter_clause="",
        baseline_hours=2.0,
        baseline_start=b_start,
        window_start=w_start,
    )
    assert fin_res is not None
    fin_sql, fin_params = fin_res
    assert "UInt16" not in fin_sql
    assert "toUInt32(0)" in fin_sql
    assert "'Array(UInt32)'" in fin_sql
    assert "826047" in fin_params["amp_f_p_c1_0"]
    assert "826047" in fin_params["mdd_f_metro_0"]
    amp_one_specs, _ = batches._build_network_asn_phase2_specs(
        {"asn_metro_performance"},
        [{"kind": "amp", "k": "15169", "k2": "826047", "w_total": 30, "amp_w_med": 60.0}],
        filter_clause="",
        baseline_hours=2.0,
        baseline_start=b_start,
        window_start=w_start,
    )
    amp_one_sql, amp_one_params = amp_one_specs["asn_metro_performance"]
    assert "{amp_b_p_m_0:UInt32}" in amp_one_sql and amp_one_params["amp_b_p_m_0"] == 826047
    mdd_one_specs, _ = batches._build_network_asn_phase2_specs(
        {"metro_delivery_degradation"},
        [{"kind": "mdd_metro", "k": "826047", "w_total": 30, "mdd_w_med": 10000.0}],
        filter_clause="",
        baseline_hours=2.0,
        baseline_start=b_start,
        window_start=w_start,
    )
    mdd_one_sql, mdd_one_params = mdd_one_specs["metro_delivery_degradation"]
    assert "{mdd_b_metro_0:UInt32}" in mdd_one_sql and mdd_one_params["mdd_b_metro_0"] == 826047


def test_r28_fingerprint_spread_baseline_raw_ip_hash_and_u16_keys_chdb_parity(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Any
) -> None:
    import json as _json

    chdb_session = pytest.importorskip("chdb.session")
    from backend.high_scale.insights import batches

    now = datetime(2026, 12, 29, 12, 0, tzinfo=UTC)
    w_start = now - timedelta(hours=1)
    b_start = w_start - timedelta(hours=2)
    b_vis = "11111111-1111-1111-1111-111111111111"
    active = {"botnet_grouping", "cipher_spread", "residential_fingerprint_dispersion"}
    cands = {"fp": ["fp1", "fp2", "fp3"], "cipher": ["c1", "c2"], "res_fp": ["fp2"]}

    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true")
    v2_spec = batches._build_fingerprint_spread_baseline(
        active,
        [],
        cands,
        present=set(ALL_FIELDS),
        filter_clause="",
        baseline_hours=2.0,
        baseline_start=b_start,
        window_start=w_start,
    )
    assert v2_spec is not None
    v2_sql, v2_params = v2_spec
    assert "IPv6NumToString" not in v2_sql and "replaceRegexpOne" not in v2_sql
    assert "coalesce(cityHash64(client_ip), cityHash64(''))" in v2_sql
    assert "toInt64(`_cf_asn`)" not in v2_sql
    assert "ARRAY JOIN" not in v2_sql
    assert "GROUP BY GROUPING SETS ((fp_k), (c_k))" in v2_sql
    assert v2_sql.startswith("/* insight:batch_fingerprint_spread_baseline */ WITH ")
    assert "if(_is_res, `_cf_asn`, NULL)" not in v2_sql
    assert "`_cf_asn` AS _res_asn" in v2_sql
    assert "uniqCombinedMergeIf(asn_st, _is_res)" in v2_sql
    assert "fp_k = {cand_res_fp_0:UInt16}" in v2_sql
    for pname in v2_params:
        assert v2_sql.count(pname) == 1, pname

    # Multi res_fp uses Array(UInt16) IN clause instead of String IN clause.
    multi_res = batches._build_fingerprint_spread_baseline(
        active,
        [],
        {"fp": ["fp1", "fp2", "fp3"], "cipher": ["c1", "c2"], "res_fp": ["fp1", "fp3"]},
        present=set(ALL_FIELDS),
        filter_clause="",
        baseline_hours=2.0,
        baseline_start=b_start,
        window_start=w_start,
    )
    assert multi_res is not None
    assert "'Array(UInt16)'" in multi_res[0] and "fp_k IN " in multi_res[0]

    # Single-branch v2 paths also hash raw binary client_ip and drop toInt64(_cf_asn).
    fp_only = batches._build_fingerprint_spread_baseline(
        {"botnet_grouping", "residential_fingerprint_dispersion"},
        [],
        {"fp": ["fp1", "fp2"], "cipher": [], "res_fp": ["fp2"]},
        present=set(ALL_FIELDS),
        filter_clause="",
        baseline_hours=2.0,
        baseline_start=b_start,
        window_start=w_start,
    )
    assert fp_only is not None
    assert "IPv6NumToString" not in fp_only[0] and "toInt64(`_cf_asn`)" not in fp_only[0]
    assert "coalesce(cityHash64(client_ip), cityHash64(''))" in fp_only[0]

    c_only = batches._build_fingerprint_spread_baseline(
        {"cipher_spread"},
        [],
        {"fp": [], "cipher": ["c1", "c2"]},
        present=set(ALL_FIELDS),
        filter_clause="",
        baseline_hours=2.0,
        baseline_start=b_start,
        window_start=w_start,
    )
    assert c_only is not None
    assert "IPv6NumToString" not in c_only[0]
    assert "coalesce(cityHash64(client_ip), cityHash64(''))" in c_only[0]

    with chdb_session.Session(path=str(tmp_path / "chdb_r28_fp")) as db:
        db.query("SET session_timezone = 'UTC'")
        db.query(
            "CREATE TABLE high_scale_batch_publications ("
            "service_id String, domain String, generation UInt64, batch_id UUID, "
            "publication_state String, manifest_version UInt64"
            ") ENGINE = MergeTree() ORDER BY (service_id, domain, generation, batch_id)"
        )
        db.query(f"INSERT INTO high_scale_batch_publications VALUES ('svc1', 'request', 1, '{b_vis}', 'visible', 1)")
        db.query(
            "CREATE TABLE request_facts_v2 ("
            "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
            "publication_state Enum8('pending' = 1, 'visible' = 2), client_ip Nullable(IPv6), "
            "custom_fields Map(String, String), `_cf_ja4` String, `_cf_tls_ciphers_sha` String, "
            "`_cf_p_type` LowCardinality(String), `_cf_asn` Nullable(UInt32)"
            ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)"
        )
        b_ts = "2026-12-29 10:30:00.000"
        db.query(
            "INSERT INTO request_facts_v2 VALUES "
            f"('svc1', '{b_ts}', '{b_vis}', 'visible', toIPv6('::ffff:198.51.100.1'), map('ja4', 'fp2', 'tls_ciphers_sha', 'c1', 'p_type', 'residential'), 'fp2', 'c1', 'residential', 1001), "
            f"('svc1', '{b_ts}', '{b_vis}', 'visible', toIPv6('2001:db8::1'), map('ja4', 'fp2', 'tls_ciphers_sha', 'c1', 'p_type', 'residential'), 'fp2', 'c1', 'residential', 1002), "
            f"('svc1', '{b_ts}', '{b_vis}', 'visible', NULL, map('ja4', 'fp2', 'tls_ciphers_sha', 'c2', 'p_type', 'residential'), 'fp2', 'c2', 'residential', 1003), "
            f"('svc1', '{b_ts}', '{b_vis}', 'visible', toIPv6('::ffff:203.0.113.9'), map('ja4', 'fp2', 'tls_ciphers_sha', 'c2', 'p_type', 'hosting'), 'fp2', 'c2', 'hosting', 9999), "
            f"('svc1', '{b_ts}', '{b_vis}', 'visible', toIPv6('::ffff:198.51.100.1'), map('ja4', 'fp1', 'tls_ciphers_sha', 'c1', 'p_type', 'residential'), 'fp1', 'c1', 'residential', 5555)"
        )
        base_params = {"service_id": "svc1", "baseline_start": b_start, "window_start": w_start}
        for analyzer in (0, 1):
            bound = {
                k: f"{v.timestamp():.3f}" if isinstance(v, datetime) else str(v)
                for k, v in {**base_params, **v2_params}.items()
            }
            out = _json.loads(str(db.query(f"{v2_sql} SETTINGS enable_analyzer={analyzer}", "JSON", params=bound)))[
                "data"
            ]
            by_k = {(int(r["g_fp"]), int(r["g_cipher"]), r["fp_val"], r["tls_ciphers_sha"]): r for r in out}
            assert set(by_k) == {
                (0, 1, "fp1", ""),
                (0, 1, "fp2", ""),
                (1, 0, "", "c1"),
                (1, 0, "", "c2"),
            }
            assert int(by_k[(0, 1, "fp2", "")]["b_ips"]) == 4  # v4 + v6 + NULL('') + hosting
            assert int(by_k[(0, 1, "fp2", "")]["res_b_ips"]) == 3  # v4 + v6 + NULL('')
            assert int(by_k[(0, 1, "fp2", "")]["res_b_asns"]) == 3
            assert int(by_k[(0, 1, "fp1", "")]["b_ips"]) == 1
            assert int(by_k[(0, 1, "fp1", "")]["res_b_ips"]) == 0
            assert int(by_k[(1, 0, "", "c1")]["b_ips"]) == 2
            assert int(by_k[(1, 0, "", "c2")]["b_ips"]) == 2


@pytest.mark.parametrize("use_v2", [False, True], ids=["v1", "v2"])
@pytest.mark.parametrize("analyzer", [0, 1], ids=["analyzer0", "analyzer1"])
def test_r29_latency_dim_baseline_pruning_chdb_parity(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Any, use_v2: bool, analyzer: int
) -> None:
    chdb_session = pytest.importorskip("chdb.session")
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true" if use_v2 else "false")
    table = "request_facts_v2" if use_v2 else "request_facts"
    b_start = datetime(2026, 12, 29, 9, 0, tzinfo=UTC)
    w_start = datetime(2026, 12, 29, 11, 0, tzinfo=UTC)
    b_vis = "11111111-1111-1111-1111-111111111111"
    b_pend = "22222222-2222-2222-2222-222222222222"

    # Single-dim tiny city list: city-only PREWHERE, tuple literal in WHERE, elapsed non-empty in WHERE, no arrayZip.
    city_rows = [
        {
            "g_pop": 1,
            "g_reg": 1,
            "g_city": 0,
            "city": "Ashburn",
            "region": "VA",
            "country": "US",
            "w_total": 15,
            "w_p95": 800.0,
        },
        {
            "g_pop": 1,
            "g_reg": 1,
            "g_city": 0,
            "city": "O'Fallon",
            "region": "MO",
            "country": "US",
            "w_total": 12,
            "w_p95": 700.0,
        },
    ]
    spec_city, ov_city = batches._build_latency_dim_baseline(
        {"city_latency_regressions"},
        city_rows,
        filter_clause="",
        baseline_hours=2.0,
        baseline_start=b_start,
        window_start=w_start,
    )
    assert spec_city is not None and not ov_city
    c_sql, c_params = spec_city
    c_pre, c_where = c_sql.split(" PREWHERE ", 1)[1].split(" WHERE ", 1)
    assert "arrayZip(" not in c_sql
    assert "JSONExtract(" not in c_sql
    assert "elapsed" not in c_pre
    assert "elapsed" in c_where
    assert "country" not in c_pre
    assert "region" not in c_pre
    assert "city" in c_pre
    assert "batch_id" not in c_pre and "high_scale_batch_publications" not in c_pre
    assert "batch_id" in c_where or "high_scale_batch_publications" in c_where

    # Single city uses exact scalar equality without tuple IN or arrayZip.
    spec_one, ov_one = batches._build_latency_dim_baseline(
        {"city_latency_regressions"},
        city_rows[:1],
        filter_clause="",
        baseline_hours=2.0,
        baseline_start=b_start,
        window_start=w_start,
    )
    assert spec_one is not None and not ov_one
    o_sql, _ = spec_one
    o_pre, o_where = o_sql.split(" PREWHERE ", 1)[1].split(" WHERE ", 1)
    assert "arrayZip(" not in o_sql and "JSONExtract(" not in o_sql
    assert "elapsed" not in o_pre and "elapsed" in o_where
    assert "city" in o_pre and "region" not in o_pre and "country" not in o_pre

    # Large city list (> literal cap) keeps city-only PREWHERE and moves tuple check + elapsed check into WHERE.
    many_cities = [
        {
            "g_pop": 1,
            "g_reg": 1,
            "g_city": 0,
            "city": f"City{i}",
            "region": f"R{i % 5}",
            "country": "US",
            "w_total": 12,
            "w_p95": 700.0,
        }
        for i in range(40)
    ]
    spec_many, ov_many = batches._build_latency_dim_baseline(
        {"city_latency_regressions"},
        many_cities,
        filter_clause="",
        baseline_hours=2.0,
        baseline_start=b_start,
        window_start=w_start,
    )
    assert spec_many is not None and not ov_many
    m_sql, _ = spec_many
    m_pre, m_where = m_sql.split(" PREWHERE ", 1)[1].split(" WHERE ", 1)
    assert "arrayZip(" in m_where and "arrayZip(" not in m_pre
    assert "elapsed" not in m_pre and "elapsed" in m_where
    assert "city" in m_pre and "region" not in m_pre and "country" not in m_pre

    # Multi-dim puts component superset before tuple in PREWHERE and moves elapsed out of PREWHERE into WHERE.
    multi_rows = [
        {"g_pop": 0, "g_reg": 1, "g_city": 1, "pop": "IAD", "w_total": 25, "w_p95": 200.0},
        *city_rows,
    ]
    spec_multi, ov_multi = batches._build_latency_dim_baseline(
        {"pop_latency_regression", "city_latency_regressions"},
        multi_rows,
        filter_clause="",
        baseline_hours=2.0,
        baseline_start=b_start,
        window_start=w_start,
    )
    assert spec_multi is not None and not ov_multi
    mu_sql, mu_params = spec_multi
    mu_pre, mu_where = mu_sql.split(" PREWHERE ", 1)[1].split(" WHERE ", 1)
    assert "arrayZip(" not in mu_sql
    assert "elapsed" not in mu_pre and "elapsed" in mu_where
    assert "lat_b_ctry_" in mu_pre and "lat_b_city_" in mu_pre and "lat_b_creg_" in mu_pre

    with chdb_session.Session(path=str(tmp_path / f"r29_lat_{int(use_v2)}_{analyzer}")) as db:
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

        def _add(pop: str, city: str, reg: str, ctry: str, el: int | None, bid: str = b_vis) -> None:
            st = "visible" if bid == b_vis else "pending"
            c_esc = city.replace("'", "\\'")
            cf_el = f", 'elapsed', '{el}'" if el is not None else ""
            cf = f"map('pop', '{pop}', 'server_region', 'us-east', 'city', '{c_esc}', 'region', '{reg}', 'country', '{ctry}'{cf_el})"
            if use_v2:
                vals.append(
                    f"('svc1', '2026-12-29 10:00:00.000', '{bid}', '{st}', '{ctry}', {cf}, "
                    f"'{pop}', 'us-east', '{c_esc}', '{reg}', {'NULL' if el is None else el})"
                )
            else:
                vals.append(f"('svc1', '2026-12-29 10:00:00.000', '{bid}', '{st}', '{ctry}', {cf})")

        for _ in range(55):
            _add("IAD", "Ashburn", "VA", "US", 100_000)
            _add("STL", "O'Fallon", "MO", "US", 120_000)
            # Same city name in wrong region/country must NOT match city tuple.
            _add("ORD", "Ashburn", "IL", "US", 9_000_000)
            # Pending row must NOT match.
            _add("IAD", "Ashburn", "VA", "US", 9_000_000, bid=b_pend)
        _add("IAD", "Ashburn", "VA", "US", None)
        db.query(f"INSERT INTO {table} VALUES " + ", ".join(vals))

        base_p = {"service_id": "svc1", "baseline_start": b_start, "window_start": w_start}
        for sql_s, extra_p, expect_keys in (
            (c_sql, c_params, {("Ashburn", "VA", "US"), ("O'Fallon", "MO", "US")}),
            (mu_sql, mu_params, {("Ashburn", "VA", "US"), ("O'Fallon", "MO", "US")}),
        ):
            bound = {
                k: f"{v.timestamp():.3f}" if isinstance(v, datetime) else str(v)
                for k, v in {**base_p, **extra_p}.items()
            }
            rows = json.loads(
                str(
                    db.query(
                        f"{sql_queries.rewrite_materialized_cf(sql_s, bound, use_cf=use_v2, table=table)} "
                        f"SETTINGS enable_analyzer={analyzer}",
                        "JSON",
                        params=bound,
                    )
                )
            )["data"]
            city_out = {(r["city"], r["region"], r["country"]): r for r in rows if int(r["g_city"]) == 0}
            assert set(city_out) == expect_keys
            assert float(city_out[("Ashburn", "VA", "US")]["b_p95"]) == pytest.approx(100.0)
            assert int(city_out[("Ashburn", "VA", "US")]["b_total"]) == 55
            assert float(city_out[("O'Fallon", "MO", "US")]["b_p95"]) == pytest.approx(120.0)
            if sql_s == mu_sql:
                pop_out = {r["pop"]: r for r in rows if int(r["g_pop"]) == 0}
                assert set(pop_out) == {"IAD"}
                assert int(pop_out["IAD"]["b_total"]) == 55


@pytest.mark.parametrize("use_v2", [False, True], ids=["v1", "v2"])
@pytest.mark.parametrize("analyzer", [0, 1], ids=["analyzer0", "analyzer1"])
def test_r29_ip_outlier_baseline_split_fence_and_prewhere_ips_chdb_parity(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Any, use_v2: bool, analyzer: int
) -> None:
    chdb_session = pytest.importorskip("chdb.session")
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true" if use_v2 else "false")
    table = "request_facts_v2" if use_v2 else "request_facts"
    b_start = datetime(2026, 12, 29, 9, 0, tzinfo=UTC)
    w_start = datetime(2026, 12, 29, 11, 0, tzinfo=UTC)
    b_vis = "11111111-1111-1111-1111-111111111111"
    b_pend = "22222222-2222-2222-2222-222222222222"

    # Large candidate count (3,071 IPs) must split batch fence into WHERE and keep single-copy _io_ips in PREWHERE.
    many_win = [
        {
            "k": f"10.{(i // 65536) % 256}.{(i // 256) % 256}.{i % 256}",
            "rs_w_total": 5,
            "max_bytes": 1000.0,
            "avg_bytes": 500.0,
            "ca_w_total": 6,
            "max_reqs": 60.0,
        }
        for i in range(3071)
    ]
    spec = batches._build_ip_outlier_baseline(
        {"request_size_anomaly", "connection_abuse"},
        many_win,
        filter_clause="",
        baseline_hours=2.0,
        baseline_start=b_start,
        window_start=w_start,
    )
    assert spec is not None
    b_sql, b_params = spec
    assert b_sql.startswith("/* insight:batch_ip_outlier_baseline */ WITH ")
    pre, where = b_sql.split(" PREWHERE ", 1)[1].split(" WHERE ", 1)
    assert "batch_id" not in pre and "high_scale_batch_publications" not in pre
    assert "batch_id" in where or "high_scale_batch_publications" in where
    assert "client_ip IN" in pre
    assert "io_b_ip" not in b_sql
    assert "client_ip != ''" not in pre
    assert len(b_sql) < 4096
    # Candidate IP list must only be bound once via io_b_t_c0_*.
    assert not any(k.startswith("io_b_ip") for k in b_params)
    assert sum(len(v) for k, v in b_params.items() if k.startswith("io_b_t_c0_")) < 65536

    with chdb_session.Session(path=str(tmp_path / f"r29_io_{int(use_v2)}_{analyzer}")) as db:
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
                "publication_state Enum8('pending' = 1, 'visible' = 2), client_ip Nullable(IPv6), "
                "custom_fields Map(String, String), `_cf_req_header_bytes` Nullable(Int64), "
                "`_cf_conn_requests` Nullable(Int64)"
                ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)"
            )
            db.query(
                "INSERT INTO request_facts_v2 VALUES "
                f"('svc1', '2026-12-29 10:00:00.000', '{b_vis}', 'visible', toIPv6('::ffff:10.0.0.1'), map(), 400, 10), "
                f"('svc1', '2026-12-29 10:00:00.000', '{b_vis}', 'visible', toIPv6('::ffff:10.0.0.1'), map(), 100, 30), "
                f"('svc1', '2026-12-29 10:00:00.000', '{b_pend}', 'pending', toIPv6('::ffff:10.0.0.1'), map(), 999, 999), "
                f"('svc1', '2026-12-29 10:00:00.000', '{b_vis}', 'visible', toIPv6('::ffff:192.0.2.9'), map(), 999, 999), "
                f"('svc1', '2026-12-29 10:00:00.000', '{b_vis}', 'visible', NULL, map(), 999, 999)"
            )
        else:
            db.query(
                "CREATE TABLE request_facts ("
                "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
                "publication_state Enum8('pending' = 1, 'visible' = 2), client_ip String, "
                "custom_fields Map(String, String)"
                ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)"
            )
            db.query(
                "INSERT INTO request_facts VALUES "
                f"('svc1', '2026-12-29 10:00:00.000', '{b_vis}', 'visible', '10.0.0.1', map('req_header_bytes', '400', 'conn_requests', '10')), "
                f"('svc1', '2026-12-29 10:00:00.000', '{b_vis}', 'visible', '10.0.0.1', map('req_header_bytes', '100', 'conn_requests', '30')), "
                f"('svc1', '2026-12-29 10:00:00.000', '{b_pend}', 'pending', '10.0.0.1', map('req_header_bytes', '999', 'conn_requests', '999')), "
                f"('svc1', '2026-12-29 10:00:00.000', '{b_vis}', 'visible', '192.0.2.9', map('req_header_bytes', '999', 'conn_requests', '999')), "
                f"('svc1', '2026-12-29 10:00:00.000', '{b_vis}', 'visible', '', map('req_header_bytes', '999', 'conn_requests', '999'))"
            )
        merged_p = {"service_id": "svc1", "baseline_start": b_start, "window_start": w_start, **b_params}
        bound = {k: f"{v.timestamp():.3f}" if isinstance(v, datetime) else str(v) for k, v in merged_p.items()}
        rows = json.loads(
            str(
                db.query(
                    f"{sql_queries.rewrite_materialized_cf(b_sql, bound, use_cf=use_v2, table=table)} "
                    f"SETTINGS enable_analyzer={analyzer}",
                    "JSON",
                    params=bound,
                )
            )
        )["data"]
        assert len(rows) == 1
        assert rows[0]["ip"] == "10.0.0.1"
        assert int(rows[0]["rs_b_total"]) == 2 and int(rows[0]["rs_b_hi"]) == 1
        assert int(rows[0]["ca_b_total"]) == 2 and int(rows[0]["ca_b_hi"]) == 1


@pytest.mark.parametrize("use_v2", [False, True])
@pytest.mark.parametrize("analyzer", [0, 1])
@pytest.mark.parametrize("stride", [1, 2])
def test_r63_beaconing_grouping_sets_and_bot_tokens_chdb_parity(
    monkeypatch: pytest.MonkeyPatch,
    use_v2: bool,
    analyzer: int,
    stride: int,
) -> None:
    import json

    from chdb.session import Session

    from backend.repositories.insights.shaping import BOT_UA_REGEX, BOT_UA_TOKENS
    from tests.high_scale._ch_test_helpers import EmbeddedInsightClient

    table = "request_facts_v2" if use_v2 else "request_facts"
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true" if use_v2 else "false")
    w_start = datetime(2026, 12, 30, 10, 0, tzinfo=UTC)
    w_end = w_start + timedelta(hours=1)
    b_vis = "11111111-1111-1111-1111-111111111111"
    b_pend = "22222222-2222-2222-2222-222222222222"

    b_sql, src = batches._build_beaconing(
        {"repeated_patterns", "repeated_patterns_fp"},
        present={"ip", "ua", "ja4"},
        rollup_span=None,
        filter_clause="",
        row_sample_stride=stride,
        window_start=w_start,
        window_end=w_end,
    )
    assert src == "fact"
    assert "ARRAY JOIN" not in b_sql
    assert "bot_ua_regex" not in b_sql
    assert "multiSearchAnyCaseInsensitive(ua," in b_sql
    if use_v2:
        assert b_sql.count("cand_p AS (") == 1
        assert "cand_ip AS (" not in b_sql
        assert "cand_fp AS (" not in b_sql
        assert "GROUP BY GROUPING SETS ((_ip), (_fp))" in b_sql
        assert "(toInt64(toUnixTimestamp(max(_ts))) - toInt64(toUnixTimestamp(min(_ts)))) >= 12" in b_sql
        base_body = b_sql.split("base AS (", 1)[1].split("), meta AS (", 1)[0]
        base_pre, base_where = base_body.split(" PREWHERE ", 1)[1].split(" WHERE ", 1)
        assert "(_match_ip OR _match_fp)" in base_pre
        assert "SELECT _g, _c_ip, _c_fp FROM cand_p" in base_body
        assert base_body.count("SELECT _g, _c_ip, _c_fp FROM cand_p") == 2
        assert "batch_id" not in base_pre and "batch_id" in base_where
        meta_body = b_sql.split("meta AS (", 1)[1]
        assert "multiSearchAnyCaseInsensitive(ua," in meta_body
        assert "replaceRegexpOne(" not in b_sql.split("SELECT a.g_ip,", 1)[0]
        assert "replaceRegexpOne(" in b_sql.split("SELECT a.g_ip,", 1)[1]
        assert b_sql.index("(_match_ip OR _match_fp)") < b_sql.index("multiSearchAnyCaseInsensitive(ua,")
    else:
        assert b_sql.count("cand_p AS (") == 1
        expected_group = (
            "GROUP BY GROUPING SETS ((m_ip), (m_fp))" if stride > 1 else "GROUP BY GROUPING SETS ((ip), (ja4))"
        )
        assert expected_group in b_sql
        base_body = b_sql.split("base AS (", 1)[1].split("), meta AS (", 1)[0]
        base_pre, base_where = base_body.split(" PREWHERE ", 1)[1].split(" WHERE ", 1)
        assert "cand_p" in base_pre
        assert "batch_id" not in base_pre and "batch_id" in base_where
        meta_body = b_sql.split("meta AS (", 1)[1]
        assert "multiSearchAnyCaseInsensitive(ua," in meta_body
        assert b_sql.index("IN (SELECT _g, _e FROM cand_p)") < b_sql.index("multiSearchAnyCaseInsensitive(ua,")

    with Session() as db:
        db.query(f"SET session_timezone='UTC'; SET max_threads=1; SET enable_analyzer={analyzer}")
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
        if use_v2:
            db.query(
                "CREATE TABLE request_facts_v2 ("
                "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
                "publication_state Enum8('pending'=1, 'visible'=2), client_ip Nullable(IPv6), "
                "custom_fields Map(String, String)"
                ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)"
            )
        else:
            db.query(
                "CREATE TABLE request_facts ("
                "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
                "publication_state Enum8('pending'=1, 'visible'=2), client_ip String, "
                "custom_fields Map(String, String)"
                ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)"
            )

        helper = EmbeddedInsightClient(db)

        def _pick(prefix: str, want_zero: bool, *, is_ip: bool) -> str:
            for i in range(1, 500):
                val = f"{prefix}{i}" if not is_ip else f"{prefix}.{i}"
                m = int(helper.execute(f"SELECT toUInt64(cityHash64('{val}') % {stride}) AS m", {})[0]["m"])
                if (m == 0) == want_zero:
                    return val
            raise AssertionError(f"no hash match for {prefix}")

        ip_keep = _pick("203.0.113", True, is_ip=True)
        ip_other = _pick("198.51.100", False, is_ip=True) if stride > 1 else "198.51.100.1"
        fp_keep = _pick("fp_keep_", True, is_ip=False)
        fp_drop = _pick("fp_drop_", False, is_ip=False) if stride > 1 else "fp_drop_0"
        bot_ip = _pick("192.0.2", True, is_ip=True)

        def _row(sec: int, ip: str, ua: str, fp: str, bid: str = b_vis, state: str = "visible") -> str:
            ts = (w_start + timedelta(seconds=sec)).strftime("%Y-%m-%d %H:%M:%S.000")
            ip_sql = f"toIPv6('::ffff:{ip}')" if (use_v2 and ip) else ("NULL" if use_v2 else f"'{ip}'")
            return f"('svc1', '{ts}', '{bid}', '{state}', {ip_sql}, map('ua', '{ua}', 'ja4', '{fp}'))"

        vals: list[str] = []
        # 15 human beacon hits for ip_keep with non-candidate fp_drop.
        for i in range(15):
            vals.append(_row(i * 10, ip_keep, "CustomAgent/1.0", fp_drop))
        # 15 human beacon hits for fp_keep rotating across ip_other + empty IP.
        for i in range(15):
            rot_ip = ip_other if i % 2 == 0 else ""
            vals.append(_row(i * 10 + 1, rot_ip, "CustomAgent/2.0", fp_keep))
        # 15 hits with mixed-case bot UA (must be filtered by minimal BOT_UA_TOKENS).
        for i in range(15):
            vals.append(_row(i * 10 + 2, bot_ip, "MyGoogleBot/2.1", "fp_bot"))
        # 2 hits where fp equals literal ip_keep string (must not cross-leak into g_ip=1).
        for i in range(2):
            vals.append(_row(500 + i * 10, ip_other, "CustomAgent/3.0", ip_keep))
        # Pending batch noise must stay invisible.
        for i in range(15):
            vals.append(_row(i * 10 + 3, "198.18.0.1", "CustomAgent/4.0", "fp_pend", bid=b_pend, state="pending"))
        db.query(f"INSERT INTO {table} VALUES " + ", ".join(vals))

        bound = {
            "service_id": "svc1",
            "window_start": f"{w_start.timestamp():.3f}",
            "window_end": f"{w_end.timestamp():.3f}",
        }
        res = json.loads(str(db.query(b_sql, "JSON", params=bound)))["data"]
        got = {
            (int(r["g_ip"]), r["entity"]): (int(r["n_events"]), int(r["diversity"]), float(r["avg_interval"]))
            for r in res
        }
        expected = {
            (0, ip_keep): (15, 1, 10.0),
            (1, fp_keep): (15, 2, 10.0),
        }
        if stride == 1:
            expected[(1, fp_drop)] = (15, 1, 10.0)
        assert got == expected

        samples = [
            "",
            "Mozilla/5.0",
            "CustomAgent/1.0",
            *BOT_UA_TOKENS,
            *(t.upper() for t in BOT_UA_TOKENS),
            *(f"prefix-{t.title()}/1.0" for t in BOT_UA_TOKENS),
            "SpiderMonkey/91",
            "robot-check",
            "AppMonitor/3.0",
            "re-slurp",
        ]
        for s in samples:
            lit = s.replace("'", "''")
            cmp_row = json.loads(
                str(
                    db.query(
                        f"SELECT match('{lit}', {{bot_ua_regex:String}}) AS rx, "
                        f"multiSearchAnyCaseInsensitive('{lit}', {batches._BOT_UA_NEEDLES_SQL}) AS ms",
                        "JSON",
                        params={"bot_ua_regex": BOT_UA_REGEX},
                    )
                )
            )["data"][0]
            assert int(cmp_row["rx"]) == int(cmp_row["ms"]), (s, cmp_row)


@pytest.mark.parametrize("use_v2", [False, True])
@pytest.mark.parametrize("analyzer", [0, 1])
def test_r63_impossible_distance_preagg_and_gate_chdb_parity(
    use_v2: bool,
    analyzer: int,
) -> None:
    import json

    from chdb.session import Session

    from backend.high_scale.insights.sql_queries import impossible_distance

    table = "request_facts_v2" if use_v2 else "request_facts"
    w_start = datetime(2026, 12, 30, 10, 0, tzinfo=UTC)
    w_end = w_start + timedelta(hours=1)
    b_vis = "11111111-1111-1111-1111-111111111111"
    pops = {"SJC": (37.36, -121.93)}
    det = impossible_distance(pops, "ja4", edge_only=True)
    new_sql = sql_queries._base_sql(
        det,
        "impossible_distance",
        use_cf=use_v2,
        window_hours=1.0,
        window_start=w_start,
        window_end=w_end,
        weight_counts=True,
        table=table,
    )
    assert "GROUP BY fp, pop, lat, lon, tcp_rtt" in new_sql
    assert "_min_rad < pi() AND _h > pow(sin(_min_rad / 2.0), 2)" in new_sql

    lat_expr = "toFloat64(`_cf_lat`)" if use_v2 else "toFloat64OrNull(custom_fields['lat'])"
    lon_expr = "toFloat64(`_cf_lon`)" if use_v2 else "toFloat64OrNull(custom_fields['lon'])"
    rtt_expr = "toFloat64(`_cf_tcp_rtt`)" if use_v2 else "toFloat64OrNull(custom_fields['tcp_rtt'])"
    ip_expr = "replaceRegexpOne(ifNull(IPv6NumToString(client_ip), ''), '^::ffff:', '')" if use_v2 else "client_ip"
    ref_sql = (
        "WITH base AS ("
        f"SELECT custom_fields['ja4'] AS fp, custom_fields['pop'] AS pop, "
        f"{lat_expr} AS lat, {lon_expr} AS lon, {rtt_expr} AS tcp_rtt, {ip_expr} AS ip, "
        "country AS country, custom_fields['city'] AS city "
        f"FROM {table} WHERE service_id={{service_id:String}} AND publication_state='visible' "
        "AND event_timestamp >= {window_start:DateTime64(3)} AND event_timestamp < {window_end:DateTime64(3)} "
        "AND tcp_rtt > 0 AND tcp_rtt <= 100100 AND fp != '' AND pop = 'SJC'), "
        "d AS (SELECT fp, ip, pop, round(lat, 3) AS client_lat, round(lon, 3) AS client_lon, "
        "37.36 AS pop_lat, -121.93 AS pop_lon, tcp_rtt, country, city, "
        "round((tcp_rtt / 2.0 / 1e6) * 200000 * 2, 1) AS max_km, "
        "round(2 * 6371 * asin(sqrt(pow(sin(radians(lat - 37.36) / 2), 2) "
        "+ cos(radians(lat)) * cos(radians(37.36)) * pow(sin(radians(lon - (-121.93)) / 2), 2))), 1) AS distance_km "
        "FROM base) "
        "SELECT fp, count() AS hits, max(distance_km - max_km) AS worst_excess_km, max(distance_km) AS max_dist_km, "
        "min(max_km) AS min_allowed_km, any(pop) AS pop, any(ip) AS sample_ip, any(client_lat), any(client_lon), "
        "any(pop_lat), any(pop_lon), any(tcp_rtt), any(country), any(city) "
        "FROM d WHERE distance_km > max_km GROUP BY fp HAVING hits >= 2 ORDER BY worst_excess_km DESC LIMIT 15"
    )

    with Session() as db:
        db.query(f"SET session_timezone='UTC'; SET max_threads=1; SET enable_analyzer={analyzer}")
        db.query(
            "CREATE TABLE high_scale_batch_publications ("
            "service_id String, domain String, generation UInt64, batch_id UUID, "
            "publication_state String, manifest_version UInt64"
            ") ENGINE = MergeTree() ORDER BY (service_id, domain, generation, batch_id)"
        )
        db.query(f"INSERT INTO high_scale_batch_publications VALUES ('svc1', 'request', 1, '{b_vis}', 'visible', 1)")
        if use_v2:
            db.query(
                "CREATE TABLE request_facts_v2 ("
                "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
                "publication_state Enum8('pending'=1, 'visible'=2), client_ip Nullable(IPv6), "
                "country LowCardinality(String), "
                "custom_fields Map(String, String), `_cf_edge` Nullable(UInt8), "
                "`_cf_tcp_rtt` Nullable(Float64), `_cf_lat` Nullable(Float64), `_cf_lon` Nullable(Float64), "
                "`_cf_sample_prob` Nullable(Float64), `_cf_ja4` String, `_cf_pop` LowCardinality(String), "
                "`_cf_city` String"
                ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)"
            )
        else:
            db.query(
                "CREATE TABLE request_facts ("
                "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
                "publication_state Enum8('pending'=1, 'visible'=2), client_ip String, "
                "country LowCardinality(String), custom_fields Map(String, String)"
                ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)"
            )

        def _imp_row(sec: int, fp: str, lat: float, lon: float, rtt: float) -> str:
            ts = (w_start + timedelta(seconds=sec)).strftime("%Y-%m-%d %H:%M:%S.000")
            if use_v2:
                return (
                    f"('svc1', '{ts}', '{b_vis}', 'visible', toIPv6('::ffff:203.0.113.5'), 'GB', "
                    f"map('ja4', '{fp}', 'pop', 'SJC', 'lat', '{lat}', 'lon', '{lon}', 'tcp_rtt', '{rtt}', "
                    f"'city', 'London', 'edge', '1'), 1, {rtt}, {lat}, {lon}, NULL, '{fp}', 'SJC', 'London')"
                )
            return (
                f"('svc1', '{ts}', '{b_vis}', 'visible', '203.0.113.5', 'GB', "
                f"map('ja4', '{fp}', 'pop', 'SJC', 'lat', '{lat}', 'lon', '{lon}', 'tcp_rtt', '{rtt}', "
                f"'city', 'London', 'edge', '1'))"
            )

        cases = [
            ("fp_same", 37.36, -121.93, 1.0),
            ("fp_far", 51.5, -0.1, 7500.0),
            ("fp_b_below", 46.3532, -121.93, 4999.0),
            ("fp_b_eq", 46.3532, -121.93, 5000.0),
            ("fp_b_above", 46.3532, -121.93, 5001.0),
            ("fp_antipode_ok", -37.36, 58.07, 100100.0),
            ("fp_antipode_flag", -37.36, 58.07, 100075.0),
            ("fp_multi", 51.5, -0.1, 1000.0),
        ]
        vals = []
        sec = 0
        for fp, lat, lon, rtt in cases:
            reps = 3 if fp == "fp_multi" else 2
            for _ in range(reps):
                vals.append(_imp_row(sec, fp, lat, lon, rtt))
                sec += 1
        db.query(f"INSERT INTO {table} VALUES " + ", ".join(vals))

        bound = {
            "service_id": "svc1",
            "window_start": f"{w_start.timestamp():.3f}",
            "window_end": f"{w_end.timestamp():.3f}",
        }
        got_rows = json.loads(str(db.query(new_sql, "JSON", params=bound)))["data"]
        ref_rows = json.loads(str(db.query(ref_sql, "JSON", params=bound)))["data"]

        def _norm(rs: list[dict[str, Any]]) -> list[dict[str, Any]]:
            return sorted(
                [{**r, "hits": float(r["hits"])} for r in rs],
                key=lambda r: (float(r["worst_excess_km"]), r["fp"]),
                reverse=True,
            )

        assert _norm(got_rows) == _norm(ref_rows)
        assert {r["fp"] for r in got_rows} >= {"fp_far", "fp_multi", "fp_antipode_flag"}
        assert "fp_same" not in {r["fp"] for r in got_rows}
        assert "fp_antipode_ok" not in {r["fp"] for r in got_rows}


def test_r67_url_cache_single_pass_and_window_rollup_prune_parity(tmp_path: Path) -> None:
    import json

    chdb_session = pytest.importorskip("chdb.session")
    from backend.core import cache_state
    from tests.high_scale.conftest import clickhouse_single_node_ddl

    svc = "svc-r67-uc"
    b_vis = "11111111-1111-1111-1111-111111111111"
    b_hid = "22222222-2222-2222-2222-222222222222"
    b_start = datetime(2026, 12, 20, 8, 0, tzinfo=UTC)
    w_start = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
    w_end = datetime(2026, 12, 20, 16, 0, tzinfo=UTC)
    b_span = (b_start, datetime(2026, 12, 20, 11, 0, tzinfo=UTC))
    w_span = (w_start, datetime(2026, 12, 20, 15, 0, tzinfo=UTC))
    b_settled = ((int(b_start.timestamp()), 100),)
    b_unsettled = ((int(datetime(2026, 12, 20, 9, 0, tzinfo=UTC).timestamp()), int(b_span[1].timestamp())),)
    w_settled = ((int(w_start.timestamp()), 100),)
    w_unsettled = ((int(datetime(2026, 12, 20, 13, 0, tzinfo=UTC).timestamp()), int(w_span[1].timestamp())),)

    uc_sql, uc_src = batches._build_url_cache(
        {"cache_collapse", "cacheability_regression"},
        present={"url", "cache"},
        rollup_span=b_span,
        window_rollup_span=w_span,
        settled_hours=b_settled,
        unsettled_spans=b_unsettled,
        window_settled_hours=w_settled,
        window_unsettled_spans=w_unsettled,
        filter_clause="",
        baseline_hours=4.0,
        window_hours=4.0,
        baseline_start=b_start,
        window_start=w_start,
        window_end=w_end,
    )
    assert uc_src == "mixed"
    assert "win_urls AS (" in uc_sql
    # raw + b_unsettled + w_unsettled + b_settled + w_settled = 5 wrapped branches.
    assert uc_sql.count("replaceRegexpOne(") == 5

    geo_sql, geo_src = batches._build_geo(
        {"new_country_traffic", "new_city_traffic", "city_surges", "city_error_spikes"},
        present={"country", "city", "region", "status"},
        rollup_span=b_span,
        window_rollup_span=w_span,
        settled_hours=b_settled,
        unsettled_spans=b_unsettled,
        window_settled_hours=w_settled,
        window_unsettled_spans=w_unsettled,
        filter_clause="",
        baseline_hours=4.0,
        window_hours=4.0,
        baseline_start=b_start,
        window_start=w_start,
        window_end=w_end,
    )
    assert geo_src == "mixed"
    assert "win_geo AS (" in geo_sql

    with chdb_session.Session(path=str(tmp_path / "chdb_r67_uc")) as db:
        db.query("SET session_timezone = 'UTC'")
        for stmt in clickhouse_single_node_ddl():
            db.query(stmt)
        db.query(
            "INSERT INTO high_scale_batch_publications "
            "(batch_id, service_id, domain, generation, batch_digest, expected_rows, visible_rows, "
            "quorum_acked, publication_state, manifest_version) VALUES "
            f"('{b_vis}','{svc}','request',1,'d',1,1,1,'visible',1), "
            f"('{b_hid}','{svc}','request',2,'d',1,1,1,'pending',1)"
        )
        # Verify single-pass classifier parity against ch_ratio_predicates/ch_outcome_in across edge strings & types.
        spec = json.loads(cache_state.SPEC_PATH.read_text("utf-8"))
        cache_vals = [c["state"] for c in spec["cases"]] + [
            None,
            "",
            "   ",
            "\t\r\n hit-stale-refresh-wait-cluster \v\f",
            "ERROR-HIT",
            "BG-ERROR-MISS",
            "FOO-HIT",
            "UPGRADE-CLUSTER",
            "hitpass-wait",
            "  \u00a0MISS  ",
            "mıss",
        ]
        hit_old, cach_old = cache_state.ch_ratio_predicates("hit_ratio", "cache")
        pass_old = cache_state.ch_outcome_in("cache", "pass")
        cls_sql = batches._URL_CACHE_CLASS_SQL
        for col_type in ("String", "LowCardinality(String)", "Nullable(String)"):
            tname = "cs_" + col_type.replace("(", "_").replace(")", "")
            db.query(
                f"CREATE TABLE {tname} (url String, cache {col_type}, n Float64) ENGINE = MergeTree() ORDER BY url"
            )
            vals = []
            for idx, raw in enumerate(cache_vals):
                if raw is None and "Nullable" in col_type:
                    lit = "NULL"
                else:
                    s = (
                        ("" if raw is None else raw)
                        .replace("\\", "\\\\")
                        .replace("'", "\\'")
                        .replace("\t", "\\t")
                        .replace("\n", "\\n")
                        .replace("\r", "\\r")
                        .replace("\v", "\\v")
                        .replace("\f", "\\f")
                    )
                    lit = f"'{s}'"
                vals.append(f"('u{idx}', {lit}, 1.0)")
            db.query(f"INSERT INTO {tname} VALUES " + ", ".join(vals))
            for analyzer in (0, 1):
                old_r = json.loads(
                    str(
                        db.query(
                            f"SELECT url, sumIf(n, {hit_old}) h, sumIf(n, {cach_old}) c, sumIf(n, {pass_old}) p "
                            f"FROM {tname} GROUP BY url ORDER BY url SETTINGS enable_analyzer={analyzer}",
                            "JSON",
                        )
                    )
                )["data"]
                new_r = json.loads(
                    str(
                        db.query(
                            "SELECT url, sumIf(n, _cs = 1) h, sumIf(n, _cs IN (1, 2)) c, sumIf(n, _cs = 3) p "
                            f"FROM (SELECT url, n, {cls_sql} AS _cs FROM {tname}) "
                            f"GROUP BY url ORDER BY url SETTINGS enable_analyzer={analyzer}",
                            "JSON",
                        )
                    )
                )["data"]
                assert old_r == new_r, (col_type, analyzer)

        # Verify win_urls and win_geo keep rows straddling rollup + uncovered raw tail and return [] on empty window.
        db.query(
            "INSERT INTO request_insight_hourly_settled_v1 "
            "(service_id, bucket_start, shape, url, cf_cache, generation, request_count, row_count) VALUES "
            f"('{svc}','2026-12-20 08:00:00','url_cache','/collapse',' HIT-CLUSTER ',100,25.0,25),"
            f"('{svc}','2026-12-20 12:00:00','url_cache','/collapse','MISS',100,3.0,3),"
            f"('{svc}','2026-12-20 08:00:00','url_cache','/dead','HIT',100,200.0,200)"
        )
        db.query(
            "INSERT INTO request_insight_hourly_settled_v1 "
            "(service_id, bucket_start, shape, country, cf_city, cf_region, cf_status, generation, request_count, row_count) VALUES "
            f"('{svc}','2026-12-20 08:00:00','geo','US','Austin','TX','200',100,10.0,10),"
            f"('{svc}','2026-12-20 12:00:00','geo','ZZ','NewCity','','200',100,3.0,3)"
        )
        db.query(
            "INSERT INTO request_facts (service_id, event_timestamp, batch_id, publication_state, country, url, custom_fields) VALUES "
            f"('{svc}','2026-12-20 15:10:00.000','{b_vis}','visible','ZZ','/collapse',map('cache','MISS-WAIT','city','NewCity','region','','status','200')),"
            f"('{svc}','2026-12-20 15:11:00.000','{b_vis}','visible','ZZ','/collapse',map('cache','miss','city','NewCity','region','','status','200'))"
        )
        params = {
            "service_id": svc,
            "baseline_start": f"{b_start.timestamp():.3f}",
            "window_start": f"{w_start.timestamp():.3f}",
            "window_end": f"{w_end.timestamp():.3f}",
            "rollup_start": f"{b_span[0].timestamp():.3f}",
            "rollup_end": f"{b_span[1].timestamp():.3f}",
            "w_rollup_start": f"{w_span[0].timestamp():.3f}",
            "w_rollup_end": f"{w_span[1].timestamp():.3f}",
            "baseline_hours": "4.0",
            "window_hours": "4.0",
        }
        empty_params = {
            **params,
            "window_start": f"{datetime(2026, 12, 22, 12, 0, tzinfo=UTC).timestamp():.3f}",
            "window_end": f"{datetime(2026, 12, 22, 16, 0, tzinfo=UTC).timestamp():.3f}",
            "w_rollup_start": f"{datetime(2026, 12, 22, 12, 0, tzinfo=UTC).timestamp():.3f}",
            "w_rollup_end": f"{datetime(2026, 12, 22, 15, 0, tzinfo=UTC).timestamp():.3f}",
        }
        for analyzer in (0, 1):
            uc_rows = json.loads(str(db.query(f"{uc_sql} SETTINGS enable_analyzer={analyzer}", "JSON", params=params)))[
                "data"
            ]
            assert [r["url"] for r in uc_rows] == ["/collapse"]
            geo_rows = json.loads(
                str(db.query(f"{geo_sql} SETTINGS enable_analyzer={analyzer}", "JSON", params=params))
            )["data"]
            assert {(int(r["g_city"]), r["country"], r["city"]) for r in geo_rows} == {
                (1, "ZZ", ""),
                (0, "ZZ", "NewCity"),
            }
            assert (
                json.loads(str(db.query(f"{uc_sql} SETTINGS enable_analyzer={analyzer}", "JSON", params=empty_params)))[
                    "data"
                ]
                == []
            )
            assert (
                json.loads(
                    str(db.query(f"{geo_sql} SETTINGS enable_analyzer={analyzer}", "JSON", params=empty_params))
                )["data"]
                == []
            )


def test_r67_nasn_prewhere_and_latency_dim_set_subquery(monkeypatch: pytest.MonkeyPatch, tmp_path: Path) -> None:
    import json

    chdb_session = pytest.importorskip("chdb.session")
    b_start = datetime(2026, 12, 20, 8, 0, tzinfo=UTC)
    w_start = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
    b_vis = "11111111-1111-1111-1111-111111111111"
    all_det = {"network_asn_health", "asn_metro_performance", "metro_delivery_degradation"}
    win_rows = [
        {"kind": "nah_asn", "k": "15169", "w_total": 60, "w_ploss": 0.05, "w_jitter": 25000.0, "w_retrans": 2.0},
        {"kind": "nah_asn", "k": "7922", "w_total": 60, "w_ploss": 0.05, "w_jitter": 25000.0, "w_retrans": 2.0},
        {"kind": "amp", "k": "15169", "k2": "502", "w_total": 30, "amp_w_med": 60.0},
        {"kind": "amp", "k": "7922", "k2": "501", "w_total": 30, "amp_w_med": 20.5},
        {"kind": "mdd_metro", "k": "502", "w_total": 30, "mdd_w_med": 15000.0},
        {"kind": "mdd_metro", "k": "501", "w_total": 30, "mdd_w_med": 15000.0},
    ]

    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true")
    v2_specs, _ = batches._build_network_asn_phase2_specs(
        all_det, win_rows, filter_clause="", baseline_hours=4.0, baseline_start=b_start, window_start=w_start
    )
    v2_sql, v2_params = v2_specs["combined"]
    v2_arms = v2_sql.split(" UNION ALL ")
    assert len(v2_arms) == 3
    nah_pre = v2_arms[0].split(" PREWHERE ", 1)[1].split(" WHERE ", 1)[0]
    amp_pre = v2_arms[1].split(" PREWHERE ", 1)[1].split(" WHERE ", 1)[0]
    mdd_pre = v2_arms[2].split(" PREWHERE ", 1)[1].split(" WHERE ", 1)[0]
    assert "country" not in nah_pre and "_cf_tcp_rtt" not in nah_pre and "_cf_delivery_rate" not in nah_pre
    assert "`_cf_tcp_rtt` > 0" in amp_pre and "`_cf_delivery_rate`" not in amp_pre
    assert "`_cf_delivery_rate` > 0" in mdd_pre and "`_cf_tcp_rtt`" not in mdd_pre
    assert "WHERE is_nah OR is_amp OR is_mdd" not in v2_sql

    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "false")
    v1_specs, _ = batches._build_network_asn_phase2_specs(
        all_det, win_rows, filter_clause="", baseline_hours=4.0, baseline_start=b_start, window_start=w_start
    )
    v1_sql, v1_params = v1_specs["combined"]
    v1_arms = v1_sql.split(" UNION ALL ")
    assert len(v1_arms) == 3
    v1_nah_pre = v1_arms[0].split(" PREWHERE ", 1)[1].split(" WHERE ", 1)[0]
    v1_amp_pre = v1_arms[1].split(" PREWHERE ", 1)[1].split(" WHERE ", 1)[0]
    v1_mdd_pre = v1_arms[2].split(" PREWHERE ", 1)[1].split(" WHERE ", 1)[0]
    assert "tcp_rtt" not in v1_nah_pre and "delivery_rate" not in v1_nah_pre
    assert "_amp_t" in v1_amp_pre and "tcp_rtt" not in v1_amp_pre
    assert "_mdd_raw_id" in v1_mdd_pre and "delivery_rate" not in v1_mdd_pre

    many_cities = [
        {
            "g_pop": 1,
            "g_reg": 1,
            "g_city": 0,
            "city": "O'Fallon" if i == 0 else f"City{i}",
            "region": "" if i == 1 else f"R{i % 5}",
            "country": "US",
            "w_total": 20,
            "w_p95": 500.0,
        }
        for i in range(40)
    ]
    lat_spec, _ = batches._build_latency_dim_baseline(
        {"city_latency_regressions"},
        many_cities,
        filter_clause="",
        baseline_hours=4.0,
        baseline_start=b_start,
        window_start=w_start,
    )
    assert lat_spec is not None
    lat_sql, lat_params = lat_spec
    assert "IN (SELECT arrayJoin(" in lat_sql

    with chdb_session.Session(path=str(tmp_path / "chdb_r67_nasn")) as db:
        db.query("SET session_timezone = 'UTC'")
        db.query(
            "CREATE TABLE high_scale_batch_publications ("
            "service_id String, domain String, generation UInt64, batch_id UUID, "
            "publication_state String, manifest_version UInt64"
            ") ENGINE = MergeTree() ORDER BY (service_id, domain, generation, batch_id)"
        )
        db.query(f"INSERT INTO high_scale_batch_publications VALUES ('svc1', 'request', 1, '{b_vis}', 'visible', 1)")
        db.query(
            "CREATE TABLE request_facts ("
            "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
            "publication_state Enum8('pending' = 1, 'visible' = 2), country LowCardinality(String), "
            "custom_fields Map(String, String)"
            ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)"
        )
        db.query(
            "CREATE TABLE request_facts_v2 ("
            "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
            "publication_state Enum8('pending' = 1, 'visible' = 2), country LowCardinality(String), "
            "custom_fields Map(String, String), "
            "`_cf_asn` Nullable(UInt32), `_cf_metro` Nullable(UInt32), `_cf_ploss` Nullable(Float64), "
            "`_cf_rtt_var` Nullable(UInt32), `_cf_retrans` Nullable(UInt64), "
            "`_cf_tcp_rtt` Nullable(UInt32), `_cf_delivery_rate` Nullable(UInt64)"
            ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)"
        )
        v1_vals, v2_vals = [], []
        # Every row matches is_nah=1 while overlapping amp (15169, 502) and mdd (502) to catch short-circuit bugs.
        for i in range(100):
            rtt = 30000 if i < 20 else 50000
            dr = 40000 if i < 30 else 10000
            cf = (
                f"map('asn','15169','metro','502','ploss','0.02','rtt_var','1000','retrans','1',"
                f"'tcp_rtt','{rtt}','delivery_rate','{dr}')"
            )
            v1_vals.append(f"('svc1','2026-12-20 10:00:00.000','{b_vis}','visible','US',{cf})")
            v2_vals.append(
                f"('svc1','2026-12-20 10:00:00.000','{b_vis}','visible','US',{cf},15169,502,0.02,1000,1,{rtt},{dr})"
            )
        db.query("INSERT INTO request_facts VALUES " + ", ".join(v1_vals))
        db.query("INSERT INTO request_facts_v2 VALUES " + ", ".join(v2_vals))
        base_p = {
            "service_id": "svc1",
            "baseline_start": f"{b_start.timestamp():.3f}",
            "window_start": f"{w_start.timestamp():.3f}",
        }
        for sql, extra_p in ((v1_sql, v1_params), (v2_sql, v2_params)):
            bound = {**base_p, **{k: str(v) for k, v in extra_p.items()}}
            for analyzer in (0, 1):
                rows = json.loads(
                    str(
                        db.query(
                            f"{sql} SETTINGS enable_analyzer={analyzer}, short_circuit_function_evaluation='force_enable'",
                            "JSON",
                            params=bound,
                        )
                    )
                )["data"]
                by_d = {int(r["d"]): r for r in rows}
                assert set(by_d) == {0, 1, 2}
                assert int(by_d[0]["b_total"]) == 100
                assert int(by_d[1]["amp_b_le"]) == 20 and int(by_d[1]["b_total"]) == 100
                assert int(by_d[2]["mdd_b_ge"]) == 30 and int(by_d[2]["b_total"]) == 100

        lat_bound = {**base_p, **{k: str(v) for k, v in lat_params.items()}}
        explain = str(db.query(f"EXPLAIN actions=1 {lat_sql} SETTINGS enable_analyzer=1", "TSV", params=lat_bound))
        assert "CreatingSets" in explain


def test_base_cte_prewhere_extra():
    from datetime import datetime

    from backend.high_scale.insights.batches import _base_cte

    # Test has_unsettled_rollup = False
    cte_settled, _ = _base_cte(
        name="test1",
        projections=[("col", "col")],
        prewhere_clause="some_cond",
        rollup_shape="url_cache",
        window_rollup_spans=[(datetime(2025, 1, 1, tzinfo=UTC), datetime(2025, 1, 2, tzinfo=UTC))],
        window_settled_hours=[(0, 24)],
        window_unsettled_spans=[],
        window_start=datetime(2025, 1, 1, tzinfo=UTC),
        window_end=datetime(2025, 1, 2, tzinfo=UTC),
        baseline_start=datetime(2025, 1, 1, tzinfo=UTC),
    )
    # The raw query branch is the first one, or the one with 'is_b' and 'is_w' where target is read.
    # We should see 'AND (some_cond)' in the raw branch.
    assert "AND (some_cond)" in cte_settled
    assert cte_settled.count("AND (some_cond)") == 1

    # Test has_unsettled_rollup = True
    cte_unsettled, _ = _base_cte(
        name="test2",
        projections=[("col", "col")],
        prewhere_clause="some_cond",
        rollup_shape="url_cache",
        window_rollup_spans=[(datetime(2025, 1, 1, tzinfo=UTC), datetime(2025, 1, 2, tzinfo=UTC))],
        window_settled_hours=[],
        window_unsettled_spans=[(0, 24)],
        window_start=datetime(2025, 1, 1, tzinfo=UTC),
        window_end=datetime(2025, 1, 2, tzinfo=UTC),
        baseline_start=datetime(2025, 1, 1, tzinfo=UTC),
        split_batch_fence=True,
    )
    assert "AND (some_cond)" in cte_unsettled
    assert cte_unsettled.count("AND (some_cond)") == 1


def test_r73_url_cache_and_geo_two_phase_chdb_parity_and_explain(tmp_path: Path) -> None:
    chdb_session = pytest.importorskip("chdb.session")
    from tests.high_scale.conftest import clickhouse_single_node_ddl

    svc = "svc-r73-uc-geo"
    b_vis = "11111111-1111-1111-1111-111111111111"
    b_rep = "22222222-2222-2222-2222-222222222222"
    b_pen = "33333333-3333-3333-3333-333333333333"
    b_start = datetime(2026, 12, 20, 8, 0, tzinfo=UTC)
    w_start = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
    w_end = datetime(2026, 12, 20, 16, 0, tzinfo=UTC)
    b_span = (b_start, datetime(2026, 12, 20, 11, 0, tzinfo=UTC))
    w_span = (w_start, datetime(2026, 12, 20, 15, 0, tzinfo=UTC))
    b_settled = ((int(b_start.timestamp()), 100),)
    b_unsettled = ((int(datetime(2026, 12, 20, 9, 0, tzinfo=UTC).timestamp()), int(b_span[1].timestamp())),)
    w_settled = ((int(w_start.timestamp()), 100),)
    w_unsettled = ((int(datetime(2026, 12, 20, 13, 0, tzinfo=UTC).timestamp()), int(w_span[1].timestamp())),)

    def _fmt(v: Any) -> str:
        return f"{v.timestamp():.3f}" if isinstance(v, datetime) else str(v)

    def _query(db: Any, sql: str, params: dict[str, Any], analyzer: int, nulls: int) -> list[dict[str, Any]]:
        bound = {k: _fmt(v) for k, v in params.items()}
        out = str(db.query(f"{sql} SETTINGS enable_analyzer={analyzer}, join_use_nulls={nulls}", "JSON", params=bound))
        return json.loads(out)["data"]

    with chdb_session.Session(path=str(tmp_path / "r73_uc_geo")) as db:
        db.query("SET session_timezone = 'UTC'")
        for stmt in clickhouse_single_node_ddl():
            db.query(stmt)
        db.query(
            "INSERT INTO high_scale_batch_publications "
            "(batch_id, service_id, domain, generation, batch_digest, expected_rows, visible_rows, "
            "quorum_acked, publication_state, manifest_version) VALUES "
            f"('{b_vis}','{svc}','request',1,'d',1,1,1,'visible',1),"
            f"('{b_rep}','{svc}','request',1,'d',1,1,1,'visible',2),"
            f"('{b_pen}','{svc}','request',1,'d',1,1,1,'pending',3)"
        )
        db.query(
            "INSERT INTO request_insight_hourly_settled_v1 "
            "(service_id, bucket_start, shape, url, cf_cache, generation, request_count, row_count) VALUES "
            f"('{svc}','2026-12-20 08:00:00','url_cache','/collapse','HIT-CLUSTER',100,20.0,20),"
            f"('{svc}','2026-12-20 08:00:00','url_cache','/pass_reg','MISS',100,50.0,50),"
            f"('{svc}','2026-12-20 08:00:00','url_cache','/boundary_ok','HIT',100,20.0,20),"
            f"('{svc}','2026-12-20 08:00:00','url_cache','/dead_url','HIT',100,200.0,200),"
            f"('{svc}','2026-12-20 08:00:00','url_cache','','HIT',100,25.0,25),"
            f"('{svc}','2026-12-20 12:00:00','url_cache','/collapse','MISS',100,2.0,2),"
            f"('{svc}','2026-12-20 12:00:00','url_cache','/pass_reg','PASS',100,6.0,6),"
            f"('{svc}','2026-12-20 12:00:00','url_cache','/boundary_ok','HIT',100,3.0,3),"
            f"('{svc}','2026-12-20 12:00:00','url_cache','/boundary_ok','MISS',100,2.0,2),"
            f"('{svc}','2026-12-20 12:00:00','url_cache','/dead_url','HIT',100,200.0,200),"
            f"('{svc}','2026-12-20 12:00:00','url_cache','','MISS',100,6.0,6)"
        )
        db.query(
            "INSERT INTO request_insight_hourly_v2 "
            "(service_id, bucket_start, shape, batch_id, publication_state, url, cf_cache, request_count, row_count) VALUES "
            f"('{svc}','2026-12-20 09:00:00','url_cache','{b_vis}','visible','/collapse','HIT',10.0,10),"
            f"('{svc}','2026-12-20 09:00:00','url_cache','{b_rep}','visible','/collapse','MISS',99.0,99),"
            f"('{svc}','2026-12-20 09:00:00','url_cache','{b_vis}','visible','/pass_reg','PASS',10.0,10),"
            f"('{svc}','2026-12-20 09:00:00','url_cache','{b_pen}','visible','/pending_only','HIT',50.0,50),"
            f"('{svc}','2026-12-20 13:00:00','url_cache','{b_vis}','visible','/collapse','MISS',2.0,2),"
            f"('{svc}','2026-12-20 13:00:00','url_cache','{b_rep}','visible','/collapse','HIT',99.0,99),"
            f"('{svc}','2026-12-20 13:00:00','url_cache','{b_pen}','visible','/pending_only','MISS',50.0,50)"
        )
        db.query(
            "INSERT INTO request_insight_hourly_v2_repair "
            "(service_id, bucket_start, shape, batch_id, publication_state, url, cf_cache, request_count, row_count, repair_generation, source_checksum) VALUES "
            f"('{svc}','2026-12-20 09:00:00','url_cache','{b_rep}','visible','/collapse','MISS',1.0,1,1,'a'),"
            f"('{svc}','2026-12-20 09:00:00','url_cache','{b_rep}','visible','/collapse','HIT',5.0,5,2,'b'),"
            f"('{svc}','2026-12-20 09:00:00','url_cache','{b_pen}','visible','/pending_only','HIT',40.0,40,2,'p'),"
            f"('{svc}','2026-12-20 13:00:00','url_cache','{b_rep}','visible','/collapse','HIT',50.0,50,1,'c'),"
            f"('{svc}','2026-12-20 13:00:00','url_cache','{b_rep}','visible','/collapse','MISS',1.0,1,2,'d'),"
            f"('{svc}','2026-12-20 13:00:00','url_cache','{b_pen}','visible','/pending_only','MISS',40.0,40,2,'p')"
        )
        db.query(
            "INSERT INTO request_insight_hourly_v2_repair_marker "
            "(service_id, bucket_start, batch_id, repair_generation, source_checksum, built_at) VALUES "
            f"('{svc}','2026-12-20 09:00:00','{b_rep}',1,'a',1),"
            f"('{svc}','2026-12-20 09:00:00','{b_rep}',2,'b',2),"
            f"('{svc}','2026-12-20 09:00:00','{b_pen}',2,'p',2),"
            f"('{svc}','2026-12-20 13:00:00','{b_rep}',1,'c',1),"
            f"('{svc}','2026-12-20 13:00:00','{b_rep}',2,'d',2),"
            f"('{svc}','2026-12-20 13:00:00','{b_pen}',2,'p',2)"
        )
        db.query(
            "INSERT INTO request_insight_hourly_settled_v1 "
            "(service_id, bucket_start, shape, country, cf_city, cf_region, cf_status, generation, request_count, row_count) VALUES "
            f"('{svc}','2026-12-20 08:00:00','geo','US','Austin','TX','200',100,40.0,40),"
            f"('{svc}','2026-12-20 08:00:00','geo','US','OldA','TX','200',100,5.0,5),"
            f"('{svc}','2026-12-20 08:00:00','geo','US','OldB','CA','200',100,10.0,10),"
            f"('{svc}','2026-12-20 08:00:00','geo','','Phantom','R','200',100,50.0,50),"
            f"('{svc}','2026-12-20 08:00:00','geo','ES','Madrid','MD','200',100,90.0,90),"
            f"('{svc}','2026-12-20 08:00:00','geo','ES','Madrid','MD','500',100,5.0,5),"
            f"('{svc}','2026-12-20 08:00:00','geo','CA','Toronto','ON','200',100,10.0,10),"
            f"('{svc}','2026-12-20 12:00:00','geo','US','Austin','TX','200',100,2.0,2),"
            f"('{svc}','2026-12-20 12:00:00','geo','ZZ','','','200',100,2.0,2),"
            f"('{svc}','2026-12-20 12:00:00','geo','','Ghost','','200',100,4.0,4),"
            f"('{svc}','2026-12-20 12:00:00','geo','ES','Madrid','MD','200',100,9.0,9),"
            f"('{svc}','2026-12-20 12:00:00','geo','ES','Madrid','MD','500',100,3.0,3),"
            f"('{svc}','2026-12-20 12:00:00','geo','CA','Toronto','ON','200',100,25.0,25)"
        )
        db.query(
            "INSERT INTO request_insight_hourly_v2 "
            "(service_id, bucket_start, shape, batch_id, publication_state, country, cf_city, cf_region, cf_status, request_count, row_count) VALUES "
            f"('{svc}','2026-12-20 09:00:00','geo','{b_vis}','visible','US','OldC','FL','200',5.0,5),"
            f"('{svc}','2026-12-20 09:00:00','geo','{b_rep}','visible','ZZ','Fake','F','200',99.0,99),"
            f"('{svc}','2026-12-20 09:00:00','geo','{b_pen}','visible','IT','Rome','LZ','200',50.0,50),"
            f"('{svc}','2026-12-20 13:00:00','geo','{b_vis}','visible','ZZ','','','200',1.0,1),"
            f"('{svc}','2026-12-20 13:00:00','geo','{b_rep}','visible','DE','Berlin','BE','200',99.0,99)"
        )
        db.query(
            "INSERT INTO request_insight_hourly_v2_repair "
            "(service_id, bucket_start, shape, batch_id, publication_state, country, cf_city, cf_region, cf_status, request_count, row_count, repair_generation, source_checksum) VALUES "
            f"('{svc}','2026-12-20 09:00:00','geo','{b_rep}','visible','ZZ','Fake','F','200',10.0,10,1,'g1'),"
            f"('{svc}','2026-12-20 09:00:00','geo','{b_rep}','visible','ES','Madrid','MD','200',5.0,5,2,'g2'),"
            f"('{svc}','2026-12-20 09:00:00','geo','{b_pen}','visible','IT','Rome','LZ','200',40.0,40,2,'gp'),"
            f"('{svc}','2026-12-20 13:00:00','geo','{b_rep}','visible','DE','Berlin','BE','200',50.0,50,1,'g3'),"
            f"('{svc}','2026-12-20 13:00:00','geo','{b_rep}','visible','ZZ','','','200',1.0,1,2,'g4')"
        )
        raw = (
            [
                f"('{svc}','{b_vis}','visible','a0000000-0000-0000-0000-{i:012d}','2026-12-20 11:10:00','/collapse','US',{{'cache':'HIT','city':'Austin','region':'TX','status':'200'}})"
                for i in range(5)
            ]
            + [
                f"('{svc}','{b_vis}','visible','b0000000-0000-0000-0000-{i:012d}','2026-12-20 15:10:00','/collapse','FR',{{'cache':'HIT','city':'Paris','region':'IDF','status':'200'}})"
                for i in range(3)
            ]
            + [
                f"('{svc}','{b_vis}','visible','c0000000-0000-0000-0000-{i:012d}','2026-12-20 15:10:00','/pass_reg','FR',{{'cache':'MISS','city':'Paris','region':'IDF','status':'200'}})"
                for i in range(4)
            ]
            + [
                f"('{svc}','{b_vis}','visible','d0000000-0000-0000-0000-{i:012d}','2026-12-20 15:10:00','/other','',{{'cache':'HIT','city':'Ghost','region':'','status':'200'}})"
                for i in range(2)
            ]
            + [
                f"('{svc}','{b_vis}','visible','e0000000-0000-0000-0000-{i:012d}','2026-12-20 15:10:00','/other','CA',{{'cache':'HIT','city':'Toronto','region':'ON','status':'200'}})"
                for i in range(6)
            ]
            + [
                f"('{svc}','{b_vis}','visible','10000000-0000-0000-0000-{i:012d}','2026-12-20 10:10:00','/f_collapse','FR',{{'cache':'HIT','city':'Lyon','region':'ARA','status':'200'}})"
                for i in range(20)
            ]
            + [
                f"('{svc}','{b_vis}','visible','20000000-0000-0000-0000-{i:012d}','2026-12-20 15:20:00','/f_collapse','FR',{{'cache':'MISS','city':'Nice','region':'PAC','status':'200'}})"
                for i in range(6)
            ]
            + [
                f"('{svc}','{b_pen}','visible','f0000000-0000-0000-0000-{i:012d}','2026-12-20 15:15:00','/pending_raw','NL',{{'cache':'MISS','city':'AMS','region':'NH','status':'500'}})"
                for i in range(10)
            ]
        )
        db.query(
            "INSERT INTO request_facts "
            "(service_id, batch_id, publication_state, event_id, event_timestamp, url, country, custom_fields) VALUES "
            + ",".join(raw)
        )
        params: dict[str, Any] = {
            "service_id": svc,
            "baseline_start": b_start,
            "window_start": w_start,
            "window_end": w_end,
            "rollup_start": b_span[0],
            "rollup_end": b_span[1],
            "w_rollup_start": w_span[0],
            "w_rollup_end": w_span[1],
            "baseline_hours": 4.0,
            "window_hours": 4.0,
        }

        uc_active = {"cache_collapse", "cacheability_regression"}
        for flt, exp_src in (("", "mixed"), ("country = 'FR'", "fact")):
            old_uc, _ = batches._build_url_cache(
                uc_active,
                present={"url", "cache"},
                rollup_span=b_span,
                window_rollup_span=w_span,
                settled_hours=b_settled,
                unsettled_spans=b_unsettled,
                window_settled_hours=w_settled,
                window_unsettled_spans=w_unsettled,
                filter_clause=flt,
                baseline_hours=4.0,
                window_hours=4.0,
                baseline_start=b_start,
                window_start=w_start,
                window_end=w_end,
            )
            uc_w, uc_w_src = batches._build_url_cache_window(
                uc_active,
                filter_clause=flt,
                window_hours=4.0,
                window_start=w_start,
                window_end=w_end,
                window_rollup_span=w_span,
                window_settled_hours=w_settled,
                window_unsettled_spans=w_unsettled,
            )
            assert uc_w_src == exp_src
            for analyzer in (0, 1):
                for nulls in (0, 1):
                    old_r = _query(db, old_uc, params, analyzer, nulls)
                    win_r = _query(db, uc_w, params, analyzer, nulls)
                    spec, ov = batches._build_url_cache_baseline(
                        uc_active,
                        win_r,
                        rollup_span=b_span,
                        filter_clause=flt,
                        baseline_hours=4.0,
                        baseline_start=b_start,
                        window_start=w_start,
                        settled_hours=b_settled,
                        unsettled_spans=b_unsettled,
                    )
                    assert not ov and spec is not None and spec[2] == exp_src
                    base_r = _query(db, spec[0], {**params, **spec[1]}, analyzer, nulls)
                    new_r = batches._merge_url_cache_phase2(uc_active, win_r, base_r)
                    assert batches._extract_url_cache(
                        old_r, uc_active, window_hours=4.0, baseline_hours=4.0
                    ) == batches._extract_url_cache(new_r, uc_active, window_hours=4.0, baseline_hours=4.0)
                    if flt == "":
                        got = batches._extract_url_cache(new_r, uc_active, window_hours=4.0, baseline_hours=4.0)
                        assert {r[0] for r in got["cache_collapse"]} == {"/collapse", "/boundary_ok", ""}
                        assert {r[0] for r in got["cacheability_regression"]} == {"/pass_reg"}

        geo_subsets = [
            {"new_country_traffic"},
            {"new_city_traffic"},
            {"city_surges"},
            {"city_error_spikes"},
            {"city_error_spikes", "city_surges"},
            {"new_country_traffic", "city_error_spikes"},
            {"new_country_traffic", "new_city_traffic", "city_surges", "city_error_spikes"},
        ]
        for flt, exp_src in (("", "mixed"), ("url != '/never'", "fact")):
            for active in geo_subsets:
                old_g, _ = batches._build_geo(
                    active,
                    present={"country", "city", "region", "status"},
                    rollup_span=b_span,
                    window_rollup_span=w_span,
                    settled_hours=b_settled,
                    unsettled_spans=b_unsettled,
                    window_settled_hours=w_settled,
                    window_unsettled_spans=w_unsettled,
                    filter_clause=flt,
                    baseline_hours=4.0,
                    window_hours=4.0,
                    baseline_start=b_start,
                    window_start=w_start,
                    window_end=w_end,
                )
                gw, gw_src = batches._build_geo_window(
                    active,
                    filter_clause=flt,
                    window_hours=4.0,
                    window_start=w_start,
                    window_end=w_end,
                    window_rollup_span=w_span,
                    window_settled_hours=w_settled,
                    window_unsettled_spans=w_unsettled,
                )
                assert gw_src == exp_src
                for analyzer in (0, 1):
                    for nulls in (0, 1):
                        old_r = _query(db, old_g, params, analyzer, nulls)
                        win_r = _query(db, gw, params, analyzer, nulls)
                        spec, ov = batches._build_geo_baseline(
                            active,
                            win_r,
                            rollup_span=b_span,
                            filter_clause=flt,
                            baseline_hours=4.0,
                            baseline_start=b_start,
                            window_start=w_start,
                            settled_hours=b_settled,
                            unsettled_spans=b_unsettled,
                        )
                        assert not ov
                        base_r = _query(db, spec[0], {**params, **spec[1]}, analyzer, nulls) if spec else []
                        if spec is not None:
                            assert spec[2] == exp_src
                        new_r = batches._merge_geo_phase2(active, win_r, base_r, window_hours=4.0, baseline_hours=4.0)
                        assert batches._extract_geo(
                            old_r, active, window_hours=4.0, baseline_hours=4.0
                        ) == batches._extract_geo(new_r, active, window_hours=4.0, baseline_hours=4.0)
                        if flt == "" and active == geo_subsets[-1]:
                            got = batches._extract_geo(new_r, active, window_hours=4.0, baseline_hours=4.0)
                            assert any(r[3] == "" and r[1] == "Ghost" for r in got["new_city_traffic"])
                            assert all(r[0] != "" for r in got["new_country_traffic"])
                            assert {r[1] for r in got["city_error_spikes"]} == {"Madrid"}
                            assert {r[1] for r in got["city_surges"]} == {"Toronto"}

        # Empty window returns [] and skips baseline scan; verify EXPLAIN shows 1x window scan + PREWHERE IN + scoped repair fence.
        e_start = datetime(2026, 12, 22, 12, 0, tzinfo=UTC)
        e_end = datetime(2026, 12, 22, 16, 0, tzinfo=UTC)
        e_params = {**params, "window_start": e_start, "window_end": e_end}
        uc_ew, _ = batches._build_url_cache_window(
            uc_active, filter_clause="", window_hours=4.0, window_start=e_start, window_end=e_end
        )
        geo_ew, _ = batches._build_geo_window(
            geo_subsets[-1], filter_clause="", window_hours=4.0, window_start=e_start, window_end=e_end
        )
        assert _query(db, uc_ew, e_params, 1, 0) == []
        assert _query(db, geo_ew, e_params, 1, 0) == []

        db.query("SET enable_analyzer = 1")
        uc_w_mixed, _ = batches._build_url_cache_window(
            uc_active,
            filter_clause="",
            window_hours=4.0,
            window_start=w_start,
            window_end=w_end,
            window_rollup_span=w_span,
            window_settled_hours=w_settled,
            window_unsettled_spans=w_unsettled,
        )
        uc_w_rows = _query(db, uc_w_mixed, params, 1, 0)
        uc_b_spec, uc_ov = batches._build_url_cache_baseline(
            uc_active,
            uc_w_rows,
            rollup_span=b_span,
            filter_clause="",
            baseline_hours=4.0,
            baseline_start=b_start,
            window_start=w_start,
            settled_hours=b_settled,
            unsettled_spans=b_unsettled,
        )
        assert not uc_ov and uc_b_spec is not None
        uc_b_exp = (
            db.query(
                f"EXPLAIN actions=1 {uc_b_spec[0]}",
                "TSV",
                params={k: _fmt(v) for k, v in {**params, **uc_b_spec[1]}.items()},
            )
            .bytes()
            .decode()
        )
        assert uc_w_mixed.count("AND batch_id IN (SELECT batch_id FROM latest_markers) GROUP BY") == 1
        assert uc_b_spec[0].count("AND batch_id IN (SELECT batch_id FROM latest_markers) GROUP BY") == 1
        assert "Prewhere filter column:  url IN" in uc_b_exp
        assert uc_b_exp.count("request_insight_hourly_settled_v1") == 1
        assert uc_b_exp.count("FINAL: 1") == 1

        geo_w_mixed, _ = batches._build_geo_window(
            geo_subsets[-1],
            filter_clause="",
            window_hours=4.0,
            window_start=w_start,
            window_end=w_end,
            window_rollup_span=w_span,
            window_settled_hours=w_settled,
            window_unsettled_spans=w_unsettled,
        )
        geo_w_rows = _query(db, geo_w_mixed, params, 1, 0)
        geo_b_spec, geo_ov = batches._build_geo_baseline(
            geo_subsets[-1],
            geo_w_rows,
            rollup_span=b_span,
            filter_clause="",
            baseline_hours=4.0,
            baseline_start=b_start,
            window_start=w_start,
            settled_hours=b_settled,
            unsettled_spans=b_unsettled,
        )
        assert not geo_ov and geo_b_spec is not None
        geo_b_exp = (
            db.query(
                f"EXPLAIN actions=1 {geo_b_spec[0]}",
                "TSV",
                params={k: _fmt(v) for k, v in {**params, **geo_b_spec[1]}.items()},
            )
            .bytes()
            .decode()
        )
        assert geo_w_mixed.count("AND batch_id IN (SELECT batch_id FROM latest_markers) GROUP BY") == 1
        assert geo_b_spec[0].count("AND batch_id IN (SELECT batch_id FROM latest_markers) GROUP BY") == 1
        assert "Prewhere filter column:  country IN" in geo_b_exp
        assert geo_b_exp.count("request_insight_hourly_settled_v1") == 1
        assert geo_b_exp.count("FINAL: 1") == 1


def test_r73_url_cache_and_geo_overflow_fallback_and_empty_short_circuit() -> None:
    empty_client = _BatchFakeClient()
    _run(empty_client)
    empty_q = empty_client.queries()
    assert "batch_url_cache_window" in empty_q and "batch_url_cache_baseline" not in empty_q
    assert "batch_geo_window" in empty_q and "batch_geo_baseline" not in empty_q

    big_urls = [
        {"url": f"/u/{i:06d}/{'x' * 60}", "c_w_hit": 0, "c_w_total": 10, "p_w_pass": 0, "p_w_total": 10}
        for i in range(4000)
    ]
    big_cities = [
        {"g_city": 0, "country": "US", "city": f"City{'x' * 40}{i:05d}", "region": "ST", "w_cnt": 10, "w_err": 0}
        for i in range(4500)
    ]
    ov_client = _BatchFakeClient({"batch_url_cache": big_urls, "batch_geo": big_cities})
    _run(ov_client)
    ov_q = ov_client.queries()
    assert "batch_url_cache" in ov_q and "batch_url_cache_baseline" not in ov_q
    assert "batch_geo" in ov_q and "batch_geo_baseline" not in ov_q

    fail_uc = _BatchFakeClient(
        {"batch_url_cache": [{"url": "/a", "c_w_hit": 0, "c_w_total": 10, "p_w_pass": 0, "p_w_total": 10}]},
        fail={"batch_url_cache_baseline"},
    )
    cards = _cards(_run(fail_uc))
    assert cards["cache_collapse"]["severity"] == "error"
    assert cards["cacheability_regression"]["severity"] == "error"
    assert cards["error_spikes"]["severity"] == "clean"


def test_r73_baseline_only_branches_keeps_unsampled_raw_tail_for_empty_stride1_plan() -> None:
    b_start = datetime(2026, 12, 20, 6, 0, tzinfo=UTC)
    w_start = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
    r_span = (datetime(2026, 12, 20, 8, 0, tzinfo=UTC), datetime(2026, 12, 20, 10, 0, tzinfo=UTC))
    branches, src = batches._baseline_only_branches(
        table="request_facts",
        rollup_shape="url_cache",
        filter_clause="",
        rollup_span=r_span,
        b_spans=[r_span],
        settled_hours=None,
        unsettled_spans=None,
        b_stride=1,
        baseline_start=b_start,
        window_start=w_start,
        baseline_sample_plan=((), 1.0),
        raw_select="url, cache",
        rollup_select="url, cf_cache AS cache",
        rollup_columns=("url", "cf_cache", "request_count"),
        raw_key_prewhere="url IN ['a']",
        rollup_key_prewhere="url IN ['a']",
    )
    assert src == "mixed"
    raw_branches = [sql for sql, kind in branches if kind == "raw"]
    assert len(raw_branches) == 1
    assert "event_timestamp < {window_start:DateTime64(3)}" in raw_branches[0]
    assert "event_timestamp >= {window_start:DateTime64(3)}" not in raw_branches[0]


@pytest.mark.parametrize("use_v2", [False, True], ids=["v1", "v2"])
@pytest.mark.parametrize("split_flag", [False, True], ids=["default", "split_flag"])
def test_r74_base_cte_raw_only_always_splits_batch_fence(
    monkeypatch: pytest.MonkeyPatch, use_v2: bool, split_flag: bool
) -> None:
    table = "request_facts_v2" if use_v2 else "request_facts"
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true" if use_v2 else "false")
    w_start = datetime(2026, 12, 30, 10, 0, tzinfo=UTC)
    w_end = w_start + timedelta(hours=1)
    cte, src = batches._base_cte(
        "r74_raw",
        [("url", "url")],
        window_only=True,
        prewhere_clause="url != ''",
        window_start=w_start,
        window_end=w_end,
        table=table,
        split_batch_fence=split_flag,
    )
    assert src == "fact"
    pre, where = cte.split(" PREWHERE ", 1)[1].split(" WHERE ", 1)
    assert "batch_id" not in pre and "high_scale_batch_publications" not in pre
    assert "service_id={service_id:String}" in pre
    assert "AND (url != '')" in pre
    assert "batch_id IN (SELECT batch_id FROM high_scale_batch_publications" in where


@pytest.mark.parametrize("use_v2", [False, True], ids=["v1", "v2"])
@pytest.mark.parametrize("analyzer", [0, 1], ids=["analyzer0", "analyzer1"])
@pytest.mark.parametrize("join_nulls", [0, 1], ids=["nulls0", "nulls1"])
@pytest.mark.parametrize("weighted", [False, True], ids=["unweighted", "weighted"])
def test_r74_window_url_narrow_tl_urls_chdb_parity(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    use_v2: bool,
    analyzer: int,
    join_nulls: int,
    weighted: bool,
) -> None:
    from chdb.session import Session

    from backend.high_scale.insights.sql_queries import rewrite_materialized_cf

    table = "request_facts_v2" if use_v2 else "request_facts"
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true" if use_v2 else "false")
    w_start = datetime(2026, 12, 30, 10, 0, tzinfo=UTC)
    w_end = w_start + timedelta(hours=1)
    active = {"tail_latency", "cache_ttl_mismatch", "image_optimization_opportunities", "origin_retries"}
    b_vis = "11111111-1111-1111-1111-111111111111"
    b_pend = "22222222-2222-2222-2222-222222222222"

    sql, src = batches._build_window_url(
        active,
        present=set(),
        rollup_span=None,
        filter_clause="",
        window_start=w_start,
        window_end=w_end,
        row_sample_stride=20 if weighted else 1,
    )
    assert src == "fact"
    tl_body = sql.split("tl_urls AS (", 1)[1].split(") SELECT ", 1)[0]
    assert "FROM base" not in tl_body
    assert f"FROM {table} PREWHERE " in tl_body
    tl_pre, tl_where = tl_body.split(" PREWHERE ", 1)[1].split(" WHERE ", 1)
    assert "batch_id" not in tl_pre and "batch_id IN (" in tl_where
    for forbidden in ("_cf_ttl", "_cf_hits", "_cf_age", "_cf_status", "_cf_ua", "_cf_resp_bytes", "_cf_oretries"):
        assert forbidden not in tl_body

    with Session(path=str(tmp_path / f"r74_wu_{int(use_v2)}_{analyzer}_{join_nulls}_{int(weighted)}")) as db:
        db.query(
            f"SET session_timezone='UTC'; SET max_threads=1; SET enable_analyzer={analyzer}; SET join_use_nulls={join_nulls}"
        )
        db.query(
            "CREATE TABLE high_scale_batch_publications ("
            "service_id String, domain String, generation UInt64, batch_id UUID, "
            "publication_state String, manifest_version UInt64"
            ") ENGINE = MergeTree() ORDER BY (service_id, domain, generation, batch_id)"
        )
        db.query(
            f"INSERT INTO high_scale_batch_publications VALUES ('svc1', 'request', 1, '{b_vis}', 'visible', 1), ('svc1', 'request', 1, '{b_pend}', 'pending', 1)"
        )
        if use_v2:
            db.query(
                "CREATE TABLE request_facts_v2 ("
                "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
                "url String, custom_fields Map(String, String), `_cf_elapsed` Nullable(UInt64), "
                "`_cf_status` Nullable(UInt16), `_cf_ttl` Nullable(Float64), `_cf_hits` Nullable(UInt32), "
                "`_cf_age` Nullable(Float64), `_cf_resp_bytes` Nullable(UInt64), `_cf_oretries` Nullable(UInt8), "
                "`_cf_ua` String, `_cf_sample_prob` Nullable(Float64)"
                ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)"
            )
        else:
            db.query(
                "CREATE TABLE request_facts ("
                "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
                "publication_state Enum8('pending'=1, 'visible'=2), url String, custom_fields Map(String, String)"
                ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)"
            )

        # Place rows inside the first sampled PK window when weighted so stride=20 retains them.
        hit_ts = (
            batches._pk_range_windows(batches.to_utc_epoch_s(w_start), batches.to_utc_epoch_s(w_end), 20)[0][0] + 10
            if weighted
            else batches.to_utc_epoch_s(w_start) + 900
        )
        ts_str = datetime.fromtimestamp(hit_ts, tz=UTC).strftime("%Y-%m-%d %H:%M:%S.000")
        vals: list[str] = []

        def _row(url: str, bid: str, elapsed: str | None = None, ttl: float | None = None) -> None:
            items = ["'status', '200'", "'resp_bytes', '0'", "'oretries', '0'", "'ua', 'Desktop'"]
            if elapsed is not None:
                items.append(f"'elapsed', '{elapsed}'")
            if ttl is not None:
                items.extend([f"'ttl', '{ttl}'", "'hits', '0'", "'age', '10'"])
            cf = f"map({', '.join(items)})"
            if use_v2:
                ev = elapsed if elapsed is not None and elapsed.isdigit() else "NULL"
                tv = "NULL" if ttl is None else str(ttl)
                hv = "NULL" if ttl is None else "0"
                av = "NULL" if ttl is None else "10"
                vals.append(
                    f"('svc1', '{ts_str}', '{bid}', '{url}', {cf}, {ev}, 200, {tv}, {hv}, {av}, 0, 0, 'Desktop', NULL)"
                )
            else:
                state = "visible" if bid == b_vis else "pending"
                vals.append(f"('svc1', '{ts_str}', '{bid}', '{state}', '{url}', {cf})")

        for i in range(19):
            _row("/tl_19", b_vis, "1000" if i < 17 else "50000")
        for i in range(20):
            _row("/tl_20", b_vis, "1000" if i < 18 else "50000")
        for i in range(19):
            _row("/tl_19_bad", b_vis, "1000" if i < 17 else "50000")
        for _ in range(10):
            _row("/tl_19_bad", b_vis, "abc", ttl=300.0)
        for i in range(20):
            _row("/tl_pend", b_pend, "1000" if i < 18 else "50000")
        db.query(f"INSERT INTO {table} VALUES " + ", ".join(vals))

        params = {"service_id": "svc1", "window_start": w_start, "window_end": w_end}
        bound = {k: f"{v.timestamp():.3f}" if isinstance(v, datetime) else str(v) for k, v in params.items()}
        rewritten = rewrite_materialized_cf(sql, params, use_cf=use_v2, table=table)
        rows = json.loads(str(db.query(rewritten, "JSON", params=bound)))["data"]
        extracted = batches._extract_window_url(rows, active, window_hours=1.0, baseline_hours=1.0)
        tl_urls_out = {r[0] for r in extracted["tail_latency"]}
        if weighted:
            assert tl_urls_out == {"/tl_19", "/tl_20", "/tl_19_bad"}
        else:
            assert tl_urls_out == {"/tl_20"}


@pytest.mark.parametrize("use_v2", [False, True], ids=["v1", "v2"])
@pytest.mark.parametrize("analyzer", [0, 1], ids=["analyzer0", "analyzer1"])
@pytest.mark.parametrize("stride", [1, 20], ids=["stride1", "stride20"])
def test_r74_beaconing_cand_p_in_prewhere_explain(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, use_v2: bool, analyzer: int, stride: int
) -> None:
    from chdb.session import Session

    from backend.high_scale.insights.sql_queries import rewrite_materialized_cf

    table = "request_facts_v2" if use_v2 else "request_facts"
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true" if use_v2 else "false")
    w_start = datetime(2026, 12, 30, 10, 0, tzinfo=UTC)
    w_end = w_start + timedelta(hours=1)
    b_vis = "11111111-1111-1111-1111-111111111111"

    sql, src = batches._build_beaconing(
        {"repeated_patterns", "repeated_patterns_fp"},
        present={"ip", "ua", "ja4"},
        rollup_span=None,
        filter_clause="",
        row_sample_stride=stride,
        window_start=w_start,
        window_end=w_end,
    )
    assert src == "fact"
    if use_v2:
        assert sql.index("cand_p AS (") < sql.index("base AS (") < sql.index("meta AS (")
        assert "cand_ip AS (" not in sql and "cand_fp AS (" not in sql
        base_body = sql.split("base AS (", 1)[1].split("), meta AS (", 1)[0]
        base_pre, base_where = base_body.split(" PREWHERE ", 1)[1].split(" WHERE ", 1)
        assert "(_match_ip OR _match_fp)" in base_pre
        assert "IN (SELECT _g, _c_ip, _c_fp FROM cand_p)" in base_body
        assert "batch_id" not in base_pre and "batch_id IN (" in base_where
        assert "multiSearchAnyCaseInsensitive" not in base_pre
        meta_body = sql.split("meta AS (", 1)[1]
        assert "cand_p" not in meta_body and "multiSearchAnyCaseInsensitive(ua," in meta_body
    else:
        assert sql.index("cand_p AS (") < sql.index("base AS (") < sql.index("meta AS (")
        base_body = sql.split("base AS (", 1)[1].split("), meta AS (", 1)[0]
        base_pre, base_where = base_body.split(" PREWHERE ", 1)[1].split(" WHERE ", 1)
        assert "IN (SELECT _g, _e FROM cand_p)" in base_pre
        assert "batch_id" not in base_pre and "batch_id IN (" in base_where
        assert "multiSearchAnyCaseInsensitive" not in base_pre
        meta_body = sql.split("meta AS (", 1)[1]
        assert "cand_p" not in meta_body and "multiSearchAnyCaseInsensitive(ua," in meta_body

    with Session(path=str(tmp_path / f"r74_bcn_{int(use_v2)}_{analyzer}_{stride}")) as db:
        db.query(f"SET session_timezone='UTC'; SET max_threads=1; SET enable_analyzer={analyzer}")
        db.query(
            "CREATE TABLE high_scale_batch_publications ("
            "service_id String, domain String, generation UInt64, batch_id UUID, "
            "publication_state String, manifest_version UInt64"
            ") ENGINE = MergeTree() ORDER BY (service_id, domain, generation, batch_id)"
        )
        db.query(f"INSERT INTO high_scale_batch_publications VALUES ('svc1', 'request', 1, '{b_vis}', 'visible', 1)")
        if use_v2:
            db.query(
                "CREATE TABLE request_facts_v2 ("
                "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
                "client_ip Nullable(IPv6), `_cf_ua` String, `_cf_ja4` LowCardinality(String), "
                "custom_fields Map(String, String)"
                ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)"
            )
        else:
            db.query(
                "CREATE TABLE request_facts ("
                "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
                "publication_state Enum8('pending'=1, 'visible'=2), client_ip String, "
                "custom_fields Map(String, String)"
                ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)"
            )
        ip = next(
            f"198.51.100.{i}"
            for i in range(1, 200)
            if json.loads(str(db.query(f"SELECT toUInt64(cityHash64('198.51.100.{i}') % {stride}) AS m", "JSON")))[
                "data"
            ][0]["m"]
            == 0
        )
        vals = []
        for k in range(15):
            ts = (w_start + timedelta(seconds=k * 10)).strftime("%Y-%m-%d %H:%M:%S.000")
            if use_v2:
                vals.append(
                    f"('svc1', '{ts}', '{b_vis}', toIPv6('{ip}'), 'Mozilla/5.0', 'fp_x', map('ua','Mozilla/5.0','ja4','fp_x'))"
                )
            else:
                vals.append(f"('svc1', '{ts}', '{b_vis}', 'visible', '{ip}', map('ua','Mozilla/5.0','ja4','fp_x'))")
        db.query(f"INSERT INTO {table} VALUES " + ", ".join(vals))
        params = {"service_id": "svc1", "window_start": w_start, "window_end": w_end}
        bound = {k: f"{v.timestamp():.3f}" if isinstance(v, datetime) else str(v) for k, v in params.items()}
        rewritten = rewrite_materialized_cf(sql, params, use_cf=use_v2, table=table)
        plan = str(db.query(f"EXPLAIN actions=1 {rewritten}", params=bound))
        pre_lines = [ln for ln in plan.splitlines() if "Prewhere filter column:" in ln]
        assert any("IN subquery" in ln for ln in pre_lines), plan
        assert all("multiSearchAnyCaseInsensitive" not in ln for ln in pre_lines), plan
        rows = json.loads(str(db.query(rewritten, "JSON", params=bound)))["data"]
        assert any(r["entity"] == ip for r in rows)


def test_r75_url_cache_and_geo_multichunk_budget_chdb_parity(tmp_path: Path) -> None:
    chdb_session = pytest.importorskip("chdb.session")
    from backend.core.clickhouse.params import _parameter
    from tests.high_scale.conftest import clickhouse_single_node_ddl

    svc = "svc-r75-multichunk"
    b_vis = "11111111-1111-1111-1111-111111111111"
    b_start = datetime(2026, 12, 20, 8, 0, tzinfo=UTC)
    w_start = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
    w_end = datetime(2026, 12, 20, 16, 0, tzinfo=UTC)

    # Combined country+city wire bytes over 256 KiB must fall back even when each part alone fits.
    mixed_ov_rows = [
        {"g_city": 1, "country": f"C{i:04d}{'z' * 55}", "city": "", "region": "", "w_cnt": 10, "w_err": 0}
        for i in range(1500)
    ] + [
        {"g_city": 0, "country": "US", "city": f"City{'y' * 40}{i:05d}", "region": "ST", "w_cnt": 10, "w_err": 0}
        for i in range(3000)
    ]
    assert (
        batches._json_array_wire_bytes(
            list(
                dict.fromkeys(
                    [r["country"] for r in mixed_ov_rows if r["g_city"] == 1]
                    + [r["country"] for r in mixed_ov_rows if r["g_city"] == 0]
                )
            )
        )
        < batches._CANDIDATE_JSON_TOTAL_MAX_WIRE_BYTES
    )
    assert (
        batches._json_zip_wire_bytes(
            [(r["country"], r["city"], r["region"]) for r in mixed_ov_rows if r["g_city"] == 0]
        )
        < batches._CANDIDATE_JSON_TOTAL_MAX_WIRE_BYTES
    )
    assert batches._build_geo_baseline(
        {"new_country_traffic", "new_city_traffic"},
        mixed_ov_rows,
        filter_clause="",
        baseline_hours=4.0,
        baseline_start=b_start,
        window_start=w_start,
    ) == (None, True)

    def _fmt(v: Any) -> str:
        return f"{v.timestamp():.3f}" if isinstance(v, datetime) else str(v)

    def _query(db: Any, sql: str, params: dict[str, Any], analyzer: int) -> list[dict[str, Any]]:
        bound = {k: _fmt(v) for k, v in params.items()}
        out = str(db.query(f"{sql} SETTINGS enable_analyzer={analyzer}", "JSON", params=bound))
        return json.loads(out)["data"]

    with chdb_session.Session(path=str(tmp_path / "r75_multichunk")) as db:
        db.query("SET session_timezone = 'UTC'")
        for stmt in clickhouse_single_node_ddl():
            db.query(stmt)
        db.query(
            "INSERT INTO high_scale_batch_publications "
            "(batch_id, service_id, domain, generation, batch_digest, expected_rows, visible_rows, "
            "quorum_acked, publication_state, manifest_version) VALUES "
            f"('{b_vis}','{svc}','request',1,'d',1,1,1,'visible',1)"
        )
        # 3,000 URLs (7-8 MISS rows each -> ~111 KiB, 2 chunks) and 4,500 cities (5 rows each -> ~119 KiB, 2 chunks).
        db.query(
            "INSERT INTO request_facts "
            "(service_id, batch_id, publication_state, event_id, event_timestamp, url, country, custom_fields) "
            f"SELECT '{svc}', '{b_vis}', 'visible', "
            "toUUID(concat('00000000-0000-0000-0000-', lpad(toString(number), 12, '0'))), "
            "toDateTime64('2026-12-20 13:00:00.000', 3, 'UTC'), "
            "concat('/api/v1/catalog/product/item/', lpad(toString(number % 3000), 6, '0')), "
            "'US', "
            "map('cache', 'MISS', 'city', concat('City Name ', lpad(toString(number % 4500), 4, '0')), 'region', 'CA', 'status', '200') "
            "FROM numbers(22500)"
        )
        # Seed baseline + window signals so both detectors emit non-empty results across the chunked IN sets.
        signal_rows = (
            [
                f"('{svc}','{b_vis}','visible','a0000000-0000-0000-0000-{i:012d}','2026-12-20 09:00:00','/api/v1/catalog/product/item/000001','US',{{'cache':'HIT','city':'City Name 0001','region':'CA','status':'200'}})"
                for i in range(25)
            ]
            + [
                f"('{svc}','{b_vis}','visible','b0000000-0000-0000-0000-{i:012d}','2026-12-20 13:10:00','/api/v1/catalog/product/item/000001','US',{{'cache':'MISS','city':'City Name 0001','region':'CA','status':'500'}})"
                for i in range(10)
            ]
            + [
                f"('{svc}','{b_vis}','visible','c0000000-0000-0000-0000-{i:012d}','2026-12-20 09:00:00','/api/v1/catalog/product/item/002999','US',{{'cache':'MISS','city':'City Name 0002','region':'CA','status':'200'}})"
                for i in range(55)
            ]
            + [
                f"('{svc}','{b_vis}','visible','e0000000-0000-0000-0000-{i:012d}','2026-12-20 09:00:00','/api/v1/catalog/product/item/000002','US',{{'cache':'MISS','city':'City Name 4499','region':'CA','status':'200'}})"
                for i in range(9)
            ]
            + [
                f"('{svc}','{b_vis}','visible','d0000000-0000-0000-0000-{i:012d}','2026-12-20 13:10:00','/api/v1/catalog/product/item/002999','US',{{'cache':'PASS','city':'City Name 4499','region':'CA','status':'200'}})"
                for i in range(25)
            ]
        )
        db.query(
            "INSERT INTO request_facts "
            "(service_id, batch_id, publication_state, event_id, event_timestamp, url, country, custom_fields) VALUES "
            + ",".join(signal_rows)
        )
        params: dict[str, Any] = {
            "service_id": svc,
            "baseline_start": b_start,
            "window_start": w_start,
            "window_end": w_end,
            "baseline_hours": 4.0,
            "window_hours": 4.0,
        }
        uc_active = {"cache_collapse", "cacheability_regression"}
        geo_active = {"new_country_traffic", "new_city_traffic", "city_surges", "city_error_spikes"}

        old_uc, _ = batches._build_url_cache(
            uc_active,
            present={"url", "cache"},
            rollup_span=None,
            filter_clause="",
            baseline_hours=4.0,
            window_hours=4.0,
            baseline_start=b_start,
            window_start=w_start,
            window_end=w_end,
        )
        uc_w, _ = batches._build_url_cache_window(
            uc_active, filter_clause="", window_hours=4.0, window_start=w_start, window_end=w_end
        )
        old_g, _ = batches._build_geo(
            geo_active,
            present={"country", "city", "region", "status"},
            rollup_span=None,
            filter_clause="",
            baseline_hours=4.0,
            window_hours=4.0,
            baseline_start=b_start,
            window_start=w_start,
            window_end=w_end,
        )
        geo_w, _ = batches._build_geo_window(
            geo_active, filter_clause="", window_hours=4.0, window_start=w_start, window_end=w_end
        )

        for analyzer in (0, 1):
            old_uc_r = _query(db, old_uc, params, analyzer)
            uc_w_r = _query(db, uc_w, params, analyzer)
            assert len(uc_w_r) == 3000
            uc_spec, uc_ov = batches._build_url_cache_baseline(
                uc_active,
                uc_w_r,
                filter_clause="",
                baseline_hours=4.0,
                baseline_start=b_start,
                window_start=w_start,
            )
            assert not uc_ov and uc_spec is not None
            assert "arrayConcat(" in uc_spec[0]
            assert len(uc_spec[0].encode("utf-8")) < 8192
            uc_param_sizes = [len(_parameter(v).encode("utf-8")) for v in uc_spec[1].values()]
            assert all(sz <= batches._CANDIDATE_JSON_MAX_WIRE_BYTES for sz in uc_param_sizes)
            assert (
                batches._CANDIDATE_JSON_MAX_WIRE_BYTES
                < sum(uc_param_sizes)
                <= batches._CANDIDATE_JSON_TOTAL_MAX_WIRE_BYTES
            )
            uc_b_r = _query(db, uc_spec[0], {**params, **uc_spec[1]}, analyzer)
            new_uc_r = batches._merge_url_cache_phase2(uc_active, uc_w_r, uc_b_r)
            got_uc = batches._extract_url_cache(new_uc_r, uc_active, window_hours=4.0, baseline_hours=4.0)
            exp_uc = batches._extract_url_cache(old_uc_r, uc_active, window_hours=4.0, baseline_hours=4.0)
            assert got_uc == exp_uc
            assert {r[0] for r in got_uc["cache_collapse"]} == {"/api/v1/catalog/product/item/000001"}
            assert {r[0] for r in got_uc["cacheability_regression"]} == {"/api/v1/catalog/product/item/002999"}

            old_g_r = _query(db, old_g, params, analyzer)
            geo_w_r = _query(db, geo_w, params, analyzer)
            city_rows = [r for r in geo_w_r if int(r["g_city"]) == 0]
            assert len(city_rows) == 4500
            geo_spec, geo_ov = batches._build_geo_baseline(
                geo_active,
                geo_w_r,
                filter_clause="",
                baseline_hours=4.0,
                baseline_start=b_start,
                window_start=w_start,
            )
            assert not geo_ov and geo_spec is not None
            assert "arrayConcat(arrayZip(" in geo_spec[0]
            assert len(geo_spec[0].encode("utf-8")) < 8192
            geo_param_sizes = [len(_parameter(v).encode("utf-8")) for v in geo_spec[1].values()]
            assert all(sz <= batches._CANDIDATE_JSON_MAX_WIRE_BYTES for sz in geo_param_sizes)
            assert (
                batches._CANDIDATE_JSON_MAX_WIRE_BYTES
                < sum(geo_param_sizes)
                <= batches._CANDIDATE_JSON_TOTAL_MAX_WIRE_BYTES
            )
            geo_b_r = _query(db, geo_spec[0], {**params, **geo_spec[1]}, analyzer)
            new_g_r = batches._merge_geo_phase2(geo_active, geo_w_r, geo_b_r, window_hours=4.0, baseline_hours=4.0)
            got_g = batches._extract_geo(new_g_r, geo_active, window_hours=4.0, baseline_hours=4.0)
            exp_g = batches._extract_geo(old_g_r, geo_active, window_hours=4.0, baseline_hours=4.0)
            assert got_g == exp_g
            assert {r[1] for r in got_g["city_error_spikes"]} == {"City Name 0001"}
            assert {r[1] for r in got_g["city_surges"]} == {"City Name 4499"}


@pytest.mark.parametrize("use_v2", [False, True], ids=["v1", "v2"])
@pytest.mark.parametrize("analyzer", [0, 1], ids=["analyzer0", "analyzer1"])
@pytest.mark.parametrize("w_stride", [1, 2, 4], ids=["s1", "s2", "s4"])
def test_r76_fused_lat_url_qual_urls_and_dim_prefilter_chdb_parity(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, use_v2: bool, analyzer: int, w_stride: int
) -> None:
    import json
    import math

    chdb_session = pytest.importorskip("chdb.session")
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true" if use_v2 else "false")
    table = "request_facts_v2" if use_v2 else "request_facts"
    now = datetime(2026, 12, 30, 12, 0, tzinfo=UTC)
    w_start = now - timedelta(hours=1)
    b_start = w_start - timedelta(hours=2)
    b_vis = "11111111-1111-1111-1111-111111111111"
    b_pend = "22222222-2222-2222-2222-222222222222"
    lat_active = {"pop_latency_regression", "region_latency", "city_latency_regressions"}
    url_active = {"latency_regression"}

    fused_sql = batches._build_latency_and_url_perf_candidates_fused(
        lat_active,
        url_active,
        filter_clause="",
        window_hours=1.0,
        window_start=w_start,
        window_end=now,
        row_sample_stride=w_stride,
    )
    min_url_cnt = math.ceil(5 / w_stride)
    assert "slow_url_subquery" not in fused_sql
    assert "dim_qual" not in fused_sql
    assert "GROUP BY pop HAVING count()" not in fused_sql
    assert "GROUP BY server_region HAVING count()" not in fused_sql
    assert "GROUP BY city, region_raw, country_raw HAVING count()" not in fused_sql
    url_branch = fused_sql.split("SELECT toUInt8(3) AS dim", 1)[1]
    assert f"GROUP BY url HAVING count() >= {min_url_cnt}" in url_branch
    assert "max(assumeNotNull(elapsed)) >= 200000" not in url_branch
    assert "WHERE cityHash64(url) IN (SELECT cityHash64(" in url_branch
    assert "WHERE url IN (" not in url_branch
    assert url_branch.count("GROUP BY url") == 1
    assert ("`_cf_elapsed` >= 200000" if use_v2 else ">= 200000") in url_branch

    lat_win_sql, _ = batches._build_latency_dim_window(
        lat_active, filter_clause="", window_hours=1.0, window_start=w_start, window_end=now, row_sample_stride=w_stride
    )
    assert "IN (SELECT " not in lat_win_sql.split(") SELECT ", 1)[1]
    lat_dim_sql, _ = batches._build_latency_dim(
        lat_active,
        present=set(ALL_FIELDS),
        rollup_span=None,
        filter_clause="",
        baseline_hours=2.0,
        window_hours=1.0,
        baseline_start=b_start,
        window_start=w_start,
        window_end=now,
        row_sample_stride=w_stride,
    )
    assert "IN (SELECT " not in lat_dim_sql.split(", expanded AS (", 1)[1]

    with chdb_session.Session(path=str(tmp_path / f"r76_lat_{int(use_v2)}_{analyzer}_{w_stride}")) as db:
        db.query("SET session_timezone = 'UTC'")
        db.query(
            "CREATE TABLE high_scale_batch_publications ("
            "service_id String, domain String, generation UInt64, batch_id UUID, "
            "publication_state String, manifest_version UInt64"
            ") ENGINE = MergeTree() ORDER BY (service_id, domain, generation, batch_id)"
        )
        db.query(
            f"INSERT INTO high_scale_batch_publications VALUES "
            f"('svc1','request',1,'{b_vis}','visible',1),('svc1','request',1,'{b_pend}','pending',1)"
        )
        if use_v2:
            db.query(
                "CREATE TABLE request_facts_v2 ("
                "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
                "publication_state Enum8('pending'=1,'visible'=2), url String, country LowCardinality(String), "
                "custom_fields Map(String, String), `_cf_pop` LowCardinality(String), "
                "`_cf_server_region` LowCardinality(String), `_cf_city` LowCardinality(String), "
                "`_cf_region` LowCardinality(String), `_cf_elapsed` Nullable(Int64)"
                ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)"
            )
        else:
            db.query(
                "CREATE TABLE request_facts ("
                "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
                "publication_state Enum8('pending'=1,'visible'=2), url String, country LowCardinality(String), "
                "custom_fields Map(String, String)"
                ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)"
            )

        vals: list[str] = []

        def _add(ts: str, bid: str, url: str, pop: str, reg: str, city: str, elapsed: int) -> None:
            cf = f"map('pop','{pop}','server_region','{reg}','city','{city}','region','VA','elapsed','{elapsed}')"
            if use_v2:
                vals.append(
                    f"('svc1','{ts}','{bid}','visible','{url}','US',{cf},'{pop}','{reg}','{city}','VA',{elapsed})"
                )
            else:
                vals.append(f"('svc1','{ts}','{bid}','visible','{url}','US',{cf})")

        # Place rows in trailing 15-minute bucket so w_stride=1/2/4 all include ts_w.
        ts_w = "2026-12-30 11:50:00.000"
        ts_b = "2026-12-30 10:01:00.000"
        for i in range(60):
            _add(ts_w, b_vis, f"/one_slow/{i}", "IAD", "us-east", f"Rare{i}", 350_000)
        for _ in range(3):
            _add(ts_w, b_vis, "/cnt3_slow", "IAD", "us-east", "Ashburn", 250_000)
        for _ in range(2):
            _add(ts_w, b_vis, "/cnt2_slow", "IAD", "us-east", "Ashburn", 250_000)
        for _ in range(5):
            _add(ts_w, b_vis, "/cnt5_fast", "SJC", "us-west", "San Jose", 199_999)
        for _ in range(5):
            _add(ts_w, b_vis, "/cnt5_slow", "SJC", "us-west", "San Jose", 200_000)
        for _ in range(55):
            _add(ts_w, b_vis, "/pending_only", "PND", "pend-reg", "PendCity", 999_999)
        vals = [
            v.replace(f"'{b_vis}','visible','/pending_only'", f"'{b_pend}','visible','/pending_only'") for v in vals
        ]
        for _ in range(25):
            _add(ts_w, b_vis, "/ok", "IAD", "us-east", "Ashburn", 400_000)
        for _ in range(12):
            _add(ts_w, b_vis, "/city_ok", "TINY", "tiny-reg", "MidCity", 400_000)
        for _ in range(55):
            _add(ts_b, b_vis, "/base", "IAD", "us-east", "Ashburn", 50_000)
            _add(ts_b, b_vis, "/base", "SJC", "us-west", "San Jose", 50_000)
        db.query(f"INSERT INTO {table} VALUES " + ", ".join(vals))

        def _q(sql: str, extra: dict[str, Any]) -> list[dict[str, Any]]:
            bound = {k: f"{v.timestamp():.3f}" if isinstance(v, datetime) else str(v) for k, v in extra.items()}
            return json.loads(str(db.query(f"{sql} SETTINGS enable_analyzer={analyzer}", "JSON", params=bound)))["data"]

        params = {"service_id": "svc1", "baseline_start": b_start, "window_start": w_start, "window_end": now}
        fused_rows = _q(fused_sql, params)
        lat_rows = _q(lat_win_sql, params)
        url_sql = batches._build_url_perf_candidates(
            url_active,
            present=set(ALL_FIELDS),
            rollup_span=None,
            filter_clause="",
            window_hours=1.0,
            window_start=w_start,
            window_end=now,
            row_sample_stride=w_stride,
        )
        url_rows = _q(url_sql, params)
        fused_lat = sorted(
            (json.loads(r["_r"]) for r in fused_rows if r["_q"] == "batch_latency_dim_window"),
            key=lambda r: (int(r["g_pop"]), int(r["g_reg"]), int(r["g_city"]), r["pop"], r["server_region"], r["city"]),
        )
        exp_lat = sorted(
            lat_rows,
            key=lambda r: (int(r["g_pop"]), int(r["g_reg"]), int(r["g_city"]), r["pop"], r["server_region"], r["city"]),
        )
        assert len(fused_lat) == len(exp_lat) and len(exp_lat) >= 3
        for gr, er in zip(fused_lat, exp_lat, strict=True):
            assert gr == pytest.approx(er, rel=1e-9, abs=1e-9)
        fused_url = sorted(
            (json.loads(r["_r"]) for r in fused_rows if r["_q"] == "batch_url_perf_candidates"),
            key=lambda r: str(r["k"]),
        )
        exp_url = sorted(url_rows, key=lambda r: str(r["k"]))
        assert [r["k"] for r in fused_url] == [r["k"] for r in exp_url]
        if w_stride == 1:
            assert "/cnt3_slow" not in {r["k"] for r in fused_url}
            assert "/cnt2_slow" not in {r["k"] for r in fused_url}
            assert "/cnt5_slow" in {r["k"] for r in fused_url}
            assert "/cnt5_fast" not in {r["k"] for r in fused_url}
        elif w_stride == 2:
            assert "/cnt3_slow" in {r["k"] for r in fused_url}
            assert "/cnt2_slow" not in {r["k"] for r in fused_url}
        else:
            assert "/cnt2_slow" in {r["k"] for r in fused_url}
        assert not any(str(r["k"]).startswith("/one_slow/") for r in fused_url)
        assert "/pending_only" not in {r["k"] for r in fused_url}
        dim_rows = _q(lat_dim_sql, params)
        assert any(r["pop"] == "IAD" for r in dim_rows)
        assert not any(r["pop"] == "PND" for r in dim_rows)


@pytest.mark.parametrize("use_v2", [False, True], ids=["v1", "v2"])
@pytest.mark.parametrize("analyzer", [0, 1], ids=["analyzer0", "analyzer1"])
@pytest.mark.parametrize("mode", ["disjoint", "overlap", "identical"])
def test_r76_ip_outlier_finalists_split_prewhere_and_arms_chdb_parity(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, use_v2: bool, analyzer: int, mode: str
) -> None:
    import json

    chdb_session = pytest.importorskip("chdb.session")
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true" if use_v2 else "false")
    table = "request_facts_v2" if use_v2 else "request_facts"
    b_start = datetime(2026, 12, 29, 9, 0, tzinfo=UTC)
    w_start = datetime(2026, 12, 29, 11, 0, tzinfo=UTC)
    b_vis = "11111111-1111-1111-1111-111111111111"
    b_pend = "22222222-2222-2222-2222-222222222222"

    if mode == "disjoint":
        rs_fin, ca_fin = ["10.1.0.1"], ["10.2.0.1"]
    elif mode == "overlap":
        rs_fin, ca_fin = ["10.1.0.1", "10.3.0.1"], ["10.2.0.1", "10.3.0.1"]
    else:
        rs_fin, ca_fin = ["10.3.0.1"], ["10.3.0.1"]

    spec = batches._build_ip_outlier_finalists(
        rs_fin, ca_fin, filter_clause="", baseline_hours=2.0, baseline_start=b_start, window_start=w_start
    )
    assert spec is not None
    sql, fin_params = spec
    if mode == "identical":
        assert "UNION ALL" not in sql
        pre, where = sql.split(" PREWHERE ", 1)[1].split(" WHERE ", 1)
        assert "batch_id" not in pre and "batch_id" in where
    else:
        arms = sql.split(" UNION ALL ")
        assert len(arms) == 2
        rs_pre, rs_where = arms[0].split(" PREWHERE ", 1)[1].split(" WHERE ", 1)
        ca_pre, ca_where = arms[1].split(" PREWHERE ", 1)[1].split(" WHERE ", 1)
        assert "batch_id" not in rs_pre and "batch_id" in rs_where
        assert "batch_id" not in ca_pre and "batch_id" in ca_where
        if use_v2:
            assert "isNotNull(`_cf_req_header_bytes`)" in rs_pre and "_cf_conn_requests" not in arms[0]
            assert "isNotNull(`_cf_conn_requests`)" in ca_pre and "_cf_req_header_bytes" not in arms[1]

    # Secondary batch_fence splits on ip_abuse baseline & legacy referer helpers.
    ia_base = batches._build_ip_abuse_baseline(
        {"orphaned_deep_crawl"},
        [{"ip": "10.1.0.1", "od_w_reqs": 55, "od_w_distinct": 12}],
        filter_clause="",
        baseline_hours=2.0,
        baseline_start=b_start,
        window_start=w_start,
    )
    assert ia_base is not None
    ia_pre, ia_where = ia_base[0].split(" PREWHERE ", 1)[1].split(" WHERE ", 1)
    assert "batch_id" not in ia_pre and "batch_id" in ia_where
    ia_leg_w = batches._build_ip_abuse_legacy_referer([{"ip": "10.1.0.1", "od_w_legacy_rows": 2}], filter_clause="")
    assert ia_leg_w is not None
    lw_pre, lw_where = ia_leg_w[0].split(" PREWHERE ", 1)[1].split(" WHERE ", 1)
    assert "batch_id" not in lw_pre and "batch_id" in lw_where
    ia_leg_b = batches._build_ip_abuse_baseline_legacy_referer(
        [{"ip": "10.1.0.1", "od_b_legacy_rows": 2}],
        filter_clause="",
        baseline_hours=2.0,
        baseline_start=b_start,
        window_start=w_start,
    )
    assert ia_leg_b is not None
    lb_pre, lb_where = ia_leg_b[0].split(" PREWHERE ", 1)[1].split(" WHERE ", 1)
    assert "batch_id" not in lb_pre and "batch_id" in lb_where

    with chdb_session.Session(path=str(tmp_path / f"r76_io_{int(use_v2)}_{analyzer}_{mode}")) as db:
        db.query("SET session_timezone = 'UTC'")
        db.query(
            "CREATE TABLE high_scale_batch_publications ("
            "service_id String, domain String, generation UInt64, batch_id UUID, "
            "publication_state String, manifest_version UInt64"
            ") ENGINE = MergeTree() ORDER BY (service_id, domain, generation, batch_id)"
        )
        db.query(
            f"INSERT INTO high_scale_batch_publications VALUES "
            f"('svc1','request',1,'{b_vis}','visible',1),('svc1','request',1,'{b_pend}','pending',1)"
        )
        if use_v2:
            db.query(
                "CREATE TABLE request_facts_v2 ("
                "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
                "publication_state Enum8('pending'=1,'visible'=2), client_ip Nullable(IPv6), "
                "custom_fields Map(String, String), `_cf_req_header_bytes` Nullable(Int64), "
                "`_cf_conn_requests` Nullable(Int64), "
                "INDEX idx_ip client_ip TYPE bloom_filter(0.01) GRANULARITY 1"
                ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp) SETTINGS index_granularity = 256"
            )
            vals = []
            for v in range(1, 21):
                vals.append(
                    f"('svc1','2026-12-29 10:00:00.000','{b_vis}','visible',toIPv6('::ffff:10.1.0.1'),map(),{v * 10},NULL)"
                )
                vals.append(
                    f"('svc1','2026-12-29 10:00:00.000','{b_vis}','visible',toIPv6('::ffff:10.2.0.1'),map(),NULL,{v})"
                )
                vals.append(
                    f"('svc1','2026-12-29 10:00:00.000','{b_vis}','visible',toIPv6('::ffff:10.3.0.1'),map(),{v * 20},{v * 2})"
                )
            vals.append(
                f"('svc1','2026-12-29 10:00:00.000','{b_pend}','visible',toIPv6('::ffff:10.3.0.1'),map(),99999,99999)"
            )
            db.query("INSERT INTO request_facts_v2 VALUES " + ",".join(vals))
        else:
            db.query(
                "CREATE TABLE request_facts ("
                "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
                "publication_state Enum8('pending'=1,'visible'=2), client_ip String, custom_fields Map(String, String)"
                ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)"
            )
            vals = []
            for v in range(1, 21):
                vals.append(
                    f"('svc1','2026-12-29 10:00:00.000','{b_vis}','visible','10.1.0.1',map('req_header_bytes','{v * 10}'))"
                )
                vals.append(
                    f"('svc1','2026-12-29 10:00:00.000','{b_vis}','visible','10.2.0.1',map('conn_requests','{v}'))"
                )
                vals.append(
                    f"('svc1','2026-12-29 10:00:00.000','{b_vis}','visible','10.3.0.1',map('req_header_bytes','{v * 20}','conn_requests','{v * 2}'))"
                )
            vals.append(
                f"('svc1','2026-12-29 10:00:00.000','{b_pend}','visible','10.3.0.1',map('req_header_bytes','99999','conn_requests','99999'))"
            )
            db.query("INSERT INTO request_facts VALUES " + ",".join(vals))

        bound = {
            k: f"{v.timestamp():.3f}" if isinstance(v, datetime) else str(v)
            for k, v in {"service_id": "svc1", "baseline_start": b_start, "window_start": w_start, **fin_params}.items()
        }
        res = json.loads(str(db.query(f"{sql} SETTINGS enable_analyzer={analyzer}", "JSON", params=bound)))["data"]
        by_ip = {str(r["ip"]): r for r in res}
        if "10.1.0.1" in rs_fin:
            assert float(by_ip["10.1.0.1"]["rs_b_p95"]) == pytest.approx(200.0)
            assert int(by_ip["10.1.0.1"]["rs_b_total"]) == 20
        if "10.2.0.1" in ca_fin:
            assert float(by_ip["10.2.0.1"]["ca_b_p95"]) == pytest.approx(20.0)
            assert int(by_ip["10.2.0.1"]["ca_b_total"]) == 20
        if "10.3.0.1" in rs_fin:
            assert float(by_ip["10.3.0.1"]["rs_b_p95"]) == pytest.approx(400.0)
            assert int(by_ip["10.3.0.1"]["rs_b_total"]) == 20
        if "10.3.0.1" in ca_fin:
            assert float(by_ip["10.3.0.1"]["ca_b_p95"]) == pytest.approx(40.0)
            assert int(by_ip["10.3.0.1"]["ca_b_total"]) == 20
        if use_v2:
            explain = str(db.query(f"EXPLAIN indexes=1 {sql} SETTINGS enable_analyzer={analyzer}", "TSV", params=bound))
            assert "client_ip" in explain and "idx_ip" in explain


@pytest.mark.parametrize("use_v2", [False, True], ids=["v1", "v2"])
@pytest.mark.parametrize("analyzer", [0, 1], ids=["analyzer0", "analyzer1"])
def test_r76_nasn_phase2_split_arms_dominant_asn_7922_and_cap(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, use_v2: bool, analyzer: int
) -> None:
    import json

    chdb_session = pytest.importorskip("chdb.session")
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true" if use_v2 else "false")
    b_start = datetime(2026, 12, 20, 8, 0, tzinfo=UTC)
    w_start = datetime(2026, 12, 20, 12, 0, tzinfo=UTC)
    b_vis = "11111111-1111-1111-1111-111111111111"
    all_det = {"network_asn_health", "asn_metro_performance", "metro_delivery_degradation"}
    win_rows = [
        {"kind": "nah_asn", "k": "7922", "w_total": 100, "w_ploss": 0.0, "w_jitter": 0.0, "w_retrans": 1.0},
        {"kind": "nah_asn", "k": "15169", "w_total": 100, "w_ploss": 0.05, "w_jitter": 0.0, "w_retrans": 0.0},
        {"kind": "nah_asn", "k": "64501", "w_total": 100, "w_ploss": 0.0, "w_jitter": 25000.0, "w_retrans": 0.0},
        {"kind": "amp", "k": "15169", "k2": "502", "w_total": 50, "amp_w_med": 60.0},
        {"kind": "mdd_metro", "k": "503", "w_total": 50, "mdd_w_med": 15000.0},
    ]
    specs, ov = batches._build_network_asn_phase2_specs(
        all_det, win_rows, filter_clause="", baseline_hours=4.0, baseline_start=b_start, window_start=w_start
    )
    assert not ov and set(specs) == {"combined"}
    sql, p = specs["combined"]
    arms = sql.split(" UNION ALL ")
    assert len(arms) == 5
    if use_v2:
        assert "`_cf_retrans`" in arms[2] and "`_cf_ploss`" not in arms[2] and "`_cf_rtt_var`" not in arms[2]
        assert "`_cf_ploss`" in arms[0] and "`_cf_retrans`" not in arms[0] and "`_cf_rtt_var`" not in arms[0]
        assert "`_cf_rtt_var`" in arms[1] and "`_cf_ploss`" not in arms[1] and "`_cf_retrans`" not in arms[1]
        amp_pre = arms[3].split(" PREWHERE ", 1)[1].split(" WHERE ", 1)[0]
        assert "country = 'US'" in amp_pre and "`_cf_tcp_rtt` > 0" in amp_pre
        mdd_pre = arms[4].split(" PREWHERE ", 1)[1].split(" WHERE ", 1)[0]
        assert "`_cf_delivery_rate` > 0" in mdd_pre and "mdd_b_metro_0" in mdd_pre
    for pv in p.values():
        assert len(str(pv).encode("utf-8")) <= batches._CANDIDATE_JSON_MAX_WIRE_BYTES

    # Verify >4 distinct nah bitmasks cap multi-metric legs into one gated arm to protect max_query_size.
    many_mask_rows = [
        {"kind": "nah_asn", "k": "1", "w_total": 100, "w_ploss": 0.0, "w_jitter": 0.0, "w_retrans": 0.0},
        {"kind": "nah_asn", "k": "2", "w_total": 100, "w_ploss": 0.05, "w_jitter": 0.0, "w_retrans": 0.0},
        {"kind": "nah_asn", "k": "3", "w_total": 100, "w_ploss": 0.0, "w_jitter": 25000.0, "w_retrans": 0.0},
        {"kind": "nah_asn", "k": "4", "w_total": 100, "w_ploss": 0.0, "w_jitter": 0.0, "w_retrans": 1.0},
        {"kind": "nah_asn", "k": "5", "w_total": 100, "w_ploss": 0.05, "w_jitter": 25000.0, "w_retrans": 0.0},
        {"kind": "nah_asn", "k": "6", "w_total": 100, "w_ploss": 0.05, "w_jitter": 0.0, "w_retrans": 1.0},
        {"kind": "nah_asn", "k": "7", "w_total": 100, "w_ploss": 0.05, "w_jitter": 25000.0, "w_retrans": 1.0},
    ]
    cap_specs, _ = batches._build_network_asn_phase2_specs(
        {"network_asn_health"},
        many_mask_rows,
        filter_clause="",
        baseline_hours=4.0,
        baseline_start=b_start,
        window_start=w_start,
    )
    cap_sql, _ = cap_specs["network_asn_health"]
    assert len(cap_sql.split(" UNION ALL ")) == 5 and "nah_b_multi_asn" in cap_sql

    with chdb_session.Session(path=str(tmp_path / f"r76_nasn_{int(use_v2)}_{analyzer}")) as db:
        db.query("SET session_timezone = 'UTC'")
        db.query(
            "CREATE TABLE high_scale_batch_publications ("
            "service_id String, domain String, generation UInt64, batch_id UUID, "
            "publication_state String, manifest_version UInt64"
            ") ENGINE = MergeTree() ORDER BY (service_id, domain, generation, batch_id)"
        )
        db.query(f"INSERT INTO high_scale_batch_publications VALUES ('svc1','request',1,'{b_vis}','visible',1)")
        if use_v2:
            db.query(
                "CREATE TABLE request_facts_v2 ("
                "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
                "publication_state Enum8('pending'=1,'visible'=2), country LowCardinality(String), "
                "custom_fields Map(String, String), `_cf_asn` Nullable(UInt32), `_cf_metro` Nullable(UInt32), "
                "`_cf_ploss` Nullable(Float64), `_cf_rtt_var` Nullable(UInt32), `_cf_retrans` Nullable(UInt64), "
                "`_cf_tcp_rtt` Nullable(UInt32), `_cf_delivery_rate` Nullable(UInt64), "
                "INDEX idx_asn `_cf_asn` TYPE bloom_filter(0.01) GRANULARITY 1, "
                "INDEX idx_metro `_cf_metro` TYPE bloom_filter(0.01) GRANULARITY 1"
                ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp) SETTINGS index_granularity = 256"
            )
            vals = []
            for _ in range(300):
                vals.append(
                    f"('svc1','2026-12-20 10:00:00.000','{b_vis}','visible','CA',map(),7922,999,0.01,500,2,50000,5000)"
                )
            for i in range(100):
                vals.append(
                    f"('svc1','2026-12-20 10:00:00.000','{b_vis}','visible','US',map(),15169,502,0.05,500,0,{30000 if i < 40 else 50000},5000)"
                )
                vals.append(
                    f"('svc1','2026-12-20 10:00:00.000','{b_vis}','visible','US',map(),64501,888,0.0,30000,0,30000,5000)"
                )
                vals.append(
                    f"('svc1','2026-12-20 10:00:00.000','{b_vis}','visible','US',map(),12345,503,0.0,100,0,30000,{40000 if i < 70 else 10000})"
                )
            db.query("INSERT INTO request_facts_v2 VALUES " + ",".join(vals))
        else:
            db.query(
                "CREATE TABLE request_facts ("
                "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
                "publication_state Enum8('pending'=1,'visible'=2), country LowCardinality(String), "
                "custom_fields Map(String, String)"
                ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)"
            )
            vals = []
            for _ in range(300):
                vals.append(
                    f"('svc1','2026-12-20 10:00:00.000','{b_vis}','visible','CA',map('asn','7922','metro','999','ploss','0.01','rtt_var','500','retrans','2','tcp_rtt','50000','delivery_rate','5000'))"
                )
            for i in range(100):
                vals.append(
                    f"('svc1','2026-12-20 10:00:00.000','{b_vis}','visible','US',map('asn','15169','metro','502','ploss','0.05','rtt_var','500','retrans','0','tcp_rtt','{30000 if i < 40 else 50000}','delivery_rate','5000'))"
                )
                vals.append(
                    f"('svc1','2026-12-20 10:00:00.000','{b_vis}','visible','US',map('asn','64501','metro','888','ploss','0.0','rtt_var','30000','retrans','0','tcp_rtt','30000','delivery_rate','5000'))"
                )
                vals.append(
                    f"('svc1','2026-12-20 10:00:00.000','{b_vis}','visible','US',map('asn','12345','metro','503','ploss','0.0','rtt_var','100','retrans','0','tcp_rtt','30000','delivery_rate','{40000 if i < 70 else 10000}'))"
                )
            db.query("INSERT INTO request_facts VALUES " + ",".join(vals))

        bound = {
            k: f"{v.timestamp():.3f}" if isinstance(v, datetime) else str(v)
            for k, v in {"service_id": "svc1", "baseline_start": b_start, "window_start": w_start, **p}.items()
        }
        rows = json.loads(str(db.query(f"{sql} SETTINGS enable_analyzer={analyzer}", "JSON", params=bound)))["data"]
        by_key = {(int(r["d"]), str(r["asn_str"]), str(r["metro"])): r for r in rows}
        z = "0" if use_v2 else ""
        assert set(by_key) == {
            (0, "7922", z),
            (0, "15169", z),
            (0, "64501", z),
            (1, "15169", "502"),
            (2, z, "503"),
        }
        assert by_key[(0, "7922", z)]["b_retrans"] == pytest.approx(2.0)
        assert by_key[(0, "7922", z)]["b_ploss"] is None and by_key[(0, "7922", z)]["b_jitter"] is None
        assert by_key[(0, "15169", z)]["b_ploss"] == pytest.approx(0.05)
        assert by_key[(0, "15169", z)]["b_retrans"] is None and by_key[(0, "15169", z)]["b_jitter"] is None
        assert by_key[(0, "64501", z)]["b_jitter"] == pytest.approx(30000.0)
        assert int(by_key[(1, "15169", "502")]["amp_b_le"]) == 40
        assert int(by_key[(2, z, "503")]["mdd_b_ge"]) == 70
        if use_v2:
            explain = str(db.query(f"EXPLAIN indexes=1 {sql} SETTINGS enable_analyzer={analyzer}", "TSV", params=bound))
            assert "idx_asn" in explain and "idx_metro" in explain


@pytest.mark.parametrize("use_v2", [False, True], ids=["v1", "v2"])
@pytest.mark.parametrize("analyzer", [0, 1], ids=["analyzer0", "analyzer1"])
def test_r78_ip_outlier_overflow_two_pass_chdb_parity(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, use_v2: bool, analyzer: int
) -> None:
    chdb_session = pytest.importorskip("chdb.session")
    rewrite_cf = sql_queries.rewrite_materialized_cf
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true" if use_v2 else "false")
    table = "request_facts_v2" if use_v2 else "request_facts"
    now = datetime(2026, 12, 30, 12, 0, tzinfo=UTC)
    w_start = now - timedelta(hours=1)
    b_start = w_start - timedelta(hours=24)
    b_vis = "11111111-1111-1111-1111-111111111111"
    b_pend = "22222222-2222-2222-2222-222222222222"
    active = {"request_size_anomaly", "connection_abuse"}

    ov_sql, ov_src = batches._build_ip_outlier_overflow_baseline(
        active,
        filter_clause="",
        baseline_hours=24.0,
        window_hours=1.0,
        baseline_start=b_start,
        window_start=w_start,
        window_end=now,
    )
    assert ov_src == "fact"
    assert ov_sql.startswith("/* insight:batch_ip_outlier_overflow_baseline */ WITH win AS (")
    assert "quantile" not in ov_sql and "TDigest" not in ov_sql
    assert "rs_b_hi" in ov_sql and "ca_b_hi" in ov_sql
    assert "ceil(0.05 * (toFloat64(rs_b_total) - 1.0))" in ov_sql
    assert "ceil(0.05 * (toFloat64(ca_b_total) - 1.0))" in ov_sql
    win_part, base_part = ov_sql.split(") SELECT ", 1)
    for branch in (win_part, base_part):
        pre, where = branch.split(" PREWHERE ", 1)[1].split(" WHERE ", 1)
        assert "batch_id" not in pre and "high_scale_batch_publications" not in pre
        assert "batch_id" in where or "high_scale_batch_publications" in where

    # Raw sample counts must stay unscaled in Pass 1 even when baseline_sample_plan scales b_scale.
    scaled_plan: tuple[tuple[tuple[int, int], ...], float] = (
        ((int(b_start.timestamp()), int(b_start.timestamp()) + 3600),),
        2.0,
    )
    ov_scaled_sql, _ = batches._build_ip_outlier_overflow_baseline(
        active,
        filter_clause="",
        baseline_hours=24.0,
        window_hours=1.0,
        baseline_start=b_start,
        window_start=w_start,
        window_end=now,
        baseline_sample_plan=scaled_plan,
    )
    assert "AS rs_b_total" in ov_scaled_sql and "* 2 AS rs_b_total" not in ov_scaled_sql
    assert "AS ca_b_total" in ov_scaled_sql and "* 2 AS ca_b_total" not in ov_scaled_sql

    with chdb_session.Session(path=str(tmp_path / f"r78_io_ov_{int(use_v2)}_{analyzer}")) as db:
        db.query("SET session_timezone = 'UTC'")
        db.query(
            "CREATE TABLE high_scale_batch_publications ("
            "service_id String, domain String, generation UInt64, batch_id UUID, "
            "publication_state String, manifest_version UInt64"
            ") ENGINE = MergeTree() ORDER BY (service_id, domain, generation, batch_id)"
        )
        db.query(
            f"INSERT INTO high_scale_batch_publications VALUES "
            f"('svc1','request',1,'{b_vis}','visible',1),('svc1','request',1,'{b_pend}','pending',1)"
        )
        if use_v2:
            db.query(
                "CREATE TABLE request_facts_v2 ("
                "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
                "publication_state Enum8('pending'=1,'visible'=2), client_ip Nullable(IPv6), "
                "country LowCardinality(String), custom_fields Map(String, String), "
                "`_cf_req_header_bytes` Nullable(UInt32), `_cf_conn_requests` Nullable(UInt32)"
                ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)"
            )
        else:
            db.query(
                "CREATE TABLE request_facts ("
                "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
                "publication_state Enum8('pending'=1,'visible'=2), client_ip String, "
                "country LowCardinality(String), custom_fields Map(String, String)"
                ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)"
            )

        vals: list[str] = []

        def _add(ts: str, bid: str, ip: str, rs: int, ca: int) -> None:
            if use_v2:
                ip_sql = f"toIPv6('{ip}')" if ":" in ip else f"toIPv6('::ffff:{ip}')"
                vals.append(f"('svc1','{ts}','{bid}','visible',{ip_sql},'US',map(),{rs},{ca})")
            else:
                vals.append(
                    f"('svc1','{ts}','{bid}','visible','{ip}','US',"
                    f"map('req_header_bytes','{rs}','conn_requests','{ca}'))"
                )

        ts_b = "2026-12-29 11:01:00.000"
        ts_w = "2026-12-30 11:30:00.000"
        # .41: clear rs outlier (20 baseline rows all 200, window max 1200).
        for _ in range(20):
            _add(ts_b, b_vis, "198.51.100.41", 200, 5)
        for _ in range(3):
            _add(ts_w, b_vis, "198.51.100.41", 1200, 5)
        # .42: clear ca outlier (20 baseline rows all 10, window max 80 with 5 rows).
        for _ in range(20):
            _add(ts_b, b_vis, "198.51.100.42", 200, 10)
        for _ in range(5):
            _add(ts_w, b_vis, "198.51.100.42", 200, 80)
        # .43: fails exact tail bound (2 of 20 baseline rows >= 900/3=300 -> b_hi=2 > ceil(0.05*19)=1).
        for _ in range(18):
            _add(ts_b, b_vis, "198.51.100.43", 200, 5)
        for _ in range(2):
            _add(ts_b, b_vis, "198.51.100.43", 300, 5)
        for _ in range(3):
            _add(ts_w, b_vis, "198.51.100.43", 900, 5)
        # .44: tie passing tail bound (1 of 20 baseline rows == 300 -> b_hi=1 <= 1), rejected by Pass 2 exact p95.
        for _ in range(19):
            _add(ts_b, b_vis, "198.51.100.44", 200, 5)
        _add(ts_b, b_vis, "198.51.100.44", 300, 5)
        for _ in range(3):
            _add(ts_w, b_vis, "198.51.100.44", 900, 5)
        # .45: pending batch only (must be excluded).
        for _ in range(5):
            _add(ts_b, b_vis, "198.51.100.45", 100, 5)
            _add(ts_w, b_pend, "198.51.100.45", 5000, 5)
        if use_v2:
            # IPv6 clear rs outlier.
            for _ in range(20):
                _add(ts_b, b_vis, "2001:db8::45", 200, 5)
            for _ in range(3):
                _add(ts_w, b_vis, "2001:db8::45", 1200, 5)
        db.query(f"INSERT INTO {table} VALUES " + ", ".join(vals))

        def _q(sql: str, extra: dict[str, Any]) -> list[dict[str, Any]]:
            bound = {k: f"{v.timestamp():.3f}" if isinstance(v, datetime) else str(v) for k, v in extra.items()}
            return json.loads(str(db.query(f"{sql} SETTINGS enable_analyzer={analyzer}", "JSON", params=bound)))["data"]

        params: dict[str, Any] = {
            "service_id": "svc1",
            "baseline_start": b_start,
            "window_start": w_start,
            "window_end": now,
        }
        ov_rows = _q(rewrite_cf(ov_sql, params, use_cf=use_v2, table=table), params)
        ov_ips = {str(r["ip"]) for r in ov_rows}
        assert "198.51.100.43" not in ov_ips
        assert "198.51.100.44" in ov_ips
        assert "198.51.100.45" not in ov_ips

        ov_win_rows = [{**r, "k": r.get("ip")} for r in ov_rows]
        rs_fin, ca_fin = batches._ip_outlier_finalists(active, ov_win_rows, ov_rows)
        assert "198.51.100.41" in rs_fin and "198.51.100.44" in rs_fin and "198.51.100.43" not in rs_fin
        assert ca_fin == ["198.51.100.42"]
        fin_spec = batches._build_ip_outlier_finalists(
            rs_fin, ca_fin, filter_clause="", baseline_hours=24.0, baseline_start=b_start, window_start=w_start
        )
        assert fin_spec is not None
        fin_sql, fin_params = fin_spec
        assert "quantileExactIf(0.95)" in fin_sql and "TDigest" not in fin_sql
        fin_rows = _q(
            rewrite_cf(fin_sql, {**params, **fin_params}, use_cf=use_v2, table=table),
            {**params, **fin_params},
        )
        merged = batches._merge_ip_outlier_phase3(ov_win_rows, fin_rows, rs_fin, ca_fin)
        got = batches._extract_ip_outlier(merged, active, window_hours=1.0, baseline_hours=24.0)

        legacy_sql, _ = batches._build_ip_outlier(
            active,
            present=set(ALL_FIELDS),
            rollup_span=None,
            filter_clause="",
            baseline_hours=24.0,
            window_hours=1.0,
            candidates={"ip": None},
            baseline_start=b_start,
            window_start=w_start,
            window_end=now,
        )
        legacy_rows = _q(rewrite_cf(legacy_sql, params, use_cf=use_v2, table=table), params)
        exp = batches._extract_ip_outlier(legacy_rows, active, window_hours=1.0, baseline_hours=24.0)
        # .44 has 19x 200 and 1x 300 (exact p95=300 so 900 > 300*3 is False); legacy TDigest under-reports 200.
        assert got["connection_abuse"] == exp["connection_abuse"]
        assert got["request_size_anomaly"] == [r for r in exp["request_size_anomaly"] if r[0] != "198.51.100.44"]
        assert any(r[0] == "198.51.100.44" for r in exp["request_size_anomaly"])
        expected_rs = {"198.51.100.41", "2001:db8::45"} if use_v2 else {"198.51.100.41"}
        assert {r[0] for r in got["request_size_anomaly"]} == expected_rs
        assert {r[0] for r in got["connection_abuse"]} == {"198.51.100.42"}

        # Single-detector overflow subsets also run cleanly without touching the other metric.
        for det, other_col, exp_ips in (
            ("request_size_anomaly", "ca_b_hi", expected_rs),
            ("connection_abuse", "rs_b_hi", {"198.51.100.42"}),
        ):
            sub_sql, _ = batches._build_ip_outlier_overflow_baseline(
                {det},
                filter_clause="",
                baseline_hours=24.0,
                window_hours=1.0,
                baseline_start=b_start,
                window_start=w_start,
                window_end=now,
            )
            assert other_col not in sub_sql and "quantile" not in sub_sql
            sub_rows = _q(rewrite_cf(sub_sql, params, use_cf=use_v2, table=table), params)
            sub_win = [{**r, "k": r.get("ip")} for r in sub_rows]
            s_rs, s_ca = batches._ip_outlier_finalists({det}, sub_win, sub_rows)
            s_fin = batches._build_ip_outlier_finalists(
                s_rs, s_ca, filter_clause="", baseline_hours=24.0, baseline_start=b_start, window_start=w_start
            )
            assert s_fin is not None
            s_fin_rows = _q(
                rewrite_cf(s_fin[0], {**params, **s_fin[1]}, use_cf=use_v2, table=table),
                {**params, **s_fin[1]},
            )
            s_got = batches._extract_ip_outlier(
                batches._merge_ip_outlier_phase3(sub_win, s_fin_rows, s_rs, s_ca),
                {det},
                window_hours=1.0,
                baseline_hours=24.0,
            )
            assert {r[0] for r in s_got[det]} == exp_ips


@pytest.mark.parametrize(
    ("pass1_rows", "expect_finalists", "expect_findings"),
    [
        (
            [
                {
                    "ip": "198.51.100.9",
                    "max_bytes": 900.0,
                    "avg_bytes": 500.0,
                    "rs_w_total": 5,
                    "rs_b_total": 20,
                    "rs_b_hi": 1,
                }
            ],
            True,
            True,
        ),
        ([], False, False),
        (
            [
                {
                    "ip": "198.51.100.9",
                    "max_bytes": 900.0,
                    "avg_bytes": 500.0,
                    "rs_w_total": 5,
                    "rs_b_total": 20,
                    "rs_b_hi": 2,
                }
            ],
            False,
            False,
        ),
    ],
    ids=["finalist_runs_pass2", "empty_pass1_short_circuits", "rejected_tail_short_circuits"],
)
def test_r78_ip_outlier_overflow_evaluator_routing_and_empty_short_circuit(
    monkeypatch: pytest.MonkeyPatch,
    pass1_rows: list[dict[str, Any]],
    expect_finalists: bool,
    expect_findings: bool,
) -> None:
    monkeypatch.setattr(batches, "_IP_OUTLIER_CANDIDATE_LIMIT", 2)
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "false")
    seen: dict[str, str] = {}

    class _OverflowCH:
        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            marker = re.search(r"/\* insight:(\w+) \*/", sql)
            tag = marker.group(1) if marker else ""
            seen[tag] = sql
            if tag == "history":
                now_h = datetime(2026, 12, 30, 12, 0, tzinfo=UTC)
                return [
                    {
                        "earliest": now_h - timedelta(hours=200),
                        "window_total": 5000,
                        "min_sample_prob": 1.0,
                        "window_invalid_status": 0,
                        "baseline_invalid_status": 0,
                        "captured": (1 << len(ALL_FIELDS)) - 1,
                        "window_captured": (1 << len(ALL_FIELDS)) - 1,
                        "insight_mask": 0,
                        "window_mask": 0,
                        "hours": [],
                        "hour_rows": [],
                        "hour_checksums": [],
                    }
                ]
            if tag == "group_candidates":
                return [
                    {"_q": "batch_ip_outlier_candidates", "_r": json.dumps({"k": f"198.51.100.{i}"})}
                    for i in (9, 10, 11)
                ]
            if tag == "batch_ip_outlier_overflow_baseline":
                return pass1_rows
            if tag == "batch_ip_outlier_finalists":
                return [{"ip": "198.51.100.9", "rs_b_p95": 100.0, "rs_b_total": 20}]
            return []

    evaluator._INSIGHTS_CACHE.clear()
    evaluator._INSIGHTS_TELEMETRY_CACHE.clear()
    evaluator._INSIGHTS_PARTIAL_CACHE.clear()
    evaluator._INSIGHTS_HISTORY_CACHE.clear()
    evaluator._INSIGHTS_COVERAGE_CACHE.clear()
    evaluator._INSIGHTS_LAST_RESULT.clear()
    evaluator._INSIGHTS_REFRESH_FAILURES.clear()
    svc = SimpleNamespace(service_id="svc-r78-ov", client=_OverflowCH())
    env, has_err = evaluator._evaluate(svc, 24.0, 168.0, None, None, False, "", {}, frozenset(ALL_FIELDS))  # type: ignore[arg-type]
    assert not has_err
    assert "batch_ip_outlier_overflow_baseline" in seen
    assert "quantile" not in seen["batch_ip_outlier_overflow_baseline"]
    assert "TDigest" not in seen["batch_ip_outlier_overflow_baseline"]
    assert "batch_ip_outlier" not in seen
    assert ("batch_ip_outlier_finalists" in seen) is expect_finalists
    if expect_finalists:
        assert "quantileExactIf(0.95)" in seen["batch_ip_outlier_finalists"]
        assert "TDigest" not in seen["batch_ip_outlier_finalists"]
    card = next(c for c in env["insights"] if c["id"] == "request_size_anomaly")
    if expect_findings:
        assert card["items"][0]["label"] == "198.51.100.9"
    else:
        assert card["items"] == []


@pytest.mark.no_postgres
def test_r79_url_perf_cityhash_prefilter_and_no_retry_on_group_timeout(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from backend.core.clickhouse.constants import ClickHouseError

    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true")
    now = datetime(2026, 12, 30, 12, 0, tzinfo=UTC)
    w_start = now - timedelta(hours=1)
    fused_sql = batches._build_latency_and_url_perf_candidates_fused(
        {"pop_latency_regression"},
        {"latency_regression"},
        filter_clause="",
        window_hours=1.0,
        window_start=w_start,
        window_end=now,
    )
    url_branch = fused_sql.split("SELECT toUInt8(3) AS dim", 1)[1]
    assert "SELECT cityHash64(url) FROM request_facts_v2" in url_branch
    assert "WHERE cityHash64(url) IN (SELECT cityHash64(url)" in url_branch
    assert "WHERE url IN (" not in url_branch
    assert url_branch.count("GROUP BY url") == 1
    slow_part = url_branch.split("WHERE cityHash64(url) IN (", 1)[1].split("GROUP BY url", 1)[0]
    assert "toFloat64(`_cf_elapsed`)" not in slow_part

    # Timeout (ch_code=159) in group_candidates must NOT retry individual candidate scans.
    group_calls: list[str] = []

    class _TimeoutGroupCH:
        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:  # noqa: ARG002
            marker = re.search(r"/\* insight:(\w+) \*/", sql)
            tag = marker.group(1) if marker else ""
            if tag == "history":
                return [
                    {
                        "earliest": now - timedelta(hours=200),
                        "window_total": 5000,
                        "min_sample_prob": 1.0,
                        "window_invalid_status": 0,
                        "baseline_invalid_status": 0,
                        "captured": (1 << len(ALL_FIELDS)) - 1,
                        "window_captured": (1 << len(ALL_FIELDS)) - 1,
                        "insight_mask": 0,
                        "window_mask": 0,
                        "hours": [],
                        "hour_rows": [],
                        "hour_checksums": [],
                    }
                ]
            if tag == "group_candidates" or tag.endswith("_candidates") or tag == "batch_latency_dim_window":
                group_calls.append(tag)
                if tag == "group_candidates":
                    raise ClickHouseError("server error", query_id="q-to", status_code=500, ch_code=159)
            return []

    evaluator._INSIGHTS_CACHE.clear()
    evaluator._INSIGHTS_TELEMETRY_CACHE.clear()
    evaluator._INSIGHTS_PARTIAL_CACHE.clear()
    evaluator._INSIGHTS_HISTORY_CACHE.clear()
    evaluator._INSIGHTS_COVERAGE_CACHE.clear()
    evaluator._INSIGHTS_LAST_RESULT.clear()
    evaluator._INSIGHTS_REFRESH_FAILURES.clear()
    svc = SimpleNamespace(service_id="svc-r79-to", client=_TimeoutGroupCH())
    env, has_err = evaluator._evaluate(svc, 24.0, 168.0, None, None, False, "", {}, frozenset(ALL_FIELDS))  # type: ignore[arg-type]
    assert has_err
    assert group_calls == ["group_candidates"]
    assert evaluator._has_timeout_error_card(env)


@pytest.mark.no_postgres
def test_r79_window_url_narrow_arms_hoisted_img_and_tl_nonempty_url(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true")
    now = datetime(2026, 12, 30, 12, 0, tzinfo=UTC)
    w_start = now - timedelta(hours=1)
    sql, src = batches._build_window_url(
        {"tail_latency", "cache_ttl_mismatch", "image_optimization_opportunities", "origin_retries"},
        present=set(ALL_FIELDS),
        rollup_span=None,
        filter_clause="",
        window_start=w_start,
        window_end=now,
    )
    assert src == "fact"
    assert sql.startswith("/* insight:batch_window_url */ WITH tl_urls AS (")
    tl_body = sql.split("tl_urls AS (", 1)[1].split(") SELECT ", 1)[0]
    assert "url != ''" in tl_body
    # All 4 arms are separated by UNION ALL and each has a single narrow PREWHERE predicate.
    assert sql.count(" UNION ALL ") == 3
    for pred in (
        "isNotNull(`_cf_elapsed`)",
        "isNotNull(`_cf_ttl`) AND `_cf_ttl` > 0",
        "`_cf_status` = 200",
        "isNotNull(`_cf_oretries`) AND `_cf_oretries` != 0",
    ):
        assert pred in sql
    # multiSearchAnyCaseInsensitive(url, ...) is hoisted out of the inner FROM scan into GROUP BY url HAVING.
    img_arm = sql.split("`_cf_status` = 200", 1)[1].split("UNION ALL", 1)[0]
    inner_img, having_img = img_arm.split("GROUP BY url HAVING ", 1)
    assert "multiSearchAnyCaseInsensitive(url," not in inner_img
    assert "multiSearchAnyCaseInsensitive(url," in having_img


@pytest.mark.parametrize("use_v2", [False, True], ids=["v1", "v2"])
@pytest.mark.parametrize("weighted", [False, True], ids=["unweighted", "weighted"])
@pytest.mark.parametrize("analyzer", [0, 1], ids=["analyzer0", "analyzer1"])
@pytest.mark.parametrize("join_nulls", [0, 1], ids=["nulls0", "nulls1"])
def test_r80_window_url_two_phase_chdb_parity(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    use_v2: bool,
    weighted: bool,
    analyzer: int,
    join_nulls: int,
) -> None:
    from chdb.session import Session

    from backend.high_scale.insights.sql_queries import rewrite_materialized_cf

    table = "request_facts_v2" if use_v2 else "request_facts"
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true" if use_v2 else "false")
    w_start = datetime(2026, 12, 30, 10, 0, tzinfo=UTC)
    w_end = w_start + timedelta(hours=1)
    active = {"tail_latency", "cache_ttl_mismatch", "image_optimization_opportunities", "origin_retries"}
    b_vis = "11111111-1111-1111-1111-111111111111"
    b_pend = "22222222-2222-2222-2222-222222222222"
    stride = 20 if weighted else 1

    cand_sql = batches._build_window_url_candidates(
        active,
        present=set(ALL_FIELDS),
        rollup_span=None,
        filter_clause="",
        window_start=w_start,
        window_end=w_end,
        row_sample_stride=stride,
    )
    assert "quantilesTDigest" not in cand_sql
    assert "`_cf_ua`" not in cand_sql and "custom_fields['ua']" not in cand_sql
    inner_p1, having_p1 = cand_sql.split("FROM (SELECT ", 2)[2].split("GROUP BY url HAVING ", 1)
    assert "multiSearchAnyCaseInsensitive(url," not in inner_p1
    assert "if(ifNull(img_bytes, 0) > 1024 * 512," in having_p1
    assert "multiSearchAnyCaseInsensitive(url," in having_p1

    one_phase_sql, _ = batches._build_window_url(
        active,
        present=set(ALL_FIELDS),
        rollup_span=None,
        filter_clause="",
        window_start=w_start,
        window_end=w_end,
        row_sample_stride=stride,
    )

    with Session(path=str(tmp_path / f"r80_wu_{int(use_v2)}_{int(weighted)}_{analyzer}_{join_nulls}")) as db:
        db.query(
            f"SET session_timezone='UTC'; SET max_threads=1; SET enable_analyzer={analyzer}; SET join_use_nulls={join_nulls}"
        )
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
        if use_v2:
            db.query(
                "CREATE TABLE request_facts_v2 ("
                "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
                "url String, custom_fields Map(String, String), `_cf_elapsed` Nullable(UInt64), "
                "`_cf_status` Nullable(UInt16), `_cf_ttl` Nullable(Float64), `_cf_hits` Nullable(UInt32), "
                "`_cf_age` Nullable(Float64), `_cf_resp_bytes` Nullable(UInt64), `_cf_oretries` Nullable(UInt8), "
                "`_cf_ua` String, `_cf_sample_prob` Nullable(Float64)"
                ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)"
            )
        else:
            db.query(
                "CREATE TABLE request_facts ("
                "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
                "publication_state Enum8('pending'=1, 'visible'=2), url String, custom_fields Map(String, String)"
                ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)"
            )

        hit_ts = (
            batches._pk_range_windows(batches.to_utc_epoch_s(w_start), batches.to_utc_epoch_s(w_end), 20)[0][0] + 10
            if weighted
            else batches.to_utc_epoch_s(w_start) + 900
        )
        ts_str = datetime.fromtimestamp(hit_ts, tz=UTC).strftime("%Y-%m-%d %H:%M:%S.000")
        vals: list[str] = []

        def _row(
            url: str,
            bid: str = b_vis,
            *,
            elapsed: int | None = None,
            status: int = 200,
            ttl: float | None = None,
            hits: int | None = None,
            age: float | None = None,
            rb: int | None = 0,
            oret: int = 0,
            ua: str = "Desktop",
        ) -> None:
            items = [f"'status', '{status}'", f"'oretries', '{oret}'", f"'ua', '{ua}'"]
            if elapsed is not None:
                items.append(f"'elapsed', '{elapsed}'")
            if ttl is not None:
                items.extend([f"'ttl', '{ttl}'", f"'hits', '{hits or 0}'", f"'age', '{age or 0}'"])
            if rb is not None:
                items.append(f"'resp_bytes', '{rb}'")
            cf = f"map({', '.join(items)})"
            if use_v2:
                vals.append(
                    f"('svc1', '{ts_str}', '{bid}', '{url}', {cf}, "
                    f"{'NULL' if elapsed is None else elapsed}, {status}, "
                    f"{'NULL' if ttl is None else ttl}, {'NULL' if hits is None else hits}, "
                    f"{'NULL' if age is None else age}, {'NULL' if rb is None else rb}, {oret}, '{ua}', NULL)"
                )
            else:
                state = "visible" if bid == b_vis else "pending"
                vals.append(f"('svc1', '{ts_str}', '{bid}', '{state}', '{url}', {cf})")

        # URL qualifying for TL only (ratio > 5)
        for i in range(20):
            _row("/tl_only", elapsed=1000 if i < 18 else 50000)
        # URL pruned by min/max bound (max = 4 * min <= 5 * min)
        for i in range(20):
            _row("/tl_pruned", elapsed=1000 if i < 18 else 4000)
        # URL with tl_min = 0 -> kept in Phase 1, evaluated safely in Phase 2 (no div-by-zero)
        for i in range(20):
            _row("/tl_zero_min", elapsed=0 if i == 0 else (1000 if i < 18 else 50000))
        # URL passing min/max bound (max > 5 * min) with 1 outlier so p99/p50 <= 5 -> dropped in Phase 2
        for i in range(20):
            _row("/tl_p99_ok", elapsed=1000 if i < 19 else 6000)
        # URL qualifying for TTL only
        for _ in range(10):
            _row("/ttl_only", status=404, ttl=3600.0, hits=0, age=10.0)
        # URL qualifying for retries only
        for _ in range(5):
            _row("/ret_only", status=502, oret=2)
        # URL qualifying for image only (mixed mobile/desktop)
        for i in range(6):
            _row("/img_only.jpg", rb=150_000, ua="iPhone" if i < 2 else "Desktop")
        # Non-image URL > 512 KiB (must NOT qualify) + auto=webp (must NOT qualify)
        for _ in range(6):
            _row("/page_big", rb=150_000, ua="iPhone")
            _row("/hero.jpg?auto=webp", rb=150_000, ua="iPhone")
        # URL qualifying for NULL resp_bytes (must NOT qualify)
        for _ in range(6):
            _row("/null_bytes.png", rb=None, ua="iPhone")
        # URL qualifying for BOTH tl + img + ttl + ret simultaneously
        for i in range(20):
            _row(
                "/combo.png",
                elapsed=1000 if i < 18 else 50000,
                ttl=3600.0,
                hits=0,
                age=15.0,
                rb=100_000,
                oret=2,
                ua="Android" if i % 4 == 0 else "Desktop",
            )
        # Pending batch noise
        for i in range(20):
            _row(
                "/pend.jpg",
                bid=b_pend,
                elapsed=1000 if i < 18 else 50000,
                ttl=3600.0,
                hits=0,
                age=10.0,
                rb=200_000,
                oret=3,
            )

        db.query(f"INSERT INTO {table} VALUES " + ", ".join(vals))
        params = {"service_id": "svc1", "window_start": w_start, "window_end": w_end}

        def _q(sql_str: str, q_params: dict[str, Any]) -> list[dict[str, Any]]:
            bound = {k: f"{v.timestamp():.3f}" if isinstance(v, datetime) else str(v) for k, v in q_params.items()}
            rewritten = rewrite_materialized_cf(sql_str, q_params, use_cf=use_v2, table=table)
            return json.loads(str(db.query(rewritten, "JSON", params=bound)))["data"]

        one_rows = _q(one_phase_sql, params)
        expected = batches._extract_window_url(one_rows, active, window_hours=1.0, baseline_hours=1.0)

        p1_rows = _q(cand_sql, params)
        parsed = batches._parse_window_url_candidates(active, p1_rows)
        assert parsed is not None
        assert "/tl_pruned" not in (parsed["tl_urls"] or [])
        assert "/tl_zero_min" in (parsed["tl_urls"] or [])
        assert "/tl_p99_ok" in (parsed["tl_urls"] or [])
        assert set(parsed["img_urls"] or []) == {"/img_only.jpg", "/combo.png"}

        # Phase 2 chunked params path
        p2_params: dict[str, Any] = {}
        p2_sql, p2_src = batches._build_window_url(
            active,
            present=set(ALL_FIELDS),
            rollup_span=None,
            filter_clause="",
            candidates=parsed,
            candidate_params=p2_params,
            window_start=w_start,
            window_end=w_end,
            row_sample_stride=stride,
        )
        assert p2_src == "fact"
        p2_rows = _q(p2_sql, {**params, **p2_params})
        actual = batches._extract_window_url(
            batches._merge_window_url_phase2(p1_rows, p2_rows), active, window_hours=1.0, baseline_hours=1.0
        )
        assert actual == expected

        # Phase 2 overflow subquery fallback must produce identical results.
        ov_sql, _ = batches._build_window_url(
            active,
            present=set(ALL_FIELDS),
            rollup_span=None,
            filter_clause="",
            candidates={"tl_urls": None, "img_urls": None},
            candidate_params={},
            window_start=w_start,
            window_end=w_end,
            row_sample_stride=stride,
        )
        assert "WITH tl_urls AS (" in ov_sql and "img_urls AS (" in ov_sql
        ov_rows = _q(ov_sql, params)
        ov_actual = batches._extract_window_url(
            batches._merge_window_url_phase2(p1_rows, ov_rows), active, window_hours=1.0, baseline_hours=1.0
        )
        assert ov_actual == expected

        # Evaluator issues 0 Phase 2 queries when only ttl/ret survive (tl_urls and img_urls empty).
        ttl_ret_only_client = _BatchFakeClient(
            rows={
                "batch_window_url": [
                    {
                        "url": "/ttl-ret-only",
                        "tl_cand": 0,
                        "img_cand": 0,
                        "ttl_avg_raw": 600.0,
                        "ttl_hits_raw": 0.5,
                        "ttl_avg": 600.0,
                        "ttl_hits": 0.5,
                        "ttl_age": 12.0,
                        "ttl_cnt": 25,
                        "ret_cnt": 8,
                        "ret_avg": 1.5,
                        "ret_max": 3,
                    }
                ]
            }
        )
        ttl_ret_cards = _cards(_run(ttl_ret_only_client))
        assert ttl_ret_cards["cache_ttl_mismatch"]["items"]
        assert ttl_ret_cards["origin_retries"]["items"]
        assert "batch_window_url" not in ttl_ret_only_client.queries()


@pytest.mark.no_postgres
def test_r80_ip_outlier_and_beaconing_defer_v2_ip_format_chdb_parity(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    from chdb.session import Session

    from backend.high_scale._common import REQUEST_FACTS_V2_CLIENT_IP_SQL
    from backend.high_scale.insights.sql_queries import rewrite_materialized_cf

    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true")
    now = datetime(2026, 12, 30, 12, 0, tzinfo=UTC)
    w_start = now - timedelta(hours=1)
    b_start = w_start - timedelta(hours=2)
    b_vis = "11111111-1111-1111-1111-111111111111"

    cand_params: dict[str, Any] = {}
    io_sql, _ = batches._build_ip_outlier(
        {"request_size_anomaly", "connection_abuse"},
        present=set(ALL_FIELDS),
        rollup_span=None,
        filter_clause="",
        baseline_hours=2.0,
        window_hours=1.0,
        candidates={"ip": ["198.51.100.7", "2001:db8::42"]},
        candidate_params=cand_params,
        baseline_start=b_start,
        window_start=w_start,
        window_end=now,
    )
    assert "assumeNotNull(client_ip) AS _ip_raw" in io_sql
    assert "GROUP BY _ip_raw HAVING" in io_sql
    assert "replaceRegexpOne(" not in io_sql.split("base AS (", 1)[1].split(") SELECT ", 1)[0]
    assert "replaceRegexpOne(" in io_sql.split(") SELECT ", 1)[1].split("FROM (", 1)[0]

    with Session(path=str(tmp_path / "r80_ip_bcn")) as db:
        db.query("SET session_timezone='UTC'; SET max_threads=1")
        # Binary IPv4-mapped extraction matches REQUEST_FACTS_V2_CLIENT_IP_SQL and cityHash64(ip_str) identically.
        for ip_lit in ("::ffff:198.51.100.7", "::ffff:10.0.0.1", "2001:db8::42", "::1"):
            hash_sql = batches._v2_nonnull_ip_hash_str_sql("toIPv6('" + ip_lit + "')")
            canon_sql = REQUEST_FACTS_V2_CLIENT_IP_SQL.replace("client_ip", "toIPv6('" + ip_lit + "')")
            row = json.loads(
                str(
                    db.query(
                        f"SELECT ({hash_sql}) AS h_str, ({canon_sql}) AS c_str, "
                        f"cityHash64({hash_sql}) AS h_fast, cityHash64({canon_sql}) AS h_canon",
                        "JSON",
                    )
                )
            )["data"][0]
            assert row["h_str"] == row["c_str"]
            assert row["h_fast"] == row["h_canon"]

        db.query(
            "CREATE TABLE high_scale_batch_publications ("
            "service_id String, domain String, generation UInt64, batch_id UUID, "
            "publication_state String, manifest_version UInt64"
            ") ENGINE = MergeTree() ORDER BY (service_id, domain, generation, batch_id)"
        )
        db.query(f"INSERT INTO high_scale_batch_publications VALUES ('svc1', 'request', 1, '{b_vis}', 'visible', 1)")
        db.query(
            "CREATE TABLE request_facts_v2 ("
            "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
            "client_ip Nullable(IPv6), custom_fields Map(String, String), "
            "`_cf_req_header_bytes` Nullable(UInt32), `_cf_conn_requests` Nullable(UInt32)"
            ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)"
        )
        ts_b = (b_start + timedelta(minutes=10)).strftime("%Y-%m-%d %H:%M:%S.000")
        ts_w = (w_start + timedelta(minutes=10)).strftime("%Y-%m-%d %H:%M:%S.000")
        db.query(
            "INSERT INTO request_facts_v2 VALUES "
            f"('svc1', '{ts_b}', '{b_vis}', toIPv6('::ffff:198.51.100.7'), map(), 100, 5), "
            f"('svc1', '{ts_w}', '{b_vis}', toIPv6('::ffff:198.51.100.7'), map(), 900, 5), "
            f"('svc1', '{ts_w}', '{b_vis}', toIPv6('::ffff:198.51.100.7'), map(), 900, 5), "
            f"('svc1', '{ts_w}', '{b_vis}', toIPv6('::ffff:198.51.100.7'), map(), 900, 5), "
            f"('svc1', '{ts_b}', '{b_vis}', toIPv6('2001:db8::42'), map(), 100, 5), "
            f"('svc1', '{ts_w}', '{b_vis}', toIPv6('2001:db8::42'), map(), 1200, 5), "
            f"('svc1', '{ts_w}', '{b_vis}', toIPv6('2001:db8::42'), map(), 1200, 5), "
            f"('svc1', '{ts_w}', '{b_vis}', toIPv6('2001:db8::42'), map(), 1200, 5)"
        )
        params = {
            "service_id": "svc1",
            "baseline_start": b_start,
            "window_start": w_start,
            "window_end": now,
            **cand_params,
        }
        bound = {k: f"{v.timestamp():.3f}" if isinstance(v, datetime) else str(v) for k, v in params.items()}
        rewritten = rewrite_materialized_cf(io_sql, params, use_cf=True, table="request_facts_v2")
        rows = json.loads(str(db.query(rewritten, "JSON", params=bound)))["data"]
        assert {r["ip"] for r in rows} == {"198.51.100.7", "2001:db8::42"}


@pytest.mark.no_postgres
@pytest.mark.parametrize("analyzer", [0, 1])
@pytest.mark.parametrize("stride", [1, 2])
def test_r81_beaconing_v2_fused_cand_p_unspec_and_null_ip_and_url_only_branch(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, analyzer: int, stride: int
) -> None:
    from chdb.session import Session

    from backend.high_scale.insights.sql_queries import rewrite_materialized_cf

    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true")
    now = datetime(2026, 12, 30, 12, 0, tzinfo=UTC)
    w_start = now - timedelta(hours=1)
    b_vis = "11111111-1111-1111-1111-111111111111"

    no_url_sql = batches._build_latency_and_url_perf_candidates_fused(
        {"pop_latency_regression"},
        set(),
        filter_clause="",
        window_hours=1.0,
        window_start=w_start,
        window_end=now,
    )
    no_url_branch = no_url_sql.split("SELECT toUInt8(3) AS dim", 1)[1]
    assert "WHERE url IN (" not in no_url_branch
    assert no_url_branch.count("GROUP BY url") == 1
    assert "HAVING count() >= 5 AND w_total >= 5" in no_url_branch

    bcn_sql, _ = batches._build_beaconing(
        {"repeated_patterns", "repeated_patterns_fp"},
        present={"ip", "ua", "ja4"},
        rollup_span=None,
        filter_clause="",
        row_sample_stride=stride,
        window_start=w_start,
        window_end=now,
    )
    assert bcn_sql.count("cand_p AS (") == 1
    assert "cand_ip AS (" not in bcn_sql and "cand_fp AS (" not in bcn_sql

    with Session(path=str(tmp_path / f"r81_bcn_{analyzer}_{stride}")) as db:
        db.query(f"SET session_timezone='UTC'; SET max_threads=1; SET enable_analyzer={analyzer}")
        db.query(
            "CREATE TABLE high_scale_batch_publications ("
            "service_id String, domain String, generation UInt64, batch_id UUID, "
            "publication_state String, manifest_version UInt64"
            ") ENGINE = MergeTree() ORDER BY (service_id, domain, generation, batch_id)"
        )
        db.query(f"INSERT INTO high_scale_batch_publications VALUES ('svc1', 'request', 1, '{b_vis}', 'visible', 1)")
        db.query(
            "CREATE TABLE request_facts_v2 ("
            "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
            "client_ip Nullable(IPv6), custom_fields Map(String, String), "
            "`_cf_ja4` LowCardinality(String), `_cf_ua` String"
            ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)"
        )
        t0 = int((w_start + timedelta(minutes=5)).timestamp())
        # Pick a fingerprint whose cityHash64 % stride == 0 (for stride=1 any works).
        fp_hit = next(
            f"fp_hit_{i}"
            for i in range(50)
            if int(str(db.query(f"SELECT cityHash64('fp_hit_{i}') % {stride}", "TSV")).strip()) == 0
        )
        rows_sql: list[str] = []
        # 15 periodic events every 10s with unspecified IPv6 `::` and empty fp (tests sentinel collision safety).
        for i in range(15):
            ts = datetime.fromtimestamp(t0 + i * 10, UTC).strftime("%Y-%m-%d %H:%M:%S.000")
            rows_sql.append(f"('svc1', '{ts}', '{b_vis}', toIPv6('::'), map(), '', 'Mozilla')")
        # 15 periodic events every 10s with NULL client_ip and matching LowCardinality(String) ja4.
        for i in range(15):
            ts = datetime.fromtimestamp(t0 + 200 + i * 10, UTC).strftime("%Y-%m-%d %H:%M:%S.000")
            rows_sql.append(f"('svc1', '{ts}', '{b_vis}', NULL, map(), '{fp_hit}', 'Mozilla')")
        db.query("INSERT INTO request_facts_v2 VALUES " + ", ".join(rows_sql))

        params = {"service_id": "svc1", "window_start": w_start, "window_end": now}
        bound = {k: f"{v.timestamp():.3f}" if isinstance(v, datetime) else str(v) for k, v in params.items()}
        rewritten = rewrite_materialized_cf(bcn_sql, params, use_cf=True, table="request_facts_v2")
        out = json.loads(str(db.query(rewritten, "JSON", params=bound)))["data"]
        entities = {(int(r["g_ip"]), r["entity"]) for r in out}
        assert (1, fp_hit) in entities
        unspec_bucket = int(str(db.query(f"SELECT cityHash64('::') % {stride}", "TSV")).strip())
        assert ((0, "::") in entities) == (unspec_bucket == 0)


@pytest.mark.no_postgres
def test_r81_evaluator_wires_active_probe_det_ips_on_sampled_v2(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true")
    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: [*ALL_FIELDS, "edge"])
    now = datetime(2026, 12, 30, 12, 0, tzinfo=UTC)
    b_start = now - timedelta(hours=48)

    class _ProbeFakeClient(_BatchFakeClient):
        def __init__(self) -> None:
            super().__init__(with_rollup=False)
            self._http = SimpleNamespace(_transport=object())

        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            marker = re.search(r"/\* insight:(\w+) \*/", sql)
            name = marker.group(1) if marker else ""
            if name == "group_candidates":
                rows = super().execute(sql, params)
                return [
                    *rows,
                    {
                        "_q": "batch_ip_abuse_candidates",
                        "_r": json.dumps({"k": "198.51.100.1", "c_cd": 1, "c_ce": 0, "c_sh": 1, "c_od": 0}),
                    },
                    {
                        "_q": "batch_ip_abuse_candidates",
                        "_r": json.dumps({"k": "198.51.100.2", "c_cd": 0, "c_ce": 0, "c_sh": 1, "c_od": 0}),
                    },
                ]
            if name == "batch_ip_abuse_candidates":
                self.calls.append((sql, params or {}))
                return [
                    {"k": "198.51.100.1", "c_cd": 1, "c_ce": 0, "c_sh": 1, "c_od": 0},
                    {"k": "198.51.100.2", "c_cd": 0, "c_ce": 0, "c_sh": 1, "c_od": 0},
                ]
            if name == "batch_ip_abuse_active_probe":
                self.calls.append((sql, params or {}))
                return [{"c_cd": 1, "cd_ips": ["198.51.100.1"], "c_ce": 0, "ce_ips": []}]
            return super().execute(sql, params)

    evaluator._INSIGHTS_CACHE.clear()
    evaluator._INSIGHTS_TELEMETRY_CACHE.clear()
    evaluator._INSIGHTS_PARTIAL_CACHE.clear()
    evaluator._INSIGHTS_HISTORY_CACHE.clear()
    evaluator._INSIGHTS_COVERAGE_CACHE.clear()
    evaluator._INSIGHTS_LAST_RESULT.clear()
    evaluator._INSIGHTS_REFRESH_FAILURES.clear()
    client = _ProbeFakeClient()
    svc = SimpleNamespace(service_id="svc-r81-probe", client=client)
    req = InsightsRequest(window_size_hrs=24.0, baseline_hours=24.0)
    evaluator.insights_endpoint(svc, req, b_start.isoformat(), now.isoformat(), False)  # type: ignore[arg-type]

    qs = {
        m.group(1): (sql, params)
        for sql, params in client.calls
        if (m := re.search(r"/\* insight:(\w+) \*/", sql)) is not None
    }
    assert "batch_ip_abuse_active_probe" in qs
    assert "batch_ip_abuse" in qs
    probe_sql = qs["batch_ip_abuse_active_probe"][0]
    assert "cd_ips" in probe_sql and "ce_ips" in probe_sql
    assert "url" not in probe_sql
    ia_sql, ia_params = qs["batch_ip_abuse"]
    assert "_in_c_cd" in ia_sql
    assert "cand_c_cd_0" in ia_params
    assert "multiSearchAnyCaseInsensitive(url, [" not in ia_sql
