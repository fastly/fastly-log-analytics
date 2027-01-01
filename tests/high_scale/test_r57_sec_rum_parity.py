"""chDB parity and unit tests for R57 High-Scale /security and /rum optimizations."""

from __future__ import annotations

import json
import re
from collections.abc import Iterator
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any
from unittest.mock import patch
from uuid import UUID, uuid4

import httpx
import pytest

from backend.config import ClickHouseConfig
from backend.core.clickhouse import client as ch
from backend.high_scale import aggregate_query as aq
from backend.high_scale import network as hs_network
from backend.high_scale import rum as hs_rum
from backend.high_scale import security as hs_security
from backend.high_scale.archive import ServingWatermark
from backend.high_scale.ingest_controller import HighScaleService
from tests.high_scale._ch_test_helpers import ALL_FIELDS

pytestmark = pytest.mark.no_postgres

_PARAM_RE = re.compile(r"\{([a-zA-Z_][a-zA-Z0-9_]*):([^}]+)\}")


def _ch_settings() -> ClickHouseConfig:
    return ClickHouseConfig(
        host="localhost",
        port=8123,
        database="analytics",
        user="default",
        password="",
        secure=False,
        pool_max_size=1,
        pool_timeout_s=0.05,
    )


def _format_literal(val: Any, ch_type: str) -> str:
    if isinstance(val, datetime):
        dt = val.astimezone(UTC) if val.tzinfo is not None else val
        if "DateTime64" in ch_type:
            return f"toDateTime64('{dt.strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]}', 3, 'UTC')"
        return f"toDateTime('{dt.strftime('%Y-%m-%d %H:%M:%S')}', 'UTC')"
    if isinstance(val, bool):
        return "1" if val else "0"
    if isinstance(val, (int, float)):
        return str(val)
    escaped = str(val).replace("\\", "\\\\").replace("'", "\\'")
    return f"'{escaped}'"


def _bind_params(sql: str, params: dict[str, Any] | None) -> str:
    if not params:
        return sql
    return _PARAM_RE.sub(lambda m: _format_literal(params[m.group(1)], m.group(2)), sql)


class _ChdbRealClient:
    """chDB wrapper that looks like a real ClickHouse client and records executed SQL."""

    def __init__(self, session: Any, *, enable_analyzer: int = 1) -> None:
        self._db = session
        self._http = SimpleNamespace(_transport=object())
        self._enable_analyzer = enable_analyzer
        self.enable_hourly_rollups = True
        self.calls: list[tuple[str, dict[str, Any]]] = []

    def execute(self, sql: str, params: dict[str, Any] | None = None, **_kwargs: Any) -> list[dict[str, Any]]:
        bound = dict(params or {})
        self.calls.append((sql, bound))
        rendered = _bind_params(sql, bound)
        if "SETTINGS enable_materialized_cte = 1" in rendered:
            raw = str(self._db.query(f"{rendered}, enable_analyzer = {self._enable_analyzer}", "JSON"))
        else:
            raw = str(self._db.query(f"{rendered} SETTINGS enable_analyzer = {self._enable_analyzer}", "JSON"))
        if not raw.strip():
            return []
        return list(json.loads(raw).get("data", []))


def _service(client: Any, sid: str = "svc-r57") -> HighScaleService:
    wm = ServingWatermark(sid, "request", 0, None, None, None, None, None, True)
    return HighScaleService(sid, client, b"r57-test-secret-32-bytes-long-00", wm)


@pytest.fixture(autouse=True)
def _reset_caches(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: ALL_FIELDS)
    monkeypatch.setattr("backend.config.get_ngwaf_workspace_id", lambda _sid: "ws-r57")
    monkeypatch.setattr("backend.core.fos_client.get_asn_names", lambda *_a, **_kw: {})
    monkeypatch.delenv("HIGH_SCALE_AGG_V2_READ", raising=False)
    monkeypatch.delenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", raising=False)
    hs_security._security_memo.cache.clear()
    hs_security._security_memo._telemetry_cache.clear()
    hs_network._window_rows_cache.clear()
    hs_rum._rum_memo.cache.clear()
    hs_rum._rum_probe_memo.cache.clear()


@pytest.mark.parametrize(
    ("domain", "expected_table"),
    [
        ("rum_vitals", "rum_vitals_facts"),
        ("rum_errors", "rum_error_facts"),
        ("security_dimensions", "security_minute_dimensions"),
    ],
)
def test_filter_empty_stale_batches_prunes_rum_and_security_domains(
    monkeypatch: pytest.MonkeyPatch,
    domain: str,
    expected_table: str,
) -> None:
    empty_bid = str(UUID(int=101))
    non_empty_bid = str(UUID(int=102))
    probes: list[tuple[str, dict[str, Any]]] = []

    def _fake_request(_op: str, *, data: dict[str, Any] | None = None, settings: Any = None) -> list[dict[str, Any]]:
        assert data is not None
        probes.append((data["query"], dict(data)))
        return [{"batch_id": non_empty_bid}]

    client = ch.ClickHouseClient(_ch_settings(), transport=httpx.MockTransport(lambda _r: httpx.Response(200)))
    try:
        monkeypatch.setattr(client, "_request", _fake_request)
        pruned = client._filter_empty_stale_batches("svc-r57", domain, {empty_bid: 1, non_empty_bid: 2})
    finally:
        client.close()

    assert len(probes) == 1
    sql, data = probes[0]
    assert f"FROM `{expected_table}` " in sql
    assert "PREWHERE service_id = {service_id:String} AND batch_id IN {batch_ids:Array(UUID)}" in sql
    assert empty_bid in data["param_batch_ids"]
    assert non_empty_bid in data["param_batch_ids"]
    assert pruned == {empty_bid}


@contextmanager
def _isolated_chdb() -> Iterator[Any]:
    chdb_session = pytest.importorskip("chdb.session")
    db_name = f"r57_chdb_{uuid4().hex[:12]}"
    with chdb_session.Session() as db:
        db.query(f"CREATE DATABASE {db_name}")
        db.query(f"USE {db_name}")
        try:
            yield db
        finally:
            db.query(f"DROP DATABASE IF EXISTS {db_name}")


@pytest.mark.parametrize("enable_analyzer", [0, 1])
def test_hourly_rollup_clean_pairs_cte_chdb_parity(enable_analyzer: int) -> None:
    vis = str(UUID(int=1))
    pend = str(UUID(int=2))
    day = datetime(2026, 12, 20, 0, 0, tzinfo=UTC)
    with _isolated_chdb() as db:
        db.query(
            "CREATE TABLE high_scale_batch_publications ("
            "batch_id UUID, service_id String, domain String, generation String, "
            "publication_state String, manifest_version UInt64"
            ") ENGINE = MergeTree ORDER BY tuple()"
        )
        db.query(
            "CREATE TABLE request_aggregates_1h_v2 ("
            "service_id String, bucket_start DateTime64(3, 'UTC'), dimension String, "
            "value String, request_count UInt64, w_request_count Float64 DEFAULT 0, generation UInt64"
            ") ENGINE = MergeTree ORDER BY (service_id, bucket_start)"
        )
        db.query(
            "CREATE TABLE request_aggregates_1h_v2_marker ("
            "service_id String, bucket_start DateTime64(3, 'UTC'), generation UInt64, built_at UInt64"
            ") ENGINE = MergeTree ORDER BY (service_id, bucket_start)"
        )
        db.query(
            "CREATE TABLE request_aggregates_1h_v2_dirty ("
            "service_id String, bucket_start DateTime64(3, 'UTC'), dirty_at UInt64"
            ") ENGINE = MergeTree ORDER BY (service_id, bucket_start)"
        )
        db.query(
            "CREATE TABLE request_aggregates ("
            "service_id String, bucket_start DateTime64(3, 'UTC'), dimension String, "
            "value String, request_count UInt64, w_request_count Float64 DEFAULT 0, "
            "batch_id UUID, publication_state String"
            ") ENGINE = MergeTree ORDER BY (service_id, bucket_start)"
        )
        db.query(
            "INSERT INTO high_scale_batch_publications VALUES "
            f"('{vis}', 'svc-r57', 'request_aggregate', '1', 'visible', 1), "
            f"('{pend}', 'svc-r57', 'request_aggregate', '1', 'pending', 1)"
        )
        db.query(
            "INSERT INTO request_aggregates_1h_v2 (service_id, bucket_start, dimension, value, request_count, generation) VALUES "
            f"('svc-r57', toDateTime64('{day:%Y-%m-%d} 00:00:00', 3, 'UTC'), 'pop', 'A', 10, 1), "
            f"('svc-r57', toDateTime64('{day:%Y-%m-%d} 00:00:00', 3, 'UTC'), 'pop', 'A', 999, 0), "
            f"('svc-r57', toDateTime64('{day:%Y-%m-%d} 01:00:00', 3, 'UTC'), 'pop', 'B', 20, 1), "
            f"('svc-r57', toDateTime64('{day:%Y-%m-%d} 02:00:00', 3, 'UTC'), 'pop', 'A', 30, 1)"
        )
        db.query(
            "INSERT INTO request_aggregates_1h_v2_marker VALUES "
            f"('svc-r57', toDateTime64('{day:%Y-%m-%d} 00:00:00', 3, 'UTC'), 1, 200), "
            f"('svc-r57', toDateTime64('{day:%Y-%m-%d} 01:00:00', 3, 'UTC'), 1, 200), "
            f"('svc-r57', toDateTime64('{day:%Y-%m-%d} 02:00:00', 3, 'UTC'), 1, 200)"
        )
        # Hour 01 is dirty after built_at (falls back); hour 02 is dirty before built_at (stays sealed).
        db.query(
            "INSERT INTO request_aggregates_1h_v2_dirty VALUES "
            f"('svc-r57', toDateTime64('{day:%Y-%m-%d} 01:00:00', 3, 'UTC'), 300), "
            f"('svc-r57', toDateTime64('{day:%Y-%m-%d} 02:00:00', 3, 'UTC'), 100)"
        )
        db.query(
            "INSERT INTO request_aggregates (service_id, bucket_start, dimension, value, request_count, batch_id, publication_state) VALUES "
            f"('svc-r57', toDateTime64('{day:%Y-%m-%d} 01:15:00', 3, 'UTC'), 'pop', 'B', 25, '{vis}', 'visible'), "
            f"('svc-r57', toDateTime64('{day:%Y-%m-%d} 01:20:00', 3, 'UTC'), 'pop', 'A', 500, '{pend}', 'visible'), "
            f"('svc-r57', toDateTime64('{day:%Y-%m-%d} 02:10:00', 3, 'UTC'), 'pop', 'A', 777, '{vis}', 'visible'), "
            f"('svc-r57', toDateTime64('{day:%Y-%m-%d} 03:10:00', 3, 'UTC'), 'pop', 'A', 5, '{vis}', 'visible')"
        )

        params = {
            "service_id": "svc-r57",
            **aq.hourly_rollup_params(day, day + timedelta(hours=3)),
            "end": day + timedelta(hours=3, minutes=30),
        }
        client = _ChdbRealClient(db, enable_analyzer=enable_analyzer)
        inner = aq.hourly_rollup_v2_sql(
            select="value, sum(request_count) AS n", where="dimension='pop'", group_by="value"
        )
        assert inner.startswith("WITH _clean_pairs AS (")
        assert inner.count("request_aggregates_1h_v2_marker") == 1
        assert inner.count("request_aggregates_1h_v2_dirty") == 1

        top_rows = client.execute(inner, params)
        top_totals: dict[str, int] = {}
        for r in top_rows:
            top_totals[r["value"]] = top_totals.get(r["value"], 0) + int(r["n"])
        assert top_totals == {"A": 40, "B": 25}

        with_edge = (
            f"{inner} UNION ALL SELECT value, sum(request_count) AS n FROM request_aggregates "
            "WHERE service_id={service_id:String} AND dimension='pop' "
            "AND bucket_start >= {h_end:DateTime64(3)} AND bucket_start < {end:DateTime64(3)} "
            "AND publication_state='visible' AND batch_id IN ("
            "SELECT batch_id FROM high_scale_batch_publications WHERE service_id={service_id:String} "
            "GROUP BY domain, generation, batch_id HAVING argMax(publication_state, manifest_version) = 'visible') "
            "GROUP BY value"
        )
        wrapped_rows = client.execute(
            f"SELECT value, sum(n) AS total FROM ({with_edge}) GROUP BY value ORDER BY value",
            params,
        )
        assert {r["value"]: int(r["total"]) for r in wrapped_rows} == {"A": 45, "B": 25}


def test_security_prefetches_agg_rollup_and_populates_window_rows_cache(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[str] = []
    start = datetime(2026, 12, 20, 10, 0, tzinfo=UTC)
    end = start + timedelta(hours=1)

    class _Client:
        _http = SimpleNamespace(_transport=object())

        def execute(self, sql: str, _params: dict[str, Any] | None = None, **_kw: Any) -> list[dict[str, Any]]:
            calls.append(sql)
            if "/* hs_network:window_rows */" in sql:
                raise AssertionError("window_rows must not execute when fingerprint_coverage is prefetched")
            if "/* hs_security:security_agg_rollup */" in sql:
                return [
                    {"dimension": "cache", "bucket_ts": 0, "key": "", "cnt": 21_000_000, "cnt2": 0},
                    {"dimension": "tls_ciphers_sha", "bucket_ts": 0, "key": "", "cnt": 10_500_000, "cnt2": 0},
                    {"dimension": "p_type", "bucket_ts": 0, "key": "hosting", "cnt": 7, "cnt2": 0},
                ]
            if "/* hs_security:tls_and_ips */" in sql:
                return [
                    {"kind": "fp", "k": "fp-1", "v1": 2, "v2": 5},
                    {"kind": "ip", "k": "203.0.113.10", "v1": 512, "v2": 0},
                    {"kind": "ov", "k": "", "v1": 0, "v2": 0, "h_b_0": 5, "c_b_0": 4, "unenriched_vb": 0},
                ]
            return []

    client = _Client()
    monkeypatch.setattr("backend.high_scale.aggregate_query.can_use_hourly_rollup", lambda *_a, **_kw: None)
    res = hs_security.security_aggregates(
        _service(client, "svc-r57-prefetch"),
        SimpleNamespace(filters={}, bucket_seconds=3600),
        start.isoformat(),
        end.isoformat(),
        sections={
            "fingerprint_coverage",
            "proxy_dist",
            "tls_fingerprints",
            "top_ips_header",
            "req_size_dist",
            "conn_reuse_dist",
        },
    ).model_dump(by_alias=True)

    assert "/* hs_security:security_agg_rollup */" in calls[0]
    assert not any("/* hs_security:overview_5in1 */" in sql for sql in calls)
    assert not any("/* hs_network:window_rows */" in sql for sql in calls)
    key_info = hs_network._window_rows_cache_key(client, "svc-r57-prefetch", start, end)
    assert key_info is not None
    assert hs_network._window_rows_cache.get(key_info[0]) == 21_000_000.0
    assert res["_approx"] is True
    assert res["_approx_note"] == "Security counts are sampled at 1/20 and scaled."
    assert res["fingerprint_coverage"] == {"tls_ciphers_sha": 0.5}
    assert res["req_size_dist"] == [{"bucket": "0-256B", "count": 100}]
    assert res["conn_reuse_dist"] == [{"bucket": "1 (New)", "count": 80}]


@pytest.mark.parametrize("enable_analyzer", [0, 1])
def test_security_folded_tls_ips_preserves_empty_ip_and_header_rows_chdb_parity(
    monkeypatch: pytest.MonkeyPatch,
    enable_analyzer: int,
) -> None:
    vis = str(UUID(int=10))
    start = datetime(2026, 12, 20, 10, 0, tzinfo=UTC)
    end = start + timedelta(hours=1)
    with _isolated_chdb() as db:
        db.query(
            "CREATE TABLE high_scale_batch_publications ("
            "batch_id UUID, service_id String, domain String, generation String, "
            "publication_state String, manifest_version UInt64"
            ") ENGINE = MergeTree ORDER BY tuple()"
        )
        db.query(
            "CREATE TABLE request_facts ("
            "service_id String, event_timestamp DateTime64(3, 'UTC'), line_ordinal UInt64, "
            "client_ip String, custom_fields Map(String, String), batch_id UUID, publication_state String"
            ") ENGINE = MergeTree ORDER BY (service_id, event_timestamp)"
        )
        db.query(
            f"INSERT INTO high_scale_batch_publications VALUES ('{vis}', 'svc-r57-sec', 'request', '1', 'visible', 1)"
        )
        db.query(
            "INSERT INTO request_facts VALUES "
            f"('svc-r57-sec', toDateTime64('2026-12-20 10:05:00', 3, 'UTC'), 1, '203.0.113.1', "
            f"map('tls_ciphers_sha', 'fp-a', 'tls_cipher', 'TLS_AES_128_GCM_SHA256', 'req_header_bytes', '200', 'conn_requests', '1', 'ngwaf_bot', '', 'waf_sig', ''), '{vis}', 'visible'), "
            f"('svc-r57-sec', toDateTime64('2026-12-20 10:10:00', 3, 'UTC'), 2, '203.0.113.2', "
            f"map('tls_ciphers_sha', 'fp-a', 'tls_cipher', 'TLS_CHACHA20_POLY1305_SHA256', 'req_header_bytes', '600', 'conn_requests', '3', 'ngwaf_bot', '', 'waf_sig', ''), '{vis}', 'visible'), "
            # Empty client_ip with valid conn_requests and unenriched VERIFIED-BOT tag.
            f"('svc-r57-sec', toDateTime64('2026-12-20 10:15:00', 3, 'UTC'), 3, '', "
            f"map('tls_ciphers_sha', 'fp-b', 'tls_cipher', 'TLS_AES_128_GCM_SHA256', 'req_header_bytes', '', 'conn_requests', '2', 'ngwaf_bot', '', 'waf_sig', 'VERIFIED-BOT.search'), '{vis}', 'visible'), "
            # Non-empty IP with non-numeric req_header_bytes and conn_requests=0.
            f"('svc-r57-sec', toDateTime64('2026-12-20 10:20:00', 3, 'UTC'), 4, '203.0.113.3', "
            f"map('tls_ciphers_sha', 'fp-a', 'tls_cipher', 'TLS_AES_128_GCM_SHA256', 'req_header_bytes', 'bad', 'conn_requests', '0', 'ngwaf_bot', '', 'waf_sig', 'VERIFIED-BOT.ai'), '{vis}', 'visible')"
        )

        client = _ChdbRealClient(db, enable_analyzer=enable_analyzer)
        svc = _service(client, "svc-r57-sec")
        scope = hs_security._scope(
            svc, SimpleNamespace(filters={}, bucket_seconds=3600), start.isoformat(), end.isoformat()
        )

        monkeypatch.setattr("backend.high_scale.aggregate_query.can_use_hourly_rollup", lambda *_a, **_kw: None)
        folded = hs_security._sec_combined_tls_ips(
            svc,
            scope,
            False,
            None,
            stride=1,
            breakdown_sections=("tls_fingerprints", "tls_ciphers"),
            fold_overview=True,
            include_unenriched_vb=True,
        )
        tls_sql = client.calls[-1][0]
        dims_ov_sql, ip_branch_sql = tls_sql.split(" UNION ALL ")
        assert dims_ov_sql.count("FROM request_facts PREWHERE") == 1
        assert ip_branch_sql.count("FROM request_facts PREWHERE") == 1
        assert "GROUP BY GROUPING SETS" in dims_ov_sql
        assert "_ip_k" not in dims_ov_sql and "g_ip" not in dims_ov_sql
        assert "SELECT 'ip' AS kind," in ip_branch_sql
        assert "GROUP BY GROUPING SETS" not in ip_branch_sql

        unfolded_tls = hs_security._sec_combined_tls_ips(
            svc,
            scope,
            False,
            None,
            stride=1,
            breakdown_sections=("tls_fingerprints", "tls_ciphers"),
            fold_overview=False,
        )
        unfolded_ov = hs_security._sec_combined_overview(
            svc,
            scope,
            None,
            include_agg_metrics=False,
            include_verified_bots=False,
            include_unenriched_vb=True,
            stride=1,
        )

        assert folded["top_ips_header"] == unfolded_tls["top_ips_header"]
        assert folded["tls_fingerprints"] == unfolded_tls["tls_fingerprints"]
        assert folded["tls_ciphers"] == unfolded_tls["tls_ciphers"]
        assert folded["req_size_dist"] == unfolded_ov["req_size_dist"]
        assert folded["conn_reuse_dist"] == unfolded_ov["conn_reuse_dist"]
        assert folded["_unenriched_vb"] == unfolded_ov["_unenriched_vb"] == 2
        assert sum(b["count"] for b in folded["conn_reuse_dist"]) == 3


def test_rum_rate_probe_is_collapsed_and_memoized(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    calls: list[str] = []

    def _handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
        calls.append(sql)
        if "/* rum_analytics_sample_rate_probe */" in sql:
            return [{"kind": "ttlb"}]
        if "/* rum_analytics_any_data */" in sql:
            return [{"has_data": 1}]
        return []

    class _Client:
        _http = SimpleNamespace(_transport=object())

        def execute(self, sql: str, params: dict[str, Any] | None = None, **_kw: Any) -> list[dict[str, Any]]:
            return _handler(sql, params or {})

    client = _Client()
    svc = _service(client, "svc-r57-rate-memo")
    with patch("backend.repositories.utils.response_shaping.asn.resolve_asn_names_map", return_value={}):
        hs_rum.rum_analytics(svc, "2026-12-20T10:00:00Z", "2026-12-20T12:00:00Z")
        hs_rum._rum_memo.cache.clear()
        hs_rum.rum_analytics(svc, "2026-12-20T10:00:00Z", "2026-12-20T12:00:00Z")

    rate_probes = [sql for sql in calls if "/* rum_analytics_sample_rate_probe */" in sql]
    assert len(rate_probes) == 1
    assert rate_probes[0].count("FROM rum_vitals_facts") == 1
    assert "GROUP BY kind" in rate_probes[0]


@pytest.mark.parametrize("enable_analyzer", [0, 1])
def test_rum_folded_vitals_envs_quantiles_and_probe_rids_chdb_parity(
    monkeypatch: pytest.MonkeyPatch,
    enable_analyzer: int,
) -> None:
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    vis = str(UUID(int=20))
    with _isolated_chdb() as db:
        db.query(
            "CREATE TABLE high_scale_batch_publications ("
            "batch_id UUID, service_id String, domain String, generation String, "
            "publication_state String, manifest_version UInt64"
            ") ENGINE = MergeTree ORDER BY tuple()"
        )
        db.query(
            "CREATE TABLE rum_vitals_facts ("
            "service_id String, event_id UUID, event_timestamp DateTime64(3, 'UTC'), "
            "sample_rate Float64, batch_id UUID, publication_state String, "
            "client_id String, request_event_id Nullable(UUID), req_id String, "
            "metric_name LowCardinality(String), metric_value Float64, metric_rating LowCardinality(String), "
            "pathname String, country LowCardinality(String), browser LowCardinality(String), "
            "os LowCardinality(String), device LowCardinality(String), resource_url String, asn String"
            ") ENGINE = MergeTree ORDER BY (service_id, event_timestamp)"
        )
        db.query(
            "CREATE TABLE rum_error_facts ("
            "service_id String, event_id UUID, event_timestamp DateTime64(3, 'UTC'), "
            "sample_rate Float64, batch_id UUID, publication_state String, "
            "client_id String, request_event_id Nullable(UUID), req_id String, "
            "error_message String, error_file String, pathname String, country LowCardinality(String), "
            "error_line UInt32, error_col UInt32, browser LowCardinality(String), "
            "os LowCardinality(String), device LowCardinality(String)"
            ") ENGINE = MergeTree ORDER BY (service_id, event_timestamp)"
        )
        db.query(
            "CREATE TABLE request_facts ("
            "service_id String, event_timestamp DateTime64(3, 'UTC'), _cf_rid String, "
            "_cf_elapsed String, _cf_asn String, batch_id UUID, publication_state String"
            ") ENGINE = MergeTree ORDER BY (service_id, event_timestamp)"
        )
        db.query(
            "INSERT INTO high_scale_batch_publications VALUES "
            f"('{vis}', 'svc-r57-rum', 'rum_vitals', '1', 'visible', 1), "
            f"('{vis}', 'svc-r57-rum', 'rum_errors', '1', 'visible', 1), "
            f"('{vis}', 'svc-r57-rum', 'request', '1', 'visible', 1)"
        )
        db.query(
            "INSERT INTO rum_vitals_facts VALUES "
            f"('svc-r57-rum', '{UUID(int=1)}', toDateTime64('2026-12-20 10:10:00', 3, 'UTC'), 1.0, '{vis}', 'visible', 'c1', NULL, 'r1', 'lcp', 2000, 'good', '/home', 'US', 'Chrome', 'macOS', 'Desktop', '', '13335'), "
            f"('svc-r57-rum', '{UUID(int=2)}', toDateTime64('2026-12-20 10:20:00', 3, 'UTC'), 1.0, '{vis}', 'visible', 'c2', NULL, 'r2', 'lcp', 4500, 'poor', '/home', 'US', '', 'Linux', 'Mobile', '', '13335'), "
            f"('svc-r57-rum', '{UUID(int=3)}', toDateTime64('2026-12-20 10:25:00', 3, 'UTC'), 1.0, '{vis}', 'visible', 'c1', NULL, 'r1', 'cls', 0.05, 'good', '/home', 'US', 'Chrome', 'macOS', 'Desktop', '', '13335'), "
            f"('svc-r57-rum', '{UUID(int=4)}', toDateTime64('2026-12-20 10:30:00', 3, 'UTC'), 1.0, '{vis}', 'visible', 'c1', NULL, 'r1', 'ttlb', 120, '', '/home', 'US', 'Chrome', 'macOS', 'Desktop', '/api/a', 'AS13335'), "
            f"('svc-r57-rum', '{UUID(int=5)}', toDateTime64('2026-12-20 10:31:00', 3, 'UTC'), 1.0, '{vis}', 'visible', 'c2', NULL, 'r_miss', 'ttlb', 240, '', '/home', 'US', 'Chrome', 'macOS', 'Desktop', '/api/b', '')"
        )
        db.query(
            "INSERT INTO rum_error_facts VALUES "
            f"('svc-r57-rum', '{UUID(int=9)}', toDateTime64('2026-12-20 10:12:00', 3, 'UTC'), 1.0, '{vis}', 'visible', 'c1', NULL, 'r1', 'boom', 'app.js', '/home', 'US', 10, 2, 'Chrome', 'macOS', 'Desktop')"
        )
        db.query(
            "INSERT INTO request_facts VALUES "
            f"('svc-r57-rum', toDateTime64('2026-12-20 10:30:00', 3, 'UTC'), 'r1', '50000', '13335', '{vis}', 'visible')"
        )

        client = _ChdbRealClient(db, enable_analyzer=enable_analyzer)
        svc = _service(client, "svc-r57-rum")
        with patch("backend.repositories.utils.response_shaping.asn.resolve_asn_names_map", return_value={}):
            unfiltered = hs_rum.rum_analytics(svc, "2026-12-20T10:00:00Z", "2026-12-20T11:00:00Z")
        assert not any("/* rum_analytics_vitals */" in sql for sql, _ in client.calls)
        assert not any("/* rum_analytics_environments */" in sql for sql, _ in client.calls)
        ctp_sql = next(sql for sql, _ in client.calls if "/* rum_analytics_counts_trends_pages */" in sql)
        assert ctp_sql.count("FROM rum_vitals_facts") == 1
        assert ctp_sql.count("FROM rum_error_facts") == 1
        assert "vitals_base AS MATERIALIZED" in ctp_sql
        assert ctp_sql.count("lower(metric_name) AS metric_name_l") == 1
        assert "SETTINGS enable_materialized_cte = 1" in ctp_sql
        assert "sample_rate" not in ctp_sql
        assert "GROUP BY bucket_col, metric_name_l" in ctp_sql
        assert "GROUP BY GROUPING SETS ((browser), (os), (device))" in ctp_sql
        assert not any("/* rum_analytics_slowest_rids */" in sql for sql, _ in client.calls)
        slow_sql = next(sql for sql, _ in client.calls if "/* rum_analytics_slowest */" in sql)
        slow_params = next(p for sql, p in client.calls if "/* rum_analytics_slowest */" in sql)
        assert "ttlb_rows AS MATERIALIZED" in slow_sql
        assert slow_sql.count("FROM rum_vitals_facts") == 1
        assert "SETTINGS enable_materialized_cte = 1" in slow_sql
        assert "req_edge_min_bound:DateTime64(3, 'UTC')" in slow_sql
        assert "req_edge_max_bound:DateTime64(3, 'UTC')" in slow_sql
        assert "SELECT req_id FROM ttlb_rows WHERE req_id != ''" in slow_sql
        assert slow_params["req_edge_min_bound"] == datetime(2026, 12, 20, 9, 50, tzinfo=UTC)
        assert slow_params["req_edge_max_bound"] == datetime(2026, 12, 20, 11, 10, tzinfo=UTC)
        assert unfiltered["beacon_count"] == 2
        assert unfiltered["error_count"] == 1
        assert unfiltered["vitals"]["lcp"]["p75"] == 3.88
        assert unfiltered["vitals"]["lcp"]["distribution"] == {"good": 50.0, "poor": 50.0, "needs_improvement": 0.0}
        assert unfiltered["environments"] == {
            "browsers": {"Chrome": 1, "Unknown": 1},
            "os": {"macOS": 1, "Linux": 1},
            "devices": {"Desktop": 1, "Mobile": 1},
        }
        urls = {row["url"]: row for row in unfiltered["slowest_urls"]}
        assert urls["/api/a"]["matched_requests"] == 1
        assert urls["/api/a"]["edge_avg"] == 50.0
        assert urls["/api/a"]["edge_p50"] == 50.0
        assert urls["/api/b"]["matched_requests"] == 0
        assert urls["/api/b"]["edge_avg"] is None
        assert urls["/api/b"]["edge_p50"] is None
        assert unfiltered["slowest_networks"][0]["asn"] == "AS13335"
        assert unfiltered["vitals"]["lcp"]["p75"] == round(
            float(
                client.execute(
                    "SELECT quantileExactInclusive(0.75)(metric_value) AS p75 "
                    "FROM rum_vitals_facts WHERE metric_name = 'lcp'"
                )[0]["p75"]
            )
            / 1000.0,
            2,
        )

        # Filtered run scans rum_vitals_facts ttlb once via ttlb_rows AS MATERIALIZED and excludes r_miss.
        client.calls.clear()
        hs_rum._rum_memo.cache.clear()
        with patch("backend.repositories.utils.response_shaping.asn.resolve_asn_names_map", return_value={}):
            filtered = hs_rum.rum_analytics(
                svc,
                "2026-12-20T10:00:00Z",
                "2026-12-20T11:00:00Z",
                filters={"browser": {"mode": "include", "values": ["Chrome"]}},
            )
        assert not any("/* rum_analytics_slowest_rids */" in sql for sql, _ in client.calls)
        filt_slow = next(sql for sql, _ in client.calls if "/* rum_analytics_slowest */" in sql)
        assert filt_slow.count("FROM rum_vitals_facts") == 1
        assert "ttlb_rows AS MATERIALIZED" in filt_slow
        assert filtered["beacon_count"] == 1
        assert filtered["environments"]["browsers"] == {"Chrome": 1}

        # Varying day-weight 30d path executes cleanly in chDB and captures sample_rids in probe_sql.
        monkeypatch.setattr(hs_rum, "_RUM_EXACT_MAX_ROWS", 1)
        monkeypatch.setattr(hs_rum, "_RUM_WHOLE_DAY_ROWS", 0)
        db.query(
            "INSERT INTO rum_vitals_facts VALUES "
            f"('svc-r57-rum', '{UUID(int=6)}', toDateTime64('2026-12-10 10:10:00', 3, 'UTC'), 1.0, '{vis}', 'visible', 'c3', NULL, 'r3', 'lcp', 1800, 'good', '/other', 'US', 'Safari', 'iOS', 'Mobile', '', '13335')"
        )
        # Ensure at least one ttlb row falls inside the sampled window of 2026-12-20.
        windows = hs_rum._rum_sample_windows(
            hs_rum._rum_sample_stride(20 * 86_400),
            start=datetime(2026, 12, 1, 0, 0, tzinfo=UTC),
            end=datetime(2026, 12, 21, 0, 0, tzinfo=UTC),
        )
        win_ts = datetime.fromtimestamp(windows[-1][0] + 5, UTC).strftime("%Y-%m-%d %H:%M:%S")
        db.query(
            "INSERT INTO rum_vitals_facts VALUES "
            f"('svc-r57-rum', '{UUID(int=7)}', toDateTime64('{win_ts}', 3, 'UTC'), 1.0, '{vis}', 'visible', 'c4', NULL, 'r_win', 'ttlb', 300, '', '/home', 'US', 'Chrome', 'macOS', 'Desktop', '/api/win', '13335'), "
            f"('svc-r57-rum', '{UUID(int=8)}', toDateTime64('{win_ts}', 3, 'UTC'), 1.0, '{vis}', 'visible', 'c4', NULL, 'r_win', 'lcp', 2100, 'good', '/home', 'US', 'Chrome', 'macOS', 'Desktop', '', '13335')"
        )
        db.query(
            "INSERT INTO request_facts VALUES "
            f"('svc-r57-rum', toDateTime64('{win_ts}', 3, 'UTC'), 'r_win', '25000', '13335', '{vis}', 'visible')"
        )
        client.calls.clear()
        hs_rum._rum_memo.cache.clear()
        hs_rum._rum_probe_memo.cache.clear()
        with patch("backend.repositories.utils.response_shaping.asn.resolve_asn_names_map", return_value={}):
            sampled = hs_rum.rum_analytics(svc, "2026-12-01T00:00:00Z", "2026-12-21T00:00:00Z")
        probe_sql = next(sql for sql, _ in client.calls if "/* rum_analytics_sample_probe */" in sql)
        assert "groupUniqArrayIf(501)(req_id," in probe_sql
        assert not any("/* rum_analytics_slowest_rids */" in sql for sql, _ in client.calls)
        assert sampled["slowest_urls"]
        assert sampled["slowest_urls"][0]["url"] == "/api/win"
        assert sampled["slowest_urls"][0]["edge_avg"] == 25.0


@pytest.mark.parametrize("enable_analyzer", [0, 1])
def test_rum_3branch_parity_subsampled_and_req_edge_bounds_chdb(
    monkeypatch: pytest.MonkeyPatch,
    enable_analyzer: int,
) -> None:
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    vis = str(UUID(int=30))
    with _isolated_chdb() as db:
        db.query(
            "CREATE TABLE high_scale_batch_publications ("
            "batch_id UUID, service_id String, domain String, generation String, "
            "publication_state String, manifest_version UInt64"
            ") ENGINE = MergeTree ORDER BY tuple()"
        )
        db.query(
            "CREATE TABLE rum_vitals_facts ("
            "service_id String, event_id UUID, event_timestamp DateTime64(3, 'UTC'), "
            "sample_rate Float64, batch_id UUID, publication_state String, "
            "client_id String, request_event_id Nullable(UUID), req_id String, "
            "metric_name LowCardinality(String), metric_value Float64, metric_rating LowCardinality(String), "
            "pathname String, country LowCardinality(String), browser LowCardinality(String), "
            "os LowCardinality(String), device LowCardinality(String), resource_url String, asn String"
            ") ENGINE = MergeTree ORDER BY (service_id, event_timestamp)"
        )
        db.query(
            "CREATE TABLE rum_error_facts ("
            "service_id String, event_id UUID, event_timestamp DateTime64(3, 'UTC'), "
            "sample_rate Float64, batch_id UUID, publication_state String, "
            "client_id String, request_event_id Nullable(UUID), req_id String, "
            "error_message String, error_file String, pathname String, country LowCardinality(String), "
            "error_line UInt32, error_col UInt32, browser LowCardinality(String), "
            "os LowCardinality(String), device LowCardinality(String)"
            ") ENGINE = MergeTree ORDER BY (service_id, event_timestamp)"
        )
        db.query(
            "CREATE TABLE request_facts ("
            "service_id String, event_timestamp DateTime64(3, 'UTC'), _cf_rid String, "
            "_cf_elapsed String, _cf_asn String, batch_id UUID, publication_state String"
            ") ENGINE = MergeTree ORDER BY (service_id, event_timestamp)"
        )
        db.query(
            "INSERT INTO high_scale_batch_publications VALUES "
            f"('{vis}', 'svc-r17', 'rum_vitals', '1', 'visible', 1), "
            f"('{vis}', 'svc-r17', 'rum_errors', '1', 'visible', 1), "
            f"('{vis}', 'svc-r17', 'request', '1', 'visible', 1)"
        )
        # Unit-weight vitals covering all core web vitals + fid + page_load + interaction + ttlb.
        db.query(
            "INSERT INTO rum_vitals_facts VALUES "
            f"('svc-r17', '{UUID(int=101)}', toDateTime64('2026-12-20 10:10:00', 3, 'UTC'), 1.0, '{vis}', 'visible', 'c1', NULL, 'r1', 'lcp', 2000, 'good', '/p1', 'US', 'Chrome', 'macOS', 'Desktop', '', '13335'), "
            f"('svc-r17', '{UUID(int=102)}', toDateTime64('2026-12-20 10:11:00', 3, 'UTC'), 1.0, '{vis}', 'visible', 'c2', NULL, 'r2', 'lcp', 4500, 'poor', '/p1', 'US', 'Safari', 'iOS', 'Mobile', '', '13335'), "
            f"('svc-r17', '{UUID(int=103)}', toDateTime64('2026-12-20 10:12:00', 3, 'UTC'), 1.0, '{vis}', 'visible', 'c1', NULL, 'r1', 'cls', 0.05, 'good', '/p1', 'US', 'Chrome', 'macOS', 'Desktop', '', '13335'), "
            f"('svc-r17', '{UUID(int=104)}', toDateTime64('2026-12-20 10:13:00', 3, 'UTC'), 1.0, '{vis}', 'visible', 'c1', NULL, 'r1', 'fcp', 900, 'good', '/p1', 'US', 'Chrome', 'macOS', 'Desktop', '', '13335'), "
            f"('svc-r17', '{UUID(int=105)}', toDateTime64('2026-12-20 10:14:00', 3, 'UTC'), 1.0, '{vis}', 'visible', 'c1', NULL, 'r1', 'ttfb', 200, 'good', '/p1', 'US', 'Chrome', 'macOS', 'Desktop', '', '13335'), "
            f"('svc-r17', '{UUID(int=106)}', toDateTime64('2026-12-20 10:15:00', 3, 'UTC'), 1.0, '{vis}', 'visible', 'c1', NULL, 'r1', 'inp', 180, 'good', '/p1', 'US', 'Chrome', 'macOS', 'Desktop', '', '13335'), "
            f"('svc-r17', '{UUID(int=107)}', toDateTime64('2026-12-20 10:16:00', 3, 'UTC'), 1.0, '{vis}', 'visible', 'c1', NULL, 'r1', 'fid', 35.4, '', '/p1', 'US', 'Chrome', 'macOS', 'Desktop', '', '13335'), "
            f"('svc-r17', '{UUID(int=108)}', toDateTime64('2026-12-20 10:17:00', 3, 'UTC'), 1.0, '{vis}', 'visible', 'c1', NULL, 'r1', 'page_load', 1200, '', '/p1', 'US', 'Chrome', 'macOS', 'Desktop', '', '13335'), "
            f"('svc-r17', '{UUID(int=109)}', toDateTime64('2026-12-20 10:18:00', 3, 'UTC'), 1.0, '{vis}', 'visible', 'c3', NULL, 'r3', 'event_click', 10, '', '/p2', 'US', '', 'Linux', 'Desktop', '', '13335'), "
            f"('svc-r17', '{UUID(int=110)}', toDateTime64('2026-12-20 10:30:00', 3, 'UTC'), 1.0, '{vis}', 'visible', 'c1', NULL, 'r_edge', 'ttlb', 150, '', '/p1', 'US', 'Chrome', 'macOS', 'Desktop', '/api/x', 'AS13335')"
        )
        # Error-only pathname and blank env fields must not leak into environments or vitals.
        db.query(
            "INSERT INTO rum_error_facts VALUES "
            f"('svc-r17', '{UUID(int=201)}', toDateTime64('2026-12-20 10:19:00', 3, 'UTC'), 1.0, '{vis}', 'visible', 'c_err', NULL, 'r_err', 'boom', 'app.js', '/err-only', 'US', 5, 1, '', '', '')"
        )
        # r_edge inside the -5m margin (10:27:00) matches; r_edge far outside (01:00:00) is excluded by narrowed bounds.
        db.query(
            "INSERT INTO request_facts VALUES "
            f"('svc-r17', toDateTime64('2026-12-20 10:27:00', 3, 'UTC'), 'r_edge', '40000', '13335', '{vis}', 'visible'), "
            f"('svc-r17', toDateTime64('2026-12-20 01:00:00', 3, 'UTC'), 'r_edge', '9000000', '13335', '{vis}', 'visible')"
        )
        client = _ChdbRealClient(db, enable_analyzer=enable_analyzer)
        svc = _service(client, "svc-r17")
        hs_rum._rum_memo.cache.clear()
        hs_rum._rum_probe_memo.cache.clear()
        with patch("backend.repositories.utils.response_shaping.asn.resolve_asn_names_map", return_value={}):
            res = hs_rum.rum_analytics(svc, "2026-12-20T00:00:00Z", "2026-12-21T00:00:00Z")
        ctp_sql = next(sql for sql, _ in client.calls if "/* rum_analytics_counts_trends_pages */" in sql)
        assert ctp_sql.count("FROM rum_vitals_facts") == 1
        assert ctp_sql.count("FROM rum_error_facts") == 1
        assert "vitals_base AS MATERIALIZED" in ctp_sql
        assert "SETTINGS enable_materialized_cte = 1" in ctp_sql
        assert "sample_rate" not in ctp_sql
        assert "GROUP BY bucket_col, metric_name_l" in ctp_sql
        assert "GROUP BY GROUPING SETS ((browser), (os), (device))" in ctp_sql
        assert res["beacon_count"] == 4
        assert res["pageview_count"] == 2
        assert res["interaction_count"] == 1
        assert res["error_count"] == 1
        assert res["vitals"]["lcp"]["p75"] == 3.88
        assert res["vitals"]["cls"]["p75"] == 0.05
        assert res["vitals"]["fcp"]["p75"] == 0.9
        assert res["vitals"]["ttfb"]["p75"] == 0.2
        assert res["vitals"]["inp"]["p75"] == 180
        assert res["vitals"]["fid"]["p75"] == 35.4
        assert res["vitals"]["fid"]["fcp"] == 0.9
        assert res["vitals"]["fid"]["ttfb"] == 0.2
        assert res["environments"] == {
            "browsers": {"Chrome": 1, "Safari": 1, "Unknown": 1},
            "os": {"macOS": 1, "iOS": 1, "Linux": 1},
            "devices": {"Desktop": 2, "Mobile": 1},
        }
        assert [p["path"] for p in res["worst_pages"]] == ["/p1", "/p2"]
        assert res["slowest_urls"][0]["edge_avg"] == 40.0

        # Empty ttlb window prunes request_facts to 0 rows via ttlb_rows AS MATERIALIZED.
        client.calls.clear()
        hs_rum._rum_memo.cache.clear()
        hs_rum._rum_probe_memo.cache.clear()
        with patch("backend.repositories.utils.response_shaping.asn.resolve_asn_names_map", return_value={}):
            empty_res = hs_rum.rum_analytics(svc, "2026-12-20T00:00:00Z", "2026-12-20T10:25:00Z")
        slow_empty, slow_empty_params = next(
            (sql, p) for sql, p in client.calls if "/* rum_analytics_slowest */" in sql
        )
        assert slow_empty.count("FROM rum_vitals_facts") == 1
        assert "ttlb_rows AS MATERIALIZED" in slow_empty
        rendered_empty = _bind_params(slow_empty, slow_empty_params).replace(
            "SETTINGS enable_materialized_cte = 1",
            f"SETTINGS enable_materialized_cte = 1, enable_analyzer = {enable_analyzer}",
        )
        explain_empty = str(db.query(f"EXPLAIN indexes = 1 {rendered_empty}"))
        req_explain = explain_empty.split("request_facts", 1)[1].split("MaterializingCTE", 1)[0]
        assert (
            "Prewhere filter column:  0" in req_explain
            or "Filter column: 0" in req_explain
            or "Parts: 0/" in req_explain
        )
        assert empty_res["slowest_urls"] == []

        # Sub-sampled session (sample_rate < 1) preserves maxMapIf weighting in 3-branch scan.
        db.query(
            "INSERT INTO rum_vitals_facts VALUES "
            f"('svc-r17', '{UUID(int=301)}', toDateTime64('2026-12-20 10:20:00', 3, 'UTC'), 0.5, '{vis}', 'visible', 'c_sub', NULL, 'r_sub', 'lcp', 3000, 'needs-improvement', '/p1', 'US', 'Edge', 'Windows', 'Desktop', '', '13335')"
        )
        client.calls.clear()
        hs_rum._rum_memo.cache.clear()
        hs_rum._rum_probe_memo.cache.clear()
        with patch("backend.repositories.utils.response_shaping.asn.resolve_asn_names_map", return_value={}):
            sub_res = hs_rum.rum_analytics(svc, "2026-12-20T00:00:00Z", "2026-12-21T00:00:00Z")
        ctp_subs = [sql for sql, _ in client.calls if "/* rum_analytics_counts_trends_pages */" in sql]
        assert len(ctp_subs) == 2
        ctp_sub = next(sql for sql in ctp_subs if "maxMapIf(" in sql)
        assert ctp_sub.count("FROM rum_vitals_facts") == 3
        assert "GROUP BY GROUPING SETS ((bucket_col), (pathname), ())" in ctp_sub
        assert "GROUP BY metric_name_l" in ctp_sub
        assert "GROUP BY GROUPING SETS ((browser), (os), (device))" in ctp_sub
        assert "maxMapIf(" in ctp_sub
        assert sub_res["estimated"] is True
        assert sub_res["beacon_count"] == 6
        assert sub_res["environments"]["browsers"]["Edge"] == 2


@pytest.mark.parametrize("enable_analyzer", [0, 1])
@pytest.mark.parametrize("use_v2", [False, True])
def test_rum_slowest_split_fence_and_hour_prune_chdb_parity(
    monkeypatch: pytest.MonkeyPatch,
    enable_analyzer: int,
    use_v2: bool,
) -> None:
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    if use_v2:
        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
    else:
        monkeypatch.delenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", raising=False)
    vis = str(UUID(int=40))
    pend = str(UUID(int=41))
    req_table = "request_facts_v2" if use_v2 else "request_facts"
    with _isolated_chdb() as db:
        db.query(
            "CREATE TABLE high_scale_batch_publications ("
            "batch_id String, service_id String, domain String, generation String, "
            "publication_state String, manifest_version UInt64"
            ") ENGINE = MergeTree ORDER BY (service_id, domain, generation, batch_id)"
        )
        db.query(
            "CREATE TABLE rum_vitals_facts ("
            "service_id LowCardinality(String), event_id UUID, event_timestamp DateTime64(3, 'UTC'), "
            "sample_rate Float64, batch_id UUID, publication_state Enum8('pending'=1,'visible'=2), "
            "client_id String, request_event_id Nullable(UUID), req_id String, "
            "metric_name LowCardinality(String), metric_value Float64, metric_rating LowCardinality(String), "
            "pathname String, country LowCardinality(String), browser LowCardinality(String), "
            "os LowCardinality(String), device LowCardinality(String), resource_url String, asn LowCardinality(String)"
            ") ENGINE = MergeTree PARTITION BY toYYYYMMDD(event_timestamp) "
            "ORDER BY (service_id, toStartOfHour(event_timestamp), event_timestamp)"
        )
        db.query(
            "CREATE TABLE rum_error_facts ("
            "service_id LowCardinality(String), event_id UUID, event_timestamp DateTime64(3, 'UTC'), "
            "sample_rate Float64, batch_id UUID, publication_state Enum8('pending'=1,'visible'=2), "
            "client_id String, request_event_id Nullable(UUID), req_id String, "
            "error_message String, error_file String, pathname String, country LowCardinality(String), "
            "error_line UInt32, error_col UInt32, browser LowCardinality(String), "
            "os LowCardinality(String), device LowCardinality(String)"
            ") ENGINE = MergeTree PARTITION BY toYYYYMMDD(event_timestamp) "
            "ORDER BY (service_id, toStartOfHour(event_timestamp), event_timestamp)"
        )
        if use_v2:
            db.query(
                "CREATE TABLE request_facts_v2 ("
                "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), "
                "_cf_rid String, _cf_elapsed Nullable(UInt64), _cf_asn Nullable(UInt32), batch_id UUID, "
                "INDEX idx_mat_cf_rid _cf_rid TYPE bloom_filter(0.01) GRANULARITY 4"
                ") ENGINE = MergeTree PARTITION BY toYYYYMMDD(event_timestamp) "
                "ORDER BY (service_id, toStartOfHour(event_timestamp), event_timestamp) "
                "SETTINGS index_granularity = 128"
            )
        else:
            db.query(
                "CREATE TABLE request_facts ("
                "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), "
                "_cf_rid String, _cf_elapsed String, _cf_asn LowCardinality(String), "
                "batch_id UUID, publication_state Enum8('pending'=1,'visible'=2), "
                "INDEX idx_mat_cf_rid _cf_rid TYPE bloom_filter(0.01) GRANULARITY 4"
                ") ENGINE = MergeTree PARTITION BY toYYYYMMDD(event_timestamp) "
                "ORDER BY (service_id, toStartOfHour(event_timestamp), event_timestamp) "
                "SETTINGS index_granularity = 128"
            )
        db.query(
            "INSERT INTO high_scale_batch_publications VALUES "
            f"('{vis}', 'svc-slow', 'rum_vitals', '1', 'visible', 1), "
            f"('{pend}', 'svc-slow', 'rum_vitals', '1', 'pending', 1), "
            f"('{vis}', 'svc-slow', 'rum_errors', '1', 'visible', 1), "
            f"('{vis}', 'svc-slow', 'request', '1', 'visible', 1), "
            f"('{pend}', 'svc-slow', 'request', '1', 'pending', 1)"
        )
        # 30 days of filler request_facts so sparse hour pruning is observable.
        if use_v2:
            db.query(
                "INSERT INTO request_facts_v2 "
                "SELECT 'svc-slow', toDateTime64('2026-11-01 00:00:00', 3, 'UTC') + INTERVAL (number * 432) SECOND, "
                f"concat('fill_', toString(number)), 10000, 64512, '{vis}' FROM numbers(6000)"
            )
            db.query(
                "INSERT INTO request_facts_v2 VALUES "
                f"('svc-slow', toDateTime64('2026-11-05 09:58:00', 3, 'UTC'), 'r_prev_hr', 45000, 13335, '{vis}'), "
                f"('svc-slow', toDateTime64('2026-11-25 11:00:30', 3, 'UTC'), 'r_next_hr', 85000, 15169, '{vis}'), "
                f"('svc-slow', toDateTime64('2026-11-25 10:59:00', 3, 'UTC'), 'r_pend_req', 999000, 99999, '{pend}')"
            )
        else:
            db.query(
                "INSERT INTO request_facts "
                "SELECT 'svc-slow', toDateTime64('2026-11-01 00:00:00', 3, 'UTC') + INTERVAL (number * 432) SECOND, "
                f"concat('fill_', toString(number)), '10000', '64512', '{vis}', 'visible' FROM numbers(6000)"
            )
            db.query(
                "INSERT INTO request_facts VALUES "
                f"('svc-slow', toDateTime64('2026-11-05 09:58:00', 3, 'UTC'), 'r_prev_hr', '45000', '13335', '{vis}', 'visible'), "
                f"('svc-slow', toDateTime64('2026-11-25 11:00:30', 3, 'UTC'), 'r_next_hr', '85000', '15169', '{vis}', 'visible'), "
                f"('svc-slow', toDateTime64('2026-11-25 10:59:00', 3, 'UTC'), 'r_pend_req', '999000', '99999', '{pend}', 'visible')"
            )
        # Cross-hour boundary matches, blank-ASN backfill, empty req_id, and unpublished ttlb row.
        db.query(
            "INSERT INTO rum_vitals_facts VALUES "
            f"('svc-slow', '{UUID(int=401)}', toDateTime64('2026-11-05 10:02:00', 3, 'UTC'), 1.0, '{vis}', 'visible', 'c1', NULL, 'r_prev_hr', 'ttlb', 120, '', '/p', 'US', 'Chrome', 'macOS', 'Desktop', '/api/prev', ''), "
            f"('svc-slow', '{UUID(int=402)}', toDateTime64('2026-11-25 10:59:00', 3, 'UTC'), 1.0, '{vis}', 'visible', 'c1', NULL, 'r_next_hr', 'ttlb', 240, '', '/p', 'US', 'Chrome', 'macOS', 'Desktop', '/api/next', ''), "
            f"('svc-slow', '{UUID(int=403)}', toDateTime64('2026-11-15 12:00:00', 3, 'UTC'), 1.0, '{vis}', 'visible', 'c1', NULL, '', 'ttlb', 300, '', '/p', 'US', 'Chrome', 'macOS', 'Desktop', '/api/no-rid', 'AS13335'), "
            f"('svc-slow', '{UUID(int=404)}', toDateTime64('2026-11-25 10:59:00', 3, 'UTC'), 1.0, '{vis}', 'visible', 'c1', NULL, 'r_pend_req', 'ttlb', 500, '', '/p', 'US', 'Chrome', 'macOS', 'Desktop', '/api/pend-req', ''), "
            f"('svc-slow', '{UUID(int=405)}', toDateTime64('2026-11-20 12:00:00', 3, 'UTC'), 1.0, '{pend}', 'visible', 'c1', NULL, 'r_pend_v', 'ttlb', 700, '', '/p', 'US', 'Chrome', 'macOS', 'Desktop', '/api/pend-v', 'AS9999')"
        )
        client = _ChdbRealClient(db, enable_analyzer=enable_analyzer)
        svc = _service(client, "svc-slow")
        with patch("backend.repositories.utils.response_shaping.asn.resolve_asn_names_map", return_value={}):
            res = hs_rum.rum_analytics(svc, "2026-11-01T00:00:00Z", "2026-12-01T00:00:00Z")

        slow_sql, slow_params = next((sql, p) for sql, p in client.calls if "/* rum_analytics_slowest */" in sql)
        req_part = slow_sql.split(f"FROM {req_table} PREWHERE ", 1)[1].split("GROUP BY _cf_rid", 1)[0]
        req_pre, req_where_tail = req_part.split(" WHERE batch_id IN (", 1)
        req_where = "batch_id IN (" + req_where_tail
        assert "batch_id IN (" not in req_pre
        assert "batch_id IN (" in req_where
        assert "toStartOfHour(event_timestamp) IN (" in req_pre
        vit_part = slow_sql.split("FROM rum_vitals_facts PREWHERE ", 1)[1].split("), req_edge AS", 1)[0]
        vit_pre, vit_where_tail = vit_part.split(" WHERE batch_id IN (", 1)
        vit_where = "batch_id IN (" + vit_where_tail
        assert "batch_id IN (" not in vit_pre
        assert "batch_id IN (" in vit_where

        rendered_new = _bind_params(slow_sql, slow_params)
        new_rows = list(
            json.loads(str(db.query(f"{rendered_new}, enable_analyzer = {enable_analyzer}", "JSON")))["data"]
        )
        # Reconstruct legacy SQL (batch_fence inside PREWHERE, no toStartOfHour PK filter) and verify row-for-row parity.
        vit_fence = vit_where.strip()
        req_fence = req_where.strip()
        req_pre_no_hour = req_pre.replace(hs_rum._REQ_EDGE_HOUR_PRUNE_SQL, "")
        assert req_pre_no_hour != req_pre
        legacy_unrendered = slow_sql.replace(
            f"FROM rum_vitals_facts PREWHERE {vit_pre} WHERE {vit_where}",
            f"FROM rum_vitals_facts PREWHERE {vit_pre} AND {vit_fence}",
            1,
        ).replace(
            f"FROM {req_table} PREWHERE {req_pre} WHERE {req_where}",
            f"FROM {req_table} PREWHERE {req_pre_no_hour} AND {req_fence}",
            1,
        )
        assert legacy_unrendered != slow_sql
        assert "toStartOfHour(event_timestamp) IN (" not in legacy_unrendered
        assert legacy_unrendered.count(vit_fence) == 1
        assert legacy_unrendered.count(req_fence) == 1
        legacy_sql = _bind_params(legacy_unrendered, slow_params)
        legacy_rows = list(
            json.loads(str(db.query(f"{legacy_sql}, enable_analyzer = {enable_analyzer}", "JSON")))["data"]
        )
        assert new_rows == legacy_rows

        explain = str(db.query(f"EXPLAIN indexes = 1 {rendered_new}, enable_analyzer = {enable_analyzer}"))
        req_explain = explain.split(req_table, 1)[1]
        parts_match = re.search(r"Parts: (\d+)/(\d+)", req_explain)
        assert parts_match is not None
        assert int(parts_match.group(1)) <= 4 and int(parts_match.group(2)) >= 30
        assert "Filter column: batch_id IN" in explain

        urls = {row["url"]: row for row in res["slowest_urls"]}
        assert set(urls) == {"/api/prev", "/api/next", "/api/no-rid", "/api/pend-req"}
        assert urls["/api/prev"]["edge_avg"] == 45.0
        assert urls["/api/next"]["edge_avg"] == 85.0
        assert urls["/api/no-rid"]["matched_requests"] == 0
        assert urls["/api/pend-req"]["matched_requests"] == 0
        asns = {row["asn"] for row in res["slowest_networks"]}
        assert asns == {"AS13335", "AS15169"}
