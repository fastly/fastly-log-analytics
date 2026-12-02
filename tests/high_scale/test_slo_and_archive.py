from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from backend.config import ClickHouseConfig
from backend.core.clickhouse import ClickHouseClient
from backend.high_scale.alerts import evaluate_slo_burn_alert
from backend.high_scale.query import query_endpoint
from backend.models.analytics import QueryRequest
from backend.models.common.bootstrap_alerts import Alert

pytestmark = pytest.mark.no_postgres


def test_slo_burn_mv_sql_schema_conventions():
    sql = (Path(__file__).resolve().parents[2] / "backend/high_scale/sql/slo_burn_mv.sql").read_text("utf-8")
    assert "{schema}." not in sql
    assert "FROM request_facts" in sql
    assert "publication_state = 'visible'" in sql
    assert "slo_burn_5m" in sql
    assert "slo_burn_hourly" in sql


def test_slo_burn_alert_eval_dict_rows_and_thresholds():
    mock_client = MagicMock()
    # Below fast/slow burn thresholds
    mock_client.execute.side_effect = [
        [{"req_5m": 500, "err_rate_5m": 0.001, "req_30m": 1500, "err_rate_30m": 0.001}],
        [{"req_1h": 3000, "err_rate_1h": 0.001, "req_6h": 15000, "err_rate_6h": 0.001}],
    ]
    alert = {
        "service_id": "test_svc",
        "name": "SLO 99.9",
        "alert_type": "slo_burn",
        "webhook_url": "https://hooks.example.com/1",
        "config": {"slo_objective": 0.999, "min_requests": 100},
    }
    triggered, url, payload, _ = evaluate_slo_burn_alert("test_svc", alert, mock_client, "Test Service")
    assert triggered is False
    assert url is None
    assert payload is None

    # Below min_requests floor should not fire even at 100% error rate
    mock_client.execute.side_effect = [
        [{"req_5m": 5, "err_rate_5m": 1.0, "req_30m": 10, "err_rate_30m": 1.0}],
        [{"req_1h": 20, "err_rate_1h": 1.0, "req_6h": 50, "err_rate_6h": 1.0}],
    ]
    triggered, _, _, _ = evaluate_slo_burn_alert("test_svc", alert, mock_client, "Test Service")
    assert triggered is False

    # Fast burn (14.4x of 0.001 = 0.0144) fires with webhook payload
    mock_client.execute.side_effect = [
        [{"req_5m": 500, "err_rate_5m": 0.02, "req_30m": 2000, "err_rate_30m": 0.02}],
        [{"req_1h": 4000, "err_rate_1h": 0.02, "req_6h": 20000, "err_rate_6h": 0.002}],
    ]
    triggered, url, payload, ts = evaluate_slo_burn_alert("test_svc", alert, mock_client, "Test Service")
    assert triggered is True
    assert url == "https://hooks.example.com/1"
    assert payload is not None and "Fast Burn" in payload["text"]
    assert ts is not None


def test_archive_view_cte_passes_params_not_settings_and_redacts_ips(monkeypatch):
    monkeypatch.delenv("METADATA_DSN", raising=False)
    captured: dict = {}
    client = ClickHouseClient(
        ClickHouseConfig(host="localhost", port=8123, database="default", user="default", password="")
    )

    def _fake_request(operation, *, data=None, settings=None, content=None):
        del operation, content
        captured["sql"] = (data or {}).get("query", "")
        captured["params"] = {k.removeprefix("param_"): v for k, v in (data or {}).items() if k.startswith("param_")}
        captured["settings"] = settings or {}
        return [{"url": "/index.html", "client_ip": "[redacted]"}]

    monkeypatch.setattr(client, "_request", _fake_request)
    monkeypatch.setattr(
        "backend.core.fos_client.get_source_for_service",
        lambda sid: {
            "endpoint": "shield.global.ssl.fastly.net",
            "fos_native_endpoint": "us-east-1.object.fastlystorage.app",
            "bucket": "my-fos-bucket",
            "prefix": "tenant-a",
            "access_key_id": "AK_TEST",
            "secret_access_key": "SK_SUPER_SECRET_VALUE",
        },
    )
    service = MagicMock()
    service.service_id = "svc123456789012345678"
    service.client = client

    res = query_endpoint(
        service,
        QueryRequest(sql="SELECT url, client_ip FROM fla_cv_archive LIMIT 5"),
        "2026-12-01T00:00:00Z",
        "2026-12-02T00:00:00Z",
        mask_ips=True,
    )
    assert res["row_count"] == 1
    assert "archive_logs" in captured["sql"]
    assert "fla_cv_archive" in captured["sql"]
    assert (
        "REPLACE('[redacted]' AS client_ip, '[redacted]' AS ip, '[redacted]' AS oip, '[redacted]' AS raw_json)"
        in captured["sql"]
    )
    assert "parseDateTime64BestEffortOrNull(timestamp, 3, 'UTC') AS event_timestamp" in captured["sql"]
    assert "parseDateTime64BestEffortOrNull(timestamp, 3, 'UTC') >= {archive_start:DateTime64(3)}" in captured["sql"]
    assert "parseDateTime64BestEffortOrNull(timestamp, 3, 'UTC') <= {archive_end:DateTime64(3)}" in captured["sql"]
    assert "archive_start" in captured["params"] and "archive_end" in captured["params"]
    assert "SK_SUPER_SECRET_VALUE" not in captured["sql"]
    assert captured["params"]["archive_url"].startswith("https://us-east-1.object.fastlystorage.app/")
    assert "shield.global.ssl.fastly.net" not in captured["params"]["archive_url"]
    assert "service_id Nullable(String)" in captured["params"]["archive_structure"]
    assert "ip Nullable(String)" in captured["params"]["archive_structure"]
    assert "client_ip Nullable(String)" in captured["params"]["archive_structure"]
    assert "oip Nullable(String)" in captured["params"]["archive_structure"]
    assert "raw_json Nullable(String)" in captured["params"]["archive_structure"]
    assert "cmcd Nullable" not in captured["params"]["archive_structure"]
    assert "custom_fields" not in captured["params"]["archive_structure"]
    assert captured["params"]["tenant_service_id"] == "svc123456789012345678"
    assert captured["params"]["archive_secret_key"] == "SK_SUPER_SECRET_VALUE"
    assert captured["settings"]["schema_inference_mode"] == "union"
    assert "archive_url" not in captured["settings"]
    assert "archive_secret_key" not in captured["settings"]


def test_archive_view_requires_configured_source(monkeypatch):
    monkeypatch.setattr("backend.core.fos_client.get_source_for_service", lambda sid: None)
    service = MagicMock()
    service.service_id = "svc123456789012345678"
    service.client = MagicMock()
    with pytest.raises(PermissionError, match="Archive source not configured"):
        query_endpoint(service, QueryRequest(sql="SELECT url FROM archive_logs LIMIT 5"), None, None, mask_ips=False)


def test_query_endpoint_detects_mv_acceleration_from_explain():
    class _FakeClient:
        _table_filters_verified = True

        def execute(self, sql, params=None, settings=None, rewrite_cf=True):
            if sql.startswith("EXPLAIN "):
                return [{"explain": "Expression (Projection)\nReadFromMergeTree (request_insight_hourly)"}]
            return [{"url": "/a", "cnt": 10}]

    service = MagicMock()
    service.service_id = "svc123456789012345678"
    service.client = _FakeClient()

    res = query_endpoint(
        service,
        QueryRequest(sql="SELECT url, count() AS cnt FROM logs GROUP BY url LIMIT 10", explain=True),
        None,
        None,
        mask_ips=False,
    )
    assert res["accelerated"] is True
    assert res["acceleration_source"] == "request_insight_hourly"
    assert "request_insight_hourly" in res["explain_plan"]


def test_archive_view_sql_filters_request_domain():
    sql = (Path(__file__).resolve().parents[2] / "backend/high_scale/sql/archive_view.sql").read_text("utf-8")
    assert "AND domain = 'request'" in sql


def test_masked_analyst_cannot_query_archive_logs(monkeypatch):
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from backend.routers.query import router as query_router

    hs_service = SimpleNamespace(service_id="svc123", client=MagicMock())
    app = FastAPI()
    app.include_router(query_router)

    @app.middleware("http")
    async def _inject_ctx(request, call_next):
        request.state.analyst_session = SimpleNamespace(
            session_id="sess-masked",
            role="analyst_masked",
            service_ids=["svc123"],
            pii_policy={"mask_ips": True},
            query_start_time=None,
            query_end_time=None,
            query_window_hours=None,
        )
        return await call_next(request)

    monkeypatch.setattr("backend.core.request_context.get_service_id", lambda *_a, **_kw: "svc123")
    monkeypatch.setattr("backend.core.request_context.require_service_access", lambda *_a, **_kw: "svc123")
    monkeypatch.setattr(
        "backend.core.request_context.get_source", lambda *_a, **_kw: {"name": "svc123", "service_id": "svc123"}
    )
    monkeypatch.setattr("backend.config.load_config", lambda sid: {"name": sid, "service_id": sid})
    monkeypatch.setattr(
        "backend.high_scale.ingest_controller.get_high_scale_service_registry",
        lambda: SimpleNamespace(resolve=lambda _sid: hs_service),
    )

    c = TestClient(app)
    r = c.post("/api/query?service=svc123", json={"sql": "SELECT url FROM archive_logs LIMIT 5"})
    assert r.status_code == 403
    assert r.json()["detail"]["error"] == "console_unavailable_for_analysts"


def test_archive_view_uses_high_scale_archive_prefix_union_and_handles_empty_s3(monkeypatch):
    monkeypatch.delenv("METADATA_DSN", raising=False)
    captured: dict = {}

    class _FakeClient:
        def execute(self, sql, params=None, settings=None, rewrite_cf=True):
            captured["params"] = params
            captured["settings"] = settings
            return [{"url": "/a"}]

    monkeypatch.setenv("HIGH_SCALE_ARCHIVE_PREFIX", "custom-prefix/arc")
    monkeypatch.setattr(
        "backend.core.fos_client.get_source_for_service",
        lambda sid: {
            "endpoint": "us-east-1.object.fastlystorage.app",
            "bucket": "my-fos-bucket",
            "prefix": "ignored-raw-prefix",
            "access_key_id": "AK_TEST",
            "secret_access_key": "SK_TEST",
        },
    )
    service = MagicMock()
    service.service_id = "svc123456789012345678"
    service.client = _FakeClient()

    res = query_endpoint(service, QueryRequest(sql="SELECT url FROM archive_logs LIMIT 5"), None, None, mask_ips=False)
    assert res["row_count"] == 1
    assert (
        captured["params"]["archive_url"]
        == "https://us-east-1.object.fastlystorage.app/my-fos-bucket/custom-prefix/arc/archive/*.parquet"
    )
    assert captured["settings"]["schema_inference_mode"] == "union"

    class _EmptyArchiveClient:
        def execute(self, sql, params=None, settings=None, rewrite_cf=True):
            raise RuntimeError(
                "Code: 636. DB::Exception: Cannot extract table structure from Parquet format file. (CANNOT_EXTRACT_TABLE_STRUCTURE)"
            )

    service.client = _EmptyArchiveClient()
    empty_res = query_endpoint(
        service, QueryRequest(sql="SELECT url FROM archive_logs LIMIT 5"), None, None, mask_ips=False
    )
    assert empty_res["columns"] == []
    assert empty_res["data"] == []
    assert empty_res["total_rows"] == 0


def test_clickhouse_client_rejects_invalid_schema_inference_mode():
    client = ClickHouseClient(
        ClickHouseConfig(host="localhost", port=8123, database="default", user="default", password="")
    )
    with pytest.raises(ValueError, match="schema_inference_mode"):
        client.execute("SELECT 1", settings={"schema_inference_mode": "bogus"})


def test_archive_view_scopes_url_to_postgres_manifests_and_short_circuits_empty(monkeypatch):
    from backend.high_scale import query as hs_query

    captured: dict = {}
    client = ClickHouseClient(
        ClickHouseConfig(host="localhost", port=8123, database="default", user="default", password="")
    )

    def _fake_request(operation, *, data=None, settings=None, content=None):
        del operation, content, settings
        captured["calls"] = captured.get("calls", 0) + 1
        captured["sql"] = (data or {}).get("query", "")
        captured["params"] = {k.removeprefix("param_"): v for k, v in (data or {}).items() if k.startswith("param_")}
        return [{"url": "/a", "client_ip": "1.2.3.4"}]

    monkeypatch.setattr(client, "_request", _fake_request)
    monkeypatch.setattr(
        "backend.core.fos_client.get_source_for_service",
        lambda sid: {
            "endpoint": "us-east-1.object.fastlystorage.app",
            "bucket": "my-fos-bucket",
            "access_key_id": "AK_TEST",
            "secret_access_key": "SK_TEST",
        },
    )
    service = MagicMock()
    service.service_id = "svc123456789012345678"
    service.client = client

    monkeypatch.setattr(
        hs_query,
        "_resolve_archive_manifest_ids",
        lambda sid, start, end: ("abcd1234ef567890", "9988776655443322"),
    )
    res_multi = query_endpoint(
        service, QueryRequest(sql="SELECT url, client_ip FROM archive_logs LIMIT 5"), None, None, mask_ips=False
    )
    assert res_multi["row_count"] == 1
    assert (
        captured["params"]["archive_url"]
        == "https://us-east-1.object.fastlystorage.app/my-fos-bucket/high-scale/archive/archive/{abcd1234ef567890,9988776655443322}.parquet"
    )
    assert "REPLACE(coalesce(nullIf(client_ip, ''), ip) AS client_ip)" in captured["sql"]

    monkeypatch.setattr(hs_query, "_resolve_archive_manifest_ids", lambda sid, start, end: ("abcd1234ef567890",))
    query_endpoint(service, QueryRequest(sql="SELECT url FROM archive_logs LIMIT 5"), None, None, mask_ips=False)
    assert (
        captured["params"]["archive_url"]
        == "https://us-east-1.object.fastlystorage.app/my-fos-bucket/high-scale/archive/archive/abcd1234ef567890.parquet"
    )

    many_stems = tuple(f"m{i:04d}" for i in range(hs_query._ARCHIVE_MAX_MANIFESTS + 1))
    monkeypatch.setattr(hs_query, "_resolve_archive_manifest_ids", lambda sid, start, end: many_stems)
    res_truncated = query_endpoint(
        service, QueryRequest(sql="SELECT url FROM archive_logs LIMIT 5"), None, None, mask_ips=False
    )
    assert res_truncated["truncated"] is True
    assert res_truncated["total_rows"] == -1
    assert f"m{hs_query._ARCHIVE_MAX_MANIFESTS:04d}" not in captured["params"]["archive_url"]

    assert hs_query._sanitize_archive_manifest_stem("abcd1234ef567890") == "abcd1234ef567890"
    for unsafe in ("../secret", "a,b", "{a}", "foo/bar", "a*b", ""):
        assert hs_query._sanitize_archive_manifest_stem(unsafe) is None

    calls_before = captured["calls"]
    monkeypatch.setattr(hs_query, "_resolve_archive_manifest_ids", lambda sid, start, end: ())
    for explain_flag in (False, True):
        res_empty = query_endpoint(
            service,
            QueryRequest(sql="SELECT url FROM archive_logs LIMIT 5", explain=explain_flag),
            None,
            None,
            mask_ips=False,
        )
        assert res_empty["columns"] == []
        assert res_empty["data"] == []
        assert res_empty["total_rows"] == 0
    assert captured["calls"] == calls_before

    def _boom_request(operation, *, data=None, settings=None, content=None):
        del operation, data, settings, content
        raise RuntimeError("S3 authentication denied (HTTP 401)")

    monkeypatch.setattr(client, "_request", _boom_request)
    monkeypatch.setattr(hs_query, "_resolve_archive_manifest_ids", lambda sid, start, end: ("abcd1234ef567890",))
    with pytest.raises(RuntimeError, match="401"):
        query_endpoint(service, QueryRequest(sql="SELECT url FROM archive_logs LIMIT 5"), None, None, mask_ips=False)


def test_resolve_archive_manifest_ids_queries_postgres_and_filters_stems(monkeypatch):
    from backend.high_scale import query as hs_query

    monkeypatch.delenv("METADATA_DSN", raising=False)
    assert hs_query._resolve_archive_manifest_ids("svc1", None, None) is None

    recorded: dict = {}

    class _FakeCursor:
        def fetchall(self):
            return [
                ("m1", "s3://archive/stem_one.parquet"),
                ("m1_dup", "s3://archive/stem_one.parquet"),
                ("fallback_manifest_id", "s3://bucket/prefixed/stem_two.parquet"),
                ("../evil", "s3://archive/../evil.parquet"),
                ("bad{brace", "s3://archive/bad{brace.parquet"),
                ("m_last", "s3://archive/stem_three.parquet"),
            ]

    class _FakeConn:
        def __enter__(self):
            return self

        def __exit__(self, *args):
            return False

        def execute(self, sql, params):
            recorded["sql"] = sql
            recorded["params"] = list(params)
            return _FakeCursor()

    class _FakePool:
        def connection(self):
            return _FakeConn()

    monkeypatch.setenv("METADATA_DSN", "postgresql://unused/test")
    monkeypatch.setattr("backend.core.metadata.base.get_pg_pool", lambda: _FakePool())

    naive_start = datetime(2026, 12, 1, 10, 0, 0)
    naive_end = datetime(2026, 12, 1, 12, 0, 0)
    stems = hs_query._resolve_archive_manifest_ids("svc1", naive_start, naive_end)

    assert stems == ("stem_one", "fallback_manifest_id", "stem_three")
    assert "service_id = %s" in recorded["sql"]
    assert "domain = 'request'" in recorded["sql"]
    assert "archive_expired_at IS NULL" in recorded["sql"]
    assert "state <> 'artifact_uploading'" in recorded["sql"]
    assert "LIMIT %s" in recorded["sql"]
    assert recorded["params"][0] == "svc1"
    assert recorded["params"][1] == datetime(2026, 12, 1, 9, 45, 0, tzinfo=UTC)
    assert recorded["params"][2] == datetime(2026, 12, 1, 12, 15, 0, tzinfo=UTC)
    assert recorded["params"][3] == hs_query._ARCHIVE_MAX_MANIFESTS + 1


def test_slo_mv_tables_allowed_and_enforce_additional_table_filters():
    captured: dict = {}

    class _FakeClient:
        def execute(self, sql, params=None, settings=None, rewrite_cf=True):
            if "FROM system.one" in sql:
                assert "additional_table_filters" in (settings or {})
                return [{"n": 0}]
            captured["sql"] = sql
            captured["settings"] = settings
            return [{"window_start": "2026-12-01T00:00:00Z", "total_requests": 100, "error_requests": 5}]

    service = MagicMock()
    service.service_id = "svc123456789012345678"
    service.client = _FakeClient()

    res = query_endpoint(
        service,
        QueryRequest(sql="SELECT window_start, total_requests, error_requests FROM slo_burn_5m LIMIT 10"),
        "2026-12-01T00:00:00Z",
        "2026-12-01T01:00:00Z",
        mask_ips=False,
    )
    assert res["row_count"] == 1
    assert res["accelerated"] is True
    assert res["acceleration_source"] == "slo_burn_5m"
    atf = captured["settings"]["additional_table_filters"]
    assert "slo_burn_5m" in atf
    assert r"service_id = \'svc123456789012345678\'" in atf
    assert "window_start >=" in atf and "window_start <=" in atf


def test_slo_burn_alert_cooldown_and_unconditional_payload():
    mock_client = MagicMock()
    mock_client.execute.side_effect = [
        [{"req_5m": 500, "err_rate_5m": 0.05, "req_30m": 2000, "err_rate_30m": 0.05}],
        [{"req_1h": 4000, "err_rate_1h": 0.05, "req_6h": 20000, "err_rate_6h": 0.002}],
    ]
    alert_no_wh = {
        "service_id": "test_svc",
        "name": "SLO 99.9 Channels",
        "alert_type": "slo_burn",
        "webhook_url": None,
        "config": {"slo_objective": 0.999, "min_requests": 100},
    }
    trig, url, payload, _ = evaluate_slo_burn_alert("test_svc", alert_no_wh, mock_client, "Test Service")
    assert trig is True
    assert url is None
    assert payload is not None and "Fast Burn" in payload["text"]

    # Within 1h cooldown -> suppressed without querying ClickHouse
    mock_client.reset_mock()
    mock_client.execute.side_effect = AssertionError("ClickHouse should not be queried during cooldown")
    alert_cooldown = {
        **alert_no_wh,
        "last_triggered_at": (datetime.now(UTC) - timedelta(minutes=15)).isoformat(),
    }
    trig_cd, url_cd, payload_cd, ts_cd = evaluate_slo_burn_alert(
        "test_svc", alert_cooldown, mock_client, "Test Service"
    )
    assert (trig_cd, url_cd, payload_cd, ts_cd) == (False, None, None, None)
    mock_client.execute.assert_not_called()


def test_slo_alert_model_validation():
    ok = Alert(
        service_id="svc-1",
        name="SLO",
        alert_type="slo_burn",
        config={"slo_objective": 0.999, "min_requests": 50},
    )
    assert ok.metric == "5xx_rate" and ok.operator == ">"
    with pytest.raises(ValueError, match="slo_objective"):
        Alert(service_id="svc-1", name="Bad", alert_type="slo_burn", config={"slo_objective": 1.0, "min_requests": 10})
    with pytest.raises(ValueError, match="min_requests"):
        Alert(service_id="svc-1", name="Bad", alert_type="slo_burn", config={"slo_objective": 0.99, "min_requests": 0})


def test_analyst_auxiliary_query_routes_through_high_scale_client_and_masks_ips(monkeypatch):
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from backend.routers.query import router as query_router

    captured: dict = {}

    class _FakeClient:
        def execute(self, sql, params=None, settings=None, rewrite_cf=True):
            if "FROM system.one" in sql:
                return [{"n": 0}]
            captured["sql"] = sql
            return [{"window_start": "2026-12-01T00:00:00Z", "total_requests": 10, "error_requests": 1}]

    hs_service = SimpleNamespace(service_id="svc123", client=_FakeClient())
    app = FastAPI()
    app.include_router(query_router)

    @app.middleware("http")
    async def _inject_ctx(request, call_next):
        request.state.analyst_session = SimpleNamespace(
            session_id="sess-1",
            role="analyst_masked",
            service_ids=["svc123"],
            pii_policy={"mask_ips": True},
            query_start_time=None,
            query_end_time=None,
            query_window_hours=None,
        )
        return await call_next(request)

    monkeypatch.setattr(
        "backend.core.request_context.get_service_id",
        lambda *_a, **_kw: "svc123",
    )
    monkeypatch.setattr(
        "backend.core.request_context.require_service_access",
        lambda *_a, **_kw: "svc123",
    )
    monkeypatch.setattr(
        "backend.core.request_context.get_source",
        lambda *_a, **_kw: {"name": "svc123", "service_id": "svc123"},
    )
    monkeypatch.setattr(
        "backend.config.load_config",
        lambda sid: {"name": sid, "service_id": sid},
    )
    monkeypatch.setattr(
        "backend.core.fos_client.get_source_for_service",
        lambda sid: {"name": sid, "service_id": sid},
    )
    monkeypatch.setattr(
        "backend.high_scale.ingest_controller.get_high_scale_service_registry",
        lambda: SimpleNamespace(resolve=lambda _sid: hs_service),
    )

    c = TestClient(app)
    r = c.post(
        "/api/query?service=svc123", json={"sql": "SELECT window_start, total_requests FROM slo_burn_5m LIMIT 5"}
    )
    assert r.status_code == 200, r.text
    assert r.json()["row_count"] == 1


def test_presets_and_schema_include_high_scale_auxiliary_tables(monkeypatch):
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from backend.repositories import query as query_repo
    from backend.routers.bootstrap import bootstrap_router
    from backend.routers.query import router as query_router

    query_repo._presets_cache.clear()
    app = FastAPI()
    app.include_router(query_router)
    app.include_router(bootstrap_router)

    @app.middleware("http")
    async def _mask_mw(request, call_next):
        if request.headers.get("x-test-masked") == "1":
            request.state.analyst_session = SimpleNamespace(
                session_id="s1", role="analyst_masked", service_ids=["svc-hs"], pii_policy={"mask_ips": True}
            )
        return await call_next(request)

    hs_service = SimpleNamespace(service_id="svc-hs", client=MagicMock())
    monkeypatch.setattr("backend.config.load_config", lambda sid: {"name": sid, "service_id": sid})
    monkeypatch.setattr(
        "backend.core.fos_client.get_source_for_service",
        lambda sid: {"name": sid, "service_id": sid},
    )
    monkeypatch.setattr("backend.routers.query.get_source_for_service", lambda _sid: {"name": "svc-hs"})
    monkeypatch.setattr(
        "backend.high_scale.ingest_controller.get_high_scale_service_registry",
        lambda: SimpleNamespace(resolve=lambda sid: hs_service if sid == "svc-hs" else None),
    )
    monkeypatch.setattr("backend.core.request_context.get_service_id", lambda *_a, **_kw: "svc-hs")
    monkeypatch.setattr("backend.core.request_context.require_service_access", lambda *_a, **_kw: "svc-hs")
    monkeypatch.setattr(
        "backend.core.request_context.get_source",
        lambda *_a, **_kw: {"name": "svc-hs", "service_id": "svc-hs"},
    )
    monkeypatch.setattr(
        "backend.routers.bootstrap._resolve_schema_for_source",
        lambda *_a, **_kw: [
            {"name": "url", "type": "VARCHAR"},
            {"name": "ip", "type": "VARCHAR"},
            {"name": "origin_ip", "type": "VARCHAR"},
        ],
    )

    c = TestClient(app)
    presets = c.get("/api/presets?service=svc-hs").json()
    preset_names = [p["name"] for p in presets]
    assert "Archive logs (FOS S3 direct)" in preset_names
    assert "SLO 5m error budget burn" in preset_names

    schema_admin = c.get("/api/schema?service=svc-hs").json()
    assert set(schema_admin["auxiliary_tables"]) == {"archive_logs", "slo_burn_5m", "slo_burn_hourly"}
    admin_arc_cols = {c_item["name"] for c_item in schema_admin["auxiliary_tables"]["archive_logs"]}
    assert "ip" in admin_arc_cols

    schema_masked = c.get("/api/schema?service=svc-hs", headers={"x-test-masked": "1"}).json()
    masked_arc_cols = {c_item["name"] for c_item in schema_masked["auxiliary_tables"]["archive_logs"]}
    assert "url" in masked_arc_cols
    assert "ip" not in masked_arc_cols
    assert "origin_ip" not in masked_arc_cols
