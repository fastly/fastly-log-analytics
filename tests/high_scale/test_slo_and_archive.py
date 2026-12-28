from __future__ import annotations

import json
import re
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


@pytest.fixture(autouse=True)
def _no_archive_metering(monkeypatch):
    # Metering runs system.query_log statements on the same fake client; test_high_scale_usage_accounting covers it.
    monkeypatch.setattr("backend.high_scale.query.record_archive_query_requests", lambda *_: None)


def test_slo_burn_mv_sql_schema_conventions():
    sql = (Path(__file__).resolve().parents[2] / "backend/high_scale/sql/slo_burn_mv.sql").read_text("utf-8")
    assert "{schema}." not in sql
    assert "CREATE TABLE IF NOT EXISTS slo_burn_5m" in sql
    assert "CREATE TABLE IF NOT EXISTS slo_burn_hourly" in sql
    assert "slo_burn_5m_mv" not in sql
    assert "slo_burn_hourly_mv" not in sql
    assert "CREATE MATERIALIZED VIEW" not in sql


def test_slo_burn_alert_queries_active_request_aggregates_table(monkeypatch: pytest.MonkeyPatch):
    captured: list[str] = []

    class _CaptureClient:
        def execute(self, sql: str, params=None):
            captured.append(sql)
            if len(captured) % 2 == 1:
                return [{"req_5m": 200, "err_rate_5m": 0.05, "req_30m": 400, "err_rate_30m": 0.05}]
            return [{"req_1h": 1000, "err_rate_1h": 0.05, "req_6h": 2000, "err_rate_6h": 0.05}]

    alert = {"name": "SLO", "config": {"slo_objective": 0.999, "min_requests": 100}}
    monkeypatch.delenv("HIGH_SCALE_AGG_V2_READ", raising=False)
    fired, *_ = evaluate_slo_burn_alert("svc-a", alert, _CaptureClient(), "Svc A")
    assert fired is True
    assert len(captured) == 2
    assert all("FROM request_aggregates\n" in q or "FROM request_aggregates " in q for q in captured)
    assert all("dimension = 'status'" in q for q in captured)
    assert all("domain='request_aggregate'" in q for q in captured)
    assert all("slo_burn_5m" not in q and "slo_burn_hourly" not in q for q in captured)

    captured.clear()
    monkeypatch.setenv("HIGH_SCALE_AGG_V2_READ", "1")
    fired, *_ = evaluate_slo_burn_alert("svc-a", alert, _CaptureClient(), "Svc A")
    assert fired is True
    assert len(captured) == 2
    assert all("FROM request_aggregates_v2" in q for q in captured)
    assert all("dimension = 'status'" in q for q in captured)
    assert all("domain='request_aggregate'" in q for q in captured)


def test_slo_burn_request_aggregates_v2_parity_chdb(monkeypatch: pytest.MonkeyPatch):
    chdb = pytest.importorskip("chdb")
    import uuid

    from tests.high_scale.conftest import clickhouse_single_node_ddl

    monkeypatch.setenv("HIGH_SCALE_AGG_V2_READ", "1")
    session = chdb.session.Session()
    session.query("CREATE DATABASE IF NOT EXISTS slo_parity")
    session.query("USE slo_parity")
    for stmt in clickhouse_single_node_ddl():
        session.query(stmt)
    session.query("ALTER TABLE request_aggregates_v2 ADD COLUMN IF NOT EXISTS w_request_count Float64 DEFAULT 0")

    now_row = json.loads(str(session.query("SELECT now('UTC') AS now_ts", "JSON")))["data"][0]["now_ts"]
    now_dt = datetime.fromisoformat(now_row).replace(tzinfo=UTC)
    t_5m = now_dt.replace(minute=(now_dt.minute // 5) * 5, second=10, microsecond=0) - timedelta(minutes=5)
    t_20m = t_5m - timedelta(minutes=15)
    t_2h = now_dt.replace(minute=10, second=0, microsecond=0) - timedelta(hours=2)

    vis_batch = str(uuid.uuid4())
    pend_batch = str(uuid.uuid4())
    events = [
        (t_5m, vis_batch, "visible", "200", 100),
        (t_5m, vis_batch, "visible", "500", 10),
        (t_5m, vis_batch, "visible", "503", 5),
        (t_5m, pend_batch, "pending", "502", 500),
        (t_20m, vis_batch, "visible", "404", 20),
        (t_20m, vis_batch, "visible", "504", 5),
        (t_2h, vis_batch, "visible", "200", 80),
        (t_2h, vis_batch, "visible", "500", 20),
        (t_2h, vis_batch, "visible", "not_a_code", 10),
    ]
    for ts, batch, state, status, count in events:
        bkt = ts.replace(second=0, microsecond=0).strftime("%Y-%m-%d %H:%M:%S")
        ts_str = ts.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
        session.query(
            f"INSERT INTO request_aggregates_v2 "
            f"(service_id, bucket_start, dimension, value, request_count, batch_id, publication_state) VALUES "
            f"('svc-1', '{bkt}', 'status', '{status}', {count}, '{batch}', '{state}')"
        )
        # Also mirror cache dimension so query must filter dimension = 'status' to avoid double counting.
        session.query(
            f"INSERT INTO request_aggregates_v2 "
            f"(service_id, bucket_start, dimension, value, request_count, batch_id, publication_state) VALUES "
            f"('svc-1', '{bkt}', 'cache', 'MISS', {count}, '{batch}', '{state}')"
        )
        fact_rows = ", ".join(
            f"('svc-1', generateUUIDv4(), '{ts_str}', '{ts_str}', 'k', 'v', {i}, 't', '{batch}', '{state}', "
            f"'US', '1.2.3.4', '/', map('status', '{status}'), map(), '{status}')"
            for i in range(count)
        )
        session.query(
            "INSERT INTO request_facts (service_id, event_id, event_timestamp, ingest_timestamp, "
            "source_object_key, source_object_version, line_ordinal, transform_version, batch_id, "
            f"publication_state, country, client_ip, url, custom_fields, cmcd, `_cf_status`) VALUES {fact_rows}"
        )

    session.query(
        "INSERT INTO high_scale_batch_publications "
        "(batch_id, service_id, domain, generation, batch_digest, expected_rows, visible_rows, "
        "quorum_acked, publication_state, manifest_version, updated_at) VALUES "
        f"('{vis_batch}', 'svc-1', 'request_aggregate', 1, 'd1', 1, 1, 1, 'visible', 1, '{now_row}'), "
        f"('{pend_batch}', 'svc-1', 'request_aggregate', 1, 'd2', 1, 0, 0, 'pending', 1, '{now_row}')"
    )

    executed: list[str] = []

    class _ChdbClient:
        def execute(self, sql: str, params=None):
            rendered = sql
            for k, v in (params or {}).items():
                rendered = rendered.replace(f"{{{k}:String}}", f"'{v}'")
            executed.append(rendered)
            out = session.query(rendered, "JSON")
            return json.loads(str(out))["data"]

    alert = {"name": "SLO 99.9", "config": {"slo_objective": 0.999, "min_requests": 50}}
    fired, _, payload, _ = evaluate_slo_burn_alert("svc-1", alert, _ChdbClient(), "Svc 1")
    assert len(executed) == 2
    assert fired is True and payload is not None and "Fast Burn" in payload["text"]

    # Compare emitted SQL output directly against the reference fact-level computation.
    agg_5m = json.loads(str(session.query(executed[0], "JSON")))["data"][0]
    agg_hr = json.loads(str(session.query(executed[1], "JSON")))["data"][0]
    ref_5m = json.loads(
        str(
            session.query(
                """
            SELECT
                sumIf(1, toStartOfFiveMinutes(event_timestamp) >= toStartOfFiveMinutes(now() - INTERVAL 5 MINUTE)) AS req_5m,
                if(req_5m > 0, countIf(toStartOfFiveMinutes(event_timestamp) >= toStartOfFiveMinutes(now() - INTERVAL 5 MINUTE) AND toInt32OrZero(`_cf_status`) >= 500) / req_5m, 0.0) AS err_rate_5m,
                count() AS req_30m,
                if(req_30m > 0, countIf(toInt32OrZero(`_cf_status`) >= 500) / req_30m, 0.0) AS err_rate_30m
            FROM request_facts
            WHERE service_id = 'svc-1'
              AND publication_state = 'visible'
              AND toStartOfFiveMinutes(event_timestamp) >= toStartOfFiveMinutes(now() - INTERVAL 30 MINUTE)
            """,
                "JSON",
            )
        )
    )["data"][0]
    ref_hr = json.loads(
        str(
            session.query(
                """
            SELECT
                sumIf(1, toStartOfHour(event_timestamp) >= toStartOfHour(now() - INTERVAL 1 HOUR)) AS req_1h,
                if(req_1h > 0, countIf(toStartOfHour(event_timestamp) >= toStartOfHour(now() - INTERVAL 1 HOUR) AND toInt32OrZero(`_cf_status`) >= 500) / req_1h, 0.0) AS err_rate_1h,
                count() AS req_6h,
                if(req_6h > 0, countIf(toInt32OrZero(`_cf_status`) >= 500) / req_6h, 0.0) AS err_rate_6h
            FROM request_facts
            WHERE service_id = 'svc-1'
              AND publication_state = 'visible'
              AND toStartOfHour(event_timestamp) >= toStartOfHour(now() - INTERVAL 6 HOUR)
            """,
                "JSON",
            )
        )
    )["data"][0]
    for col in ("req_5m", "req_30m"):
        assert int(agg_5m[col]) == int(ref_5m[col])
    for col in ("err_rate_5m", "err_rate_30m"):
        assert float(agg_5m[col]) == pytest.approx(float(ref_5m[col]))
    for col in ("req_1h", "req_6h"):
        assert int(agg_hr[col]) == int(ref_hr[col])
    for col in ("err_rate_1h", "err_rate_6h"):
        assert float(agg_hr[col]) == pytest.approx(float(ref_hr[col]))

    # Verify _preview_alert_series SQL executes accurately on chdb against request_aggregates_v2.
    from unittest.mock import patch

    from backend.routers import alerts as alerts_mod

    class _PreviewChdbClient:
        def execute(self, sql: str, params=None):
            rendered = sql
            for k, v in (params or {}).items():
                if isinstance(v, datetime):
                    ts = v.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S.%f")[:-3]
                    rendered = rendered.replace(f"{{{k}:DateTime64(3)}}", f"toDateTime64('{ts}', 3, 'UTC')")
                else:
                    rendered = rendered.replace(f"{{{k}:String}}", f"'{v}'")
            return json.loads(str(session.query(rendered, "JSON")))["data"]

    preview_alert = Alert(
        service_id="svc-1",
        name="SLO 99.9",
        alert_type="slo_burn",
        config={"slo_objective": 0.999, "min_requests": 50},
    )
    with patch.object(alerts_mod, "_resolve_ch_client", return_value=_PreviewChdbClient()):
        preview = alerts_mod._preview_alert_series("svc-1", {"name": "Svc 1"}, "svc_1", preview_alert, 4)
    assert len(preview["times"]) == 3
    assert preview["values"] == pytest.approx([20.0 / 110.0 * 100.0, 20.0, 15.0 / 115.0 * 100.0])


def test_slo_preset_queries_request_facts_not_dead_mv():
    from backend.core.sql_validator import validate_user_sql
    from backend.routers.query import _HIGH_SCALE_PRESETS

    preset = next(p for p in _HIGH_SCALE_PRESETS if p["name"] == "SLO 5m error budget burn")
    assert "slo_burn_5m" not in preset["sql"]
    assert "request_facts" in preset["sql"]
    validate_user_sql(
        preset["sql"],
        session_id="s1",
        service_id="svc-1",
        allowed_tables=frozenset({"request_facts"}),
        case_sensitive_ctes=True,
    )


def test_slo_burn_rejects_rows_without_request_counts():
    client = MagicMock()
    client.execute.side_effect = [[(0.1, 0.1, 0.1, 0.1, True, True)], [(0, 0, 0, 0)]]
    alert = {"name": "SLO", "config": {"slo_objective": 0.999, "min_requests": 100}}
    assert not evaluate_slo_burn_alert("svc", alert, client, "Test Service")[0]


def test_slo_burn_alert_eval_dict_rows_and_thresholds():
    mock_client = MagicMock()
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

    mock_client.execute.side_effect = [
        [{"req_5m": 5, "err_rate_5m": 1.0, "req_30m": 10, "err_rate_30m": 1.0}],
        [{"req_1h": 20, "err_rate_1h": 1.0, "req_6h": 50, "err_rate_6h": 1.0}],
    ]
    triggered, _, _, _ = evaluate_slo_burn_alert("test_svc", alert, mock_client, "Test Service")
    assert triggered is False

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
            "endpoint": "shield.freetls.fastly.net",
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
    from backend.high_scale.query import _ARCHIVE_MASKED_PII_COLUMNS

    assert {"client_ip", "ip", "oip", "raw_json"}.issubset(set(_ARCHIVE_MASKED_PII_COLUMNS))
    expected_replace = "REPLACE(" + ", ".join(f"'[redacted]' AS {col}" for col in _ARCHIVE_MASKED_PII_COLUMNS) + ","
    assert expected_replace in captured["sql"]
    assert "ts_ms" in captured["sql"]
    assert "_archive_precise_timestamp AS event_timestamp" in captured["sql"]
    assert "_archive_precise_timestamp >= {archive_start:DateTime64(3)}" in captured["sql"]
    assert "_archive_precise_timestamp <= {archive_end:DateTime64(3)}" in captured["sql"]
    assert "archive_start" in captured["params"] and "archive_end" in captured["params"]
    assert "SK_SUPER_SECRET_VALUE" not in captured["sql"]
    assert captured["params"]["archive_url"].startswith("https://us-east-1.object.fastlystorage.app/")
    assert "shield.freetls.fastly.net" not in captured["params"]["archive_url"]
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
                return [{"explain": "Expression (Projection)\nReadFromMergeTree (request_insight_hourly_v2)"}]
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
    assert res["acceleration_source"] == "request_insight_hourly_v2"
    assert "request_insight_hourly_v2" in res["explain_plan"]


def test_archive_view_sql_filters_request_domain():
    sql = (Path(__file__).resolve().parents[2] / "backend/high_scale/sql/archive_view.sql").read_text("utf-8")
    assert "AND domain = 'request'" in sql


@pytest.mark.parametrize("mask_ips", [False, True])
def test_archive_query_recovers_timestamps_and_preserves_scope_and_redaction(monkeypatch, mask_ips):
    chdb = pytest.importorskip("chdb.session")
    db = chdb.Session()
    try:
        db.query("DROP TABLE IF EXISTS archive_source")
        db.query(
            "CREATE TABLE archive_source (service_id Nullable(String), domain Nullable(String), "
            "timestamp Nullable(String), ts_ms Nullable(Int64), client_ip Nullable(String), "
            "ip Nullable(String), oip Nullable(String), raw_json Nullable(String), url Nullable(String), "
            "cmcd_cid Nullable(String) DEFAULT 'cid-private', cmcd_sid Nullable(String) DEFAULT 'sid-private', "
            "edge_sid Nullable(String) DEFAULT 'edge-private') ENGINE=Memory"
        )
        db.query(
            "INSERT INTO archive_source (service_id, domain, timestamp, ts_ms, client_ip, ip, oip, raw_json, url) VALUES "
            "('svc','request','2026-09-11T20:00:00Z',1789156800078,'192.0.2.1',NULL,'192.0.2.2','private','/first'),"
            "('svc','request','2026-09-11T20:00:00Z',1789156800211,'192.0.2.1',NULL,'192.0.2.2','private','/second'),"
            "('svc','request','2026-09-11T20:00:00.500Z',1789156800900,'192.0.2.1',NULL,'192.0.2.2','private','/precise'),"
            "('svc','request','2026-09-11T20:00:00Z',1789156801000,'192.0.2.1',NULL,'192.0.2.2','private','/conflict'),"
            "('svc','request','invalid',NULL,'192.0.2.1',NULL,'192.0.2.2','private','/invalid'),"
            "('svc','request',NULL,NULL,'192.0.2.1',NULL,'192.0.2.2','private','/null'),"
            "('svc','request','2026-09-11T20:00:00Z',NULL,'192.0.2.1',NULL,'192.0.2.2','private','/missing'),"
            "('other','request','2026-09-11T20:00:00Z',1789156800078,'192.0.2.1',NULL,'192.0.2.2','private','/other'),"
            "('svc','rum','2026-09-11T20:00:00Z',1789156800078,'192.0.2.1',NULL,'192.0.2.2','private','/rum')"
        )

        class Client:
            def execute(self, sql, params=None, settings=None, rewrite_cf=True):
                sql, count = re.subn(
                    r"s3\(\s*\{archive_url:String\},.*?\{archive_structure:String\}\s*\)",
                    "archive_source",
                    sql,
                    flags=re.DOTALL,
                )
                assert count == 1
                for key, value in (params or {}).items():
                    if isinstance(value, datetime):
                        sql = sql.replace(
                            "{" + key + ":DateTime64(3)}",
                            f"toDateTime64('{value.strftime('%Y-%m-%d %H:%M:%S.%f')}', 3, 'UTC')",
                        )
                    elif key == "tenant_service_id":
                        sql = sql.replace("{tenant_service_id:String}", "'svc'")
                return [json.loads(line) for line in str(db.query(sql, "JSONEachRow")).splitlines()]

        monkeypatch.setattr(
            "backend.core.fos_client.get_source_for_service",
            lambda sid: {"endpoint": "example.test", "bucket": "test"},
        )
        monkeypatch.setattr("backend.high_scale.query._resolve_archive_manifest_ids", lambda *args: None)
        service = SimpleNamespace(service_id="svc", client=Client())
        sql = (
            "SELECT timestamp, event_timestamp, client_ip, ip, oip, cmcd_cid, cmcd_sid, edge_sid, raw_json, url "
            "FROM archive_logs ORDER BY url"
        )
        rows = query_endpoint(
            service, QueryRequest(sql=sql), "2026-09-11T20:00:00.078Z", "2026-09-11T20:00:00.211Z", mask_ips
        )["data"]
        assert [row["url"] for row in rows] == ["/first", "/second"]
        assert [datetime.fromisoformat(row["timestamp"].replace("Z", "+00:00")) for row in rows] == [
            datetime(2026, 9, 11, 20, 0, 0, 78000, tzinfo=UTC),
            datetime(2026, 9, 11, 20, 0, 0, 211000, tzinfo=UTC),
        ]
        assert all(row["client_ip"] == ("[redacted]" if mask_ips else "192.0.2.1") for row in rows)
        if mask_ips:
            assert all(
                row[field] == "[redacted]"
                for row in rows
                for field in ("ip", "oip", "cmcd_cid", "cmcd_sid", "edge_sid", "raw_json")
            )
        else:
            assert all(row["cmcd_sid"] == "sid-private" and row["edge_sid"] == "edge-private" for row in rows)

        all_rows = query_endpoint(service, QueryRequest(sql=sql), None, None, mask_ips)["data"]
        assert [row["url"] for row in all_rows] == [
            "/conflict",
            "/first",
            "/invalid",
            "/missing",
            "/null",
            "/precise",
            "/second",
        ]
        by_url = {row["url"]: row for row in all_rows}
        assert by_url["/conflict"]["event_timestamp"] == "2026-09-11 20:00:00.000"
        assert by_url["/missing"]["event_timestamp"] == "2026-09-11 20:00:00.000"
        assert by_url["/precise"]["event_timestamp"] == "2026-09-11 20:00:00.500"
        assert by_url["/invalid"]["event_timestamp"] is None
        assert by_url["/invalid"]["timestamp"] == "invalid"
        assert by_url["/null"]["timestamp"] is None and by_url["/null"]["event_timestamp"] is None
    finally:
        db.query("DROP TABLE IF EXISTS archive_source")
        db.close()


@pytest.mark.security_regression
@pytest.mark.parametrize(
    "sql",
    [
        "SELECT url FROM archive_logs LIMIT 5",
        "SELECT * FROM slo_burn_5m a JOIN archive_logs b ON a.service_id = b.service_id",
    ],
)
@pytest.mark.parametrize("role", ["analyst_masked", "analyst"])
def test_analysts_cannot_query_archive_logs(monkeypatch, role, sql):
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from backend.routers.query import router as query_router

    hs_service = SimpleNamespace(service_id="svc123", client=_AdminClientMustNotRun())
    _patch_console(monkeypatch, _AdminClientMustNotRun())
    app = FastAPI()
    app.include_router(query_router)

    @app.middleware("http")
    async def _inject_ctx(request, call_next):
        request.state.analyst_session = SimpleNamespace(
            session_id="sess-analyst",
            role=role,
            service_ids=["svc123"],
            pii_policy={"mask_ips": role == "analyst_masked"},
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
    r = c.post("/api/query?service=svc123", json={"sql": sql})
    assert r.status_code == 403
    assert r.json()["detail"]["error"] == "console_unavailable_for_analysts"


def test_admin_archive_query_still_runs_on_the_service_client_with_fos_params(monkeypatch):
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from backend.routers.query import router as query_router

    monkeypatch.delenv("METADATA_DSN", raising=False)
    captured: dict = {}

    class _Admin:
        def execute(self, sql, params=None, settings=None, rewrite_cf=True):
            captured.update(sql=sql, params=params or {})
            return [{"url": "/a"}]

    hs_service = SimpleNamespace(service_id="svc123", client=_Admin())
    _patch_console(monkeypatch, object(), unavailable=True)
    app = FastAPI()
    app.include_router(query_router)
    monkeypatch.setattr("backend.core.request_context.get_service_id", lambda *_a, **_kw: "svc123")
    monkeypatch.setattr("backend.core.request_context.require_service_access", lambda *_a, **_kw: "svc123")
    monkeypatch.setattr(
        "backend.core.request_context.get_source", lambda *_a, **_kw: {"name": "svc123", "service_id": "svc123"}
    )
    monkeypatch.setattr("backend.config.load_config", lambda sid: {"name": sid, "service_id": sid})
    monkeypatch.setattr("backend.utils.router_utils.load_service_config", lambda _service_id: {})
    monkeypatch.setattr(
        "backend.core.fos_client.get_source_for_service",
        lambda _sid: {"endpoint": "e.invalid", "bucket": "b", "access_key_id": "AK", "secret_access_key": "SK_ADMIN"},
    )
    monkeypatch.setattr(
        "backend.high_scale.ingest_controller.get_high_scale_service_registry",
        lambda: SimpleNamespace(resolve=lambda _sid: hs_service),
    )

    r = TestClient(app).post("/api/query?service=svc123", json={"sql": "SELECT url FROM archive_logs LIMIT 5"})

    assert r.status_code == 200, r.text
    assert r.json()["row_count"] == 1
    assert "archive_logs AS (" in captured["sql"]
    assert captured["params"]["archive_access_key"] == "AK"
    assert captured["params"]["archive_secret_key"] == "SK_ADMIN"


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
    assert "REPLACE(coalesce(nullIf(client_ip, ''), ip) AS client_ip," in captured["sql"]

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
                ("m2_dup", "s3://archive/stem_one.parquet"),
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
    assert "window_start >=" in atf and "window_start + INTERVAL 5 MINUTE <=" in atf


@pytest.mark.parametrize(
    ("table", "duration"),
    [("slo_burn_5m", "5 MINUTE"), ("slo_burn_hourly", "1 HOUR")],
)
def test_slo_console_end_scope_excludes_buckets_crossing_end(monkeypatch, table, duration):
    captured = {}

    class Client:
        def execute(self, sql, params=None, settings=None, rewrite_cf=True):
            if "FROM system.one" in sql:
                return [{"n": 0}]
            captured.update(settings)
            return []

    monkeypatch.setattr("backend.utils.router_utils.load_service_config", lambda _service_id: {})
    service = SimpleNamespace(service_id="svc", client=Client())
    result = query_endpoint(
        service,
        QueryRequest(sql=f"SELECT * FROM {table}"),
        "2026-12-01T10:02:30Z",
        "2026-12-01T11:02:30.123456Z",
        mask_ips=True,
    )

    scope = captured["additional_table_filters"]
    assert r"service_id = \'svc\'" in scope
    assert "window_start >= " in scope
    assert f"window_start + INTERVAL {duration} <= " in scope
    assert r"2026-12-01 11:02:30.123456" in scope
    assert result["slo_window_may_be_incomplete"] is True


def test_slo_console_unbounded_query_keeps_each_table_unbounded(monkeypatch):
    captured = {}

    class Client:
        def execute(self, sql, params=None, settings=None, rewrite_cf=True):
            if "FROM system.one" in sql:
                return [{"n": 0}]
            captured.update(settings)
            return []

    monkeypatch.setattr("backend.utils.router_utils.load_service_config", lambda _service_id: {})
    result = query_endpoint(
        SimpleNamespace(service_id="svc", client=Client()),
        QueryRequest(sql="SELECT * FROM slo_burn_5m a JOIN slo_burn_hourly b ON a.window_start = b.window_start"),
        None,
        None,
        mask_ips=False,
    )
    scope = captured["additional_table_filters"]
    assert "slo_burn_5m" in scope and "slo_burn_hourly" in scope
    assert scope.count(r"service_id = \'svc\'") == 2
    assert "window_start" not in scope
    assert not result.get("slo_window_may_be_incomplete", False)


@pytest.mark.parametrize(
    ("start", "end"),
    [
        ("2026-12-01T10:02:30Z", None),
        (None, "2026-12-01T11:00:00Z"),
    ],
)
def test_slo_console_warns_for_each_bounded_edge(monkeypatch, start, end):
    class Client:
        def execute(self, sql, params=None, settings=None, rewrite_cf=True):
            return [{"n": 0}] if "FROM system.one" in sql else []

    monkeypatch.setattr("backend.utils.router_utils.load_service_config", lambda _service_id: {})
    result = query_endpoint(
        SimpleNamespace(service_id="svc", client=Client()),
        QueryRequest(sql="SELECT sum(total_requests) FROM slo_burn_5m"),
        start,
        end,
        mask_ips=False,
    )
    assert result["slo_window_may_be_incomplete"] is True


def test_slo_console_warns_when_empty_archive_short_circuits_mixed_query(monkeypatch):
    monkeypatch.setattr("backend.utils.router_utils.load_service_config", lambda _service_id: {})
    monkeypatch.setattr(
        "backend.core.fos_client.get_source_for_service",
        lambda _service_id: {"endpoint": "example.invalid", "bucket": "bucket"},
    )
    monkeypatch.setattr("backend.high_scale.query._resolve_archive_manifest_ids", lambda *_args: ())
    result = query_endpoint(
        SimpleNamespace(service_id="svc", client=MagicMock()),
        QueryRequest(sql="SELECT * FROM slo_burn_5m a JOIN archive_logs b ON a.service_id = b.service_id"),
        "2026-12-01T10:02:30Z",
        "2026-12-01T11:02:30Z",
        mask_ips=False,
    )
    assert result["row_count"] == 0
    assert result["slo_window_may_be_incomplete"] is True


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


class _AdminClientMustNotRun:
    def execute(self, sql, params=None, settings=None, rewrite_cf=True):
        raise AssertionError(f"analyst SQL reached the admin ClickHouse client: {sql[:80]}")


def _patch_console(monkeypatch, client, *, tables=None, unavailable=False):
    from backend.high_scale.postgres_control import ConsoleAccess, console_tables

    def _client_for(sid, masked=True):
        if unavailable:
            return None
        return ConsoleAccess(client=client, tables=console_tables(sid, masked) if tables is None else tables)

    monkeypatch.setattr(
        "backend.high_scale.postgres_control.get_console_clients",
        lambda: SimpleNamespace(client_for=_client_for),
    )


_SLO_SQL = [
    "SELECT window_start, total_requests FROM slo_burn_5m LIMIT 5",
    "SELECT * FROM slo_burn_hourly",
    "SELECT * FROM slo_burn_5m a JOIN slo_burn_hourly b ON a.window_start = b.window_start",
]


@pytest.mark.security_regression
@pytest.mark.parametrize("sql", _SLO_SQL)
@pytest.mark.parametrize("role", ["analyst_masked", "analyst"])
def test_analyst_slo_query_resolves_to_the_scoped_console_identity_not_the_admin_client(monkeypatch, role, sql):
    from backend.high_scale.postgres_control import console_tables
    from backend.high_scale.query import resolve_console_query_client

    console_client = object()
    admin_client = _AdminClientMustNotRun()
    _patch_console(monkeypatch, console_client)
    session = SimpleNamespace(role=role, pii_policy={"mask_ips": role == "analyst_masked"})

    client, tables = resolve_console_query_client(
        session, SimpleNamespace(service_id="svc123", client=admin_client), sql
    )

    assert client is console_client and client is not admin_client
    expected = console_tables("svc123", role == "analyst_masked")
    assert dict(tables or {}) == expected
    assert tables["slo_burn_5m"].startswith("fla_cv_") and tables["slo_burn_hourly"].startswith("fla_cv_")


@pytest.mark.security_regression
@pytest.mark.parametrize("sql", [*_SLO_SQL, "SELECT url FROM request_facts"])
@pytest.mark.parametrize("role", ["analyst_masked", "analyst"])
def test_analyst_query_fails_closed_when_the_console_identity_is_unavailable(monkeypatch, role, sql):
    from backend.high_scale.query import ConsoleUnavailableError, resolve_console_query_client

    _patch_console(monkeypatch, object(), unavailable=True)
    session = SimpleNamespace(role=role, pii_policy={"mask_ips": role == "analyst_masked"})
    with pytest.raises(ConsoleUnavailableError):
        resolve_console_query_client(session, SimpleNamespace(service_id="svc123", client=MagicMock()), sql)


_ARCHIVE_SQL = [
    "SELECT * FROM archive_logs",
    "SELECT url FROM fla_cv_archive LIMIT 5",
    "SELECT * FROM slo_burn_5m a JOIN archive_logs b ON a.service_id = b.service_id",
    "SELECT r.url FROM request_facts r JOIN archive_logs a ON r.url = a.url",
    "SELECT url FROM request_facts WHERE url = 'archive_logs'",
    'SELECT * FROM "archive_logs"',
    "SELECT * FROM `fla_cv_archive`",
    "SELECT * FROM default.archive_logs",
    "SELECT * FROM ARCHIVE_LOGS",
    "select * from Fla_Cv_Archive",
]


@pytest.mark.security_regression
@pytest.mark.parametrize(
    "sql",
    [*_SLO_SQL, "SELECT url FROM request_facts", "SELECT count() FROM logs", *_ARCHIVE_SQL],
)
@pytest.mark.parametrize("role", ["analyst_masked", "analyst"])
def test_no_analyst_sql_resolves_to_the_admin_client_and_archive_is_refused(monkeypatch, role, sql):
    from backend.high_scale.query import ConsoleUnavailableError, resolve_console_query_client

    console_client = object()
    admin_client = _AdminClientMustNotRun()
    _patch_console(monkeypatch, console_client)
    session = SimpleNamespace(role=role, pii_policy={"mask_ips": role == "analyst_masked"})
    service = SimpleNamespace(service_id="svc123", client=admin_client)

    if sql in _ARCHIVE_SQL:
        with pytest.raises(ConsoleUnavailableError, match="administrators only"):
            resolve_console_query_client(session, service, sql)
        return
    client, tables = resolve_console_query_client(session, service, sql)
    assert client is console_client and client is not admin_client
    assert tables is not None


@pytest.mark.parametrize("sql", [*_SLO_SQL, "SELECT * FROM archive_logs"])
def test_admin_sessions_keep_the_service_client(monkeypatch, sql):
    from backend.high_scale.query import resolve_console_query_client

    _patch_console(monkeypatch, object(), unavailable=True)
    assert resolve_console_query_client(None, SimpleNamespace(service_id="svc123", client=MagicMock()), sql) == (
        None,
        None,
    )


@pytest.mark.security_regression
def test_console_slo_query_reads_the_per_service_view_and_scopes_the_window_on_it(monkeypatch):
    from backend.high_scale.postgres_control import console_tables

    monkeypatch.setattr("backend.utils.router_utils.load_service_config", lambda _service_id: {})
    captured: dict = {}

    class Console:
        def execute(self, sql, params=None, settings=None, rewrite_cf=True):
            if "FROM system.one" in sql:
                return [{"n": 0}]
            captured.update(sql=sql, settings=settings)
            return []

    tables = console_tables("svc", masked=True)
    result = query_endpoint(
        SimpleNamespace(service_id="svc", client=_AdminClientMustNotRun()),
        QueryRequest(sql="SELECT * FROM slo_burn_5m a JOIN slo_burn_hourly b ON a.window_start = b.window_start"),
        "2026-12-01T10:00:00Z",
        "2026-12-01T11:00:00Z",
        mask_ips=True,
        client=Console(),
        tables=tables,
    )

    assert captured["sql"].startswith(
        f"WITH slo_burn_5m AS (SELECT * FROM {tables['slo_burn_5m']}), "
        f"slo_burn_hourly AS (SELECT * FROM {tables['slo_burn_hourly']})\nSELECT * FROM (\n"
    )
    scope = captured["settings"]["additional_table_filters"]
    for table, duration in (("slo_burn_5m", "5 MINUTE"), ("slo_burn_hourly", "1 HOUR")):
        assert f"'{tables[table]}': " in scope
        assert f"'{table}': " not in scope
        assert f"window_start + INTERVAL {duration} <= " in scope
    assert result["slo_window_may_be_incomplete"] is True


@pytest.mark.security_regression
def test_console_slo_query_without_a_granted_slo_view_is_refused(monkeypatch):
    from backend.high_scale.postgres_control import console_tables
    from backend.high_scale.query import ConsoleUnavailableError

    monkeypatch.setattr("backend.utils.router_utils.load_service_config", lambda _service_id: {})
    tables = {k: v for k, v in console_tables("svc", masked=False).items() if k != "slo_burn_hourly"}
    with pytest.raises(ConsoleUnavailableError):
        query_endpoint(
            SimpleNamespace(service_id="svc", client=_AdminClientMustNotRun()),
            QueryRequest(sql="SELECT * FROM slo_burn_hourly"),
            None,
            None,
            mask_ips=False,
            client=_AdminClientMustNotRun(),
            tables=tables,
        )


@pytest.mark.security_regression
@pytest.mark.parametrize(
    "sql",
    [
        "SELECT url FROM archive_logs",
        "SELECT a.url FROM archive_logs a JOIN request_facts r ON a.url = r.url",
    ],
)
def test_archive_is_refused_on_the_scoped_identity_before_fos_credentials_are_used(monkeypatch, sql):
    from backend.high_scale.postgres_control import console_tables
    from backend.high_scale.query import ConsoleUnavailableError

    monkeypatch.setattr("backend.utils.router_utils.load_service_config", lambda _service_id: {})
    source_reads: list[str] = []

    def _source(sid):
        source_reads.append(sid)
        return {"endpoint": "e.invalid", "bucket": "b", "access_key_id": "AK", "secret_access_key": "SK_SECRET"}

    monkeypatch.setattr("backend.core.fos_client.get_source_for_service", _source)
    with pytest.raises(ConsoleUnavailableError):
        query_endpoint(
            SimpleNamespace(service_id="svc", client=_AdminClientMustNotRun()),
            QueryRequest(sql=sql),
            None,
            None,
            mask_ips=False,
            client=_AdminClientMustNotRun(),
            tables=console_tables("svc", masked=False),
        )
    assert source_reads == []


@pytest.mark.parametrize("role", ["analyst_masked", "analyst"])
def test_analyst_auxiliary_query_routes_through_the_console_identity_and_masks_ips(monkeypatch, role):
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from backend.high_scale.postgres_control import console_tables
    from backend.routers.query import router as query_router

    captured: dict = {}

    class _FakeClient:
        def execute(self, sql, params=None, settings=None, rewrite_cf=True):
            if "FROM system.one" in sql:
                return [{"n": 0}]
            captured["sql"] = sql
            captured["settings"] = settings
            return [{"window_start": "2026-12-01T00:00:00Z", "total_requests": 10, "error_requests": 1}]

    _patch_console(monkeypatch, _FakeClient())
    hs_service = SimpleNamespace(service_id="svc123", client=_AdminClientMustNotRun())
    app = FastAPI()
    app.include_router(query_router)

    @app.middleware("http")
    async def _inject_ctx(request, call_next):
        request.state.analyst_session = SimpleNamespace(
            session_id="sess-1",
            role=role,
            service_ids=["svc123"],
            pii_policy={"mask_ips": role == "analyst_masked"},
            query_start_time="2026-12-01T00:00:00Z",
            query_end_time="2026-12-01T00:07:00Z",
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
        "/api/query?service=svc123",
        json={
            "sql": "SELECT window_start, total_requests FROM slo_burn_5m LIMIT 5",
            "end_time": "2026-12-01T01:00:00Z",
        },
    )
    assert r.status_code == 200, r.text
    assert r.json()["row_count"] == 1
    assert r.json()["slo_window_may_be_incomplete"] is True
    view = console_tables("svc123", role == "analyst_masked")["slo_burn_5m"]
    assert captured["sql"].startswith(f"WITH slo_burn_5m AS (SELECT * FROM {view})\n")
    scope = captured["settings"]["additional_table_filters"]
    assert f"'{view}': " in scope
    assert "window_start + INTERVAL 5 MINUTE <=" in scope
    assert "2026-12-01 00:07:00.000000" in scope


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
        role = request.headers.get("x-test-role")
        if role:
            request.state.analyst_session = SimpleNamespace(
                session_id="s1", role=role, service_ids=["svc-hs"], pii_policy={"mask_ips": role == "analyst_masked"}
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

    for role in ("analyst_masked", "analyst"):
        analyst_presets = [
            p["name"] for p in c.get("/api/presets?service=svc-hs", headers={"x-test-role": role}).json()
        ]
        assert "Archive logs (FOS S3 direct)" not in analyst_presets
        assert "SLO 5m error budget burn" in analyst_presets
        analyst_schema = c.get("/api/schema?service=svc-hs", headers={"x-test-role": role}).json()
        assert set(analyst_schema["auxiliary_tables"]) == {"slo_burn_5m", "slo_burn_hourly"}

    assert "Archive logs (FOS S3 direct)" in [p["name"] for p in c.get("/api/presets?service=svc-hs").json()]
