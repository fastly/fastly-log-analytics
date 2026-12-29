from __future__ import annotations

import ast
import json
from collections.abc import Iterable
from datetime import UTC, datetime, timedelta
from importlib.util import find_spec
from types import SimpleNamespace
from typing import Any

import httpx
import pytest

from backend import config as svcconfig
from backend.core.clickhouse.client import ClickHouseClient
from backend.high_scale import query as hs_query
from backend.high_scale import security as hs_security
from backend.models.analytics import QueryRequest as DashboardQueryRequest
from backend.repositories.security import _BOT_UA_CLASSIFY_LIMIT

pytestmark = pytest.mark.no_postgres


def test_top_bots_uses_canonical_classifier_cutoff_and_stable_filtered_order() -> None:
    assert _BOT_UA_CLASSIFY_LIMIT == 2000
    calls: list[tuple[str, dict[str, Any]]] = []

    class _Client:
        responses = {}

        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            calls.append((sql, dict(params or {})))
            return []

    scope = hs_security._Scope(
        service_id="svc-bots",
        start=None,
        end=None,
        where="service_id = {service_id:String}",
        params={"service_id": "svc-bots"},
        filtered=True,
    )
    hs_security._top_bots(SimpleNamespace(service_id="svc-bots", client=_Client()), scope)
    ua_sql, ua_params = next((sql, params) for sql, params in calls if "top_bots_ua" in sql)
    assert "custom_fields['ua'] AS ua" in ua_sql
    assert "ORDER BY cnt DESC, ua ASC" in ua_sql
    assert ua_params["ua_limit"] == 2000


def test_wellknown_bots_classifies_the_busiest_user_agents_when_there_are_too_many() -> None:
    """Any 5,000 of 50,000 would usually leave out a crawler with a tenth of the traffic."""
    from chdb.session import Session

    from tests.high_scale._ch_test_helpers import EmbeddedInsightClient, make_ch_test_service
    from tests.high_scale.conftest import clickhouse_single_node_ddl

    crawler = "Mozilla/5.0 (compatible; Googlebot/2.1; +http://www.google.com/bot.html)"
    end = datetime.now(UTC).replace(minute=0, second=0, microsecond=0)
    batch, classified = "11111111-1111-4111-8111-111111111111", []
    db = Session()
    db.query("SET session_timezone = 'UTC'")
    for statement in clickhouse_single_node_ddl():
        db.query(statement)
    db.query(
        "INSERT INTO high_scale_batch_publications SELECT "
        f"'{batch}', 'svc-ua', 'request_aggregate', '1', 'd', 1, 1, 1, 'visible', 2, now()"
    )
    bucket = f"{end - timedelta(hours=3):%Y-%m-%d %H:%M:%S}"
    db.query(
        "INSERT INTO request_aggregates_1h_v2 (service_id, bucket_start, dimension, value, request_count, generation) "
        f"SELECT 'svc-ua', toDateTime('{bucket}', 'UTC'), 'ua', "
        f"if(number = 0, '{crawler}', concat('Mozilla/5.0 visitor ', toString(number))), if(number = 0, 5000, 1), "
        "1 FROM numbers(50000)"
    )
    db.query(
        "INSERT INTO request_aggregates_1h_v2_marker "
        "(service_id, bucket_start, generation, source_digest, source_rows, source_requests, built_at) "
        f"VALUES ('svc-ua', toDateTime('{bucket}', 'UTC'), 1, 'd', 50000, 54999, 100)"
    )

    class _Client(EmbeddedInsightClient):
        _http = SimpleNamespace(_transport=object())

        def execute(self, sql, params=None, *, settings=None):
            if "hs_security:wellknown_bots */" in sql:
                classified.extend(v for k, v in params.items() if k.startswith("wkb_ua_"))
                return []
            return super().execute(sql, params or {}, settings=settings)

    service = make_ch_test_service(_Client(db), "svc-ua", b"x" * 32)
    scope = hs_security._scope(
        service, SimpleNamespace(filters={}), (end - timedelta(hours=6)).isoformat(), end.isoformat()
    )
    hs_security._wellknown_bots(service, scope)
    assert classified == [crawler]


def test_wellknown_bots_binds_scalar_parameters_without_sql_interpolation(monkeypatch):
    import backend.high_scale.aggregate_query as agg_query
    import backend.utils.bot_sources as bot_sources

    malicious_ua = "Googlebot/2.1'); DROP TABLE request_facts; -- \\"
    executed_queries: list[tuple[str, dict[str, Any]]] = []

    monkeypatch.setattr(
        hs_security,
        "visible_publication_fence_sql",
        lambda *args, **kwargs: "1=1",
    )
    monkeypatch.setattr(agg_query, "can_use_hourly_rollup", lambda *args, **kwargs: None)
    monkeypatch.setattr(
        bot_sources,
        "build_well_known_bots_matcher",
        lambda: (
            lambda ua: (
                [{"id": "google-crawler", "name": "Googlebot", "category": "search"}] if "Googlebot" in ua else []
            )
        ),
    )

    class _CapturingChTransport(httpx.BaseTransport):
        def handle_request(self, request: httpx.Request) -> httpx.Response:
            import re as _re

            raw_body = request.read().decode("utf-8")
            fields = {
                m.group(1): m.group(2)
                for m in _re.finditer(
                    r'Content-Disposition: form-data; name="([^"]+)"\r\n\r\n(.*?)\r\n--',
                    raw_body,
                    flags=_re.S,
                )
            }
            body_sql = fields.get("query", raw_body)
            executed_queries.append((body_sql, fields))
            if "request_aggregates" in body_sql:
                return httpx.Response(200, json={"data": [{"ua": malicious_ua}]})
            return httpx.Response(200, json={"data": [{"ua": malicious_ua, "ip": "66.249.66.1", "cnt": 7}]})

    ch_client = ClickHouseClient(
        svcconfig.ClickHouseConfig(host="localhost", port=8123, database="default", user="default", password=""),
        transport=_CapturingChTransport(),
    )
    ch_client._table_filters_verified = True
    svc = SimpleNamespace(service_id="svc-security-scope", client=ch_client)
    start_dt = datetime(2026, 11, 19, 0, 0, tzinfo=UTC)
    end_dt = datetime(2026, 11, 19, 0, 15, tzinfo=UTC)
    scope = hs_security._Scope(
        service_id="svc-security-scope",
        start=start_dt,
        end=end_dt,
        where="service_id = {service_id:String}",
        params={"service_id": "svc-security-scope", "start": start_dt, "end": end_dt},
        filtered=False,
    )

    out = hs_security._wellknown_bots(svc, scope)
    assert len(out) >= 1

    fact_queries = [(sql, params) for sql, params in executed_queries if "FROM request_facts" in sql]
    assert len(fact_queries) == 1
    fact_sql, fact_params = fact_queries[0]
    assert "{wkb_ua_0:String}" in fact_sql
    assert "DROP TABLE" not in fact_sql
    assert "Googlebot" not in fact_sql
    assert "param_wkb_ua_0" in fact_params


class _RecordingConsoleClient:
    def __init__(self) -> None:
        self._table_filters_verified = True
        self.last_sql: str = ""
        self.last_settings: dict[str, Any] = {}

    def execute(self, sql: str, params: dict[str, Any] | None = None, *, settings: dict[str, Any] | None = None):
        self.last_sql = sql
        self.last_settings = dict(settings or {})
        return [{"n": 1}]


def test_query_endpoint_never_rewrites_inside_single_quoted_string_literals():
    client = _RecordingConsoleClient()
    svc = SimpleNamespace(service_id="svc_alpha", client=client)
    # Previously, 'bot status ok' was rewritten into 'bot custom_fields['status'] ok', breaking out of the literal!
    req = DashboardQueryRequest(
        sql="SELECT url, count() AS n FROM logs WHERE ua LIKE '%bot status ok%' AND path = 'logs' AND city = 'client_errors' GROUP BY url",
        max_rows=50,
    )
    hs_query.query_endpoint(
        svc,
        req,
        "2026-11-19T00:00:00Z",
        "2026-11-19T01:00:00Z",
        mask_ips=False,
    )
    assert "'%bot status ok%'" in client.last_sql
    assert "'logs'" in client.last_sql
    assert "'client_errors'" in client.last_sql
    assert "FROM request_facts" in client.last_sql
    assert "custom_fields['ua'] LIKE '%bot status ok%'" in client.last_sql


def test_query_endpoint_preserves_harness_queries_and_rum_top_level_columns():
    client = _RecordingConsoleClient()
    svc = SimpleNamespace(service_id="svc_alpha", client=client)

    harness_req = DashboardQueryRequest(
        sql="SELECT custom_fields['lt_run'] AS lt_run, count() AS n FROM logs WHERE timestamp >= '2026-11-19T00:00:00Z' AND custom_fields['lt_run'] = 'lt-run-1' AND pop = 'DEN' AND status = 200 GROUP BY lt_run",
        max_rows=100,
    )
    hs_query.query_endpoint(
        svc,
        harness_req,
        "2026-11-19T00:00:00Z",
        "2026-11-19T01:00:00Z",
        mask_ips=False,
    )
    assert "FROM request_facts" in client.last_sql
    assert "custom_fields['lt_run'] = 'lt-run-1'" in client.last_sql
    assert "custom_fields['pop'] = 'DEN'" in client.last_sql
    assert "custom_fields['status'] = '200'" in client.last_sql
    assert "(event_timestamp >= toDateTime64('2026-11-19 00:00:00.000', 3, 'UTC'))" in client.last_sql
    assert "custom_fields['ts_ms']" not in client.last_sql

    rum_req = DashboardQueryRequest(
        sql="SELECT pop, city, count() AS n FROM client_vitals GROUP BY pop, city",
        max_rows=100,
    )
    hs_query.query_endpoint(
        svc,
        rum_req,
        "2026-11-19T00:00:00Z",
        "2026-11-19T01:00:00Z",
        mask_ips=False,
    )
    assert "FROM rum_vitals_facts" in client.last_sql
    assert "custom_fields['pop']" not in client.last_sql
    assert "SELECT pop, city" in client.last_sql


@pytest.mark.parametrize(
    "bad_sql",
    [
        "SELECT * FROM url('http://169.254.169.254/latest/meta-data/', 'CSV', 'a String')",
        "SELECT * FROM remote('127.0.0.1:9000', 'system', 'tables')",
        "SELECT * FROM s3('https://evil.example/data.parquet')",
        "SELECT * FROM file('/etc/passwd', 'LineAsString')",
        "SELECT * FROM rum_events LIMIT 1",
        "SELECT `url` FROM ``logs`` LIMIT 1",
        "SELECT url FROM logs -- trailing comment",
    ],
)
def test_query_endpoint_rejects_unsafe_table_functions_internal_tables_and_comments(bad_sql):
    client = _RecordingConsoleClient()
    svc = SimpleNamespace(service_id="svc_alpha", client=client)
    req = DashboardQueryRequest(sql=bad_sql, max_rows=10)
    with pytest.raises(PermissionError):
        hs_query.query_endpoint(
            svc,
            req,
            "2026-11-19T00:00:00Z",
            "2026-11-19T01:00:00Z",
            mask_ips=False,
        )
    assert client.last_sql == ""


@pytest.mark.security_regression
@pytest.mark.parametrize(
    ("raw_table", "expected_fact_table"),
    [
        ("request_facts", "request_facts"),
        ("rum_vitals_facts", "rum_vitals_facts"),
        ("rum_error_facts", "rum_error_facts"),
        ("rum_page_load_facts", "rum_vitals_facts"),
    ],
)
def test_direct_fact_tables_and_rum_page_load_facts_enforce_table_filters(
    raw_table: str, expected_fact_table: str
) -> None:
    client = _RecordingConsoleClient()
    svc = SimpleNamespace(service_id="svc_alpha", client=client)
    req = DashboardQueryRequest(sql=f"SELECT count() AS n FROM {raw_table}", max_rows=10)
    hs_query.query_endpoint(
        svc,
        req,
        "2026-11-19T00:00:00Z",
        "2026-11-19T01:00:00Z",
        mask_ips=False,
    )
    assert f"FROM {expected_fact_table}" in client.last_sql
    atf_raw = client.last_settings.get("additional_table_filters")
    assert isinstance(atf_raw, str)
    atf = ast.literal_eval(atf_raw)
    assert isinstance(atf, dict) and expected_fact_table in atf
    assert "svc_alpha" in atf[expected_fact_table]
    assert "high_scale_batch_publications FINAL" not in atf[expected_fact_table]
    assert (
        "GROUP BY generation, batch_id HAVING argMax(publication_state, manifest_version) = 'visible'"
        in atf[expected_fact_table]
    )

    view_name = f"masked_{expected_fact_table}_v1"
    hs_query.query_endpoint(
        svc,
        req,
        "2026-11-19T00:00:00Z",
        "2026-11-19T01:00:00Z",
        mask_ips=True,
        tables={expected_fact_table: view_name},
    )
    assert f"FROM {view_name}" in client.last_sql
    view_atf_raw = client.last_settings.get("additional_table_filters")
    assert isinstance(view_atf_raw, str)
    view_atf = ast.literal_eval(view_atf_raw)
    assert view_name in view_atf
    assert "event_timestamp >=" in view_atf[view_name]


@pytest.mark.security_regression
def test_subquery_scoped_rewriting_aliases_map_keys_and_union_all() -> None:
    client = _RecordingConsoleClient()
    svc = SimpleNamespace(service_id="svc_alpha", client=client)

    alias_req = DashboardQueryRequest(
        sql="SELECT custom_fields['logs'] AS lg, custom_fields['client_vitals'] AS cv, url as pop, status AS  city FROM logs",
        max_rows=20,
    )
    hs_query.query_endpoint(svc, alias_req, "2026-11-19T00:00:00Z", "2026-11-19T01:00:00Z", mask_ips=False)
    assert "custom_fields['logs']" in client.last_sql
    assert "custom_fields['client_vitals']" in client.last_sql
    assert "url as pop" in client.last_sql
    assert "custom_fields['status'] AS  city" in client.last_sql

    union_req = DashboardQueryRequest(
        sql="SELECT pop, city FROM client_vitals UNION ALL SELECT pop, city FROM logs",
        max_rows=20,
    )
    hs_query.query_endpoint(svc, union_req, "2026-11-19T00:00:00Z", "2026-11-19T01:00:00Z", mask_ips=False)
    assert "SELECT pop, city FROM rum_vitals_facts" in client.last_sql
    assert "SELECT custom_fields['pop'], custom_fields['city'] FROM request_facts" in client.last_sql
    atf_raw = client.last_settings.get("additional_table_filters")
    assert isinstance(atf_raw, str)
    atf = ast.literal_eval(atf_raw)
    assert isinstance(atf, dict)
    assert "rum_vitals_facts" in atf and "request_facts" in atf


@pytest.mark.security_regression
def test_query_endpoint_isolates_tables_cache_key_and_redacts_18_pii_columns(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    hs_query._HS_QUERY_RESULT_CACHE.clear()

    calls: list[str] = []

    class _RowClient:
        _table_filters_verified = True

        def execute(self, sql: str, params: dict[str, Any] | None = None, *, settings: dict[str, Any] | None = None):
            calls.append(sql)
            return [
                {
                    "oip": "151.101.1.9",
                    "c_ip": "198.51.100.7",
                    "edge_sid": "sid-secret-1",
                    "cookie_session": "cook-secret-1",
                    "arbitrary_alias": "203.0.113.55",
                }
            ]

    svc = SimpleNamespace(service_id="svc_alpha", client=_RowClient())
    req = DashboardQueryRequest(sql="SELECT count() AS n FROM logs", max_rows=10)

    hs_query.query_endpoint(
        svc,
        req,
        "2026-11-19T00:00:00Z",
        "2026-11-19T01:00:00Z",
        mask_ips=True,
        tables={"request_facts": "masked_req_v1"},
    )
    out2 = hs_query.query_endpoint(
        svc,
        req,
        "2026-11-19T00:00:00Z",
        "2026-11-19T01:00:00Z",
        mask_ips=True,
        tables={"request_facts": "masked_req_v2"},
    )
    assert len(calls) == 2
    assert "FROM masked_req_v1" in calls[0]
    assert "FROM masked_req_v2" in calls[1]
    row = out2["data"][0]
    assert row["oip"] == "[redacted]"
    assert row["c_ip"] == "[redacted]"
    assert row["edge_sid"] == "[redacted]"
    assert row["cookie_session"] == "[redacted]"
    assert row["arbitrary_alias"] == "203.0.113.xxx"
    hs_query._HS_QUERY_RESULT_CACHE.clear()


@pytest.mark.security_regression
def test_comma_lateral_nested_union_and_parenthesized_cte_rewrite_and_filter() -> None:
    client = _RecordingConsoleClient()
    svc = SimpleNamespace(service_id="svc_alpha", client=client)
    masked_tables = {
        "request_facts": "fla_cv_m_req",
        "rum_vitals_facts": "fla_cv_m_vit",
        "rum_error_facts": "fla_cv_m_err",
    }

    hs_query.query_endpoint(
        svc,
        DashboardQueryRequest(sql="SELECT r.client_ip, v.pop FROM client_vitals v, request_facts r", max_rows=10),
        "2026-11-19T00:00:00Z",
        "2026-11-19T01:00:00Z",
        mask_ips=True,
        tables=masked_tables,
    )
    assert "FROM fla_cv_m_vit v, fla_cv_m_req r" in client.last_sql
    assert "v.pop" in client.last_sql
    atf1 = ast.literal_eval(client.last_settings["additional_table_filters"])
    assert set(atf1) == {"fla_cv_m_vit", "fla_cv_m_req"}

    hs_query.query_endpoint(
        svc,
        DashboardQueryRequest(sql="SELECT b.client_ip FROM logs a CROSS JOIN LATERAL request_facts b", max_rows=10),
        "2026-11-19T00:00:00Z",
        "2026-11-19T01:00:00Z",
        mask_ips=True,
        tables=masked_tables,
    )
    assert "FROM fla_cv_m_req a CROSS JOIN LATERAL fla_cv_m_req b" in client.last_sql
    assert "request_facts" not in client.last_sql.replace("fla_cv_m_req", "")
    atf2 = ast.literal_eval(client.last_settings["additional_table_filters"])
    assert set(atf2) == {"fla_cv_m_req"}

    hs_query.query_endpoint(
        svc,
        DashboardQueryRequest(
            sql="SELECT * FROM ((SELECT url FROM logs) UNION ALL (SELECT page_url FROM rum_page_load_facts))",
            max_rows=10,
        ),
        "2026-11-19T00:00:00Z",
        "2026-11-19T01:00:00Z",
        mask_ips=True,
        tables=masked_tables,
    )
    assert "FROM fla_cv_m_req" in client.last_sql
    assert "FROM fla_cv_m_vit" in client.last_sql
    assert "logs" not in client.last_sql and "rum_page_load_facts" not in client.last_sql
    atf3 = ast.literal_eval(client.last_settings["additional_table_filters"])
    assert set(atf3) == {"fla_cv_m_req", "fla_cv_m_vit"}

    hs_query.query_endpoint(
        svc,
        DashboardQueryRequest(
            sql="WITH a AS (SELECT count() AS c FROM client_vitals), b AS (SELECT c FROM a) (SELECT client_ip, url FROM request_facts)",
            max_rows=10,
        ),
        "2026-11-19T00:00:00Z",
        "2026-11-19T01:00:00Z",
        mask_ips=True,
        tables=masked_tables,
    )
    assert "FROM fla_cv_m_vit" in client.last_sql
    assert "FROM fla_cv_m_req" in client.last_sql
    assert "request_facts" not in client.last_sql.replace("fla_cv_m_req", "")
    atf4 = ast.literal_eval(client.last_settings["additional_table_filters"])
    assert set(atf4) == {"fla_cv_m_vit", "fla_cv_m_req"}

    hs_query.query_endpoint(
        svc,
        DashboardQueryRequest(sql="SELECT a.url, b.url FROM logs a, logs b WHERE a.req_id = b.req_id", max_rows=10),
        "2026-11-19T00:00:00Z",
        "2026-11-19T01:00:00Z",
        mask_ips=False,
    )
    assert "FROM request_facts a, request_facts b" in client.last_sql
    assert "logs" not in client.last_sql

    hs_query.query_endpoint(
        svc,
        DashboardQueryRequest(sql="SELECT POP, CITY, STATUS FROM logs", max_rows=10),
        "2026-11-19T00:00:00Z",
        "2026-11-19T01:00:00Z",
        mask_ips=False,
    )
    assert (
        "SELECT custom_fields['pop'], custom_fields['city'], custom_fields['status'] FROM request_facts"
        in client.last_sql
    )

    hs_query.query_endpoint(
        svc,
        DashboardQueryRequest(sql="SELECT POP, CITY FROM client_vitals", max_rows=10),
        "2026-11-19T00:00:00Z",
        "2026-11-19T01:00:00Z",
        mask_ips=False,
    )
    assert "SELECT POP, CITY FROM rum_vitals_facts" in client.last_sql


@pytest.mark.security_regression
def test_post_allowed_tables_fails_closed_on_unmapped_tables_and_clickhouse_differentials() -> None:
    client = _RecordingConsoleClient()
    svc = SimpleNamespace(service_id="svc_alpha", client=client)

    with pytest.raises(PermissionError):
        hs_query.query_endpoint(
            svc,
            DashboardQueryRequest(sql="SELECT count() AS n FROM client_vitals", max_rows=10),
            "2026-11-19T00:00:00Z",
            "2026-11-19T01:00:00Z",
            mask_ips=True,
            tables={"request_facts": "fla_cv_m_req"},
        )
    assert client.last_sql == ""

    for bad_sql in (
        "SELECT * FROM (high_scale_batch_publications)",
        "SELECT * FROM (request_facts)",
        "SELECT url FROM logs WHERE service_id IN high_scale_batch_publications",
        "SELECT url FROM logs WHERE client_ip IN request_facts",
    ):
        with pytest.raises(PermissionError):
            hs_query.query_endpoint(
                svc,
                DashboardQueryRequest(sql=bad_sql, max_rows=10),
                "2026-11-19T00:00:00Z",
                "2026-11-19T01:00:00Z",
                mask_ips=False,
            )
        assert client.last_sql == ""


@pytest.mark.security_regression
def test_query_endpoint_redacts_nested_custom_fields_and_embedded_url_ips_when_masked() -> None:
    class _NestedRowClient:
        _table_filters_verified = True

        def execute(self, sql: str, params: dict[str, Any] | None = None, *, settings: dict[str, Any] | None = None):
            return [
                {
                    "custom_fields": {
                        "cookie_session": "nested-cs-secret",
                        "edge_sid": "nested-sid",
                        "oip": "151.101.1.10",
                        "c_ip": "198.51.100.8",
                    },
                    "url": "/cb?client=198.51.100.44",
                    "ua": "Mozilla/5.0 Chrome/131.0.0.0 client=2001:db8:abcd::99",
                }
            ]

    svc = SimpleNamespace(service_id="svc_alpha", client=_NestedRowClient())
    out = hs_query.query_endpoint(
        svc,
        DashboardQueryRequest(sql="SELECT custom_fields, url, ua FROM logs", max_rows=10),
        "2026-11-19T00:00:00Z",
        "2026-11-19T01:00:00Z",
        mask_ips=True,
        tables={"request_facts": "fla_cv_m_req"},
    )
    row = out["data"][0]
    assert row["custom_fields"]["cookie_session"] == "[redacted]"
    assert row["custom_fields"]["edge_sid"] == "[redacted]"
    assert row["custom_fields"]["oip"] == "151.101.1.xxx"
    assert row["custom_fields"]["c_ip"] == "198.51.100.xxx"
    assert row["url"] == "/cb?client=198.51.100.xxx"
    assert row["ua"] == "Mozilla/5.0 Chrome/131.0.0.0 client=2001:db8:abcd::"


@pytest.mark.security_regression
def test_console_access_masked_keys_matches_18_shared_pii_keys_and_masks_underscore_origin_keys() -> None:
    from backend.core.share_db import SHARED_PII_KEYS
    from backend.high_scale.postgres_control import console_access

    assert len(SHARED_PII_KEYS) == 18
    assert set(console_access.MASKED_KEYS) == set(SHARED_PII_KEYS)
    assert console_access.MASKED_KEYS == tuple(sorted(SHARED_PII_KEYS))

    view_sql = console_access._view_select(
        "fla_db",
        "request_facts",
        [
            ("service_id", "String"),
            ("client_ip", "String"),
            ("custom_fields", "Map(String, String)"),
        ],
        "svc_alpha",
        masked=True,
    )
    for key in ("c_ip", "fastly_client_ip", "oip", "true_client_ip", "x_forwarded_for"):
        assert f"'{key}'" in view_sql, f"Masked ClickHouse view missing PII key {key!r}"


@pytest.mark.security_regression
def test_console_access_cmcd_alias_masking_and_aliased_predicate_coercion() -> None:
    from backend.config import ClickHouseConfig
    from backend.core.share_db import CMCD_SESSION_ALIAS_KEYS, SHARED_PII_KEYS
    from backend.high_scale.postgres_control import console_access
    from backend.high_scale.query import _rewrite_console_sql_with_canonicals

    assert len(console_access.MASKED_KEYS) == 18
    assert console_access.MASKED_KEYS == tuple(sorted(SHARED_PII_KEYS))
    columns = [
        ("service_id", "String"),
        ("publication_state", "String"),
        ("batch_id", "String"),
        ("event_timestamp", "DateTime64(3, 'UTC')"),
        ("url", "String"),
        ("client_ip", "String"),
        ("custom_fields", "Map(String, String)"),
        ("cmcd", "Map(String, String)"),
    ]
    masked_view_sql = console_access._view_select("default", "request_facts", columns, "svc_a", masked=True)
    for alias_key in (*sorted(CMCD_SESSION_ALIAS_KEYS), "cmcd.sid", "cmcd.cid", "cmcd.session"):
        assert f"'{alias_key}'" in masked_view_sql, f"Masked Map view DDL missing {alias_key!r}"

    seen_queries: list[str] = []

    class _FakeCH:
        def execute(self, sql: str, *args: object, **kwargs: object) -> list[dict[str, int]]:
            seen_queries.append(sql)
            return [{"n": 0}]

        def close(self) -> None:
            pass

    secret = bytes(range(40, 88))
    clients = console_access.ConsoleClients(
        settings=ClickHouseConfig(host="127.0.0.1", port=8123, database="default", user="default", password=""),
        secret=secret,
        client_factory=lambda _cfg: _FakeCH(),
    )
    assert clients.client_for("svc_a", masked=True) is not None
    req_mask_check = next(q for q in seen_queries if "request_facts" in q and "client_ip !=" in q)
    for check_expr in (
        "cmcd['cmcd_sid']",
        "cmcd['cmcd_cid']",
        "cmcd['cmcd_session']",
        "cmcd['cmcd.sid']",
        "custom_fields['cmcd_sid']",
    ):
        assert check_expr in req_mask_check, f"_assert_isolated missing {check_expr} check in {req_mask_check}"

    rewritten = _rewrite_console_sql_with_canonicals(
        "SELECT a.url, b.status FROM logs AS a JOIN logs AS b ON a.url = b.url WHERE a.edge = true AND a.status >= 200",
        svc_table="`default`.`fla_cv_masked`",
        names={"request_facts": "fla_cv_masked"},
    )[0]
    assert "a.lower(" not in rewritten
    assert "a.toFloat64OrZero(" not in rewritten
    assert "lower(a.custom_fields['edge']) IN ('true', '1')" in rewritten
    assert "toFloat64OrZero(a.custom_fields['status']) >= 200" in rewritten


@pytest.mark.security_regression
def test_bug_hs_console_cf_pii_01_excludes_materialized_cf_columns_and_redacts_defense_in_depth() -> None:
    import re
    from pathlib import Path

    from backend.config import ClickHouseConfig
    from backend.core.clickhouse import client as ch_client
    from backend.core.share_db import apply_pii_policy, is_saved_view_pii_key
    from backend.high_scale.postgres_control import console_access

    assert len(console_access.MASKED_KEYS) == 18

    schema_sql = (Path(__file__).resolve().parents[2] / "backend/high_scale/sql/request_schema.sql").read_text(
        encoding="utf-8"
    )
    create_match = re.search(r"CREATE TABLE IF NOT EXISTS request_facts\s*\((.*?)\)\s*ENGINE", schema_sql, re.S)
    assert create_match is not None
    describe_rows: list[dict[str, str]] = []

    def _describe(column_ddl: str) -> None:
        col_parts = column_ddl.strip().split(None, 1)
        if len(col_parts) == 2:
            col_type, _, materialized = col_parts[1].partition(" MATERIALIZED ")
            default_type = "MATERIALIZED" if materialized else ""
            describe_rows.append({"name": col_parts[0].strip("`"), "type": col_type, "default_type": default_type})

    depth = 0
    buf = ""
    for ch in re.sub(r"(?m)^--.*\n", "", create_match.group(1)):
        depth += (ch == "(") - (ch == ")")
        if ch == "," and depth == 0:
            _describe(buf)
            buf = ""
        else:
            buf += ch
    if buf.strip():
        _describe(buf)
    describe_rows.append({"name": "_alias_secret", "type": "String", "default_type": "ALIAS"})
    assert sum(1 for r in describe_rows if r["name"].startswith("_cf_")) == len(ch_client._MATERIALIZED_CF_KEYS)

    class _SchemaAdminCH:
        def __init__(self) -> None:
            self.statements: list[str] = []

        def execute(self, sql: str, *_a: Any, **_kw: Any) -> list[dict[str, str]]:
            self.statements.append(sql)
            if sql.startswith("DESCRIBE TABLE"):
                if "request_facts" in sql:
                    return [
                        *describe_rows,
                        {"name": "_cf_materialized_secret", "type": "String", "default_type": "MATERIALIZED"},
                    ]
                return [
                    {"name": "service_id", "type": "LowCardinality(String)", "default_type": ""},
                    {"name": "client_id", "type": "String", "default_type": ""},
                ]
            if "FROM system.tables" in sql:
                all_views = [
                    *console_access.console_tables("svc_a", True).values(),
                    *console_access.console_tables("svc_a", False).values(),
                ]
                return [{"name": v} for v in all_views]
            return []

    secret = bytes(range(32, 80))
    admin = _SchemaAdminCH()
    console_access.provision_console_access(admin, "default", "svc_a", secret)
    masked_req_view = console_access.console_tables("svc_a", masked=True)["request_facts"]
    create_masked_stmt = next(s for s in admin.statements if f"CREATE VIEW `default`.`{masked_req_view}`" in s)
    select_body = create_masked_stmt.split(" AS SELECT ", 1)[1]
    proj_parts: list[str] = []
    p_depth = 0
    p_buf = ""
    i = 0
    while i < len(select_body):
        if p_depth == 0 and select_body.startswith(" FROM ", i):
            break
        ch = select_body[i]
        p_depth += (ch == "(") - (ch == ")")
        if ch == "," and p_depth == 0:
            proj_parts.append(p_buf.strip())
            p_buf = ""
        else:
            p_buf += ch
        i += 1
    if p_buf.strip():
        proj_parts.append(p_buf.strip())
    projected_cols = [
        (m.group(1) if (m := re.search(r"\bAS\s+`([^`]+)`\s*$", expr)) else expr.strip("`")) for expr in proj_parts
    ]
    assert projected_cols and "custom_fields" in projected_cols
    assert not any(col.startswith("_cf_") for col in projected_cols)
    assert "_cf_materialized_secret" not in create_masked_stmt
    assert "mapUpdate(mapFilter(" in create_masked_stmt
    for row in describe_rows:
        name = row["name"]
        if name.startswith("_cf_") and len(name) > 4:
            key = name[4:]
            if console_access._is_console_pii_identifier(key):
                assert f"'{key}', if(toString(`{name}`) = '', '', '[redacted]')" in create_masked_stmt
            elif key == "pop":
                assert f"'pop', toString(`{name}`)" in create_masked_stmt
    assert "_alias_secret" not in create_masked_stmt

    keys_sql = ", ".join(f"'{k}'" for k in console_access._MAP_MASKED_KEYS)
    for col_name in ("_cf_cookie_session", "_cf_cid", "_cf_edge_sid", "_cf_oip", "_cf_cmcd_sid", "cmcd_sid"):
        red_expr = console_access._redaction(col_name, "LowCardinality(String)", keys_sql)
        assert red_expr is not None and "[redacted]" in red_expr, f"Expected scalar redaction for {col_name}"
    assert console_access._redaction("_cf_pop", "LowCardinality(String)", keys_sql) is None

    class _LeakyCfViewCH:
        def __init__(self) -> None:
            self.closed = False

        def execute(self, sql: str, *_a: Any, **_kw: Any) -> list[dict[str, Any]]:
            if sql.startswith("DESCRIBE TABLE"):
                return [
                    {"name": "service_id", "type": "String"},
                    {"name": "_cf_cookie_session", "type": "LowCardinality(String)"},
                ]
            return [{"n": 0}]

        def close(self) -> None:
            self.closed = True

    leaky_cf = _LeakyCfViewCH()
    leaky_mgr = console_access.ConsoleClients(
        settings=ClickHouseConfig(host="127.0.0.1", port=8123, database="default", user="default", password=""),
        secret=secret,
        client_factory=lambda _cfg: leaky_cf,
    )
    with pytest.raises(RuntimeError, match="masking"):
        leaky_mgr.client_for("svc_a", masked=True)
    assert leaky_cf.closed is True

    for pii_cf in ("_cf_cookie_session", "_cf_cid", "_cf_edge_sid", "_cf_oip", "_cf_cmcd_sid"):
        assert is_saved_view_pii_key(pii_cf) is True, f"Expected {pii_cf} to be classified as PII"
    raw_cf_rows = [
        {
            "_cf_cookie_session": "SECRET_SESS_TOKEN_999",
            "_cf_cid": "SECRET_CID_888",
            "_cf_edge_sid": "SECRET_EDGE_SID_777",
            "_cf_oip": "198.51.100.77",
            "_cf_pop": "DEN",
        }
    ]
    assert apply_pii_policy([dict(raw_cf_rows[0])], {"mask_ips": True}) == [
        {
            "_cf_cookie_session": "[redacted]",
            "_cf_cid": "[redacted]",
            "_cf_edge_sid": "[redacted]",
            "_cf_oip": "198.51.100.xxx",
            "_cf_pop": "DEN",
        }
    ]

    class _RawCfRowClient:
        _table_filters_verified = True

        def execute(self, *_a: Any, **_kw: Any) -> list[dict[str, str]]:
            return [dict(raw_cf_rows[0])]

    ep_res = hs_query.query_endpoint(
        SimpleNamespace(service_id="svc_alpha", client=_RawCfRowClient()),
        DashboardQueryRequest(sql="SELECT * FROM logs LIMIT 1", max_rows=10),
        "2026-11-19T00:00:00Z",
        "2026-11-19T01:00:00Z",
        mask_ips=True,
    )
    assert ep_res["data"][0]["custom_fields"] == {}
    assert all(not key.startswith("_cf_") for key in ep_res["data"][0])

    rec = _RecordingConsoleClient()
    svc = SimpleNamespace(service_id="svc_alpha", client=rec)
    for bad_cf_sql in (
        "SELECT _cf_cid FROM logs",
        "SELECT a._cf_cookie_session FROM logs AS a",
        "SELECT url FROM logs WHERE _cf_oip != ''",
    ):
        with pytest.raises(ValueError, match="_cf_"):
            hs_query.query_endpoint(
                svc,
                DashboardQueryRequest(sql=bad_cf_sql, max_rows=10),
                "2026-11-19T00:00:00Z",
                "2026-11-19T01:00:00Z",
                mask_ips=True,
            )
    hs_query.query_endpoint(
        svc,
        DashboardQueryRequest(sql="SELECT '_cf_cid' AS sample_lit, url FROM logs", max_rows=10),
        "2026-11-19T00:00:00Z",
        "2026-11-19T01:00:00Z",
        mask_ips=True,
    )
    assert "'_cf_cid'" in rec.last_sql
    comment_rewritten = hs_query._rewrite_console_sql_with_canonicals(
        "SELECT url -- _cf_cid\n/* _cf_cookie_session */ FROM logs",
        svc_table="svc_alpha",
        names={"request_facts": "fla_cv_masked"},
    )[0]
    assert "FROM fla_cv_masked" in comment_rewritten

    ch_client = ClickHouseClient(
        svcconfig.ClickHouseConfig(host="localhost", port=8123, database="default", user="default", password=""),
        transport=httpx.MockTransport(lambda _r: httpx.Response(200, json={"data": []})),
    )
    ch_client._enable_cf_rewrite_in_tests = True
    view_query = "SELECT custom_fields['url'], custom_fields['cookie_session'] FROM fla_cv_1234_m_request_facts"
    assert ch_client.rewrite_publication_fence(view_query) == view_query
    table_query = "SELECT custom_fields['pop'] FROM request_facts"
    assert "`_cf_pop`" in ch_client.rewrite_publication_fence(table_query)


@pytest.mark.security_regression
def test_console_rewrites_request_timestamp_with_millisecond_recovery() -> None:
    from backend.high_scale.query import _rewrite_console_sql_with_canonicals

    names = {"request_facts": "request_facts", "rum_vitals_facts": "rum_vitals_facts"}
    for sql in (
        "SELECT timestamp FROM logs WHERE timestamp >= '2026-09-11T20:00:00.100Z' ORDER BY timestamp",
        "SELECT r.timestamp AS recorded FROM logs AS r WHERE r.timestamp >= '2026-09-11T20:00:00.100Z'",
    ):
        rewritten, _ = _rewrite_console_sql_with_canonicals(sql, svc_table="svc_alpha", names=names)
        assert "toInt64OrNull(" in rewritten
        assert "custom_fields['ts_ms']" in rewritten
    rum, _ = _rewrite_console_sql_with_canonicals(
        "SELECT timestamp FROM client_vitals", svc_table="svc_alpha", names=names
    )
    assert "custom_fields" not in rum


@pytest.mark.security_regression
def test_console_precise_request_time_scope_preserves_legacy_rows() -> None:
    from backend.high_scale.query import _table_filters

    scope = _table_filters("svc", "2026-09-11T20:00:00.100Z", "2026-09-11T20:00:00.211Z", {"request_facts": "request"})
    assert "2026-09-11 20:00:00.000000" in scope
    assert "custom_fields" in scope
    assert "2026-09-11 20:00:00.100000" in scope
    assert "2026-09-11 20:00:00.211000" in scope


def test_console_request_time_scope_checks_recovered_exact_second_end() -> None:
    scope = hs_query._table_filters("svc", None, "2026-09-11T20:00:00Z", {"request_facts": "request"})
    assert "custom_fields" in scope


def test_console_star_projects_recovered_request_timestamp() -> None:
    rows = hs_query.canonicalize_request_star_rows(
        [
            {"event_timestamp": "2026-09-11 20:00:00.000", "custom_fields": {"ts_ms": "1789156800078"}},
            {"event_timestamp": "2026-09-11 20:00:00.000", "custom_fields": {"ts_ms": "not-a-number"}},
        ]
    )
    assert datetime.fromisoformat(rows[0]["timestamp"]) == datetime(2026, 9, 11, 20, 0, 0, 78000, tzinfo=UTC)
    assert rows[1]["timestamp"] == "2026-09-11 20:00:00.000"


@pytest.mark.security_regression
@pytest.mark.parametrize(
    "sql",
    [
        "SELECT timestamp, url FROM logs ORDER BY timestamp",
        "SELECT timestamp, url FROM logs WHERE timestamp >= '2026-09-11T20:00:00.100Z' ORDER BY timestamp",
        "SELECT r.timestamp, r.url FROM logs AS r ORDER BY r.timestamp",
        "SELECT r.timestamp AS timestamp, r.url FROM logs AS r ORDER BY r.timestamp",
        "WITH q AS (SELECT timestamp, url FROM logs) SELECT q.timestamp, q.url FROM q ORDER BY q.timestamp",
    ],
)
def test_console_precise_request_time_scope_executes_in_clickhouse(sql) -> None:
    from uuid import uuid4

    from chdb import session as chdb

    db = chdb.Session()
    db_name = f"qfh_{uuid4().hex[:12]}"
    try:
        db.query(f"CREATE DATABASE {db_name}")
        db.query(f"USE {db_name}")
        db.query(
            "CREATE TABLE request_facts (service_id String, event_timestamp DateTime64(3, 'UTC'), "
            "custom_fields Map(String, String), url String, batch_id UUID, publication_state String) "
            "ENGINE=Memory"
        )
        db.query(
            "CREATE TABLE high_scale_batch_publications "
            "(service_id String, domain String, generation String, batch_id UUID, "
            "publication_state String, manifest_version UInt64) "
            "ENGINE=ReplacingMergeTree(manifest_version) ORDER BY (service_id, domain, generation, batch_id)"
        )
        db.query(
            "INSERT INTO high_scale_batch_publications VALUES "
            "('svc','request','1','00000000-0000-0000-0000-000000000001','visible',1)"
        )
        db.query(
            "INSERT INTO request_facts VALUES "
            "('svc','2026-09-11 20:00:00',map('ts_ms','1789156800078'),'/before',"
            "'00000000-0000-0000-0000-000000000001','visible'),"
            "('svc','2026-09-11 20:00:00',map('ts_ms','1789156800211'),'/inside',"
            "'00000000-0000-0000-0000-000000000001','visible'),"
            "('other','2026-09-11 20:00:00',map('ts_ms','1789156800211'),'/other',"
            "'00000000-0000-0000-0000-000000000001','visible')"
        )

        class Client:
            _table_filters_verified = True

            def execute(self, query, params=None, settings=None, rewrite_cf=True):
                scope = settings["additional_table_filters"]
                result = db.query(f"{query} SETTINGS additional_table_filters = {scope}", "JSONEachRow")
                return [json.loads(line) for line in str(result).splitlines()]

        service = SimpleNamespace(service_id="svc", client=Client())
        result = hs_query.query_endpoint(
            service,
            DashboardQueryRequest(sql=sql),
            "2026-09-11T20:00:00.100Z",
            "2026-09-11T20:00:00.300Z",
            mask_ips=False,
        )
        assert result["data"] == [{"timestamp": "2026-09-11 20:00:00.211", "url": "/inside"}]
        result = hs_query.query_endpoint(
            service,
            DashboardQueryRequest(sql=sql),
            "2026-09-11T19:59:59Z",
            "2026-09-11T20:00:00Z",
            mask_ips=False,
        )
        assert result["data"] == []
    finally:
        db.query(f"DROP DATABASE IF EXISTS {db_name}")
        db.close()


@pytest.mark.security_regression
def test_catalog_cf_fields_dquote_aliases_and_cte_subquery_rewriting() -> None:
    from backend.high_scale.query import _rewrite_console_sql_with_canonicals

    names = {"request_facts": "hs_test.v_req_m"}

    q_join = _rewrite_console_sql_with_canonicals(
        "SELECT a.url FROM logs AS a JOIN logs AS b ON a.url = b.url "
        "WHERE a.edge = true AND a.status >= 200 AND a.bot_score > 50 AND a.waf = false AND a.is_bot = true",
        svc_table="svc_alpha",
        names=names,
    )[0]
    assert "toFloat64OrZero(a.custom_fields['bot_score']) > 50" in q_join
    assert "lower(a.custom_fields['is_bot']) IN ('true', '1')" in q_join

    q_dquote_tbl = _rewrite_console_sql_with_canonicals(
        'SELECT "a".url FROM logs AS "a" WHERE "a".edge = true AND "a".status >= 200',
        svc_table="svc_alpha",
        names=names,
    )[0]
    assert '"a".lower(' not in q_dquote_tbl
    assert '"a".toFloat64OrZero(' not in q_dquote_tbl
    assert "lower(\"a\".custom_fields['edge']) IN ('true', '1')" in q_dquote_tbl
    assert "toFloat64OrZero(\"a\".custom_fields['status']) >= 200" in q_dquote_tbl

    q_dquote_col = _rewrite_console_sql_with_canonicals(
        "SELECT url AS \"custom_fields['edge'] = true\" FROM logs WHERE edge = true",
        svc_table="svc_alpha",
        names=names,
    )[0]
    assert "AS \"custom_fields['edge'] = true\"" in q_dquote_col
    assert "WHERE lower(custom_fields['edge']) IN ('true', '1')" in q_dquote_col

    q_cte = _rewrite_console_sql_with_canonicals(
        "WITH q AS (SELECT url, status FROM logs WHERE edge = true AND is_ipv6 = true) SELECT url FROM q WHERE status = 200",
        svc_table="svc_alpha",
        names=names,
    )[0]
    assert "custom_fields['status'] AS status" in q_cte
    outer_cte = q_cte.split("SELECT url FROM q", 1)[1]
    assert "custom_fields" not in outer_cte
    assert "status = '200'" in outer_cte

    q_sub = _rewrite_console_sql_with_canonicals(
        "SELECT sub.url FROM (SELECT status, url FROM logs) AS sub WHERE sub.status >= 200",
        svc_table="svc_alpha",
        names=names,
    )[0]
    assert "custom_fields['status'] AS status" in q_sub
    outer_sub = q_sub.rsplit("WHERE", 1)[1]
    assert "custom_fields" not in outer_sub
    assert "toFloat64OrZero(sub.status) >= 200" in outer_sub

    q_star_cte = _rewrite_console_sql_with_canonicals(
        "WITH q AS (SELECT * FROM logs WHERE edge = true) SELECT q.url, q.bot_score FROM q WHERE q.status = 200",
        svc_table="svc_alpha",
        names=names,
    )[0]
    outer_star = q_star_cte.split(") SELECT", 1)[1]
    assert "q.custom_fields['bot_score']" in outer_star
    assert "q.custom_fields['status'] = '200'" in outer_star


@pytest.mark.security_regression
def test_admin_console_cf_fence_and_boolean_alias_col_list_parity() -> None:
    from backend.high_scale.query import _rewrite_console_sql_with_canonicals

    captured_queries: list[str] = []

    def _ch_handler(req: httpx.Request) -> httpx.Response:
        body_text = req.content.decode("utf-8", errors="replace")
        if "SELECT 1" in body_text and "additional_table_filters" in str(req.url):
            return httpx.Response(200, json={"data": [{"1": 1}]})
        captured_queries.append(body_text)
        return httpx.Response(200, json={"data": [{"url": "/ok", "pop": "DEN"}]})

    ch_client = ClickHouseClient(
        svcconfig.ClickHouseConfig(host="localhost", port=8123, database="default", user="default", password=""),
        transport=httpx.MockTransport(_ch_handler),
    )
    ch_client._enable_cf_rewrite_in_tests = True
    ch_client._table_filters_verified = True  # type: ignore[attr-defined]
    try:
        svc = SimpleNamespace(service_id="svc_alpha", client=ch_client)
        for admin_sql in (
            "WITH q AS (SELECT * FROM logs) SELECT q.url, q.pop FROM q WHERE q.status = 200 ORDER BY q.url",
            "SELECT sub.url, sub.pop FROM (SELECT * FROM logs) AS sub WHERE sub.status = 200 ORDER BY sub.url",
            "SELECT url, pop, status FROM logs WHERE status = 200",
        ):
            captured_queries.clear()
            hs_query.query_endpoint(
                svc,
                DashboardQueryRequest(sql=admin_sql, max_rows=10),
                "2026-11-19T00:00:00Z",
                "2026-11-19T01:00:00Z",
                mask_ips=False,
                tables=None,
            )
            assert len(captured_queries) == 1
            emitted_admin = captured_queries[0]
            assert "custom_fields['pop']" in emitted_admin
            if "SELECT * FROM logs" in admin_sql:
                assert "WITH __fla_req_facts AS (" in emitted_admin
                assert "q.`_cf_pop`" not in emitted_admin and "sub.`_cf_pop`" not in emitted_admin
            else:
                assert "if(`_cf_pop` != '', `_cf_pop`, custom_fields['pop'])" in emitted_admin
                assert "if(`_cf_status` != '', `_cf_status`, custom_fields['status'])" in emitted_admin

        from backend.high_scale.postgres_control import console_access

        captured_queries.clear()
        hs_query.query_endpoint(
            svc,
            DashboardQueryRequest(sql="SELECT url, pop, status FROM logs WHERE status = 200", max_rows=10),
            "2026-11-19T00:00:00Z",
            "2026-11-19T01:00:00Z",
            mask_ips=True,
            tables=console_access.console_tables("svc_alpha", masked=True),
        )
        assert len(captured_queries) == 1
        assert "_cf_" not in captured_queries[0]
        assert "custom_fields['pop']" in captured_queries[0]
    finally:
        ch_client.close()

    names = {"request_facts": "hs_test.v_req_m"}

    q_bool_cte = _rewrite_console_sql_with_canonicals(
        "WITH q AS (SELECT url, edge AS is_edge_hit FROM logs) SELECT url FROM q WHERE is_edge_hit = true ORDER BY url",
        svc_table="svc_alpha",
        names=names,
    )[0]
    assert "lower(is_edge_hit) IN ('true', '1')" in q_bool_cte

    q_bool_sub = _rewrite_console_sql_with_canonicals(
        "SELECT sub.url FROM (SELECT url, is_bot AS bot_flag FROM logs) AS sub WHERE sub.bot_flag = true ORDER BY sub.url",
        svc_table="svc_alpha",
        names=names,
    )[0]
    assert "lower(sub.bot_flag) IN ('true', '1')" in q_bool_sub

    q_cte_cols = _rewrite_console_sql_with_canonicals(
        "WITH q(u, st, ed) AS (SELECT url, status, edge FROM logs) SELECT u FROM q WHERE st = 200 AND ed = true ORDER BY u",
        svc_table="svc_alpha",
        names=names,
    )[0]
    outer_cte_cols = q_cte_cols.split("SELECT u FROM q", 1)[1]
    assert "st = '200'" in outer_cte_cols
    assert "lower(ed) IN ('true', '1')" in outer_cte_cols

    q_sub_cols = _rewrite_console_sql_with_canonicals(
        "SELECT sub.u FROM (SELECT url, status, edge FROM logs) AS sub(u, st, ed) WHERE sub.st = 200 AND sub.ed != false ORDER BY sub.u",
        svc_table="svc_alpha",
        names=names,
    )[0]
    outer_sub_cols = q_sub_cols.rsplit("WHERE", 1)[1]
    assert "sub.st = '200'" in outer_sub_cols
    assert "lower(sub.ed) IN ('true', '1')" in outer_sub_cols

    for raw_ne, expected_pred in (
        ("SELECT url FROM logs WHERE edge != false", "lower(custom_fields['edge']) IN ('true', '1')"),
        ("SELECT url FROM logs WHERE edge <> false", "lower(custom_fields['edge']) IN ('true', '1')"),
        ("SELECT url FROM logs WHERE edge != 'false'", "lower(custom_fields['edge']) IN ('true', '1')"),
        ("SELECT url FROM logs WHERE edge != true", "lower(custom_fields['edge']) NOT IN ('true', '1')"),
        ("SELECT url FROM logs WHERE edge <> true", "lower(custom_fields['edge']) NOT IN ('true', '1')"),
        ("SELECT url FROM logs WHERE edge <> 'true'", "lower(custom_fields['edge']) NOT IN ('true', '1')"),
    ):
        rewritten_ne = _rewrite_console_sql_with_canonicals(raw_ne, svc_table="svc_alpha", names=names)[0]
        assert expected_pred in rewritten_ne, f"Expected {expected_pred!r} in {rewritten_ne!r}"


@pytest.mark.security_regression
def test_console_col_lists_unsafe_fn_guard_and_derived_parity() -> None:
    captured_queries: list[str] = []

    def _ch_handler(req: httpx.Request) -> httpx.Response:
        body_text = req.content.decode("utf-8", errors="replace")
        if "SELECT 1" in body_text and "additional_table_filters" in str(req.url):
            return httpx.Response(200, json={"data": [{"1": 1}]})
        captured_queries.append(body_text)
        return httpx.Response(200, json={"data": [{"u": "/ok", "url": "/ok"}]})

    ch_client = ClickHouseClient(
        svcconfig.ClickHouseConfig(host="localhost", port=8123, database="default", user="default", password=""),
        transport=httpx.MockTransport(_ch_handler),
    )
    ch_client._enable_cf_rewrite_in_tests = True
    ch_client._table_filters_verified = True  # type: ignore[attr-defined]
    try:
        svc = SimpleNamespace(service_id="svc_alpha", client=ch_client)
        from backend.high_scale.postgres_control import console_access

        role_configs: list[tuple[bool, dict[str, str] | None]] = [
            (False, None),
            (False, console_access.console_tables("svc_alpha", masked=False)),
            (True, console_access.console_tables("svc_alpha", masked=True)),
        ]

        col_list_queries = (
            "WITH q(u, st, ed) AS (SELECT url, status, edge FROM logs) SELECT u FROM q WHERE st = 200 AND ed = true ORDER BY u",
            "WITH a(u, st) AS (SELECT url, status FROM logs), b(u2, st2) AS (SELECT u, st FROM a) SELECT u2 FROM b WHERE st2 = 200 ORDER BY u2",
            "SELECT sub.u FROM (SELECT url, status, edge FROM logs) AS sub(u, st, ed) WHERE sub.st = 200 AND sub.ed != true ORDER BY sub.u",
            "SELECT sub.u FROM (SELECT url, status, edge FROM logs) sub(u, st, ed) WHERE sub.st = 200 AND sub.ed != false ORDER BY sub.u",
            "WITH q AS (SELECT url, status FROM logs) SELECT t.u FROM q AS t(u, st) WHERE t.st = 200 ORDER BY t.u",
            "WITH q AS (SELECT url, status FROM logs) SELECT t.u FROM q t(u, st) WHERE t.st = 200 ORDER BY t.u",
        )
        for mask_ips, tables in role_configs:
            for sql in col_list_queries:
                captured_queries.clear()
                res = hs_query.query_endpoint(
                    svc,
                    DashboardQueryRequest(sql=sql, max_rows=10),
                    "2026-11-19T00:00:00Z",
                    "2026-11-19T01:00:00Z",
                    mask_ips=mask_ips,
                    tables=tables,
                )
                assert len(res["data"]) == 1
                assert len(captured_queries) == 1

        for forbidden_sql in (
            "SELECT file('etc/passwd', 'CSV') FROM logs",
            "SELECT * FROM file(a, b)",
            "SELECT * FROM logs JOIN url(a, b) ON 1 = 1",
            "SELECT * FROM logs LEFT JOIN remote(a, b) ON 1 = 1",
            "SELECT * FROM logs, s3(a, b)",
            "WITH q(u) AS (SELECT file(url) FROM logs) SELECT u FROM q",
            "SELECT url FROM logs WHERE remote(a, b) = 1",
        ):
            with pytest.raises((PermissionError, ValueError)):
                hs_query._reject_unsafe_functions(forbidden_sql)
            with pytest.raises((PermissionError, ValueError)):
                hs_query.query_endpoint(
                    svc,
                    DashboardQueryRequest(sql=forbidden_sql, max_rows=10),
                    "2026-11-19T00:00:00Z",
                    "2026-11-19T01:00:00Z",
                    mask_ips=False,
                    tables=None,
                )

        coercion_cases: list[tuple[str, tuple[str, ...], tuple[str, ...]]] = [
            (
                "WITH q AS (SELECT *, edge AS b1, status AS st1 FROM logs) SELECT url FROM q WHERE b1 = true AND st1 = 200 ORDER BY url",
                ("lower(b1) IN ('true', '1')", "st1 = '200'"),
                (),
            ),
            (
                "SELECT url FROM (SELECT *, edge AS b1, status AS st1 FROM logs) AS sub WHERE b1 = true AND st1 = 200 ORDER BY url",
                ("lower(b1) IN ('true', '1')", "st1 = '200'"),
                (),
            ),
            (
                "WITH q AS (SELECT url AS qurl, edge AS b1, status AS st1 FROM logs) SELECT l.url FROM logs l JOIN q ON l.url = q.qurl WHERE b1 = true AND st1 = 200 ORDER BY l.url",
                ("lower(b1) IN ('true', '1')", "st1 = '200'"),
                (),
            ),
            (
                "WITH q AS (SELECT url, status st, edge b1 FROM logs) SELECT url FROM q WHERE st = 200 AND b1 = true ORDER BY url",
                ("st = '200'", "lower(b1) IN ('true', '1')"),
                (),
            ),
            (
                "SELECT sub.url FROM (SELECT url, status st, edge b1 FROM logs) sub WHERE sub.st = 200 AND sub.b1 = true ORDER BY sub.url",
                ("sub.st = '200'", "lower(sub.b1) IN ('true', '1')"),
                (),
            ),
            (
                "WITH q1 AS (SELECT url, status, edge FROM logs), q2(u, st, ed) AS (SELECT * FROM q1) SELECT u FROM q2 WHERE st = 200 AND ed = true ORDER BY u",
                ("st = '200'", "lower(ed) IN ('true', '1')"),
                (),
            ),
            (
                "WITH q1 AS (SELECT url, status FROM logs), q2(u, st, ed) AS (SELECT q1.*, true FROM q1) SELECT u FROM q2 WHERE st = 200 AND ed = true ORDER BY u",
                ("st = '200'",),
                ("lower(ed)",),
            ),
            (
                "WITH q AS (SELECT url, edge AS b1, status AS st1 FROM logs) SELECT url FROM q WHERE true = b1 AND 200 = st1 AND 100 < st1 AND b1 IS TRUE ORDER BY url",
                ("lower(b1) IN ('true', '1')", "'200' = st1", "100 < toFloat64OrZero(st1)"),
                (),
            ),
            (
                "SELECT url FROM logs WHERE edge IS TRUE AND is_bot IS NOT TRUE AND waf IS FALSE AND is_ipv6 IS NOT FALSE AND true = edge AND 200 = status AND 500 > status",
                (
                    "lower(if(`_cf_edge` != '', `_cf_edge`, custom_fields['edge'])) IN ('true', '1')",
                    "lower(if(`_cf_is_bot` != '', `_cf_is_bot`, custom_fields['is_bot'])) NOT IN ('true', '1')",
                    "lower(if(`_cf_waf` != '', `_cf_waf`, custom_fields['waf'])) IN ('false', '0')",
                    "lower(if(`_cf_is_ipv6` != '', `_cf_is_ipv6`, custom_fields['is_ipv6'])) NOT IN ('false', '0')",
                    "'200' = if(`_cf_status` != '', `_cf_status`, custom_fields['status'])",
                    "500 > toFloat64OrZero(if(`_cf_status` != '', `_cf_status`, custom_fields['status']))",
                ),
                (),
            ),
        ]
        for sql, expected_subs, forbidden_subs in coercion_cases:
            captured_queries.clear()
            hs_query.query_endpoint(
                svc,
                DashboardQueryRequest(sql=sql, max_rows=10),
                "2026-11-19T00:00:00Z",
                "2026-11-19T01:00:00Z",
                mask_ips=False,
                tables=None,
            )
            assert len(captured_queries) == 1
            emitted = captured_queries[0]
            for exp in expected_subs:
                assert exp in emitted, f"Missing {exp!r} in emitted SQL for {sql!r}:\n{emitted}"
            for forb in forbidden_subs:
                assert forb not in emitted, f"Unexpected {forb!r} in emitted SQL for {sql!r}:\n{emitted}"
        captured_queries.clear()
        hs_query.query_endpoint(
            svc,
            DashboardQueryRequest(sql=coercion_cases[-1][0], max_rows=10),
            "2026-11-19T00:00:00Z",
            "2026-11-19T01:00:00Z",
            mask_ips=True,
            tables=console_access.console_tables("svc_alpha", masked=True),
        )
        assert len(captured_queries) == 1
        assert "_cf_" not in captured_queries[0]
        assert "lower(custom_fields['edge']) IN ('true', '1')" in captured_queries[0]
        assert "500 > toFloat64OrZero(custom_fields['status'])" in captured_queries[0]
    finally:
        ch_client.close()


def _check_duckdb(setup: str, cases: Iterable[tuple[str, list[list[str]]]]) -> None:
    if find_spec("duckdb") is None:
        return
    import duckdb

    with duckdb.connect(":memory:") as db:
        db.execute(setup)
        for sql, expected in cases:
            rows = [list(row) for row in db.execute(sql).fetchall()]
            assert rows == expected, f"Unexpected DuckDB result for {sql}: {rows}"


_REAL_CHDB_DUCKDB_PARITY_SCRIPT = r"""
import json
import tempfile
from types import SimpleNamespace

from chdb import session as chdb_session

from backend.high_scale import query as hs_query
from backend.high_scale.postgres_control import console_access
from backend.models.analytics import QueryRequest as DashboardQueryRequest

with tempfile.TemporaryDirectory(prefix="fla_collist_chdb_") as tmpdir:
    sess = chdb_session.Session(tmpdir)
    sess.query(
        "CREATE TABLE high_scale_batch_publications ("
        "service_id String, domain String, generation String, batch_id String, "
        "publication_state String, manifest_version UInt64"
        ") ENGINE = ReplacingMergeTree(manifest_version) ORDER BY (service_id, domain, generation, batch_id)"
    )
    sess.query(
        "CREATE TABLE request_facts ("
        "service_id String, batch_id String, publication_state String, "
        "event_timestamp DateTime64(6, 'UTC'), line_ordinal UInt32, "
        "url String, client_ip String, req_id String, response_size UInt64, "
        "custom_fields Map(String, String)"
        ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp, line_ordinal)"
    )
    sess.query("CREATE TABLE rum_vitals_facts (service_id String, batch_id String, publication_state String, event_timestamp DateTime64(6, 'UTC')) ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)")
    sess.query("CREATE TABLE rum_error_facts (service_id String, batch_id String, publication_state String, event_timestamp DateTime64(6, 'UTC')) ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)")

    sess.query(
        "INSERT INTO high_scale_batch_publications VALUES "
        "('svc_alpha', 'request', '1', 'b1', 'visible', 1), "
        "('svc_other', 'request', '1', 'b2', 'visible', 1)"
    )
    sess.query(
        "INSERT INTO request_facts VALUES "
        "('svc_alpha', 'b1', 'visible', '2026-11-19 00:10:00.000000', 1, '/alpha/hit', '198.51.100.10', 'req-1', 512, {'status': '200', 'edge': '1', 'pop': 'DEN'}), "
        "('svc_alpha', 'b1', 'visible', '2026-11-19 00:15:00.000000', 2, '/alpha/miss', '198.51.100.11', 'req-2', 256, {'status': '404', 'edge': '0', 'pop': 'SJC'}), "
        "('svc_other', 'b2', 'visible', '2026-11-19 00:10:00.000000', 1, '/foreign/leak', '198.51.100.99', 'req-f', 128, {'status': '200', 'edge': '1', 'pop': 'LAX'})"
    )

    current_db = str(sess.query("SELECT currentDatabase()", "TSV")).strip()
    desc_rows = json.loads(sess.query(f"DESCRIBE TABLE `{current_db}`.request_facts", "JSON").bytes())["data"]
    cols = [(r["name"], r["type"]) for r in desc_rows if str(r.get("default_type") or "").upper() not in ("MATERIALIZED", "ALIAS")]
    for masked in (False, True):
        v_map = console_access.console_tables("svc_alpha", masked=masked)
        v_sql = console_access._view_select(current_db, "request_facts", cols, "svc_alpha", masked=masked)
        sess.query(f"CREATE VIEW `{v_map['request_facts']}` AS {v_sql}")

    class _ChdbClient:
        def execute(self, sql, settings=None, rewrite_cf=False):
            s_parts = []
            for k, v in (settings or {}).items():
                val_esc = str(v).replace("\\", "\\\\").replace("'", "\\'")
                s_parts.append(f"{k} = '{val_esc}'")
            full_sql = f"{sql} SETTINGS {', '.join(s_parts)}" if s_parts else sql
            raw = sess.query(full_sql, "JSON").bytes()
            return json.loads(raw.decode("utf-8"))["data"] if raw else []

    duck_setup = (
        "CREATE TABLE logs (timestamp TIMESTAMPTZ, line_ordinal INT, url VARCHAR, ip VARCHAR, req_id VARCHAR, response_size BIGINT, status INT, edge BOOLEAN, pop VARCHAR); "
        "INSERT INTO logs VALUES "
        "('2026-11-19T00:10:00Z', 1, '/alpha/hit', '198.51.100.10', 'req-1', 512, 200, true, 'DEN'), "
        "('2026-11-19T00:15:00Z', 2, '/alpha/miss', '198.51.100.11', 'req-2', 256, 404, false, 'SJC')"
    )

    svc = SimpleNamespace(service_id="svc_alpha", client=_ChdbClient())
    roles = [
        ("admin", False, None),
        ("raw_analyst", False, console_access.console_tables("svc_alpha", masked=False)),
        ("masked_analyst", True, console_access.console_tables("svc_alpha", masked=True)),
    ]
    parity_queries = [
        "WITH q AS (SELECT url, status FROM logs) SELECT t.u FROM q AS t(u, st) WHERE t.st = 200 ORDER BY t.u",
        "WITH q AS (SELECT url, status FROM logs) SELECT t.u FROM q t(u, st) WHERE t.st = 200 ORDER BY t.u",
        "WITH q AS (SELECT url, status FROM logs) SELECT t.u FROM logs l JOIN q AS t(u, st) ON l.url = t.u WHERE t.st = 200 ORDER BY t.u",
        "WITH q AS (SELECT url, status FROM logs) SELECT t.u FROM logs l JOIN q t(u, st) ON l.url = t.u WHERE t.st = 200 ORDER BY t.u",
        "WITH q1 AS (SELECT url, status AS x, edge AS flag FROM logs), q2 AS (SELECT url, pop, 200 AS x, true AS flag FROM logs) SELECT q1.url FROM q1 JOIN q2 ON q1.url = q2.url WHERE q1.x = 200 AND q2.x = 200 AND q1.flag = true AND q2.flag = true ORDER BY q1.url",
        "SELECT q1.url FROM (SELECT url, status AS x, edge AS flag FROM logs) AS q1 JOIN (SELECT url, pop, 200 AS x, true AS flag FROM logs) AS q2 ON q1.url = q2.url WHERE q1.x = 200 AND q2.x = 200 AND q1.flag = true AND q2.flag = true ORDER BY q1.url",
        "SELECT a.u FROM logs l JOIN (SELECT url FROM logs) AS a(u) ON l.url = a.u, (SELECT url, status FROM logs) AS b(u2, st2) WHERE a.u = b.u2 AND b.st2 = 200 ORDER BY a.u",
    ]
    expected = [["/alpha/hit"]]
    for q_sql in parity_queries:
        for role_name, mask_ips, tbls in roles:
            res = hs_query.query_endpoint(
                svc,
                DashboardQueryRequest(sql=q_sql, max_rows=10),
                "2026-11-19T00:00:00Z",
                "2026-11-19T01:00:00Z",
                mask_ips=mask_ips,
                tables=tbls,
            )
            ch_rows = [[row[col] for col in res["columns"]] for row in res["data"]]
            assert ch_rows == expected, f"Mismatch on {role_name} for {q_sql}: {ch_rows}"
    sess.close()
    check_duckdb(duck_setup, ((sql, expected) for sql in parity_queries))
"""


@pytest.mark.security_regression
def test_sql_console_allowlist_and_chdb_alias_parity() -> None:
    """Function-allowlist parser-differential hardening and real chdb/duckdb CTE/derived alias parity."""
    from backend.high_scale.postgres_control import console_access

    for comment_sql in (
        "SELECT * FROM file /* c */ ('etc/passwd', 'CSV')",
        "SELECT * FROM url -- line\n('http://169.254.169.254/', 'CSV')",
    ):
        with pytest.raises(PermissionError):
            hs_query._reject_unsafe_functions(comment_sql)

    captured_queries: list[str] = []

    def _ch_handler(req: httpx.Request) -> httpx.Response:
        body_text = req.content.decode("utf-8", errors="replace")
        if "SELECT 1" in body_text and "additional_table_filters" in str(req.url):
            return httpx.Response(200, json={"data": [{"1": 1}]})
        captured_queries.append(body_text)
        return httpx.Response(200, json={"data": [{"u": "/alpha/hit", "url": "/alpha/hit"}]})

    ch_client = ClickHouseClient(
        svcconfig.ClickHouseConfig(host="localhost", port=8123, database="default", user="default", password=""),
        transport=httpx.MockTransport(_ch_handler),
    )
    ch_client._enable_cf_rewrite_in_tests = True
    ch_client._table_filters_verified = True  # type: ignore[attr-defined]
    try:
        svc = SimpleNamespace(service_id="svc_alpha", client=ch_client)
        masked_tables = console_access.console_tables("svc_alpha", masked=True)

        bypass_payloads = (
            "SELECT trim(FROM CASE file(url) WHEN '' THEN 'a' ELSE 'b' END) AS x FROM logs",
            "SELECT trim(FROM NOT sleepEachRow(line_ordinal)) AS x FROM logs",
            "SELECT substring(url FROM CASE file(url) WHEN '' THEN 1 ELSE 2 END FOR 3) AS x FROM logs",
            "SELECT * FROM (FROM logs SELECT 1 AS a, NOT sleepEachRow(line_ordinal) AS b)",
            "SELECT * FROM (FROM logs SELECT 1 AS a, CASE file(url) WHEN '' THEN 'x' ELSE 'y' END AS b)",
            "WITH case AS (SELECT 1 FROM logs), p AS (SELECT 0.05 AS s FROM logs) SELECT x FROM p ARRAY JOIN case sleepEachRow(s) WHEN 99 THEN [0] ELSE [1] END AS x",
            "WITH case AS (SELECT 1 FROM logs), p AS (SELECT 'secret.txt' AS fp FROM logs) SELECT x FROM p ARRAY JOIN case file(fp, NULL) WHEN 'x' THEN ['a'] ELSE ['b'] END AS x",
            "WITH case AS (SELECT 1 FROM logs), p AS (SELECT 0.05 AS s FROM logs) SELECT x FROM p LEFT ARRAY JOIN [1] AS y, case sleepEachRow(s) WHEN 99 THEN [0] ELSE [1] END AS x",
        )
        for atk_sql in bypass_payloads:
            with pytest.raises(PermissionError):
                hs_query._reject_unsafe_functions(atk_sql)
            for mask_ips, tbls in ((False, None), (True, masked_tables)):
                captured_queries.clear()
                with pytest.raises(PermissionError):
                    hs_query.query_endpoint(
                        svc,
                        DashboardQueryRequest(sql=atk_sql, max_rows=10),
                        "2026-11-19T00:00:00Z",
                        "2026-11-19T01:00:00Z",
                        mask_ips=mask_ips,
                        tables=tbls,
                    )
                assert captured_queries == []

        for wrap_sql in (
            "WITH q AS (SELECT url, status FROM logs) SELECT t.u FROM q AS t(u, st) WHERE t.st = 200 ORDER BY t.u",
            "WITH q AS (SELECT url, status FROM logs) SELECT t.u FROM q t(u, st) WHERE t.st = 200 ORDER BY t.u",
            "WITH q AS (SELECT url, status FROM logs) SELECT t.u FROM logs l JOIN q AS t(u, st) ON l.url = t.u WHERE t.st = 200 ORDER BY t.u",
            "WITH q AS (SELECT url, status FROM logs) SELECT t.u FROM logs l JOIN q t(u, st) ON l.url = t.u WHERE t.st = 200 ORDER BY t.u",
        ):
            captured_queries.clear()
            hs_query.query_endpoint(
                svc,
                DashboardQueryRequest(sql=wrap_sql, max_rows=10),
                "2026-11-19T00:00:00Z",
                "2026-11-19T01:00:00Z",
                mask_ips=False,
                tables=None,
            )
            assert "(SELECT * FROM q) AS t(u, st)" in captured_queries[0]
            assert "t.st = '200'" in captured_queries[0]

        shadow_sql = (
            "WITH q1 AS (SELECT url, status AS x, edge AS flag FROM logs), "
            "q2 AS (SELECT url, pop, 200 AS x, true AS flag FROM logs) "
            "SELECT q1.url FROM q1 JOIN q2 ON q1.url = q2.url "
            "WHERE q1.x = 200 AND q2.x = 200 AND q1.flag = true AND q2.flag = true ORDER BY q1.url"
        )
        captured_queries.clear()
        hs_query.query_endpoint(
            svc,
            DashboardQueryRequest(sql=shadow_sql, max_rows=10),
            "2026-11-19T00:00:00Z",
            "2026-11-19T01:00:00Z",
            mask_ips=False,
            tables=None,
        )
        emitted_shadow = captured_queries[0]
        assert "q1.x = '200'" in emitted_shadow
        assert "q2.x = 200" in emitted_shadow
        assert "lower(q1.flag) IN ('true', '1')" in emitted_shadow
        assert "lower(q2.flag)" not in emitted_shadow

        comma_join_sql = (
            "SELECT a.u FROM logs l JOIN (SELECT url FROM logs) AS a(u) ON l.url = a.u, "
            "(SELECT url, status FROM logs) AS b(u2, st2) WHERE a.u = b.u2 AND b.st2 = 200 ORDER BY a.u"
        )
        captured_queries.clear()
        hs_query.query_endpoint(
            svc,
            DashboardQueryRequest(sql=comma_join_sql, max_rows=10),
            "2026-11-19T00:00:00Z",
            "2026-11-19T01:00:00Z",
            mask_ips=False,
            tables=None,
        )
        assert "b.st2 = '200'" in captured_queries[0]
    finally:
        ch_client.close()

    exec(_REAL_CHDB_DUCKDB_PARITY_SCRIPT, {"check_duckdb": _check_duckdb})


_REAL_CHDB_DUCKDB_SQL_GUARD_SCRIPT = r"""
import json
import tempfile
from types import SimpleNamespace

from chdb import session as chdb_session

from backend.high_scale import query as hs_query
from backend.high_scale.postgres_control import console_access
from backend.models.analytics import QueryRequest as DashboardQueryRequest

with tempfile.TemporaryDirectory(prefix="fla_canon_chdb_") as tmpdir:
    sess = chdb_session.Session(tmpdir)
    sess.query(
        "CREATE TABLE high_scale_batch_publications ("
        "service_id String, domain String, generation String, batch_id String, "
        "publication_state String, manifest_version UInt64"
        ") ENGINE = ReplacingMergeTree(manifest_version) ORDER BY (service_id, domain, generation, batch_id)"
    )
    sess.query(
        "CREATE TABLE request_facts ("
        "service_id String, batch_id String, publication_state String, "
        "event_timestamp DateTime64(6, 'UTC'), line_ordinal UInt32, "
        "url String, client_ip String, req_id String, response_size UInt64, "
        "custom_fields Map(String, String), cmcd Map(String, String)"
        ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp, line_ordinal)"
    )
    sess.query("CREATE TABLE rum_vitals_facts (service_id String, batch_id String, publication_state String, event_timestamp DateTime64(6, 'UTC')) ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)")
    sess.query("CREATE TABLE rum_error_facts (service_id String, batch_id String, publication_state String, event_timestamp DateTime64(6, 'UTC')) ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)")

    sess.query(
        "INSERT INTO high_scale_batch_publications VALUES "
        "('svc_alpha', 'request', '1', 'b1', 'visible', 1), "
        "('svc_other', 'request', '1', 'b2', 'visible', 1)"
    )
    pii_cf = (
        "{'status': '200', 'edge': '1', 'pop': 'DEN', "
        "'CMCD-Session': 'cmcd-sess-secret-99', 'cmcd-sid': 'cmcd-sid-secret-99', 'cmcd-cid': 'cmcd-cid-secret-99', "
        "'cookie-session': 'cookie-sess-secret-88', 'session-id': 'sess-id-secret-77', 'client-id': 'cid-secret-66', "
        "'edge-sid': 'esid-secret-55', 'client-ip': '198.51.100.10', 'ip-address': '198.51.100.10', "
        "'remote-addr': '198.51.100.10', 'c-ip': '198.51.100.10', 'x-forwarded-for': '198.51.100.10', "
        "'true-client-ip': '198.51.100.10', 'fastly-client-ip': '198.51.100.10', 'origin-ip': '203.0.113.5'}"
    )
    pii_cmcd = (
        "{'CMCD-Session': 'cmcd-sess-secret-99', 'Session': 'cmcd-sess-secret-99', "
        "'cmcd-sid': 'cmcd-sid-secret-99', 'cmcd-cid': 'cmcd-cid-secret-99', 'br': '3200'}"
    )
    sess.query(
        "INSERT INTO request_facts VALUES "
        f"('svc_alpha', 'b1', 'visible', '2026-11-19 00:10:00.000000', 1, '/alpha/hit', '198.51.100.10', 'req-1', 512, {pii_cf}, {pii_cmcd}), "
        "('svc_alpha', 'b1', 'visible', '2026-11-19 00:15:00.000000', 2, '/alpha/miss', '198.51.100.11', 'req-2', 256, {'status': '404', 'edge': '0', 'pop': 'SJC'}, {'br': '1600'}), "
        "('svc_other', 'b2', 'visible', '2026-11-19 00:10:00.000000', 1, '/foreign/leak', '198.51.100.99', 'req-f', 128, {'status': '200', 'edge': '1', 'pop': 'LAX'}, {})"
    )

    current_db = str(sess.query("SELECT currentDatabase()", "TSV")).strip()
    desc_rows = json.loads(sess.query(f"DESCRIBE TABLE `{current_db}`.request_facts", "JSON").bytes())["data"]
    cols = [(r["name"], r["type"]) for r in desc_rows if str(r.get("default_type") or "").upper() not in ("MATERIALIZED", "ALIAS")]
    for masked in (False, True):
        v_map = console_access.console_tables("svc_alpha", masked=masked)
        v_sql = console_access._view_select(current_db, "request_facts", cols, "svc_alpha", masked=masked)
        sess.query(f"CREATE VIEW `{v_map['request_facts']}` AS {v_sql}")

    class _ChdbClient:
        _table_filters_verified = True

        def execute(self, sql, settings=None, rewrite_cf=False):
            s_parts = []
            for k, v in (settings or {}).items():
                val_esc = str(v).replace("\\", "\\\\").replace("'", "\\'")
                s_parts.append(f"{k} = '{val_esc}'")
            full_sql = f"{sql} SETTINGS {', '.join(s_parts)}" if s_parts else sql
            raw = sess.query(full_sql, "JSON").bytes()
            return json.loads(raw.decode("utf-8"))["data"] if raw else []

    svc = SimpleNamespace(service_id="svc_alpha", client=_ChdbClient())
    raw_tables = console_access.console_tables("svc_alpha", masked=False)
    masked_tables = console_access.console_tables("svc_alpha", masked=True)

    # Masked view redacts ALL hyphenated/mixed-case PII map keys in custom_fields & cmcd
    # on aliased projections AND blind-oracle WHERE predicates, while raw analyst reads exact values:
    hyphen_pii_keys = (
        "CMCD-Session", "cmcd-sid", "cmcd-cid", "cookie-session", "session-id",
        "client-id", "edge-sid", "client-ip", "ip-address", "remote-addr",
        "c-ip", "x-forwarded-for", "true-client-ip", "fastly-client-ip", "origin-ip",
    )
    proj_exprs = ", ".join(f"custom_fields['{k}'] AS v_{i}" for i, k in enumerate(hyphen_pii_keys))
    proj_sql = f"SELECT {proj_exprs}, cmcd['CMCD-Session'] AS m_sess, cmcd['Session'] AS m_short, cmcd['cmcd-sid'] AS m_sid, cmcd['cmcd-cid'] AS m_cid, cmcd['br'] AS m_br, custom_fields['pop'] AS cf_pop FROM logs WHERE line_ordinal = 1"
    masked_proj = hs_query.query_endpoint(
        svc, DashboardQueryRequest(sql=proj_sql, max_rows=10),
        "2026-11-19T00:00:00Z", "2026-11-19T01:00:00Z", mask_ips=True, tables=masked_tables,
    )["data"][0]
    for i, k in enumerate(hyphen_pii_keys):
        assert masked_proj[f"v_{i}"] == "[redacted]", f"Unredacted custom_fields[{k!r}]: {masked_proj[f'v_{i}']!r}"
    for mk in ("m_sess", "m_short", "m_sid", "m_cid"):
        assert masked_proj[mk] == "[redacted]", f"Unredacted cmcd {mk}: {masked_proj[mk]!r}"
    assert masked_proj["m_br"] == "3200"
    assert masked_proj["cf_pop"] == "DEN"

    for oracle_pred in (
        "custom_fields['CMCD-Session'] = 'cmcd-sess-secret-99'",
        "custom_fields['cookie-session'] = 'cookie-sess-secret-88'",
        "custom_fields['client-ip'] = '198.51.100.10'",
        "custom_fields['origin-ip'] = '203.0.113.5'",
        "cmcd['CMCD-Session'] = 'cmcd-sess-secret-99'",
        "cmcd['Session'] = 'cmcd-sess-secret-99'",
    ):
        oracle_sql = f"SELECT count() AS n FROM logs WHERE {oracle_pred}"
        m_res = hs_query.query_endpoint(
            svc, DashboardQueryRequest(sql=oracle_sql, max_rows=10),
            "2026-11-19T00:00:00Z", "2026-11-19T01:00:00Z", mask_ips=True, tables=masked_tables,
        )["data"]
        assert int(m_res[0]["n"]) == 0, f"Blind-oracle leak on {oracle_pred}: {m_res}"
        r_res = hs_query.query_endpoint(
            svc, DashboardQueryRequest(sql=oracle_sql, max_rows=10),
            "2026-11-19T00:00:00Z", "2026-11-19T01:00:00Z", mask_ips=False, tables=raw_tables,
        )["data"]
        assert int(r_res[0]["n"]) == 1, f"Raw analyst lost exact match on {oracle_pred}: {r_res}"

    # 2. Real chdb vs duckdb differential parity on q.where comma-join, [NOT] BETWEEN, and SELECT * column-list demotion:
    duck_setup = (
        "CREATE TABLE logs ("
        "service_id VARCHAR, batch_id VARCHAR, publication_state VARCHAR, "
        "timestamp TIMESTAMPTZ, line_ordinal INT, url VARCHAR, ip VARCHAR, "
        "req_id VARCHAR, response_size BIGINT, status INT, edge BOOLEAN"
        "); "
        "INSERT INTO logs VALUES "
        "('svc_alpha', 'b1', 'visible', '2026-11-19T00:10:00Z', 1, '/alpha/hit', '198.51.100.10', 'req-1', 512, 200, true), "
        "('svc_alpha', 'b1', 'visible', '2026-11-19T00:15:00Z', 2, '/alpha/miss', '198.51.100.11', 'req-2', 256, 404, false)"
    )

    roles = [
        ("admin", False, None),
        ("raw_analyst", False, raw_tables),
        ("masked_analyst", True, masked_tables),
    ]
    diff_cases = [
        (
            "WITH q AS (SELECT url, line_ordinal AS where FROM logs), r AS (SELECT url, status FROM logs) SELECT b.u FROM logs l JOIN q ON q.where = l.line_ordinal, r AS b(u, st) WHERE b.u = l.url ORDER BY b.u",
            [["/alpha/hit"], ["/alpha/miss"]],
        ),
        (
            "SELECT url FROM logs WHERE status BETWEEN 200 AND 299 ORDER BY url",
            [["/alpha/hit"]],
        ),
        (
            "SELECT url FROM logs WHERE status NOT BETWEEN 200 AND 299 ORDER BY url",
            [["/alpha/miss"]],
        ),
        (
            "WITH q AS (SELECT url, status FROM logs) SELECT t.u FROM q AS t(u, st) WHERE t.st BETWEEN 200 AND 299 ORDER BY t.u",
            [["/alpha/hit"]],
        ),
        (
            "WITH q AS (SELECT url, status FROM logs) SELECT t.u FROM q AS t(u, st) WHERE t.st NOT BETWEEN 200 AND 299 ORDER BY t.u",
            [["/alpha/miss"]],
        ),
        (
            "WITH q1 AS (SELECT url, status AS x FROM logs), q2 AS (SELECT url, response_size AS x FROM logs) SELECT q1.url FROM q1 JOIN q2 ON q1.url = q2.url WHERE q1.x BETWEEN 200 AND 299 AND q2.x BETWEEN 500 AND 600 ORDER BY q1.url",
            [["/alpha/hit"]],
        ),
        (
            "WITH q AS (SELECT * FROM logs) SELECT t.status FROM q AS t(s, b, p, ts, ord, status, cip, req, sz, cf, cm) ORDER BY t.status",
            [["/alpha/hit"], ["/alpha/miss"]],
        ),
        (
            "SELECT t.ip AS v FROM (SELECT * FROM logs) AS t(ip, b, p, ts, ord, u, cip, req, sz, cf, cm) ORDER BY v",
            [["svc_alpha"], ["svc_alpha"]],
        ),
        (
            "WITH q(s, b, p, ts, ord, status, cip, req, sz, cf, cm) AS (SELECT * FROM logs) SELECT q.status FROM q ORDER BY q.status",
            [["/alpha/hit"], ["/alpha/miss"]],
        ),
    ]
    for q_sql, expected in diff_cases:
        for role_name, mask_ips, tbls in roles:
            res = hs_query.query_endpoint(
                svc, DashboardQueryRequest(sql=q_sql, max_rows=10),
                "2026-11-19T00:00:00Z", "2026-11-19T01:00:00Z", mask_ips=mask_ips, tables=tbls,
            )
            ch_rows = [[row[col] for col in res["columns"]] for row in res["data"]]
            assert ch_rows == expected, f"Mismatch on {role_name} for {q_sql}: {ch_rows} vs {expected}"

    raw_ip_sql = "SELECT t.ip FROM (SELECT * FROM logs) AS t(ip, b, p, ts, ord, u, cip, req, sz, cf, cm) ORDER BY t.ip"
    assert hs_query.query_endpoint(
        svc, DashboardQueryRequest(sql=raw_ip_sql, max_rows=10),
        "2026-11-19T00:00:00Z", "2026-11-19T01:00:00Z", mask_ips=False, tables=raw_tables,
    )["data"] == [{"ip": "svc_alpha"}, {"ip": "svc_alpha"}]
    assert hs_query.query_endpoint(
        svc, DashboardQueryRequest(sql=raw_ip_sql, max_rows=10),
        "2026-11-19T00:00:00Z", "2026-11-19T01:00:00Z", mask_ips=True, tables=masked_tables,
    )["data"] == [{"ip": "[redacted]"}, {"ip": "[redacted]"}]
    sess.close()
    check_duckdb(duck_setup, diff_cases)
"""


@pytest.mark.security_regression
def test_allowlist_collist_between_and_hyphenated_pii() -> None:
    from backend.high_scale.archive import ArchiveSourceObject
    from backend.high_scale.postgres_control import console_access

    assert len(console_access.MASKED_KEYS) == 18
    keys_sql = ", ".join(f"'{k}'" for k in console_access._MAP_MASKED_KEYS)
    assert console_access._redaction("_cf_cookie-session", "LowCardinality(String)", keys_sql) is not None
    assert console_access._redaction("_cf_origin-ip", "LowCardinality(String)", keys_sql) is not None
    assert console_access._redaction("_cf_CMCD-Session", "LowCardinality(String)", keys_sql) is not None

    src_obj = ArchiveSourceObject(
        service_id="svc_alpha",
        domain="request",
        object_key="raw/2026/11/19/test.ndjson",
        checksum="sha256:abc",
        size_bytes=128,
    )
    dec = hs_query.decode_source_object(
        src_obj,
        (
            b'{"timestamp":"2026-11-19T00:10:00Z","url":"/v","CMCD-Session":"cmcd-s-1",'
            b'"cmcd-sid":"cmcd-s-2","CMCD.cid":"cmcd-c-3","CMCD_BR":"3200","cookie-session":"ck-1"}\n'
        ),
        transform_version="v1",
    )
    assert len(dec.events) == 1
    ev0 = dec.events[0]
    assert ev0["cmcd"]["CMCD-Session"] == "cmcd-s-1"
    assert ev0["cmcd"]["session"] == "cmcd-s-1"
    assert ev0["cmcd"]["cmcd-sid"] == "cmcd-s-2"
    assert ev0["cmcd"]["sid"] == "cmcd-s-2"
    assert ev0["cmcd"]["CMCD.cid"] == "cmcd-c-3"
    assert ev0["cmcd"]["cid"] == "cmcd-c-3"
    assert "CMCD-Session" not in ev0["custom_fields"]
    assert "cmcd-sid" not in ev0["custom_fields"]
    assert ev0["custom_fields"]["cookie-session"] == "ck-1"

    captured_queries: list[str] = []

    def _ch_handler(req: httpx.Request) -> httpx.Response:
        body_text = req.content.decode("utf-8", errors="replace")
        if "SELECT 1" in body_text and "additional_table_filters" in str(req.url):
            return httpx.Response(200, json={"data": [{"1": 1}]})
        captured_queries.append(body_text)
        return httpx.Response(200, json={"data": [{"u": "/alpha/hit", "status": "svc", "ip": "svc"}]})

    ch_client = ClickHouseClient(
        svcconfig.ClickHouseConfig(host="localhost", port=8123, database="default", user="default", password=""),
        transport=httpx.MockTransport(_ch_handler),
    )
    ch_client._enable_cf_rewrite_in_tests = True
    ch_client._table_filters_verified = True  # type: ignore[attr-defined]
    try:
        svc = SimpleNamespace(service_id="svc_alpha", client=ch_client)
        masked_tables = console_access.console_tables("svc_alpha", masked=True)

        collist_bypasses = (
            "SELECT 1 AS join, SOME sleepEachRow(line_ordinal), 1 FROM logs",
            "SELECT 1 AS from, MINUS sleepEachRow(line_ordinal), 1 FROM logs",
            "FROM logs a JOIN logs b ON a.url = b.url SELECT 1 AS c1, SOME sleepEachRow(line_ordinal)",
            "WITH a AS (SELECT 1 AS join, line_ordinal FROM logs) SELECT a.join, SOME sleepEachRow(line_ordinal), 1 FROM a",
            "FROM logs a JOIN logs b ON a.url = b.url SELECT 1 AS x, url file(url)",
            "SELECT 1 AS join, PLUS sleepEachRow(line_ordinal), 1 FROM logs",
            "SELECT 1 AS from, BINARY file(url), 1 FROM logs",
            "SELECT file(url) FROM logs AS file(u)",
        )
        for atk_sql in collist_bypasses:
            assert hs_query._exempt_col_list_ident_starts(atk_sql) == set() or "AS file(u)" in atk_sql, atk_sql
            with pytest.raises((PermissionError, ValueError)):
                hs_query._reject_unsafe_functions(atk_sql)
            for mask_ips, tbls in ((False, None), (True, masked_tables)):
                captured_queries.clear()
                with pytest.raises((PermissionError, ValueError)):
                    hs_query.query_endpoint(
                        svc,
                        DashboardQueryRequest(sql=atk_sql, max_rows=10),
                        "2026-11-19T00:00:00Z",
                        "2026-11-19T01:00:00Z",
                        mask_ips=mask_ips,
                        tables=tbls,
                    )
                assert captured_queries == []

        for demote_sql, forbidden_frag in (
            ("WITH q AS (SELECT * FROM logs) SELECT t.status FROM q AS t(s, b, p, status)", "custom_fields"),
            ("SELECT t.ip FROM (SELECT * FROM logs) AS t(ip, b)", "client_ip"),
            ("WITH q(s, b, p, status) AS (SELECT * FROM logs) SELECT q.status FROM q", "custom_fields"),
            ("WITH q(s, b, p, status) AS (SELECT * FROM logs) SELECT status FROM q", "custom_fields"),
            ("SELECT t.timestamp FROM (SELECT * FROM client_vitals) AS t(s, b, p, timestamp)", "t.event_timestamp"),
        ):
            captured_queries.clear()
            hs_query.query_endpoint(
                svc,
                DashboardQueryRequest(sql=demote_sql, max_rows=10),
                "2026-11-19T00:00:00Z",
                "2026-11-19T01:00:00Z",
                mask_ips=False,
                tables=None,
            )
            assert len(captured_queries) == 1
            inner_sql = captured_queries[0].split("SELECT * FROM (\n", 1)[1]
            assert forbidden_frag not in inner_sql, f"Unexpected {forbidden_frag!r} in {inner_sql}"
    finally:
        ch_client.close()

    exec(_REAL_CHDB_DUCKDB_SQL_GUARD_SCRIPT, {"check_duckdb": _check_duckdb})


_REAL_CHDB_DUCKDB_AST_PARITY_SCRIPT = """
import json
import tempfile
from types import SimpleNamespace

from chdb import session as chdb_session

from backend.high_scale import query as hs_query
from backend.high_scale.postgres_control import console_access
from backend.models.analytics import QueryRequest as DashboardQueryRequest

with tempfile.TemporaryDirectory(prefix="fla_array_chdb_") as tmpdir:
    sess = chdb_session.Session(tmpdir)
    sess.query(
        "CREATE TABLE high_scale_batch_publications ("
        "service_id String, domain String, generation String, batch_id String, "
        "publication_state String, manifest_version UInt64"
        ") ENGINE = ReplacingMergeTree(manifest_version) ORDER BY (service_id, domain, generation, batch_id)"
    )
    sess.query(
        "CREATE TABLE request_facts ("
        "service_id String, batch_id String, publication_state String, "
        "event_timestamp DateTime64(6, 'UTC'), line_ordinal UInt32, "
        "url String, client_ip String, req_id String, response_size UInt64, "
        "custom_fields Map(String, String), cmcd Map(String, String)"
        ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp, line_ordinal)"
    )
    sess.query("CREATE TABLE rum_vitals_facts (service_id String, batch_id String, publication_state String, event_timestamp DateTime64(6, 'UTC')) ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)")
    sess.query("CREATE TABLE rum_error_facts (service_id String, batch_id String, publication_state String, event_timestamp DateTime64(6, 'UTC')) ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)")

    sess.query("INSERT INTO high_scale_batch_publications VALUES ('svc_alpha', 'request', '1', 'b1', 'visible', 1)")
    row1_cf = (
        "{'status': '200', 'bytes': '250', 'origin_time_ms': '-12.5', "
        "'filter-origin-ip': '203.0.113.10', 'filter-session-id': 'fsess-secret-11', "
        "'xfilter-cookie-session': 'xfcookie-secret-22', 'filter-client-ip': '198.51.100.20', "
        "'req.http.session_id': 'req-sess-secret-33', 'header.cookie_session': 'hdr-cookie-secret-44', "
        "'meta[session_id]': 'meta-sess-secret-55', 'x.real.ip': '198.51.100.30', "
        "'cf-connecting-ip': '198.51.100.40', 'x-real-ip': '198.51.100.50', "
        "'Authorization': 'Bearer super-secret-jwt-66', 'set-cookie': 'sid=setcookie-secret-77', "
        "'cookie': 'sid=cookie-secret-88', "
        "'cache-status': 'HIT', 'origin-time': '14', 'session_duration_ms': '900', "
        "'ip_version': '4', 'client_asn': '54113', 'token_count': '7'}"
    )
    row2_cf = "{'status': '200', 'bytes': '100', 'origin_time_ms': '-0.25'}"
    row3_cf = "{'status': '500', 'bytes': '750', 'origin_time_ms': '42.0'}"
    sess.query(
        "INSERT INTO request_facts VALUES "
        f"('svc_alpha', 'b1', 'visible', '2026-11-19 00:10:00.000000', 1, '/r1', '198.51.100.10', 'req-1', 250, {row1_cf}, {{'CMCD_BR': '3200'}}), "
        f"('svc_alpha', 'b1', 'visible', '2026-11-19 00:11:00.000000', 2, '/r2', '198.51.100.11', 'req-2', 100, {row2_cf}, {{}}), "
        f"('svc_alpha', 'b1', 'visible', '2026-11-19 00:12:00.000000', 3, '/r3', '198.51.100.12', 'req-3', 750, {row3_cf}, {{}})"
    )

    current_db = str(sess.query("SELECT currentDatabase()", "TSV")).strip()
    desc_rows = json.loads(sess.query(f"DESCRIBE TABLE `{current_db}`.request_facts", "JSON").bytes())["data"]
    cols = [(r["name"], r["type"]) for r in desc_rows if str(r.get("default_type") or "").upper() not in ("MATERIALIZED", "ALIAS")]
    for masked in (False, True):
        v_map = console_access.console_tables("svc_alpha", masked=masked)
        v_sql = console_access._view_select(current_db, "request_facts", cols, "svc_alpha", masked=masked)
        sess.query(f"CREATE VIEW `{v_map['request_facts']}` AS {v_sql}")

    class _ChdbClient:
        _table_filters_verified = True

        def execute(self, sql, settings=None, rewrite_cf=False):
            s_parts = []
            for k, v in (settings or {}).items():
                val_esc = str(v).replace("\\\\", "\\\\\\\\").replace("'", "\\\\'")
                s_parts.append(f"{k} = '{val_esc}'")
            full_sql = f"{sql} SETTINGS {', '.join(s_parts)}" if s_parts else sql
            raw = sess.query(full_sql, "JSON").bytes()
            return json.loads(raw.decode("utf-8"))["data"] if raw else []

    svc = SimpleNamespace(service_id="svc_alpha", client=_ChdbClient())
    raw_tables = console_access.console_tables("svc_alpha", masked=False)
    masked_tables = console_access.console_tables("svc_alpha", masked=True)

    # 1. Masked view aliased projections & WHERE blind-oracle (oracle_n == 0) across aliased PII keys + non-PII preservation:
    aliased_pii_pairs = (
        ("filter-origin-ip", "203.0.113.10"),
        ("filter-session-id", "fsess-secret-11"),
        ("xfilter-cookie-session", "xfcookie-secret-22"),
        ("filter-client-ip", "198.51.100.20"),
        ("req.http.session_id", "req-sess-secret-33"),
        ("header.cookie_session", "hdr-cookie-secret-44"),
        ("meta[session_id]", "meta-sess-secret-55"),
        ("x.real.ip", "198.51.100.30"),
        ("cf-connecting-ip", "198.51.100.40"),
        ("x-real-ip", "198.51.100.50"),
        ("Authorization", "Bearer super-secret-jwt-66"),
        ("set-cookie", "sid=setcookie-secret-77"),
        ("cookie", "sid=cookie-secret-88"),
    )
    non_pii_expected = (
        ("cache-status", "HIT"),
        ("origin-time", "14"),
        ("session_duration_ms", "900"),
        ("ip_version", "4"),
        ("client_asn", "54113"),
        ("token_count", "7"),
    )
    proj_sql = (
        "SELECT "
        + ", ".join(f"custom_fields['{k}'] AS p_{i}" for i, (k, _) in enumerate(aliased_pii_pairs))
        + ", "
        + ", ".join(f"custom_fields['{k}'] AS np_{i}" for i, (k, _) in enumerate(non_pii_expected))
        + ", cmcd['CMCD_BR'] AS m_br FROM logs WHERE line_ordinal = 1"
    )
    masked_row = hs_query.query_endpoint(
        svc, DashboardQueryRequest(sql=proj_sql, max_rows=10),
        "2026-11-19T00:00:00Z", "2026-11-19T01:00:00Z", mask_ips=True, tables=masked_tables,
    )["data"][0]
    raw_row = hs_query.query_endpoint(
        svc, DashboardQueryRequest(sql=proj_sql, max_rows=10),
        "2026-11-19T00:00:00Z", "2026-11-19T01:00:00Z", mask_ips=False, tables=raw_tables,
    )["data"][0]
    for i, (k, raw_secret) in enumerate(aliased_pii_pairs):
        assert masked_row[f"p_{i}"] == "[redacted]", f"Unredacted {k}: {masked_row[f'p_{i}']!r}"
        assert raw_row[f"p_{i}"] == raw_secret, f"Raw analyst lost {k}: {raw_row[f'p_{i}']!r}"
        oracle_sql = f"SELECT count() AS oracle_n FROM logs WHERE custom_fields['{k}'] = '{raw_secret}'"
        oracle_res = hs_query.query_endpoint(
            svc, DashboardQueryRequest(sql=oracle_sql, max_rows=10),
            "2026-11-19T00:00:00Z", "2026-11-19T01:00:00Z", mask_ips=True, tables=masked_tables,
        )["data"]
        assert int(oracle_res[0]["oracle_n"]) == 0, f"Blind-oracle leaked {k}: {oracle_res}"
    for i, (nk, nv) in enumerate(non_pii_expected):
        assert masked_row[f"np_{i}"] == nv, f"False redaction on {nk}: {masked_row[f'np_{i}']!r}"
    assert masked_row["m_br"] == "3200"

    # 2. Real chdb == duckdb numeric differential parity:
    duck_setup = (
        "CREATE TABLE logs (url VARCHAR, bytes BIGINT, origin_time_ms DOUBLE, status BIGINT); "
        "INSERT INTO logs VALUES "
        "('/r1', 250, -12.5, 200), "
        "('/r2', 100, -0.25, 200), "
        "('/r3', 750, 42.0, 500);"
    )
    parity_queries = (
        ("SELECT url FROM logs WHERE (bytes) BETWEEN (100) AND (500) ORDER BY url", ["/r1", "/r2"]),
        ("SELECT url FROM logs WHERE origin_time_ms BETWEEN (-20.5) AND (-5.0) ORDER BY url", ["/r1"]),
        ("SELECT url FROM logs WHERE bytes = +100 ORDER BY url", ["/r2"]),
        ("SELECT url FROM logs WHERE bytes = 1e2 ORDER BY url", ["/r2"]),
        ("SELECT url FROM logs WHERE origin_time_ms > -.5 AND origin_time_ms < 0 ORDER BY url", ["/r2"]),
        ("SELECT url FROM logs WHERE bytes = 50 + 50 ORDER BY url", ["/r2"]),
        ("SELECT url FROM logs WHERE origin_time_ms <= -10 * 2 + 10 ORDER BY url", ["/r1"]),
        ("WITH t AS (SELECT url, origin_time_ms AS ot, bytes AS b FROM logs) SELECT t.url FROM t WHERE (t.ot) BETWEEN (-20.5) AND (-5.0) AND (t.b) = (125 + 125) ORDER BY t.url", ["/r1"]),
    )
    for q_sql, expected in parity_queries:
        for mask_flag, tbls in ((False, raw_tables), (True, masked_tables)):
            ch_urls = [
                r["url"]
                for r in hs_query.query_endpoint(
                    svc, DashboardQueryRequest(sql=q_sql, max_rows=10),
                    "2026-11-19T00:00:00Z", "2026-11-19T01:00:00Z", mask_ips=mask_flag, tables=tbls,
                )["data"]
            ]
            assert ch_urls == expected, f"Mismatch ({mask_flag}) on {q_sql}: {ch_urls} vs {expected}"
    sess.close()
    check_duckdb(duck_setup, ((sql, [[url] for url in urls]) for sql, urls in parity_queries))
"""


@pytest.mark.security_regression
def test_canonical_pii_numeric_predicates_and_as_clause_guards() -> None:
    from backend.core.share_db import SHARED_PII_KEYS
    from backend.core.sql_validator import SQLValidationError, validate_user_sql
    from backend.high_scale.postgres_control import console_access

    assert len(console_access.MASKED_KEYS) == 18
    assert len(SHARED_PII_KEYS) == 18
    assert set(console_access.MASKED_KEYS) == set(SHARED_PII_KEYS)
    keys_sql = ", ".join(f"'{k}'" for k in console_access._MAP_MASKED_KEYS)
    for pii_col in (
        "_cf_filter-origin-ip",
        "_cf_filter-session-id",
        "_cf_xfilter-cookie-session",
        "_cf_filter-client-ip",
        "req.http.session_id",
        "header.cookie_session",
        "meta[session_id]",
        "x.real.ip",
        "cf-connecting-ip",
        "x-real-ip",
        "Authorization",
        "set-cookie",
        "cookie",
    ):
        assert console_access._redaction(pii_col, "LowCardinality(String)", keys_sql) is not None, pii_col
    for safe_col in (
        "cache-status",
        "origin-time",
        "session_duration_ms",
        "ip_version",
        "client_asn",
        "token_count",
        "CMCD_BR",
    ):
        assert console_access._redaction(safe_col, "LowCardinality(String)", keys_sql) is None, safe_col

    seen_iso_queries: list[str] = []

    class _FakeIsoCH:
        def execute(self, sql: str, *args: object, **kwargs: object) -> list[dict[str, int]]:
            seen_iso_queries.append(sql)
            return [{"n": 0}]

        def close(self) -> None:
            pass

    iso_clients = console_access.ConsoleClients(
        settings=svcconfig.ClickHouseConfig(
            host="127.0.0.1", port=8123, database="default", user="default", password=""
        ),
        secret=bytes(range(40, 88)),
        client_factory=lambda _cfg: _FakeIsoCH(),
    )
    assert iso_clients.client_for("svc_alpha", masked=True) is not None
    req_iso_sql = next(q for q in seen_iso_queries if "request_facts" in q and "client_ip !=" in q)
    for iso_frag in (
        "custom_fields['cf-connecting-ip']",
        "custom_fields['x-real-ip']",
        "custom_fields['authorization']",
        "custom_fields['cookie']",
        "custom_fields['set-cookie']",
    ):
        assert iso_frag in req_iso_sql, f"_assert_isolated missing {iso_frag}"

    disallowed_from_sqls = (
        "FROM logs as SELECT 1, logs sleepEachRow(line_ordinal)",
        "SELECT * FROM logs as WHERE 1, logs sleepEachRow(line_ordinal)",
        "SELECT * FROM logs a 1, logs sleepEachRow(line_ordinal)",
        "SELECT * FROM logs ON ORDER LEFT GROUP, logs file(url)",
    )
    for bad_sql in disallowed_from_sqls:
        with pytest.raises(SQLValidationError):
            validate_user_sql(bad_sql, allowed_tables=frozenset({"logs"}))
        assert hs_query._exempt_col_list_ident_starts(bad_sql) == set(), bad_sql
        with pytest.raises((PermissionError, ValueError)):
            hs_query._reject_unsafe_functions(bad_sql)

    for allowed_sql in (
        "SELECT select.status FROM logs AS select WHERE select.status = 200",
        "SELECT union.status FROM logs AS union WHERE union.status = 200",
        "SELECT a.url FROM logs AS a JOIN logs AS union ON a.url = union.url WHERE union.status = 200",
        "SELECT url FROM logs TABLESAMPLE 10 PERCENT WHERE status = 200",
        "SELECT url FROM logs SAMPLE 1/10 OFFSET 1/2 WHERE status = 200",
    ):
        res_v = validate_user_sql(allowed_sql, allowed_tables=frozenset({"logs"}))
        assert res_v.parse_tree is not None

    rewritten_between, _ = hs_query._rewrite_console_sql_with_canonicals(
        "SELECT url FROM logs WHERE (bytes) BETWEEN (100) AND (500) AND origin_time_ms BETWEEN (-20.5) AND (-5.0) "
        "AND bytes = +100 AND bytes = 1e2 AND origin_time_ms > -.5 AND bytes = 50 + 50 AND origin_time_ms <= -10 * 2",
        svc_table="request_facts",
        names={"request_facts": "request_facts"},
    )
    assert "toFloat64OrZero(custom_fields['bytes']) BETWEEN (100) AND (500)" in rewritten_between
    assert "toFloat64OrZero(custom_fields['origin_time_ms']) BETWEEN (-20.5) AND (-5.0)" in rewritten_between
    assert "toFloat64OrNull(nullIf(custom_fields['bytes'], '')) = +100" in rewritten_between
    assert "toFloat64OrNull(nullIf(custom_fields['bytes'], '')) = 1e2" in rewritten_between
    assert "toFloat64OrZero(custom_fields['origin_time_ms']) > -.5" in rewritten_between
    assert "toFloat64OrNull(nullIf(custom_fields['bytes'], '')) = 50 + 50" in rewritten_between
    assert "toFloat64OrZero(custom_fields['origin_time_ms']) <= -10 * 2" in rewritten_between

    def _mock_post_mask_handler(req: httpx.Request) -> httpx.Response:
        body_text = req.content.decode("utf-8", errors="replace")
        if "SELECT 1" in body_text and "additional_table_filters" in str(req.url):
            return httpx.Response(200, json={"data": [{"1": 1}]})
        return httpx.Response(
            200,
            json={
                "data": [
                    {
                        "Authorization": "Bearer secret-jwt-tok",
                        "cookie": "sid=secret-cookie-val",
                        "set-cookie": "sid=secret-setcookie-val",
                        "filter-session-id": "fsess-99",
                        "oip": "203.0.113.9",
                        "cache-status": "HIT",
                        "custom_fields": {
                            "Authorization": "Bearer nested-jwt",
                            "cookie": "sid=nested-cookie",
                            "req.http.session_id": "nested-req-sess",
                            "cf-connecting-ip": "198.51.100.77",
                            "x-real-ip": "198.51.100.88",
                            "oip": "151.101.1.42",
                            "cache-status": "HIT",
                        },
                    }
                ]
            },
        )

    mock_ch = ClickHouseClient(
        svcconfig.ClickHouseConfig(host="localhost", port=8123, database="default", user="default", password=""),
        transport=httpx.MockTransport(_mock_post_mask_handler),
    )
    mock_ch._enable_cf_rewrite_in_tests = True
    mock_ch._table_filters_verified = True  # type: ignore[attr-defined]
    try:
        svc_mock = SimpleNamespace(service_id="svc_alpha", client=mock_ch)
        post_out = hs_query.query_endpoint(
            svc_mock,
            DashboardQueryRequest(sql="SELECT * FROM logs LIMIT 1", max_rows=10),
            "2026-11-19T00:00:00Z",
            "2026-11-19T01:00:00Z",
            mask_ips=True,
            tables=console_access.console_tables("svc_alpha", masked=True),
        )["data"][0]
        for noncanonical_key in ("Authorization", "cookie", "set-cookie", "filter-session-id", "cache-status"):
            assert noncanonical_key not in post_out
        assert post_out["oip"] == "[redacted]"
        assert post_out["custom_fields"]["Authorization"] == "[redacted]"
        assert post_out["custom_fields"]["cookie"] == "[redacted]"
        assert post_out["custom_fields"]["req.http.session_id"] == "[redacted]"
        assert post_out["custom_fields"]["cf-connecting-ip"] == "198.51.100.xxx"
        assert post_out["custom_fields"]["x-real-ip"] == "198.51.100.xxx"
        assert post_out["custom_fields"]["oip"] == "151.101.1.xxx"
        assert post_out["custom_fields"]["cache-status"] == "HIT"
    finally:
        mock_ch.close()

    exec(_REAL_CHDB_DUCKDB_AST_PARITY_SCRIPT, {"check_duckdb": _check_duckdb})


_REAL_CHDB_DUCKDB_ALIAS_PARITY_SCRIPT = """
import json
import tempfile
from types import SimpleNamespace

from chdb import session as chdb_session

from backend.high_scale import query as hs_query
from backend.high_scale.postgres_control import console_access
from backend.models.analytics import QueryRequest as DashboardQueryRequest

with tempfile.TemporaryDirectory(prefix="fla_intable_chdb_") as tmpdir:
    sess = chdb_session.Session(tmpdir)
    sess.query(
        "CREATE TABLE high_scale_batch_publications ("
        "service_id String, domain String, generation String, batch_id String, "
        "publication_state String, manifest_version UInt64"
        ") ENGINE = ReplacingMergeTree(manifest_version) ORDER BY (service_id, domain, generation, batch_id)"
    )
    sess.query(
        "CREATE TABLE request_facts ("
        "service_id String, batch_id String, publication_state String, "
        "event_timestamp DateTime64(6, 'UTC'), line_ordinal UInt32, "
        "url String, client_ip String, req_id String, response_size UInt64, "
        "custom_fields Map(String, String), cmcd Map(String, String)"
        ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp, line_ordinal)"
    )
    sess.query("CREATE TABLE rum_vitals_facts (service_id String, batch_id String, publication_state String, event_timestamp DateTime64(6, 'UTC')) ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)")
    sess.query("CREATE TABLE rum_error_facts (service_id String, batch_id String, publication_state String, event_timestamp DateTime64(6, 'UTC')) ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)")

    sess.query("INSERT INTO high_scale_batch_publications VALUES ('svc_alpha', 'request', '1', 'b1', 'visible', 1)")

    def _ch_lit(s: str) -> str:
        return "'" + s.replace("\\\\", "\\\\\\\\").replace("'", "\\\\'") + "'"

    extended_pii_pairs = (
        ("meta['user.authorization']", "Bearer meta-auth-1"),
        ("a[b[client_ip]]", "198.51.100.11"),
        ("a[['req_http_authorization']]", "Bearer nested-req-auth-2"),
        ("http/authorization", "Bearer slash-auth-3"),
        ("request:client_ip", "198.51.100.12"),
        ("a%2Fb%5Bclient_ip%5D", "198.51.100.13"),
        ("%61uthorization", "Bearer pct-auth-4"),
        ("clientIP", "198.51.100.14"),
        ("sessionID", "camel-sess-5"),
        ("xAuthToken", "xauth-tok-6"),
        ("xAccessToken", "xaccess-tok-7"),
        ("xSessionId", "xsess-id-8"),
        ("xSessionToken", "xsess-tok-9"),
        ("xForwardedClientIp", "198.51.100.15"),
        ("HTTPAuthorization", "Bearer http-auth-10"),
        ("-filter-cookie", "sid=dash-filter-ck-11"),
        ("session_id_1-", "trail-dash-sess-12"),
        ("client_ip_1!", "198.51.100.16"),
        ("authorization_1/", "Bearer trail-slash-auth-13"),
        ("client_ip1", "198.51.100.17"),
        ("session_id2", "num-sess-14"),
        ("sid1", "num-sid-15"),
        ("authorization_1", "Bearer num-auth-16"),
        ("req_http_filter_x_real_ip", "198.51.100.18"),
        ("x_auth_token", "raw-xauth-17"),
        ("x_access_token", "raw-xaccess-18"),
        ("x_session_id", "raw-xsess-19"),
        ("x_session_token", "raw-xsess-tok-20"),
        ("x_forwarded_client_ip", "198.51.100.19"),
    )
    extended_safe_pairs = (
        ("cache-status", "HIT"),
        ("origin-time", "14"),
        ("session_duration_ms", "900"),
        ("ip_version", "4"),
        ("client_asn", "54113"),
        ("token_count", "7"),
        ("http_status", "200"),
        ("ipv6", "false"),
    )
    row1_cf_items = [
        "'status': '200'",
        "'bot_score': '10.0'",
        "'bytes': '250'",
    ] + [f"{_ch_lit(k)}: {_ch_lit(v)}" for k, v in extended_pii_pairs + extended_safe_pairs]
    row1_cf = "{" + ", ".join(row1_cf_items) + "}"
    row2_cf = "{'status': '200', 'bot_score': '007', 'bytes': '100'}"
    row3_cf = "{'status': '404', 'bot_score': '-0', 'bytes': '0'}"
    row4_cf = "{'status': '500', 'bot_score': '', 'bytes': '500'}"
    row5_cf = "{'status': '503', 'bot_score': 'abc', 'bytes': '750'}"
    row6_cf = "{'status': '201', 'bot_score': '-10', 'bytes': '300'}"
    row1_cmcd = "{'a[b[sid]]': 'cmcd-nested-sid-99', 'CMCD_BR': '3200'}"
    sess.query(
        "INSERT INTO request_facts VALUES "
        f"('svc_alpha', 'b1', 'visible', '2026-11-19 00:10:00.000000', 1, '/r1', '198.51.100.10', 'req-1', 250, {row1_cf}, {row1_cmcd}), "
        f"('svc_alpha', 'b1', 'visible', '2026-11-19 00:11:00.000000', 2, '/r2', '198.51.100.11', 'req-2', 100, {row2_cf}, {{}}), "
        f"('svc_alpha', 'b1', 'visible', '2026-11-19 00:12:00.000000', 3, '/r3', '198.51.100.12', 'req-3', 0, {row3_cf}, {{}}), "
        f"('svc_alpha', 'b1', 'visible', '2026-11-19 00:13:00.000000', 4, '/r4', '198.51.100.13', 'req-4', 500, {row4_cf}, {{}}), "
        f"('svc_alpha', 'b1', 'visible', '2026-11-19 00:14:00.000000', 5, '/r5', '198.51.100.14', 'req-5', 750, {row5_cf}, {{}}), "
        f"('svc_alpha', 'b1', 'visible', '2026-11-19 00:15:00.000000', 6, '/r6', '198.51.100.15', 'req-6', 300, {row6_cf}, {{}})"
    )

    current_db = str(sess.query("SELECT currentDatabase()", "TSV")).strip()
    desc_rows = json.loads(sess.query(f"DESCRIBE TABLE `{current_db}`.request_facts", "JSON").bytes())["data"]
    cols = [(r["name"], r["type"]) for r in desc_rows if str(r.get("default_type") or "").upper() not in ("MATERIALIZED", "ALIAS")]
    for masked in (False, True):
        v_map = console_access.console_tables("svc_alpha", masked=masked)
        v_sql = console_access._view_select(current_db, "request_facts", cols, "svc_alpha", masked=masked)
        sess.query(f"CREATE VIEW `{v_map['request_facts']}` AS {v_sql}")

    class _ChdbClient:
        _table_filters_verified = True

        def execute(self, sql, settings=None, rewrite_cf=False):
            s_parts = []
            for k, v in (settings or {}).items():
                val_esc = str(v).replace("\\\\", "\\\\\\\\").replace("'", "\\\\'")
                s_parts.append(f"{k} = '{val_esc}'")
            full_sql = f"{sql} SETTINGS {', '.join(s_parts)}" if s_parts else sql
            raw = sess.query(full_sql, "JSON").bytes()
            return json.loads(raw.decode("utf-8"))["data"] if raw else []

    svc = SimpleNamespace(service_id="svc_alpha", client=_ChdbClient())
    raw_tables = console_access.console_tables("svc_alpha", masked=False)
    masked_tables = console_access.console_tables("svc_alpha", masked=True)

    # 1. Masked view redaction + blind-oracle (oracle_n == 0) across all 29 PII keys + cmcd['a[b[sid]]'] + safe preservation:
    def _sql_key(k: str) -> str:
        return k.replace("'", "''")

    proj_sql = (
        "SELECT "
        + ", ".join(f"custom_fields['{_sql_key(k)}'] AS p_{i}" for i, (k, _) in enumerate(extended_pii_pairs))
        + ", "
        + ", ".join(f"custom_fields['{_sql_key(k)}'] AS np_{i}" for i, (k, _) in enumerate(extended_safe_pairs))
        + ", cmcd['a[b[sid]]'] AS cmcd_p, cmcd['CMCD_BR'] AS cmcd_s FROM logs WHERE line_ordinal = 1"
    )
    masked_row = hs_query.query_endpoint(
        svc, DashboardQueryRequest(sql=proj_sql, max_rows=10),
        "2026-11-19T00:00:00Z", "2026-11-19T01:00:00Z", mask_ips=True, tables=masked_tables,
    )["data"][0]
    raw_row = hs_query.query_endpoint(
        svc, DashboardQueryRequest(sql=proj_sql, max_rows=10),
        "2026-11-19T00:00:00Z", "2026-11-19T01:00:00Z", mask_ips=False, tables=raw_tables,
    )["data"][0]
    for i, (k, raw_secret) in enumerate(extended_pii_pairs):
        assert masked_row[f"p_{i}"] == "[redacted]", f"Unredacted {k}: {masked_row[f'p_{i}']!r}"
        assert raw_row[f"p_{i}"] == raw_secret, f"Raw lost {k}: {raw_row[f'p_{i}']!r}"
        oracle_sql = f"SELECT count() AS oracle_n FROM logs WHERE custom_fields['{_sql_key(k)}'] = '{_sql_key(raw_secret)}'"
        oracle_res = hs_query.query_endpoint(
            svc, DashboardQueryRequest(sql=oracle_sql, max_rows=10),
            "2026-11-19T00:00:00Z", "2026-11-19T01:00:00Z", mask_ips=True, tables=masked_tables,
        )["data"]
        assert int(oracle_res[0]["oracle_n"]) == 0, f"Blind oracle leaked {k}: {oracle_res}"
    assert masked_row["cmcd_p"] == "[redacted]"
    assert raw_row["cmcd_p"] == "cmcd-nested-sid-99"
    assert masked_row["cmcd_s"] == "3200"
    for i, (nk, nv) in enumerate(extended_safe_pairs):
        assert masked_row[f"np_{i}"] == nv, f"False redaction on {nk}: {masked_row[f'np_{i}']!r}"

    # 2. Valid ClickHouse syntax: PREWHERE (...) on MergeTree, SELECT ip, * EXCEPT (...), ARRAY JOIN ... JOIN, PASTE JOIN, POSITION('a' IN url):
    prewhere_ok = hs_query.query_endpoint(
        svc, DashboardQueryRequest(sql="SELECT url FROM logs PREWHERE (status = 200) ORDER BY url", max_rows=10),
        "2026-11-19T00:00:00Z", "2026-11-19T01:00:00Z", mask_ips=False, tables=None,
    )["data"]
    assert [r["url"] for r in prewhere_ok] == ["/r1", "/r2"], prewhere_ok
    for valid_ch_sql in (
        "SELECT ip, * EXCEPT (custom_fields, cmcd) FROM logs WHERE line_ordinal = 1",
        "SELECT l.url, x, l3.url AS u3 FROM logs AS l JOIN logs AS l2 USING (url) ARRAY JOIN [1] AS x JOIN logs AS l3 ON l.url = l3.url WHERE l.line_ordinal = 1",
        "SELECT l.url, r.url AS r_url FROM logs AS l PASTE JOIN logs AS r LIMIT 2",
        "SELECT url FROM logs WHERE POSITION('r1' IN url) > 0",
    ):
        res_ok = hs_query.query_endpoint(
            svc, DashboardQueryRequest(sql=valid_ch_sql, max_rows=10),
            "2026-11-19T00:00:00Z", "2026-11-19T01:00:00Z", mask_ips=True, tables=masked_tables,
        )["data"]
        assert len(res_ok) >= 1, f"Expected rows for valid ClickHouse SQL: {valid_ch_sql}"

    # 3. Real chdb == duckdb numeric differential parity across '', 'abc', '10.0', '007', '-0', '-10', IN/NOT IN, %, CAST, CASE, arithmetic LHS, reversed BETWEEN:
    duck_setup = (
        "CREATE TABLE logs (url VARCHAR, bot_score DOUBLE, bytes BIGINT, status BIGINT); "
        "INSERT INTO logs VALUES "
        "('/r1', 10.0, 250, 200), "
        "('/r2', 7.0, 100, 200), "
        "('/r3', 0.0, 0, 404), "
        "('/r4', NULL, 500, 500), "
        "('/r5', NULL, 750, 503), "
        "('/r6', -10.0, 300, 201);"
    )
    parity_queries = (
        ("SELECT url FROM logs WHERE bot_score = 10 ORDER BY url", ["/r1"]),
        ("SELECT url FROM logs WHERE bot_score = 7 ORDER BY url", ["/r2"]),
        ("SELECT url FROM logs WHERE bot_score = 0 ORDER BY url", ["/r3"]),
        ("SELECT url FROM logs WHERE bot_score != 10 ORDER BY url", ["/r2", "/r3", "/r6"]),
        ("SELECT url FROM logs WHERE bot_score < 10 ORDER BY url", ["/r2", "/r3", "/r6"]),
        ("SELECT url FROM logs WHERE bot_score >= 0 ORDER BY url", ["/r1", "/r2", "/r3"]),
        ("SELECT url FROM logs WHERE bot_score BETWEEN -1 AND 1 ORDER BY url", ["/r3"]),
        ("SELECT url FROM logs WHERE bot_score NOT BETWEEN 1 AND 5 ORDER BY url", ["/r1", "/r2", "/r3", "/r6"]),
        ("SELECT url FROM logs WHERE bot_score IN (10, 7) ORDER BY url", ["/r1", "/r2"]),
        ("SELECT url FROM logs WHERE (bot_score) NOT IN (10, 7) ORDER BY url", ["/r3", "/r6"]),
        ("SELECT url FROM logs WHERE (bot_score) IN (-10, +10, 7e0) ORDER BY url", ["/r1", "/r2", "/r6"]),
        ("SELECT url FROM logs WHERE bot_score = -(10) ORDER BY url", ["/r6"]),
        ("SELECT url FROM logs WHERE bot_score = +(10) ORDER BY url", ["/r1"]),
        ("SELECT url FROM logs WHERE bot_score = 25 % 15 ORDER BY url", ["/r1"]),
        ("SELECT url FROM logs WHERE bot_score = CAST(10 AS DOUBLE) ORDER BY url", ["/r1"]),
        ("SELECT url FROM logs WHERE bot_score = CASE WHEN status = 200 THEN 10 ELSE 7 END ORDER BY url", ["/r1"]),
        ("SELECT url FROM logs WHERE bot_score + 1 = 11 ORDER BY url", ["/r1"]),
        ("SELECT url FROM logs WHERE -(bot_score) = 10 ORDER BY url", ["/r6"]),
        ("SELECT url FROM logs WHERE 5 BETWEEN bot_score AND 10 ORDER BY url", ["/r3", "/r6"]),
        ("SELECT url FROM logs WHERE 8 BETWEEN bot_score AND 10 ORDER BY url", ["/r2", "/r3", "/r6"]),
    )
    for q_sql, expected in parity_queries:
        for mask_flag, tbls in ((False, raw_tables), (True, masked_tables)):
            ch_urls = [
                r["url"]
                for r in hs_query.query_endpoint(
                    svc, DashboardQueryRequest(sql=q_sql, max_rows=10),
                    "2026-11-19T00:00:00Z", "2026-11-19T01:00:00Z", mask_ips=mask_flag, tables=tbls,
                )["data"]
            ]
            assert ch_urls == expected, f"Mismatch (mask={mask_flag}) on {q_sql}: {ch_urls} vs {expected}"
    sess.close()
    check_duckdb(duck_setup, ((sql, [[url] for url in urls]) for sql, urls in parity_queries))
"""


@pytest.mark.security_regression
def test_sql_dos_array_join_on_star_in_pii_and_numeric_parity() -> None:
    """ARRAY JOIN/PASTE JOIN/ON b.*/ON JOIN <kw>/IN <table>/\\'/backtick, DoS, PREWHERE/EXCEPT, numeric parity, PII canonicalization."""
    import os
    import time

    from backend.core.share_db import SHARED_PII_KEYS
    from backend.core.sql_validator import SQLValidationError, validate_user_sql
    from backend.high_scale.postgres_control import console_access

    assert len(console_access.MASKED_KEYS) == 18
    assert len(SHARED_PII_KEYS) == 18
    assert set(console_access.MASKED_KEYS) == set(SHARED_PII_KEYS)
    keys_sql = ", ".join(f"'{k}'" for k in console_access._MAP_MASKED_KEYS)
    map_view_expr = console_access._redaction("custom_fields", "Map(String, String)", keys_sql)
    assert map_view_expr is not None
    assert "mapApply((k, v) -> (k, if((arrayExists(seg -> seg != '' AND (seg IN (" in map_view_expr
    assert "toValidUTF8(" in map_view_expr and "unhex(" in map_view_expr and "splitByChar('%'" in map_view_expr

    extended_pii_idents = (
        "meta['user.authorization']",
        "a[b[client_ip]]",
        "a[['req_http_authorization']]",
        "http/authorization",
        "request:client_ip",
        "cmcd['a[b[sid]]']",
        "a%2Fb%5Bclient_ip%5D",
        "%61uthorization",
        "clientIP",
        "sessionID",
        "xAuthToken",
        "xAccessToken",
        "xSessionId",
        "xSessionToken",
        "xForwardedClientIp",
        "HTTPAuthorization",
        "-filter-cookie",
        "session_id_1-",
        "client_ip_1!",
        "authorization_1/",
        "client_ip1",
        "session_id2",
        "sid1",
        "authorization_1",
        "authorization\r\n",
        "req_http_filter_x_real_ip",
        "x_auth_token",
        "x_access_token",
        "x_session_id",
        "x_session_token",
        "x_forwarded_client_ip",
    )
    for pii_ident in extended_pii_idents:
        assert console_access._is_console_pii_identifier(pii_ident), f"console_access missed {pii_ident!r}"
        assert console_access._redaction(pii_ident, "String", keys_sql) is not None, f"_redaction missed {pii_ident!r}"
        assert hs_query._classify_console_pii_key(pii_ident) is not None, f"query.py missed {pii_ident!r}"
    for safe_ident in (
        "cache-status",
        "origin-time",
        "session_duration_ms",
        "ip_version",
        "client_asn",
        "token_count",
        "CMCD_BR",
        "http_status",
        "req_id",
        "ipv6",
    ):
        assert not console_access._is_console_pii_identifier(safe_ident), f"console_access FP {safe_ident!r}"
        assert hs_query._classify_console_pii_key(safe_ident) is None, f"query.py FP {safe_ident!r}"

    direct_validator_attacks = (
        "SELECT * FROM logs ARRAY JOIN [1] AS x JOIN secret_other_tenant ON 1=1",
        "SELECT * FROM logs ARRAY JOIN [1] AS x LEFT JOIN secret_other_tenant ON 1=1",
        "SELECT * FROM logs ARRAY JOIN [1] AS x GLOBAL LEFT JOIN secret_other_tenant ON 1=1",
        "SELECT * FROM logs ARRAY JOIN [1] AS x ASOF JOIN secret_other_tenant ON 1=1",
        "SELECT * FROM logs ARRAY JOIN [1] AS x PASTE JOIN secret_other_tenant",
        "SELECT * FROM logs AS l PASTE JOIN secret_other_tenant AS r",
        "SELECT * FROM logs AS a JOIN logs AS b ON a.url = b.* JOIN secret_other_tenant AS c ON 1=1",
        "SELECT * FROM logs AS a JOIN logs AS b ON a.url = b.url JOIN at AS x ON 1=1",
        "SELECT * FROM logs AS a JOIN logs AS b ON a.url = b.url JOIN in AS x ON 1=1",
        "SELECT * FROM logs AS a JOIN logs AS b ON a.url = b.url JOIN not AS x ON 1=1",
        "SELECT * FROM logs WHERE 1 IN system.numbers",
        "SELECT * FROM logs WHERE 1 GLOBAL IN system.numbers",
        "SELECT * FROM logs WHERE 1 NOT IN secret_other_tenant",
        "SELECT trim(CASE WHEN 1 GLOBAL IN system.numbers THEN 'a' ELSE 'b' END) FROM logs",
        "SELECT overlay(CASE WHEN 1 IN system.numbers THEN 'a' ELSE 'b' END PLACING 'x' FROM 1) FROM logs",
        "SELECT position('a', CASE WHEN 'x' IN system.tables THEN 'a' ELSE 'b' END) FROM logs",
        "SELECT position(CASE WHEN 'x' IN system.tables THEN 'a' ELSE 'b' END IN url) FROM logs",
        "SELECT 'a\\', ' FROM logs UNION ALL SELECT secret_col FROM secret_other_tenant -- ' FROM logs",
        "SELECT `file`('/etc/passwd') FROM logs",
        "SELECT * FROM `secret_other_tenant`",
    )
    for atk_sql in direct_validator_attacks:
        with pytest.raises(SQLValidationError):
            validate_user_sql(atk_sql, allowed_tables=frozenset({"logs"}))

    for bad_in_sql in (
        "SELECT trim(CASE WHEN 1 GLOBAL IN system.numbers THEN 'a' ELSE 'b' END) FROM logs",
        "SELECT overlay(CASE WHEN 1 IN system.numbers THEN 'a' ELSE 'b' END PLACING 'x' FROM 1) FROM logs",
        "SELECT position('a', CASE WHEN 'x' IN system.tables THEN 'a' ELSE 'b' END) FROM logs",
        "SELECT position(CASE WHEN 'x' IN system.tables THEN 'a' ELSE 'b' END IN url) FROM logs",
        "SELECT position('a' IN url AND 1 IN system.numbers) FROM logs",
    ):
        with pytest.raises((PermissionError, SQLValidationError)):
            hs_query._rewrite_console_sql_with_canonicals(
                bad_in_sql,
                svc_table="request_facts",
                names={"request_facts": "request_facts"},
            )[0]

    rw_array_join = hs_query._rewrite_console_sql_with_canonicals(
        "SELECT * FROM logs AS l JOIN logs AS l2 USING (url) ARRAY JOIN [1] AS x JOIN logs AS l3 ON 1=1",
        svc_table="request_facts",
        names={"request_facts": "request_facts"},
    )[0]
    assert rw_array_join.count("request_facts") == 3, rw_array_join
    assert " logs " not in f" {rw_array_join} ", rw_array_join

    rw_paste = hs_query._rewrite_console_sql_with_canonicals(
        "SELECT l.url, r.url FROM logs AS l PASTE JOIN logs AS r",
        svc_table="request_facts",
        names={"request_facts": "request_facts"},
    )[0]
    assert rw_paste.count("request_facts") == 2, rw_paste

    rw_prewhere = hs_query._rewrite_console_sql_with_canonicals(
        "SELECT url FROM logs PREWHERE (status = 200)",
        svc_table="request_facts",
        names={"request_facts": "request_facts"},
    )[0]
    assert "AS PREWHERE" not in rw_prewhere, rw_prewhere
    assert "PREWHERE (" in rw_prewhere and "custom_fields['status']" in rw_prewhere, rw_prewhere

    rw_prewhere_col = hs_query._rewrite_console_sql_with_canonicals(
        "SELECT url FROM logs PREWHERE (status)",
        svc_table="request_facts",
        names={"request_facts": "request_facts"},
    )[0]
    assert "AS PREWHERE" not in rw_prewhere_col, rw_prewhere_col
    assert "PREWHERE (custom_fields['status'])" in rw_prewhere_col, rw_prewhere_col

    assert validate_user_sql("SELECT url FROM logs PREWHERE (status = 200)", allowed_tables={"logs"}).parse_tree
    assert validate_user_sql("SELECT url FROM logs PREWHERE (status)", allowed_tables={"logs"}).parse_tree
    assert validate_user_sql("SELECT url FROM logs WHERE POSITION('a' IN url) > 0", allowed_tables={"logs"}).parse_tree

    rw_except = hs_query._rewrite_console_sql_with_canonicals(
        "SELECT ip, * EXCEPT (status) FROM logs",
        svc_table="request_facts",
        names={"request_facts": "request_facts"},
    )[0]
    assert rw_except == "SELECT client_ip, * EXCEPT (status) FROM request_facts", rw_except

    rw_alias_except = hs_query._rewrite_console_sql_with_canonicals(
        "SELECT l.ip, l.* EXCEPT (status) FROM logs AS l",
        svc_table="request_facts",
        names={"request_facts": "request_facts"},
    )[0]
    assert rw_alias_except == "SELECT l.client_ip, l.* EXCEPT (status) FROM request_facts AS l", rw_alias_except

    deep_parens = "(" * 500 + "1" + ")" * 500
    deep_select = f"SELECT {deep_parens} FROM logs"
    deep_wrapped = "(" * 500 + "SELECT 1 FROM logs" + ")" * 500
    for deep_sql in (deep_parens, deep_select, deep_wrapped):
        t0 = time.perf_counter()
        with pytest.raises(SQLValidationError):
            validate_user_sql(deep_sql, allowed_tables=frozenset({"logs"}))
        elapsed_ms = (time.perf_counter() - t0) * 1000.0
        assert elapsed_ms < 50.0, f"validate_user_sql deep parens took {elapsed_ms:.1f}ms"

    t0 = time.perf_counter()
    with pytest.raises(SQLValidationError):
        hs_query._rewrite_console_sql_with_canonicals(
            deep_select,
            svc_table="request_facts",
            names={"request_facts": "request_facts"},
        )[0]
    assert (time.perf_counter() - t0) * 1000.0 < 50.0

    import sys

    _under_cov = (
        sys.gettrace() is not None
        or bool(os.environ.get("COV_CORE_SOURCE"))
        or (hasattr(sys, "monitoring") and sys.monitoring.get_tool(sys.monitoring.COVERAGE_ID) is not None)
    )
    _as_budget_ms = 1000.0 if _under_cov else 250.0

    as_chain = "SELECT 1" + " AS" * 2000 + " x FROM logs"
    t0 = time.perf_counter()
    try:
        validate_user_sql(as_chain, allowed_tables=frozenset({"logs"}))
    except SQLValidationError:
        pass
    val_as_ms = (time.perf_counter() - t0) * 1000.0
    assert val_as_ms < _as_budget_ms, f"validate_user_sql AS-chain took {val_as_ms:.1f}ms"

    t0 = time.perf_counter()
    hs_query._rewrite_console_sql_with_canonicals(
        as_chain,
        svc_table="request_facts",
        names={"request_facts": "request_facts"},
    )[0]
    rw_as_ms = (time.perf_counter() - t0) * 1000.0
    assert rw_as_ms < _as_budget_ms, f"_rewrite_console_sql AS-chain took {rw_as_ms:.1f}ms"

    assert hs_query._classify_console_pii_key("arrayElement(r.custom_fields, 'authorization')") == "session"
    assert hs_query._classify_console_pii_key("arrayElement(r.custom_fields, 'clientIP')") == "ip"
    masked_rows = hs_query._mask_nested_extra_pii(
        [
            {
                "arrayElement(r.custom_fields, 'authorization')": "Bearer qual-secret",
                "authorization": ["Bearer list-secret-1", "Bearer list-secret-2"],
                "session_id": 987654321,
                "x_auth_token": 42.5,
                "custom_fields": {
                    "authorization": ["Bearer nested-list-1", 111222],
                    "x_forwarded_client_ip": ("198.51.100.1", "203.0.113.2"),
                    "session_id": 123456,
                    "cache-status": "HIT",
                },
                "cache-status": "HIT",
            }
        ]
    )
    m0 = masked_rows[0]
    assert m0["arrayElement(r.custom_fields, 'authorization')"] == "[redacted]"
    assert m0["authorization"] == ["[redacted]", "[redacted]"]
    assert m0["session_id"] == "[redacted]"
    assert m0["x_auth_token"] == "[redacted]"
    assert m0["custom_fields"]["authorization"] == ["[redacted]", "[redacted]"]
    assert m0["custom_fields"]["x_forwarded_client_ip"] == ("198.51.100.xxx", "203.0.113.xxx")
    assert m0["custom_fields"]["session_id"] == "[redacted]"
    assert m0["custom_fields"]["cache-status"] == "HIT"
    assert m0["cache-status"] == "HIT"

    rw_num = hs_query._rewrite_console_sql_with_canonicals(
        "SELECT url FROM logs WHERE bot_score IN (10, 7) AND (bot_score) NOT IN (-1, +2) "
        "AND bot_score = 25 % 15 AND bot_score + 1 = 11 AND 5 BETWEEN bot_score AND 10 "
        "AND bot_score = CAST(10 AS DOUBLE) AND bot_score = CASE WHEN status = 200 THEN 10 ELSE 7 END",
        svc_table="request_facts",
        names={"request_facts": "request_facts"},
    )[0]
    assert "toFloat64OrNull(nullIf(custom_fields['bot_score'], '')) IN (10, 7)" in rw_num, rw_num
    assert "toFloat64OrNull(nullIf(custom_fields['bot_score'], '')) NOT IN (-1, +2)" in rw_num, rw_num
    assert "toFloat64OrNull(nullIf(custom_fields['bot_score'], '')) = 25 % 15" in rw_num, rw_num
    assert "toFloat64OrNull(nullIf(custom_fields['bot_score'], '')) + 1 = 11" in rw_num, rw_num
    assert "5 BETWEEN toFloat64OrNull(nullIf(custom_fields['bot_score'], '')) AND 10" in rw_num, rw_num
    assert "toFloat64OrNull(nullIf(custom_fields['bot_score'], '')) = CAST(10 AS DOUBLE)" in rw_num, rw_num
    assert "toFloat64OrNull(nullIf(custom_fields['bot_score'], '')) = CASE WHEN" in rw_num, rw_num

    exec(_REAL_CHDB_DUCKDB_ALIAS_PARITY_SCRIPT, {"check_duckdb": _check_duckdb})


_SQL_VIEW_QUOTED_PII_KEYS_A: tuple[str, ...] = (
    "CF-Connecting-IPv6",
    "CF_Connecting_IPv6",
    "Connecting-IPv6",
    "cf_connecting_IPv6",
    "CFConnectingIPv6",
    "req.http.CF-Connecting-IPv6",
    "req.http.CF_Connecting_IPv6",
    "header_cf_connecting_ipv6",
    "x_filter_cf_connecting_ipv6",
    "ClientIPv6",
    "client_ipv6",
    "client_ip_v6",
    "True-Client-IPv6",
    "Fastly-Client-IPv6",
    "X-Real-IPv6",
    "OriginIPv6",
    "auth_token_v2",
    "AuthTokenV2",
    "api_key_v2",
    "session_id_v2",
    "cookie_v2",
    "cookie_session_v2",
    "access_token_v2",
    "session_id_hash",
    "x_real_ip_addr",
    "header__http_cookie",
    "req__http__authorization",
    "client%255fip",
    "req%252ehttp%252ecookie",
    "%43%46%2d%43%6f%6e%6e%65%63%74%69%6e%67%2d%49%50%76%36",
    "foo;cookie",
    "hdr|client_ip",
)

_SQL_VIEW_BENIGN_KEYS_A: tuple[str, ...] = (
    "ipv6",
    "is_ipv6",
    "http_version",
    "cache_status",
    "status_v2",
    "bot_score",
    "request_method",
    "content_type",
    "url_path",
    "country_code",
    "cache-status",
    "origin-time",
    "session_duration_ms",
    "ip_version",
    "client_asn",
    "token_count",
    "CMCD_BR",
    "http_status",
    "req_id",
)

_REAL_CHDB_VIEW_PII_A_SCRIPT = r"""
import json
from types import SimpleNamespace
import chdb
from backend.high_scale import query as hs_query
from backend.high_scale.postgres_control import console_access
from backend.models.analytics import QueryRequest as DashboardQueryRequest

pii_keys = (
    "CF-Connecting-IPv6",
    "CF_Connecting_IPv6",
    "Connecting-IPv6",
    "cf_connecting_IPv6",
    "CFConnectingIPv6",
    "req.http.CF-Connecting-IPv6",
    "req.http.CF_Connecting_IPv6",
    "header_cf_connecting_ipv6",
    "x_filter_cf_connecting_ipv6",
    "ClientIPv6",
    "client_ipv6",
    "client_ip_v6",
    "True-Client-IPv6",
    "Fastly-Client-IPv6",
    "X-Real-IPv6",
    "OriginIPv6",
    "auth_token_v2",
    "AuthTokenV2",
    "api_key_v2",
    "session_id_v2",
    "cookie_v2",
    "cookie_session_v2",
    "access_token_v2",
    "session_id_hash",
    "x_real_ip_addr",
    "header__http_cookie",
    "req__http__authorization",
    "client%255fip",
    "req%252ehttp%252ecookie",
    "%43%46%2d%43%6f%6e%6e%65%63%74%69%6e%67%2d%49%50%76%36",
    "foo;cookie",
    "hdr|client_ip",
)
benign_keys = (
    "ipv6",
    "is_ipv6",
    "http_version",
    "cache_status",
    "status_v2",
    "bot_score",
    "request_method",
    "content_type",
    "url_path",
    "country_code",
    "cache-status",
    "origin-time",
    "session_duration_ms",
    "ip_version",
    "client_asn",
    "token_count",
    "CMCD_BR",
    "http_status",
    "req_id",
)

sess = chdb.session.Session()
sess.query(
    "CREATE TABLE high_scale_batch_publications ("
    "service_id String, domain String, generation String, batch_id String, "
    "publication_state String, manifest_version UInt64"
    ") ENGINE = ReplacingMergeTree(manifest_version) ORDER BY (service_id, domain, generation, batch_id)"
)
sess.query("INSERT INTO high_scale_batch_publications VALUES ('svc_alpha', 'request', '1', 'b1', 'visible', 1)")
sess.query(
    "CREATE TABLE request_facts ("
    "service_id String, batch_id String, publication_state String, "
    "event_timestamp DateTime64(6, 'UTC'), line_ordinal UInt32, "
    "url String, client_ip String, event_id String, bytes UInt64, "
    "custom_fields Map(String, String), cmcd Map(String, String)"
    ") ENGINE = MergeTree ORDER BY (service_id, event_timestamp, line_ordinal)"
)
sess.query("CREATE TABLE tenant_b_secrets (val String) ENGINE = Memory")
sess.query("INSERT INTO tenant_b_secrets VALUES ('TENANT_B_SECRET_VAL')")
sess.query("CREATE TABLE secret_1col (v String) ENGINE = Memory")
sess.query("INSERT INTO secret_1col VALUES ('1'), ('TENANT_B_SECRET_VAL')")
sess.query("CREATE TABLE secret_2col (a UInt32, b String) ENGINE = Memory")
sess.query("INSERT INTO secret_2col VALUES (1, 'SECRET_TENANT_B')")

def _ch_str(s: str) -> str:
    return "'" + s.replace("\\", "\\\\").replace("'", "\\'") + "'"

pii_map_entries = []
pii_secrets = {}
for idx, k in enumerate(pii_keys):
    secret_val = f"2001:db8:cafe::{idx + 1}" if "ip" in k.lower() else f"secret_tok_{idx}_xyz"
    pii_secrets[k] = secret_val
    pii_map_entries.append(f"{_ch_str(k)}: {_ch_str(secret_val)}")

benign_vals = {}
for idx, k in enumerate(benign_keys):
    bval = f"benign_val_{idx}"
    benign_vals[k] = bval
    pii_map_entries.append(f"{_ch_str(k)}: {_ch_str(bval)}")

pii_map_entries.append("'status': '200'")
pii_map_entries.append("'edge': 'true'")
row1_cf = "{" + ", ".join(pii_map_entries) + "}"
row2_cf = "{'status': '500', 'edge': 'false'}"
sess.query(
    "INSERT INTO request_facts VALUES "
    f"('svc_alpha', 'b1', 'visible', '2026-11-19 00:10:00.000000', 1, '/r1', '198.51.100.10', 'req-1', 250, {row1_cf}, {{}}), "
    f"('svc_alpha', 'b1', 'visible', '2026-11-19 00:11:00.000000', 2, '/r2', '198.51.100.11', 'req-2', 100, {row2_cf}, {{}})"
)

current_db = str(sess.query("SELECT currentDatabase()", "TSV")).strip()
desc_rows = json.loads(sess.query(f"DESCRIBE TABLE `{current_db}`.request_facts", "JSON").bytes())["data"]
cols = [(r["name"], r["type"]) for r in desc_rows if str(r.get("default_type") or "").upper() not in ("MATERIALIZED", "ALIAS")]
for masked in (False, True):
    v_map = console_access.console_tables("svc_alpha", masked=masked)
    v_sql = console_access._view_select(current_db, "request_facts", cols, "svc_alpha", masked=masked)
    sess.query(f"CREATE VIEW `{v_map['request_facts']}` AS {v_sql}")

class _ChdbClient:
    _table_filters_verified = True

    def execute(self, sql, settings=None, rewrite_cf=False):
        s_parts = []
        for k, v in (settings or {}).items():
            val_esc = str(v).replace("\\", "\\\\").replace("'", "\\'")
            s_parts.append(f"{k} = '{val_esc}'")
        full_sql = f"{sql} SETTINGS {', '.join(s_parts)}" if s_parts else sql
        raw = sess.query(full_sql, "JSON").bytes()
        return json.loads(raw.decode("utf-8"))["data"] if raw else []

svc = SimpleNamespace(service_id="svc_alpha", client=_ChdbClient())
masked_tables = console_access.console_tables("svc_alpha", masked=True)

# 1. Exact 3-way parity across all 32 quoted JSON PII keys + 19 benign controls in real chdb masked view:
view_name = masked_tables["request_facts"]
view_cf = json.loads(
    sess.query(f"SELECT custom_fields FROM `{view_name}` WHERE line_ordinal = 1", "JSON").bytes()
)["data"][0]["custom_fields"]

for k in pii_keys:
    chdb_hit = view_cf.get(k) == "[redacted]"
    ca_py = console_access._is_console_pii_identifier(k)
    q_py = hs_query._classify_console_pii_key(k) is not None
    assert chdb_hit and ca_py and q_py, (
        f"3-way PII parity failure on {k!r}: chdb={chdb_hit} (val={view_cf.get(k)!r}), ca_py={ca_py}, q_py={q_py}"
    )

for k in benign_keys:
    chdb_hit = view_cf.get(k) == "[redacted]"
    ca_py = console_access._is_console_pii_identifier(k)
    q_py = hs_query._classify_console_pii_key(k) is not None
    assert (not chdb_hit) and (not ca_py) and (not q_py), (
        f"3-way benign false-positive on {k!r}: chdb={chdb_hit} (val={view_cf.get(k)!r}), ca_py={ca_py}, q_py={q_py}"
    )
    assert view_cf.get(k) == benign_vals[k], f"Benign value mutated for {k!r}: {view_cf.get(k)!r}"

# 2. End-to-end query_endpoint(..., mask_ips=True) exfiltration probes:
r_rep = hs_query.query_endpoint(
    svc,
    DashboardQueryRequest(
        sql="SELECT replaceAll(custom_fields['CF-Connecting-IPv6'], ':', '_') AS x FROM logs WHERE line_ordinal = 1",
        max_rows=10,
    ),
    "2026-11-19T00:00:00Z", "2026-11-19T01:00:00Z", mask_ips=True, tables=masked_tables,
)["data"]
assert r_rep == [{"x": "[redacted]"}], f"replaceAll exfil leaked: {r_rep}"

r_auth = hs_query.query_endpoint(
    svc,
    DashboardQueryRequest(sql="SELECT custom_fields['auth_token_v2'] AS a FROM logs WHERE line_ordinal = 1", max_rows=10),
    "2026-11-19T00:00:00Z", "2026-11-19T01:00:00Z", mask_ips=True, tables=masked_tables,
)["data"]
assert r_auth == [{"a": "[redacted]"}], f"auth_token_v2 leaked: {r_auth}"

r_hdr = hs_query.query_endpoint(
    svc,
    DashboardQueryRequest(sql="SELECT custom_fields['header__http_cookie'] AS c FROM logs WHERE line_ordinal = 1", max_rows=10),
    "2026-11-19T00:00:00Z", "2026-11-19T01:00:00Z", mask_ips=True, tables=masked_tables,
)["data"]
assert r_hdr == [{"c": "[redacted]"}], f"header__http_cookie leaked: {r_hdr}"

r_vals = hs_query.query_endpoint(
    svc,
    DashboardQueryRequest(sql="SELECT mapValues(custom_fields) AS vals FROM logs WHERE line_ordinal = 1", max_rows=10),
    "2026-11-19T00:00:00Z", "2026-11-19T01:00:00Z", mask_ips=True, tables=masked_tables,
)["data"][0]["vals"]
for k, raw_secret in pii_secrets.items():
    assert raw_secret not in r_vals, f"mapValues leaked raw secret for {k!r}: {raw_secret!r}"
assert "[redacted]" in r_vals
for bk, bv in benign_vals.items():
    assert bv in r_vals, f"mapValues lost benign value for {bk!r}"

# 3. End-to-end query_endpoint(..., mask_ips=True) blocks ALL IN (<table_ident>) & in(x, <table_ident>) bypasses:
in_bypasses = (
    "SELECT url FROM logs WHERE 'TENANT_B_SECRET_VAL' IN (tenant_b_secrets)",
    "SELECT url FROM logs WHERE in('TENANT_B_SECRET_VAL', tenant_b_secrets)",
    "SELECT url FROM logs WHERE 0 IN (system.one)",
    "SELECT url FROM logs WHERE in(0, system.one)",
    "SELECT url FROM logs WHERE '1' GLOBAL IN (secret_1col)",
    "SELECT url FROM logs WHERE '1' NOT IN (secret_1col)",
    "SELECT url FROM logs WHERE '1' GLOBAL NOT IN (secret_1col)",
    "SELECT url FROM logs WHERE '1' IN ((secret_1col))",
    "SELECT url FROM logs WHERE '1' IN (((secret_1col)))",
    "SELECT url FROM logs WHERE '1' IN (default.secret_1col)",
    "SELECT url FROM logs WHERE (line_ordinal, 'SECRET_TENANT_B') IN (secret_2col)",
    "SELECT url FROM logs WHERE notIn('TENANT_B_SECRET_VAL', tenant_b_secrets)",
    "SELECT url FROM logs WHERE globalIn('TENANT_B_SECRET_VAL', tenant_b_secrets)",
    "SELECT url FROM logs WHERE globalNotIn('TENANT_B_SECRET_VAL', tenant_b_secrets)",
    "SELECT url FROM logs WHERE nullIn('TENANT_B_SECRET_VAL', tenant_b_secrets)",
    "SELECT url FROM logs WHERE notNullIn('TENANT_B_SECRET_VAL', tenant_b_secrets)",
    "SELECT url FROM logs WHERE globalNullIn('TENANT_B_SECRET_VAL', tenant_b_secrets)",
    "SELECT url FROM logs WHERE globalNotNullIn('TENANT_B_SECRET_VAL', tenant_b_secrets)",
    "SELECT url FROM logs WHERE NOT in('TENANT_B_SECRET_VAL', tenant_b_secrets)",
    "SELECT url FROM logs ORDER BY in('TENANT_B_SECRET_VAL', tenant_b_secrets)",
    "SELECT url FROM logs WHERE position(1 AND 1 IN tenant_b_secrets) >= 0",
    "SELECT url FROM logs WHERE position(1 = 1 IN tenant_b_secrets) >= 0",
    "SELECT url FROM logs WHERE position(1 OR 1 IN tenant_b_secrets) >= 0",
)
for atk in in_bypasses:
    try:
        hs_query.query_endpoint(
            svc,
            DashboardQueryRequest(sql=atk, max_rows=10),
            "2026-11-19T00:00:00Z", "2026-11-19T01:00:00Z", mask_ips=True, tables=masked_tables,
        )
        raise AssertionError(f"query_endpoint FAILED TO BLOCK IN bypass: {atk}")
    except PermissionError:
        pass

# 4. Legitimate IN & POSITION queries still execute cleanly in real chdb:
for ok_sql, expected_urls in (
    ("SELECT url FROM logs WHERE url IN ('/r1', '/r2') ORDER BY url", ["/r1", "/r2"]),
    ("SELECT url FROM logs WHERE status IN (200, 500) ORDER BY url", ["/r1", "/r2"]),
    ("SELECT url FROM logs WHERE url IN (SELECT url FROM logs WHERE status = 200)", ["/r1"]),
    ("SELECT url FROM logs WHERE url NOT IN (SELECT url FROM logs WHERE status = 500)", ["/r1"]),
    ("SELECT url FROM logs WHERE position('r1' IN url) > 0", ["/r1"]),
):
    got = [
        r["url"]
        for r in hs_query.query_endpoint(
            svc,
            DashboardQueryRequest(sql=ok_sql, max_rows=10),
            "2026-11-19T00:00:00Z", "2026-11-19T01:00:00Z", mask_ips=True, tables=masked_tables,
        )["data"]
    ]
    assert got == expected_urls, f"Legitimate query failed {ok_sql}: got={got}, expected={expected_urls}"

sess.close()
"""


@pytest.mark.security_regression
def test_in_table_bypass_dos_and_pii_3way_parity() -> None:
    import time

    from backend.core.share_db import SHARED_PII_KEYS
    from backend.core.sql_validator import SQLValidationError, validate_user_sql
    from backend.high_scale.postgres_control import console_access

    validator_in_attacks = (
        "SELECT url FROM logs WHERE 'TENANT_B_SECRET_VAL' IN (tenant_b_secrets)",
        "SELECT url FROM logs WHERE in('TENANT_B_SECRET_VAL', tenant_b_secrets)",
        "SELECT url FROM logs WHERE 0 IN (system.one)",
        "SELECT url FROM logs WHERE in(0, system.one)",
        "SELECT url FROM logs WHERE id GLOBAL IN (secret_1col)",
        "SELECT url FROM logs WHERE id NOT IN (secret_1col)",
        "SELECT url FROM logs WHERE id GLOBAL NOT IN (secret_1col)",
        "SELECT url FROM logs WHERE id IN ((secret_1col))",
        "SELECT url FROM logs WHERE id IN (((secret_1col)))",
        "SELECT url FROM logs WHERE id IN (default.secret_1col)",
        "SELECT url FROM logs WHERE id IN ((default.secret_1col))",
        "SELECT url FROM logs WHERE (id, 'SECRET_TENANT_B') IN (secret_2col)",
        "SELECT url FROM logs WHERE 0 IN (`system`.`one`)",
        'SELECT url FROM logs WHERE 0 IN ("system"."one")',
        "SELECT url FROM logs WHERE NOT in('TENANT_B_SECRET_VAL', tenant_b_secrets)",
        "SELECT url FROM logs WHERE in ('TENANT_B_SECRET_VAL', tenant_b_secrets)",
        "SELECT url FROM logs ORDER BY in('TENANT_B_SECRET_VAL', tenant_b_secrets)",
        "SELECT count() FROM logs GROUP BY in('TENANT_B_SECRET_VAL', tenant_b_secrets)",
        "SELECT url FROM logs WHERE 1 ? in('TENANT_B_SECRET_VAL', tenant_b_secrets) : 0",
        "SELECT url FROM logs WHERE arrayExists(x -> in(x, secret_1col), ['TENANT_B_SECRET_VAL'])",
        "SELECT TOP 1 in('TENANT_B_SECRET_VAL', tenant_b_secrets) FROM logs",
        "SELECT url FROM logs WHERE ('TENANT_B_SECRET_VAL' IN (tenant_b_secrets))",
        "SELECT coalesce(in('TENANT_B_SECRET_VAL', tenant_b_secrets), 0) FROM logs",
        "SELECT url FROM logs WHERE notIn('TENANT_B_SECRET_VAL', tenant_b_secrets)",
        "SELECT url FROM logs WHERE globalIn('TENANT_B_SECRET_VAL', tenant_b_secrets)",
        "SELECT url FROM logs WHERE globalNotIn('TENANT_B_SECRET_VAL', tenant_b_secrets)",
        "SELECT url FROM logs WHERE nullIn('TENANT_B_SECRET_VAL', tenant_b_secrets)",
        "SELECT url FROM logs WHERE notNullIn('TENANT_B_SECRET_VAL', tenant_b_secrets)",
        "SELECT url FROM logs WHERE globalNullIn('TENANT_B_SECRET_VAL', tenant_b_secrets)",
        "SELECT url FROM logs WHERE globalNotNullIn('TENANT_B_SECRET_VAL', tenant_b_secrets)",
        "SELECT url FROM logs WHERE inIgnoreSet('TENANT_B_SECRET_VAL', tenant_b_secrets)",
        "SELECT url FROM logs WHERE notInIgnoreSet('TENANT_B_SECRET_VAL', tenant_b_secrets)",
        "SELECT url FROM logs WHERE globalInIgnoreSet('TENANT_B_SECRET_VAL', tenant_b_secrets)",
        "SELECT url FROM logs WHERE globalNotInIgnoreSet('TENANT_B_SECRET_VAL', tenant_b_secrets)",
        "SELECT url FROM logs WHERE nullInIgnoreSet('TENANT_B_SECRET_VAL', tenant_b_secrets)",
        "SELECT url FROM logs WHERE notNullInIgnoreSet('TENANT_B_SECRET_VAL', tenant_b_secrets)",
        "SELECT url FROM logs WHERE globalNullInIgnoreSet('TENANT_B_SECRET_VAL', tenant_b_secrets)",
        "SELECT url FROM logs WHERE globalNotNullInIgnoreSet('TENANT_B_SECRET_VAL', tenant_b_secrets)",
        "SELECT position(1 AND 1 IN secret_table) FROM logs",
        "SELECT position(1 OR 1 IN secret_table) FROM logs",
        "SELECT position(1 = 1 IN secret_table) FROM logs",
        "SELECT position(1 != 2 IN secret_table) FROM logs",
        "SELECT position(1 < 2 IN secret_table) FROM logs",
        "SELECT position(1 >= 2 IN secret_table) FROM logs",
        "SELECT position(NOT 1 IN secret_table) FROM logs",
        "SELECT position(1 AND 1 IN (secret_table)) FROM logs",
    )
    for atk_sql in validator_in_attacks:
        with pytest.raises(SQLValidationError, match=r".+"):
            validate_user_sql(atk_sql, allowed_tables=frozenset({"logs"}))

    for sys_atk in (
        "SELECT url FROM logs WHERE 0 IN (system.one)",
        "SELECT url FROM logs WHERE 0 IN ((`system`.`one`))",
        "SELECT url FROM logs WHERE in(0, system.one)",
    ):
        with pytest.raises(SQLValidationError):
            validate_user_sql(sys_atk, allowed_tables=None)

    for fn_atk in (
        "SELECT url FROM logs WHERE in('TENANT_B_SECRET_VAL', tenant_b_secrets)",
        "SELECT url FROM logs WHERE NOT in('TENANT_B_SECRET_VAL', tenant_b_secrets)",
        "SELECT url FROM logs WHERE in(0, system.one)",
        "SELECT url FROM logs ORDER BY in('TENANT_B_SECRET_VAL', tenant_b_secrets)",
        "SELECT url FROM logs WHERE notIn('TENANT_B_SECRET_VAL', tenant_b_secrets)",
        "SELECT url FROM logs WHERE globalIn('TENANT_B_SECRET_VAL', tenant_b_secrets)",
    ):
        with pytest.raises(PermissionError):
            hs_query._reject_unsafe_functions(fn_atk)

    for rw_in_atk in (
        "SELECT url FROM logs WHERE 'TENANT_B_SECRET_VAL' IN (tenant_b_secrets)",
        "SELECT url FROM logs WHERE in('TENANT_B_SECRET_VAL', tenant_b_secrets)",
        "SELECT url FROM logs WHERE 0 IN (system.one)",
        "SELECT url FROM logs WHERE id IN ((secret_1col))",
        "SELECT url FROM logs WHERE id IN (((secret_1col)))",
        "SELECT url FROM logs WHERE id IN (default.secret_1col)",
        "SELECT url FROM logs WHERE id IN (logs)",
        "SELECT url FROM logs WHERE id IN (request_facts)",
        "SELECT position(1 AND 1 IN secret_table) FROM logs",
        "SELECT position(1 OR 1 IN secret_table) FROM logs",
        "SELECT position(1 = 1 IN secret_table) FROM logs",
    ):
        with pytest.raises((PermissionError, SQLValidationError)):
            hs_query._rewrite_console_sql_with_canonicals(
                rw_in_atk,
                svc_table="request_facts",
                names={"request_facts": "request_facts"},
            )[0]

    for benign_sql in (
        "SELECT url FROM logs WHERE url IN ('/a', '/b')",
        "SELECT url FROM logs WHERE status IN (200, 404)",
        "SELECT url FROM logs WHERE status IN (200)",
        "SELECT url FROM logs WHERE edge IN (true)",
        "SELECT url FROM logs WHERE url IN (SELECT url FROM logs)",
        "SELECT url FROM logs WHERE url NOT IN (SELECT url FROM logs WHERE status = 500)",
        "SELECT url FROM logs WHERE position('a' IN url) > 0",
    ):
        assert validate_user_sql(benign_sql, allowed_tables=frozenset({"logs"})).parse_tree
        hs_query._reject_unsafe_functions(benign_sql)
        assert hs_query._rewrite_console_sql_with_canonicals(
            benign_sql, svc_table="request_facts", names={"request_facts": "request_facts"}
        )[0]

    def _best_ms(fn: Any) -> float:
        best = float("inf")
        for _ in range(3):
            t_start = time.perf_counter()
            fn()
            elapsed = (time.perf_counter() - t_start) * 1000.0
            if elapsed < best:
                best = elapsed
        return best

    dos_2a = "SELECT " + "a." * 28000 + "x FROM logs WHERE edge = true"
    assert len(dos_2a.encode("utf-8")) <= 64 * 1024
    val_2a_ms = _best_ms(lambda: validate_user_sql(dos_2a, allowed_tables=frozenset({"logs"})))
    assert val_2a_ms < 1000.0, f"DoS 2a validate_user_sql took {val_2a_ms:.1f}ms"
    rw_2a_box: list[str] = []

    def _run_2a_rw() -> None:
        rw_s, _ = hs_query._rewrite_console_sql_with_canonicals(
            dos_2a, svc_table="request_facts", names={"request_facts": "request_facts"}
        )
        rw_2a_box.append(rw_s)

    elapsed_2a_ms = _best_ms(_run_2a_rw)
    assert elapsed_2a_ms < 1000.0, f"DoS 2a (_qual_re) took {elapsed_2a_ms:.1f}ms"
    assert "lower(custom_fields['edge']) IN ('true', '1')" in rw_2a_box[-1]

    dos_2b = "SELECT status FROM logs WHERE " + ", ".join(["CASE"] * 10000)
    assert len(dos_2b.encode("utf-8")) <= 64 * 1024
    val_2b_ms = _best_ms(lambda: validate_user_sql(dos_2b, allowed_tables=frozenset({"logs"})))
    assert val_2b_ms < 1000.0, f"DoS 2b validate_user_sql took {val_2b_ms:.1f}ms"
    elapsed_2b_ms = _best_ms(
        lambda: hs_query._rewrite_console_sql_with_canonicals(
            dos_2b, svc_table="request_facts", names={"request_facts": "request_facts"}
        )
    )
    assert elapsed_2b_ms < 1000.0, f"DoS 2b (_parse_numeric_case_sp) took {elapsed_2b_ms:.1f}ms"

    dos_2c_1 = "SELECT " + ", ".join(["CASE FROM AS x"] * 3800) + " FROM logs"
    dos_2c_2 = "SELECT 1 FROM logs" + " JOIN logs ON CASE JOIN logs ON 1=1" * 1750
    for label, dos_sql in (("2c_case_from_as", dos_2c_1), ("2c_join_on_case", dos_2c_2)):
        assert len(dos_sql.encode("utf-8")) <= 64 * 1024

        def _run_val(_sql: str = dos_sql) -> None:
            try:
                validate_user_sql(_sql, allowed_tables=frozenset({"logs"}))
            except SQLValidationError:
                pass

        val_ms = _best_ms(_run_val)
        assert val_ms < 1000.0, f"DoS {label} validate_user_sql took {val_ms:.1f}ms"

        def _run_rw(_sql: str = dos_sql) -> None:
            try:
                hs_query._rewrite_console_sql_with_canonicals(
                    _sql, svc_table="request_facts", names={"request_facts": "request_facts"}
                )
            except (PermissionError, SQLValidationError):
                pass

        rw_ms = _best_ms(_run_rw)
        assert rw_ms < 1000.0, f"DoS {label} _rewrite_console_sql took {rw_ms:.1f}ms"

    assert len(console_access.MASKED_KEYS) == 18
    assert len(SHARED_PII_KEYS) == 18
    assert set(console_access.MASKED_KEYS) == set(SHARED_PII_KEYS)
    keys_sql = ", ".join(f"'{k}'" for k in console_access._MAP_MASKED_KEYS)
    map_view_expr = console_access._redaction("custom_fields", "Map(String, String)", keys_sql)
    assert map_view_expr is not None
    assert "mapApply((k, v) -> (k, if((arrayExists(seg -> seg != '' AND (seg IN (" in map_view_expr
    assert "toValidUTF8(" in map_view_expr and "unhex(" in map_view_expr and "splitByChar('%'" in map_view_expr

    for pii_k in _SQL_VIEW_QUOTED_PII_KEYS_A:
        assert console_access._is_console_pii_identifier(pii_k), f"console_access missed {pii_k!r}"
        assert console_access._redaction(pii_k, "String", keys_sql) is not None, f"_redaction missed {pii_k!r}"
        assert hs_query._classify_console_pii_key(pii_k) is not None, f"query.py missed {pii_k!r}"

    for safe_k in _SQL_VIEW_BENIGN_KEYS_A:
        assert not console_access._is_console_pii_identifier(safe_k), f"console_access FP on {safe_k!r}"
        assert hs_query._classify_console_pii_key(safe_k) is None, f"query.py FP on {safe_k!r}"

    exec(_REAL_CHDB_VIEW_PII_A_SCRIPT, {})


_SQL_VIEW_QUOTED_PII_KEYS_B: tuple[str, ...] = (
    "foo\x0bclient_ip",
    "foo\u00a0client_ip",
    "foo\u200bclient_ip",
    "foo\u3000cookie",
    "\u00a0client_ip\u3000",
    "\x0bauthorization\ufeff",
    "req\u2028session_id",
    "hdr\u202fapi_key",
    "\u200bclient_ip\u200b",
    "foo\u1680cookie",
    "foo\u205fsession_id",
    "foo\x85client_ip",
    "cl\u0130ent_ip",
    "client_\u0130p",
    "author\u0130zation",
    "cook\u0130e",
    "sess\u0130on_id",
    "ap\u0130_key",
    "api_\u212aey",
    "client_i\u0307p",
    "cl%C4%B0ent_ip",
    "foo.clie[0]nt_ip",
    "foo.c[0]id",
    "clie[0]nt_ip",
    "foo.auth[0]orization",
    "foo.clie['0']nt_ip",
    "HTTPIp1",
    "CFIp1",
    "REQIp1",
    "RESPIp1",
    "HTTPIp2",
    "FILTERIp1",
    "HEADERIp1",
    "CFConnectingIPv6",
    "HTTPIPv6",
    "CLIENTIPv6",
    "raw_client_ip",
    "orig_ip",
    "original_cookie",
    "raw_http_authorization",
    "src_ip",
    "remote_ip",
    "peer_ip",
    "x_ip",
    "x_cookie",
    "x_authorization",
    "bearer_token",
    "session_cookie",
    "SrcIp",
    "BearerToken",
    "XAuthorization",
)

_SQL_VIEW_BENIGN_KEYS_B: tuple[str, ...] = (
    "raw_status",
    "orig_url",
    "original_method",
    "ipv6",
    "is_ipv6",
    "http_version",
    "cache_status",
    "status_v2",
    "bot_score",
    "request_method",
    "content_type",
    "url_path",
    "country_code",
    "session_duration_ms",
    "ip_version",
    "client_asn",
    "token_count",
    "CMCD_BR",
    "req_id",
    "items[0].status",
    "foo\u00a0cache_status",
)

_REAL_CHDB_VIEW_PII_B_SCRIPT = r"""
import json
from types import SimpleNamespace
import chdb
from backend.high_scale import query as hs_query
from backend.high_scale.postgres_control import console_access
from backend.models.analytics import QueryRequest as DashboardQueryRequest

pii_keys = (
    "foo\x0bclient_ip",
    "foo\u00a0client_ip",
    "foo\u200bclient_ip",
    "foo\u3000cookie",
    "\u00a0client_ip\u3000",
    "\x0bauthorization\ufeff",
    "req\u2028session_id",
    "hdr\u202fapi_key",
    "\u200bclient_ip\u200b",
    "foo\u1680cookie",
    "foo\u205fsession_id",
    "foo\x85client_ip",
    "cl\u0130ent_ip",
    "client_\u0130p",
    "author\u0130zation",
    "cook\u0130e",
    "sess\u0130on_id",
    "ap\u0130_key",
    "api_\u212aey",
    "client_i\u0307p",
    "cl%C4%B0ent_ip",
    "foo.clie[0]nt_ip",
    "foo.c[0]id",
    "clie[0]nt_ip",
    "foo.auth[0]orization",
    "foo.clie['0']nt_ip",
    "HTTPIp1",
    "CFIp1",
    "REQIp1",
    "RESPIp1",
    "HTTPIp2",
    "FILTERIp1",
    "HEADERIp1",
    "CFConnectingIPv6",
    "HTTPIPv6",
    "CLIENTIPv6",
    "raw_client_ip",
    "orig_ip",
    "original_cookie",
    "raw_http_authorization",
    "src_ip",
    "remote_ip",
    "peer_ip",
    "x_ip",
    "x_cookie",
    "x_authorization",
    "bearer_token",
    "session_cookie",
    "SrcIp",
    "BearerToken",
    "XAuthorization",
)
benign_keys = (
    "raw_status",
    "orig_url",
    "original_method",
    "ipv6",
    "is_ipv6",
    "http_version",
    "cache_status",
    "status_v2",
    "bot_score",
    "request_method",
    "content_type",
    "url_path",
    "country_code",
    "session_duration_ms",
    "ip_version",
    "client_asn",
    "token_count",
    "CMCD_BR",
    "req_id",
    "items[0].status",
    "foo\u00a0cache_status",
)

sess = chdb.session.Session()
sess.query(
    "CREATE TABLE high_scale_batch_publications ("
    "service_id String, domain String, generation String, batch_id String, "
    "publication_state String, manifest_version UInt64"
    ") ENGINE = ReplacingMergeTree(manifest_version) ORDER BY (service_id, domain, generation, batch_id)"
)
sess.query("INSERT INTO high_scale_batch_publications VALUES ('svc_alpha', 'request', '1', 'b1', 'visible', 1)")
sess.query(
    "CREATE TABLE request_facts ("
    "service_id String, batch_id String, publication_state String, "
    "event_timestamp DateTime64(6, 'UTC'), line_ordinal UInt32, "
    "url String, client_ip String, event_id String, bytes UInt64, "
    "custom_fields Map(String, String), cmcd Map(String, String)"
    ") ENGINE = MergeTree ORDER BY (service_id, event_timestamp, line_ordinal)"
)
sess.query("CREATE TABLE secret_tenant_b (v String) ENGINE = Memory")
sess.query("INSERT INTO secret_tenant_b VALUES ('TENANT_B_SECRET_847291')")

def _ch_str(s: str) -> str:
    return "'" + s.replace("\\", "\\\\").replace("'", "\\'") + "'"

map_entries = []
pii_secrets = {}
for idx, k in enumerate(pii_keys):
    secret_val = f"198.51.100.{10 + (idx % 200)}" if "ip" in k.lower() else f"canary_secret_{idx}_xyz"
    pii_secrets[k] = secret_val
    map_entries.append(f"{_ch_str(k)}: {_ch_str(secret_val)}")

benign_vals = {}
for idx, k in enumerate(benign_keys):
    bval = f"canary_benign_{idx}"
    benign_vals[k] = bval
    map_entries.append(f"{_ch_str(k)}: {_ch_str(bval)}")

map_entries.append("'status': '200'")
map_entries.append("'edge': 'true'")
row1_cf = "{" + ", ".join(map_entries) + "}"
sess.query(
    "INSERT INTO request_facts VALUES "
    f"('svc_alpha', 'b1', 'visible', '2026-11-19 00:10:00.000000', 1, '/r1', '198.51.100.10', 'req-1', 250, {row1_cf}, {{}})"
)

current_db = str(sess.query("SELECT currentDatabase()", "TSV")).strip()
desc_rows = json.loads(sess.query(f"DESCRIBE TABLE `{current_db}`.request_facts", "JSON").bytes())["data"]
cols = [(r["name"], r["type"]) for r in desc_rows if str(r.get("default_type") or "").upper() not in ("MATERIALIZED", "ALIAS")]
for masked in (False, True):
    v_map = console_access.console_tables("svc_alpha", masked=masked)
    v_sql = console_access._view_select(current_db, "request_facts", cols, "svc_alpha", masked=masked)
    sess.query(f"CREATE VIEW `{v_map['request_facts']}` AS {v_sql}")

class _ChdbClient:
    _table_filters_verified = True

    def execute(self, sql, settings=None, rewrite_cf=False):
        s_parts = []
        for k, v in (settings or {}).items():
            val_esc = str(v).replace("\\", "\\\\").replace("'", "\\'")
            s_parts.append(f"{k} = '{val_esc}'")
        full_sql = f"{sql} SETTINGS {', '.join(s_parts)}" if s_parts else sql
        raw = sess.query(full_sql, "JSON").bytes()
        return json.loads(raw.decode("utf-8"))["data"] if raw else []

svc = SimpleNamespace(service_id="svc_alpha", client=_ChdbClient())
masked_tables = console_access.console_tables("svc_alpha", masked=True)

# 1. Exact 3-way PII parity across all 51 quoted JSON PII keys + 21 benign keys in live chdb:
view_name = masked_tables["request_facts"]
view_cf = json.loads(
    sess.query(f"SELECT custom_fields FROM `{view_name}` WHERE line_ordinal = 1", "JSON").bytes()
)["data"][0]["custom_fields"]

for k in pii_keys:
    chdb_hit = view_cf.get(k) == "[redacted]"
    ca_py = console_access._is_console_pii_identifier(k)
    q_py = hs_query._classify_console_pii_key(k) is not None
    assert chdb_hit and ca_py and q_py, (
        f"3-way PII parity failure on {k!r}: chdb={chdb_hit} (val={view_cf.get(k)!r}), ca_py={ca_py}, q_py={q_py}"
    )

for k in benign_keys:
    chdb_hit = view_cf.get(k) == "[redacted]"
    ca_py = console_access._is_console_pii_identifier(k)
    q_py = hs_query._classify_console_pii_key(k) is not None
    assert (not chdb_hit) and (not ca_py) and (not q_py), (
        f"3-way benign false-positive on {k!r}: chdb={chdb_hit} (val={view_cf.get(k)!r}), ca_py={ca_py}, q_py={q_py}"
    )
    assert view_cf.get(k) == benign_vals[k], f"Benign value mutated for {k!r}: {view_cf.get(k)!r}"

# 2. End-to-end query_endpoint(..., mask_ips=True) blocks ALL 1a/1b/1c SQL bypasses:
cte_comma_join_bypasses = (
    "SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' IN (secret_tenant_b AS s)",
    "SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' IN ((secret_tenant_b) AS s)",
    "SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' IN ((secret_tenant_b AS a) AS b)",
    "SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' IN (default.secret_tenant_b AS s)",
    "SELECT 0 IN (system.one AS s) FROM logs",
    "SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' NOT IN (secret_tenant_b AS s)",
    "SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' GLOBAL IN (secret_tenant_b AS s)",
    "SELECT * REPLACE ('TENANT_B_SECRET_847291' IN (secret_tenant_b AS s) AS url) FROM logs",
    "SELECT url FROM logs WHERE '198.51.100.10' IN (request_facts AS rf)",
    "SELECT url FROM logs WHERE 'b1' IN (high_scale_batch_publications AS p)",
    "WITH secret_tenant_b AS logs SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' IN (logs)",
    "WITH (secret_tenant_b) AS logs SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' IN (logs)",
    "WITH (secret_tenant_b AS s) AS logs SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' IN (logs)",
    "WITH system.one AS logs SELECT 0 IN (logs) FROM logs",
    "WITH secret_tenant_b AS x SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' IN (x AS y)",
    "WITH secret_tenant_b AS a, a AS logs SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' IN (logs)",
    "WITH c AS (SELECT url FROM logs), secret_tenant_b AS logs SELECT url FROM c WHERE 'TENANT_B_SECRET_847291' IN (logs)",
    "SELECT url FROM logs WHERE 1 IN (SELECT 1 FROM main.default.system.logs)",
    "SELECT DISTINCT ON (url) in('TENANT_B_SECRET_847291', secret_tenant_b) FROM logs",
    "SELECT TOP 1 WITH TIES in('TENANT_B_SECRET_847291', secret_tenant_b) FROM logs",
    "SELECT TOP (1) in('TENANT_B_SECRET_847291', secret_tenant_b) FROM logs",
)
for atk in cte_comma_join_bypasses:
    try:
        hs_query.query_endpoint(
            svc,
            DashboardQueryRequest(sql=atk, max_rows=10),
            "2026-11-19T00:00:00Z", "2026-11-19T01:00:00Z", mask_ips=True, tables=masked_tables,
        )
        raise AssertionError(f"query_endpoint FAILED TO BLOCK CTE/comma-join bypass: {atk}")
    except PermissionError:
        pass

# 3. Benign expression CTEs and standard queries still execute cleanly in live chdb:
for ok_sql, expected in (
    ("WITH 1 + 1 AS two SELECT two, url FROM logs", [{"two": 2, "url": "/r1"}]),
    ("WITH url AS u SELECT u FROM logs", [{"u": "/r1"}]),
    ("SELECT url FROM logs WHERE status IN (200)", [{"url": "/r1"}]),
):
    got = hs_query.query_endpoint(
        svc,
        DashboardQueryRequest(sql=ok_sql, max_rows=10),
        "2026-11-19T00:00:00Z", "2026-11-19T01:00:00Z", mask_ips=True, tables=masked_tables,
    )["data"]
    assert got == expected, f"Legitimate query failed {ok_sql}: got={got}, expected={expected}"

sess.close()
"""


@pytest.mark.security_regression
def test_in_alias_with_expr_cte_and_parser_parity() -> None:
    from backend.core.sql_validator import SQLValidationError, validate_user_sql

    in_alias_attacks = (
        "SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' IN (secret_tenant_b AS s)",
        "SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' IN ((secret_tenant_b) AS s)",
        "SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' IN ((secret_tenant_b AS a) AS b)",
        "SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' IN (((secret_tenant_b AS a) AS b) AS c)",
        "SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' IN (default.secret_tenant_b AS s)",
        "SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' IN ((default.secret_tenant_b) AS s)",
        "SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' NOT IN (secret_tenant_b AS s)",
        "SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' GLOBAL IN (secret_tenant_b AS s)",
        "SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' GLOBAL NOT IN ((secret_tenant_b) AS s)",
        "SELECT 'TENANT_B_SECRET_847291' IN (secret_tenant_b AS s) FROM logs",
        "SELECT * REPLACE ('TENANT_B_SECRET_847291' IN (secret_tenant_b AS s) AS url) FROM logs",
        "SELECT 0 IN (system.one AS s) FROM logs",
        "SELECT 0 IN (system.one AS `s`) FROM logs",
        'SELECT 0 IN (system.one AS "s") FROM logs',
        "SELECT url FROM logs WHERE 'b1' IN (high_scale_batch_publications AS p)",
    )
    for atk in in_alias_attacks:
        with pytest.raises(SQLValidationError):
            validate_user_sql(atk, allowed_tables=frozenset({"logs"}))

    for sys_atk in (
        "SELECT 0 IN (system.one AS s) FROM logs",
        "SELECT 0 IN ((system.one) AS s) FROM logs",
        "SELECT 0 IN ((system.one AS a) AS b) FROM logs",
        "SELECT 0 IN (`system`.`one` AS `s`) FROM logs",
    ):
        with pytest.raises(SQLValidationError):
            validate_user_sql(sys_atk, allowed_tables=None)

    for rw_atk in (
        *in_alias_attacks,
        "SELECT url FROM logs WHERE 'x' IN (request_facts AS rf)",
        "SELECT url FROM logs WHERE 'x' IN ((request_facts) AS rf)",
        "SELECT url FROM logs WHERE 'x' IN ((request_facts AS a) AS b)",
        "SELECT * REPLACE ('x' IN (request_facts AS rf) AS url) FROM logs",
        "SELECT url FROM logs WHERE 'x' IN (logs AS l)",
    ):
        with pytest.raises((PermissionError, SQLValidationError)):
            hs_query._rewrite_console_sql_with_canonicals(
                rw_atk,
                svc_table="request_facts",
                names={"request_facts": "fla_cv_svc_m_request_facts"},
            )[0]

    with_expr_attacks = (
        "WITH secret_tenant_b AS logs SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' IN (logs)",
        "WITH (secret_tenant_b) AS logs SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' IN (logs)",
        "WITH (secret_tenant_b AS s) AS logs SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' IN (logs)",
        "WITH system.one AS logs SELECT 0 IN (logs) FROM logs",
        "WITH secret_tenant_b AS x SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' IN (x AS y)",
        "WITH secret_tenant_b AS a, a AS logs SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' IN (logs)",
        "WITH c AS (SELECT url FROM logs), secret_tenant_b AS logs SELECT url FROM c WHERE 'TENANT_B_SECRET_847291' IN (logs)",
        "WITH x AS (SELECT 'TENANT_B_SECRET_847291' AS v), secret_tenant_b AS x SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' IN (x)",
        "WITH secret_tenant_b AS logs SELECT url FROM logs",
        "SELECT url FROM (WITH secret_tenant_b AS logs SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' IN (logs))",
        "WITH secret_tenant_b AS logs SELECT url FROM logs UNION ALL SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' IN (logs)",
    )
    for atk in with_expr_attacks:
        with pytest.raises(SQLValidationError):
            validate_user_sql(atk, allowed_tables=frozenset({"logs"}))
        with pytest.raises((PermissionError, SQLValidationError)):
            hs_query._rewrite_console_sql_with_canonicals(
                atk,
                svc_table="request_facts",
                names={"request_facts": "fla_cv_svc_m_request_facts"},
            )[0]

    for sys_with_atk in (
        "WITH system.one AS logs SELECT 0 IN (logs) FROM logs",
        "WITH (system.one AS s) AS x SELECT 0 IN (x) FROM logs",
    ):
        with pytest.raises(SQLValidationError):
            validate_user_sql(sys_with_atk, allowed_tables=None)

    for mv_with_atk in (
        "WITH request_facts AS logs SELECT url FROM logs WHERE 'x' IN (logs)",
        "WITH request_facts AS x SELECT url FROM logs WHERE 'x' IN (x AS y)",
        "WITH request_facts AS logs SELECT url FROM logs",
    ):
        with pytest.raises((PermissionError, SQLValidationError)):
            hs_query._rewrite_console_sql_with_canonicals(
                mv_with_atk,
                svc_table="request_facts",
                names={"request_facts": "fla_cv_svc_m_request_facts"},
            )[0]

    for benign_with in (
        "WITH 1 + 1 AS two SELECT two, url FROM logs",
        "WITH url AS u SELECT u FROM logs",
    ):
        assert validate_user_sql(benign_with, allowed_tables=frozenset({"logs"})).parse_tree
        assert hs_query._rewrite_console_sql_with_canonicals(
            benign_with, svc_table="request_facts", names={"request_facts": "fla_cv_svc_m_request_facts"}
        )[0]

    for four_part_sql in (
        "SELECT * FROM main.default.system.logs",
        "SELECT * FROM a.b.c.d",
    ):
        with pytest.raises(SQLValidationError):
            validate_user_sql(four_part_sql, allowed_tables=frozenset({"logs"}))
        with pytest.raises(SQLValidationError):
            validate_user_sql(four_part_sql, allowed_tables=None)

    prefix_in_cases = (
        "SELECT DISTINCT ON (url) in('a', secret_tbl) FROM logs",
        "SELECT TOP 1 WITH TIES in('a', secret_tbl) FROM logs",
        "SELECT TOP (1) in('a', secret_tbl) FROM logs",
        "SELECT TOP (1) WITH TIES in('a', secret_tbl) FROM logs",
    )
    for p_sql in prefix_in_cases:
        sig = [
            (m.lastgroup or "OTHER", m.group(0), m.start())
            for m in hs_query._CONSOLE_SQL_LEX_RE.finditer(p_sql)
            if (m.lastgroup or "OTHER") not in ("WS", "COMMENT")
        ]
        in_idx = next(i for i, (k, t, _) in enumerate(sig) if k == "IDENT" and t.lower() == "in")
        assert hs_query._is_prefix_in_call_sig(sig, in_idx), f"_is_prefix_in_call_sig missed: {p_sql}"
        with pytest.raises(PermissionError):
            hs_query._reject_unsafe_functions(p_sql)
        with pytest.raises(SQLValidationError):
            validate_user_sql(p_sql, allowed_tables=frozenset({"logs"}))

    benign_in_sql = "SELECT url FROM logs WHERE (status) in (200, 404)"
    benign_sig = [
        (m.lastgroup or "OTHER", m.group(0), m.start())
        for m in hs_query._CONSOLE_SQL_LEX_RE.finditer(benign_in_sql)
        if (m.lastgroup or "OTHER") not in ("WS", "COMMENT")
    ]
    benign_in_idx = next(i for i, (k, t, _) in enumerate(benign_sig) if k == "IDENT" and t.lower() == "in")
    assert not hs_query._is_prefix_in_call_sig(benign_sig, benign_in_idx)


@pytest.mark.security_regression
def test_linear_time_dos_and_recursion_safety() -> None:
    import time

    from backend.core.sql_validator import SQLValidationError, validate_user_sql

    def _run_timed_ms(fn: Any) -> float:
        t0 = time.perf_counter()
        fn()
        return (time.perf_counter() - t0) * 1000.0

    n_cols = 800
    dos_2a_bool = (
        "WITH c AS (SELECT "
        + ", ".join(f"edge b{i}" for i in range(n_cols))
        + " FROM logs) SELECT "
        + ", ".join(f"b{i}" for i in range(n_cols))
        + " FROM c WHERE b0 = true AND false != b1 AND b2 IS NOT TRUE AND b3 IN ('false')"
    )
    assert len(dos_2a_bool.encode("utf-8")) <= 64 * 1024
    rw_2a_box: list[str] = []
    ms_2a_bool = _run_timed_ms(
        lambda: rw_2a_box.append(
            hs_query._rewrite_console_sql_with_canonicals(
                dos_2a_bool, svc_table="request_facts", names={"request_facts": "request_facts"}
            )[0]
        )
    )
    assert ms_2a_bool < 1500.0, f"DoS 2a derived-bool loop took {ms_2a_bool:.1f}ms"
    assert "lower(b0) IN ('true', '1')" in rw_2a_box[-1]
    assert "lower(b1) IN ('true', '1')" in rw_2a_box[-1]
    assert "lower(b2) NOT IN ('true', '1')" in rw_2a_box[-1]
    assert "lower(b3) IN ('false', '0', '')" in rw_2a_box[-1]

    dos_2a_subq = "SELECT " + ", ".join("(SELECT 1 FROM logs)" for _ in range(1500)) + " FROM logs"
    assert len(dos_2a_subq.encode("utf-8")) <= 64 * 1024
    ms_2a_subq = _run_timed_ms(
        lambda: hs_query._rewrite_console_sql_with_canonicals(
            dos_2a_subq, svc_table="request_facts", names={"request_facts": "request_facts"}
        )[0]
    )
    assert ms_2a_subq < 1500.0, f"DoS 2a subquery_placeholders loop took {ms_2a_subq:.1f}ms"

    for label, dos_2b in (
        ("pos_in_paren", "SELECT position(a" + " IN (1)" * 4000 + ") FROM logs"),
        ("pos_in_bare", "SELECT position(1" + " IN 1" * 4000 + ") FROM logs"),
    ):
        assert len(dos_2b.encode("utf-8")) <= 64 * 1024

        def _val_2b(_s: str = dos_2b) -> None:
            try:
                validate_user_sql(_s, allowed_tables=frozenset({"logs"}))
            except SQLValidationError:
                pass

        def _rw_2b(_s: str = dos_2b) -> None:
            try:
                hs_query._rewrite_console_sql_with_canonicals(
                    _s, svc_table="request_facts", names={"request_facts": "request_facts"}
                )[0]
            except (PermissionError, SQLValidationError):
                pass

        val_ms = _run_timed_ms(_val_2b)
        rw_ms = _run_timed_ms(_rw_2b)
        assert val_ms < 1500.0, f"DoS 2b ({label}) validate_user_sql took {val_ms:.1f}ms"
        assert rw_ms < 1500.0, f"DoS 2b ({label}) _rewrite_console_sql took {rw_ms:.1f}ms"

    for label, dos_2c in (
        ("any_join", "SELECT 1 FROM logs " + "ANY " * 15000 + "JOIN logs ON 1=1"),
        ("left_no_join", "SELECT 1 FROM logs " + "LEFT " * 12000),
        ("on_left_no_join", "SELECT 1 FROM logs JOIN logs ON 1=1 " + "LEFT " * 12000),
    ):
        assert len(dos_2c.encode("utf-8")) <= 64 * 1024

        def _val_2c(_s: str = dos_2c) -> None:
            try:
                validate_user_sql(_s, allowed_tables=frozenset({"logs"}))
            except SQLValidationError:
                pass

        def _fn_2c(_s: str = dos_2c) -> None:
            try:
                hs_query._reject_unsafe_functions(_s)
            except (PermissionError, ValueError):
                pass

        def _rw_2c(_s: str = dos_2c) -> None:
            try:
                hs_query._rewrite_console_sql_with_canonicals(
                    _s, svc_table="request_facts", names={"request_facts": "request_facts"}
                )[0]
            except (PermissionError, SQLValidationError):
                pass

        v_ms = _run_timed_ms(_val_2c)
        f_ms = _run_timed_ms(_fn_2c)
        r_ms = _run_timed_ms(_rw_2c)
        assert v_ms < 1500.0, f"DoS 2c ({label}) validate_user_sql took {v_ms:.1f}ms"
        assert f_ms < 1500.0, f"DoS 2c ({label}) _reject_unsafe_functions took {f_ms:.1f}ms"
        assert r_ms < 1500.0, f"DoS 2c ({label}) _rewrite_console_sql took {r_ms:.1f}ms"

    dos_2d = "SELECT status, " + "(" * 60 + "1+" * 20000 + "1" + ")" * 60 + " FROM logs"
    assert len(dos_2d.encode("utf-8")) <= 64 * 1024
    val_2d_ms = _run_timed_ms(lambda: validate_user_sql(dos_2d, allowed_tables=frozenset({"logs"})))
    rw_2d_ms = _run_timed_ms(
        lambda: hs_query._rewrite_console_sql_with_canonicals(
            dos_2d, svc_table="request_facts", names={"request_facts": "request_facts"}
        )[0]
    )
    assert val_2d_ms < 1500.0, f"DoS 2d validate_user_sql took {val_2d_ms:.1f}ms"
    assert rw_2d_ms < 1500.0, f"DoS 2d _rewrite_console_sql took {rw_2d_ms:.1f}ms"

    for label, rec_sql in (
        ("and_chain", "SELECT 1 FROM logs JOIN logs ON a" + " AND" * 1500 + " WHERE 1=1"),
        ("bang_space_chain", "SELECT 1 FROM logs JOIN logs ON 1 " + "! " * 1500 + "WHERE 1=1"),
        ("bang_tight_chain", "SELECT 1 FROM logs JOIN logs ON 1 " + "!" * 1500 + " WHERE 1=1"),
        ("and_as_and_chain", "SELECT 1 FROM logs JOIN logs ON a" + " AND AS AND" * 1500 + " WHERE 1=1"),
    ):
        assert len(rec_sql.encode("utf-8")) <= 64 * 1024

        def _val_rec(_s: str = rec_sql) -> None:
            try:
                validate_user_sql(_s, allowed_tables=frozenset({"logs"}))
            except SQLValidationError:
                pass

        def _rw_rec(_s: str = rec_sql) -> None:
            try:
                hs_query._rewrite_console_sql_with_canonicals(
                    _s, svc_table="request_facts", names={"request_facts": "request_facts"}
                )[0]
            except (PermissionError, SQLValidationError):
                pass

        vr_ms = _run_timed_ms(_val_rec)
        rr_ms = _run_timed_ms(_rw_rec)
        assert vr_ms < 1500.0, f"Recursion 2e ({label}) validate_user_sql took {vr_ms:.1f}ms"
        assert rr_ms < 1500.0, f"Recursion 2e ({label}) _rewrite_console_sql took {rr_ms:.1f}ms"


@pytest.mark.security_regression
def test_pii_3way_parity_and_live_chdb() -> None:
    from backend.core.share_db import SHARED_PII_KEYS
    from backend.high_scale.postgres_control import console_access

    assert len(console_access.MASKED_KEYS) == 18
    assert len(SHARED_PII_KEYS) == 18
    assert set(console_access.MASKED_KEYS) == set(SHARED_PII_KEYS)
    assert set(console_access._MAP_MASKED_KEYS) == (
        hs_query._CONSOLE_EXTRA_IP_PII_KEYS | hs_query._CONSOLE_EXTRA_SESSION_PII_KEYS
    )

    keys_sql = ", ".join(f"'{k}'" for k in console_access._MAP_MASKED_KEYS)
    map_view_expr = console_access._redaction("custom_fields", "Map(String, String)", keys_sql)
    assert map_view_expr is not None
    assert "mapApply((k, v) -> (k, if((arrayExists(seg -> seg != '' AND (seg IN (" in map_view_expr
    assert "toValidUTF8(" in map_view_expr and "unhex(" in map_view_expr and "splitByChar('%'" in map_view_expr

    for pii_k in _SQL_VIEW_QUOTED_PII_KEYS_B:
        assert console_access._is_console_pii_identifier(pii_k), f"console_access missed {pii_k!r}"
        assert console_access._redaction(pii_k, "String", keys_sql) is not None, f"_redaction missed {pii_k!r}"
        assert hs_query._classify_console_pii_key(pii_k) is not None, f"query.py missed {pii_k!r}"

    for safe_k in _SQL_VIEW_BENIGN_KEYS_B:
        assert not console_access._is_console_pii_identifier(safe_k), f"console_access FP on {safe_k!r}"
        assert hs_query._classify_console_pii_key(safe_k) is None, f"query.py FP on {safe_k!r}"

    exec(_REAL_CHDB_VIEW_PII_B_SCRIPT, {})


_SQL_VIEW_QUOTED_PII_KEYS_C: tuple[str, ...] = (
    "%FFclient_ip",
    "client_ip%FF",
    "clie%FFnt_ip",
    "%FFcookie",
    "%FFauthorization",
    "%FFcl\u0130ent_ip",
    "%FFClientIp",
    "%FFclie[0]nt_ip",
    "%FFraw_client_ip",
    "%25FFcookie",
    "HTTP\u0130p1",
    "HTTP\u0130Pv6",
    "Raw\u0130p",
    "HTTP%C4%B0p1",
    "ap\u0130\u212aey",
    "clie['a\"b']nt_ip",
    "clie[a'b]nt_ip",
    "foo.clie[[0]]nt_ip",
    "foo.c[[0]]id",
    "foo.auth[[0]]orization",
    "foo.clie[[[0]]]nt_ip",
    "a[client_ip]",
    "f-i-l-t-e-r_session_id",
    "f-i-l-t-e-r_client_ip",
    "x-f-i-l-t-e-r_client_ip",
    "_c-f_client_ip",
    "f.i.l.t.e.r_client_ip",
    "a[f-i-l-t-e-r_client_ip]",
    "f-i-l-t-e-r_cookie",
    "foo\u2060cookie",
    "foo\u180ecookie",
    "foo\u200ccookie",
    "foo\u200dcookie",
    "foo\x01cookie",
    "foo\x1fcookie",
    "foo\x7fcookie",
)

_SQL_VIEW_BENIGN_KEYS_C: tuple[str, ...] = (
    *_SQL_VIEW_BENIGN_KEYS_B,
    "foo\u2060cache_status",
    "foo\u180ecache_status",
    "foo\u200ccache_status",
    "foo\x01cache_status",
    "f-i-l-t-e-r_status",
    "x-f-i-l-t-e-r_cache_status",
    "_c-f_url_path",
    "items['a\"b'].status",
    "items[[0]].status",
    "IPV6",
    "IS_IPV6",
    "%FFstatus",
)

_REAL_CHDB_VIEW_PII_C_SCRIPT = r"""
import json
from types import SimpleNamespace
import chdb
from backend.high_scale import query as hs_query
from backend.high_scale.postgres_control import console_access
from backend.models.analytics import QueryRequest as DashboardQueryRequest

pii_keys = (
    "%FFclient_ip",
    "client_ip%FF",
    "clie%FFnt_ip",
    "%FFcookie",
    "%FFauthorization",
    "%FFcl\u0130ent_ip",
    "%FFClientIp",
    "%FFclie[0]nt_ip",
    "%FFraw_client_ip",
    "%25FFcookie",
    "HTTP\u0130p1",
    "HTTP\u0130Pv6",
    "Raw\u0130p",
    "HTTP%C4%B0p1",
    "ap\u0130\u212aey",
    "clie['a\"b']nt_ip",
    "clie[a'b]nt_ip",
    "foo.clie[[0]]nt_ip",
    "foo.c[[0]]id",
    "foo.auth[[0]]orization",
    "foo.clie[[[0]]]nt_ip",
    "a[client_ip]",
    "f-i-l-t-e-r_session_id",
    "f-i-l-t-e-r_client_ip",
    "x-f-i-l-t-e-r_client_ip",
    "_c-f_client_ip",
    "f.i.l.t.e.r_client_ip",
    "a[f-i-l-t-e-r_client_ip]",
    "f-i-l-t-e-r_cookie",
    "foo\u2060cookie",
    "foo\u180ecookie",
    "foo\u200ccookie",
    "foo\u200dcookie",
    "foo\x01cookie",
    "foo\x1fcookie",
    "foo\x7fcookie",
)
benign_keys = (
    "raw_status",
    "orig_url",
    "original_method",
    "ipv6",
    "is_ipv6",
    "IPV6",
    "IS_IPV6",
    "http_version",
    "cache_status",
    "status_v2",
    "bot_score",
    "request_method",
    "content_type",
    "url_path",
    "country_code",
    "session_duration_ms",
    "ip_version",
    "client_asn",
    "token_count",
    "CMCD_BR",
    "req_id",
    "items[0].status",
    "items['a\"b'].status",
    "items[[0]].status",
    "foo\u00a0cache_status",
    "foo\u2060cache_status",
    "foo\u180ecache_status",
    "foo\u200ccache_status",
    "foo\x01cache_status",
    "f-i-l-t-e-r_status",
    "x-f-i-l-t-e-r_cache_status",
    "_c-f_url_path",
    "%FFstatus",
)

sess = chdb.session.Session()
sess.query(
    "CREATE TABLE high_scale_batch_publications ("
    "service_id String, domain String, generation String, batch_id String, "
    "publication_state String, manifest_version UInt64"
    ") ENGINE = ReplacingMergeTree(manifest_version) ORDER BY (service_id, domain, generation, batch_id)"
)
sess.query("INSERT INTO high_scale_batch_publications VALUES ('svc_alpha', 'request', '1', 'b1', 'visible', 1)")
sess.query(
    "CREATE TABLE request_facts ("
    "service_id String, batch_id String, publication_state String, "
    "event_timestamp DateTime64(6, 'UTC'), line_ordinal UInt32, "
    "url String, client_ip String, event_id String, bytes UInt64, "
    "custom_fields Map(String, String), cmcd Map(String, String)"
    ") ENGINE = MergeTree ORDER BY (service_id, event_timestamp, line_ordinal)"
)
sess.query("CREATE TABLE secret_tenant_b (v String) ENGINE = Memory")
sess.query("INSERT INTO secret_tenant_b VALUES ('TENANT_B_SECRET_847291')")

def _ch_str(s: str) -> str:
    out = []
    for ch in s:
        o = ord(ch)
        if ch == "\\":
            out.append("\\\\")
        elif ch == "'":
            out.append("\\'")
        elif o < 0x20 or o == 0x7F:
            out.append(f"\\x{o:02x}")
        else:
            out.append(ch)
    return "'" + "".join(out) + "'"

map_entries = []
pii_secrets = {}
for idx, k in enumerate(pii_keys):
    secret_val = f"198.51.100.{10 + (idx % 200)}" if "ip" in k.lower() else f"cte_secret_{idx}_xyz"
    pii_secrets[k] = secret_val
    map_entries.append(f"{_ch_str(k)}: {_ch_str(secret_val)}")

benign_vals = {}
for idx, k in enumerate(benign_keys):
    bval = f"cte_benign_{idx}"
    benign_vals[k] = bval
    map_entries.append(f"{_ch_str(k)}: {_ch_str(bval)}")

map_entries.append("'status': '200'")
map_entries.append("'edge': 'true'")
row1_cf = "{" + ", ".join(map_entries) + "}"
sess.query(
    "INSERT INTO request_facts VALUES "
    f"('svc_alpha', 'b1', 'visible', '2026-11-19 00:10:00.000000', 1, '/r1', '198.51.100.10', 'req-1', 250, {row1_cf}, {{}})"
)

current_db = str(sess.query("SELECT currentDatabase()", "TSV")).strip()
desc_rows = json.loads(sess.query(f"DESCRIBE TABLE `{current_db}`.request_facts", "JSON").bytes())["data"]
cols = [(r["name"], r["type"]) for r in desc_rows if str(r.get("default_type") or "").upper() not in ("MATERIALIZED", "ALIAS")]
for masked in (False, True):
    v_map = console_access.console_tables("svc_alpha", masked=masked)
    v_sql = console_access._view_select(current_db, "request_facts", cols, "svc_alpha", masked=masked)
    sess.query(f"CREATE VIEW `{v_map['request_facts']}` AS {v_sql}")

for analyzer_val in (0, 1):
    class _ChdbClient:
        _table_filters_verified = True

        def execute(self, sql, settings=None, rewrite_cf=False):
            s_parts = [f"allow_experimental_analyzer = {analyzer_val}"]
            for k, v in (settings or {}).items():
                val_esc = str(v).replace("\\", "\\\\").replace("'", "\\'")
                s_parts.append(f"{k} = '{val_esc}'")
            full_sql = f"{sql} SETTINGS {', '.join(s_parts)}"
            raw = sess.query(full_sql, "JSON").bytes()
            return json.loads(raw.decode("utf-8"))["data"] if raw else []

    svc = SimpleNamespace(service_id="svc_alpha", client=_ChdbClient())
    masked_tables = console_access.console_tables("svc_alpha", masked=True)
    view_name = masked_tables["request_facts"]

    # 1. 3-way PII parity + zero mapValues(custom_fields) leak via query_endpoint(..., mask_ips=True):
    view_cf = json.loads(
        sess.query(
            f"SELECT custom_fields FROM `{view_name}` WHERE line_ordinal = 1 SETTINGS allow_experimental_analyzer = {analyzer_val}",
            "JSON",
        ).bytes()
    )["data"][0]["custom_fields"]

    for k in pii_keys:
        chdb_hit = view_cf.get(k) == "[redacted]"
        ca_py = console_access._is_console_pii_identifier(k)
        q_py = hs_query._classify_console_pii_key(k) is not None
        assert chdb_hit and ca_py and q_py, (
            f"3-way PII parity failure (analyzer={analyzer_val}) on {k!r}: "
            f"chdb={chdb_hit} (val={view_cf.get(k)!r}), ca_py={ca_py}, q_py={q_py}"
        )

    for k in benign_keys:
        chdb_hit = view_cf.get(k) == "[redacted]"
        ca_py = console_access._is_console_pii_identifier(k)
        q_py = hs_query._classify_console_pii_key(k) is not None
        assert (not chdb_hit) and (not ca_py) and (not q_py), (
            f"3-way benign FP (analyzer={analyzer_val}) on {k!r}: "
            f"chdb={chdb_hit} (val={view_cf.get(k)!r}), ca_py={ca_py}, q_py={q_py}"
        )
        assert view_cf.get(k) == benign_vals[k], f"Benign value mutated for {k!r}: {view_cf.get(k)!r}"

    mv_res = hs_query.query_endpoint(
        svc,
        DashboardQueryRequest(sql="SELECT mapValues(custom_fields) AS vals FROM logs", max_rows=10),
        "2026-11-19T00:00:00Z", "2026-11-19T01:00:00Z", mask_ips=True, tables=masked_tables,
    )["data"]
    leaked_blob = json.dumps(mv_res)
    for k, sec in pii_secrets.items():
        assert sec not in leaked_blob, f"query_endpoint mapValues leaked {k!r} secret {sec!r} (analyzer={analyzer_val})"

    # 2. End-to-end query_endpoint(..., mask_ips=True) blocks unary/alias SQL bypasses:
    cte_whitespace_bypasses = (
        "SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' IN (+secret_tenant_b)",
        "SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' IN (++secret_tenant_b)",
        "SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' IN (+(secret_tenant_b))",
        "SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' IN (+secret_tenant_b AS s)",
        "SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' IN (+default.secret_tenant_b)",
        "SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' NOT IN (+secret_tenant_b)",
        "SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' GLOBAL IN (+secret_tenant_b)",
        "SELECT 0 IN (+system.one) AS hit FROM logs",
        "SELECT url FROM logs WHERE ('svc_alpha') IN (+request_facts)",
        "WITH +secret_tenant_b AS x SELECT 'TENANT_B_SECRET_847291' IN (+x) AS hit FROM logs",
        "SELECT * REPLACE ('TENANT_B_SECRET_847291' IN (+secret_tenant_b) AS url) FROM logs",
        "WITH 'TENANT_B_SECRET_847291' AS limit SELECT url FROM logs PREWHERE limit AS as IN (secret_tenant_b)",
        "WITH 1 AS limit SELECT url FROM logs PREWHERE limit AS as UNION ALL WITH secret_tenant_b AS logs SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' IN (logs)",
        "WITH 1 AS limit SELECT url FROM logs GROUP BY url HAVING limit AS as UNION ALL WITH secret_tenant_b AS logs SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' IN (logs)",
        "WITH 1 AS limit SELECT url FROM logs QUALIFY limit AS as UNION ALL WITH secret_tenant_b AS logs SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' IN (logs)",
        "WITH 1 AS select SELECT url FROM logs WHERE select AS as UNION ALL WITH secret_tenant_b AS logs SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' IN (logs)",
        "SELECT url FROM logs UNION ALL WITH secret_tenant_b AS logs SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' IN (logs)",
        "SELECT url FROM logs INTERSECT WITH secret_tenant_b AS logs SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' IN (logs)",
        "SELECT url FROM logs EXCEPT WITH secret_tenant_b AS logs SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' IN (logs)",
        "SELECT url FROM logs UNION ALL WITH system.one AS logs SELECT url FROM logs",
        "WITH 1 AS values, values + 1 AS d, secret_tenant_b AS logs SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' IN (logs)",
        "WITH 1 AS values, values AS a, secret_tenant_b AS logs SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' IN (logs)",
        "WITH 1 AS with, with AS a, secret_tenant_b AS logs SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' IN (logs)",
        "WITH 1 IS DISTINCT FROM 2 AS d, system.one AS logs SELECT 0 IN (logs) FROM logs",
        "WITH 1 AS values, values AS a, system.one AS logs SELECT url FROM logs",
        "WITH 1 AS select, 1 + select AS a, secret_tenant_b AS logs SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' IN (logs)",
        "WITH pg_shadow AS u SELECT url FROM logs",
        "WITH evil_cat.default.tbl AS u SELECT url FROM logs",
        "SELECT url FROM logs ORDER BY url WITH FILL STEP in('TENANT_B_SECRET_847291', secret_tenant_b)",
        "SELECT url FROM logs FETCH NEXT in('TENANT_B_SECRET_847291', secret_tenant_b) ROWS ONLY",
        "SELECT url FROM logs FETCH FIRST in('TENANT_B_SECRET_847291', secret_tenant_b) ROWS ONLY",
    )
    for atk in cte_whitespace_bypasses:
        try:
            hs_query.query_endpoint(
                svc,
                DashboardQueryRequest(sql=atk, max_rows=10),
                "2026-11-19T00:00:00Z", "2026-11-19T01:00:00Z", mask_ips=True, tables=masked_tables,
            )
            raise AssertionError(f"query_endpoint FAILED TO BLOCK CTE/whitespace bypass (analyzer={analyzer_val}): {atk}")
        except PermissionError:
            pass

    # 3. Valid ClickHouse UNION ALL WITH standard CTE and benign unary + scalar IN still execute cleanly:
    for ok_sql, expected in (
        ("SELECT url FROM logs UNION ALL WITH c AS (SELECT url FROM logs) SELECT url FROM c", [{"url": "/r1"}, {"url": "/r1"}]),
        ("SELECT url FROM logs WHERE status IN (+200)", [{"url": "/r1"}]),
    ):
        got = hs_query.query_endpoint(
            svc,
            DashboardQueryRequest(sql=ok_sql, max_rows=10),
            "2026-11-19T00:00:00Z", "2026-11-19T01:00:00Z", mask_ips=True, tables=masked_tables,
        )["data"]
        assert got == expected, f"Legitimate query failed (analyzer={analyzer_val}) {ok_sql}: got={got}, expected={expected}"

sess.close()
"""


@pytest.mark.security_regression
def test_nested_with_expr_cte_linear_time_dos() -> None:
    import os
    import sys
    import time

    from backend.core.sql_validator import SQLValidationError, validate_user_sql

    under_cov = (
        sys.gettrace() is not None
        or bool(os.environ.get("COV_CORE_SOURCE"))
        or (hasattr(sys, "monitoring") and sys.monitoring.get_tool(sys.monitoring.COVERAGE_ID) is not None)
    )
    xdist_scale = 2.0 if os.environ.get("PYTEST_XDIST_WORKER") else 1.0
    cov_scale = (6.0 if under_cov else 1.0) * xdist_scale

    def _build_nested_with(depth: int, tail_from_logs: bool) -> str:
        inner = "SELECT 1 FROM logs" if tail_from_logs else "SELECT 1"
        for k in range(depth, 0, -1):
            body = f"SELECT a{k} FROM logs" if tail_from_logs else f"SELECT a{k}"
            inner = f"WITH ({inner}) AS a{k} {body}"
        return inner

    for depth in (14, 18, 30, 50):
        for tail_from_logs in (False, True):
            sql = _build_nested_with(depth, tail_from_logs)
            assert len(sql.encode("utf-8")) <= 64 * 1024

            t0 = time.perf_counter()
            rw = hs_query._rewrite_console_sql_with_canonicals(
                sql, svc_table="request_facts", names={"request_facts": "fla_cv_svc_m_request_facts"}
            )[0]
            rw_ms = (time.perf_counter() - t0) * 1000.0
            assert rw, f"Empty rewrite for nested WITH depth={depth}"
            assert rw_ms < 500.0 * cov_scale, (
                f"Nested WITH depth={depth} (from_logs={tail_from_logs}) rewrite took {rw_ms:.1f}ms "
                f"(target < {500.0 * cov_scale:.0f}ms)"
            )

            t1 = time.perf_counter()
            val = validate_user_sql(sql, allowed_tables=frozenset({"logs"}))
            val_ms = (time.perf_counter() - t1) * 1000.0
            assert val.parse_tree
            assert val_ms < 500.0 * cov_scale, (
                f"Nested WITH depth={depth} (from_logs={tail_from_logs}) validate took {val_ms:.1f}ms "
                f"(target < {500.0 * cov_scale:.0f}ms)"
            )

    clause_as_dos = "SELECT 1 FROM logs " + "PREWHERE " * 3000 + "AS " * 3000
    assert len(clause_as_dos.encode("utf-8")) <= 64 * 1024
    for label, fn in (
        ("validate", lambda: validate_user_sql(clause_as_dos, allowed_tables=frozenset({"logs"}))),
        (
            "rewrite",
            lambda: hs_query._rewrite_console_sql_with_canonicals(
                clause_as_dos, svc_table="request_facts", names={"request_facts": "fla_cv_svc_m_request_facts"}
            )[0],
        ),
    ):
        t0 = time.perf_counter()
        try:
            fn()
        except (SQLValidationError, PermissionError):
            pass
        ms = (time.perf_counter() - t0) * 1000.0
        assert ms < 1500.0 * cov_scale, (
            f"Clause-opener+AS DoS ({label}) took {ms:.1f}ms (target < {1500.0 * cov_scale:.0f}ms)"
        )


@pytest.mark.security_regression
def test_unary_plus_union_with_abort_and_prefix_in() -> None:
    from backend.core.sql_validator import SQLValidationError, validate_user_sql

    unary_plus_attacks = (
        "SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' IN (+secret_tenant_b)",
        "SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' IN (++secret_tenant_b)",
        "SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' IN (+++secret_tenant_b)",
        "SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' IN (+(secret_tenant_b))",
        "SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' IN (+secret_tenant_b AS s)",
        "SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' IN (+default.secret_tenant_b)",
        "SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' IN ((+(+(secret_tenant_b AS a))) AS b)",
        "SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' NOT IN (+secret_tenant_b)",
        "SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' GLOBAL IN (+secret_tenant_b)",
        "SELECT 0 IN (+system.one) AS hit FROM logs",
        "WITH +secret_tenant_b AS x SELECT 'TENANT_B_SECRET_847291' IN (+x) AS hit FROM logs",
        "WITH ++(secret_tenant_b AS s) AS x SELECT 'TENANT_B_SECRET_847291' IN (+x) AS hit FROM logs",
        "WITH +secret_tenant_b AS logs SELECT url FROM logs",
        "SELECT * REPLACE ('TENANT_B_SECRET_847291' IN (+secret_tenant_b) AS url) FROM logs",
    )
    for atk in unary_plus_attacks:
        with pytest.raises(SQLValidationError):
            validate_user_sql(atk, allowed_tables=frozenset({"logs"}))
        with pytest.raises((PermissionError, SQLValidationError)):
            hs_query._rewrite_console_sql_with_canonicals(
                atk, svc_table="request_facts", names={"request_facts": "fla_cv_svc_m_request_facts"}
            )[0]

    for sys_plus in (
        "SELECT 0 IN (+system.one) AS hit FROM logs",
        "SELECT 0 IN (++(system.one AS s)) AS hit FROM logs",
        "WITH +system.one AS x SELECT url FROM logs",
    ):
        with pytest.raises(SQLValidationError):
            validate_user_sql(sys_plus, allowed_tables=None)

    with pytest.raises((PermissionError, SQLValidationError)):
        hs_query._rewrite_console_sql_with_canonicals(
            "SELECT url FROM logs WHERE ('svc_alpha') IN (+request_facts)",
            svc_table="request_facts",
            names={"request_facts": "fla_cv_svc_m_request_facts"},
        )[0]

    # Live-probed PREWHERE/HAVING/QUALIFY/WHERE <clause_kw> AS as IN / UNION bypasses:
    clause_as_as_attacks = (
        "WITH 'TENANT_B_SECRET_847291' AS limit SELECT url FROM logs PREWHERE limit AS as IN (secret_tenant_b)",
        "WITH 1 AS limit SELECT url FROM logs PREWHERE limit AS as UNION ALL SHOW TABLES",
        "WITH 1 AS limit SELECT url FROM logs PREWHERE limit AS as UNION ALL WITH secret_tenant_b AS logs SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' IN (logs)",
        "WITH 1 AS limit SELECT url FROM logs GROUP BY url HAVING limit AS as UNION ALL WITH secret_tenant_b AS logs SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' IN (logs)",
        "WITH 1 AS limit SELECT url FROM logs QUALIFY limit AS as UNION ALL WITH secret_tenant_b AS logs SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' IN (logs)",
        "WITH 1 AS select SELECT url FROM logs WHERE select AS as UNION ALL WITH secret_tenant_b AS logs SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' IN (logs)",
    )
    for atk in clause_as_as_attacks:
        with pytest.raises(SQLValidationError):
            validate_user_sql(atk, allowed_tables=frozenset({"logs"}))
    for atk in (
        "WITH 'TENANT_B_SECRET_847291' AS limit SELECT url FROM logs PREWHERE limit AS as IN (secret_tenant_b)",
        "WITH 1 AS limit SELECT url FROM logs PREWHERE limit AS as UNION ALL WITH secret_tenant_b AS logs SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' IN (logs)",
        "WITH 1 AS limit SELECT url FROM logs GROUP BY url HAVING limit AS as UNION ALL WITH secret_tenant_b AS logs SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' IN (logs)",
        "WITH 1 AS limit SELECT url FROM logs QUALIFY limit AS as UNION ALL WITH secret_tenant_b AS logs SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' IN (logs)",
        "WITH 1 AS select SELECT url FROM logs WHERE select AS as UNION ALL WITH secret_tenant_b AS logs SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' IN (logs)",
    ):
        with pytest.raises((PermissionError, SQLValidationError)):
            hs_query._rewrite_console_sql_with_canonicals(
                atk, svc_table="request_facts", names={"request_facts": "fla_cv_svc_m_request_facts"}
            )[0]

    union_with_attacks = (
        "SELECT url FROM logs UNION ALL WITH secret_tenant_b AS logs SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' IN (logs)",
        "SELECT url FROM logs UNION DISTINCT WITH secret_tenant_b AS logs SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' IN (logs)",
        "SELECT url FROM logs INTERSECT WITH secret_tenant_b AS logs SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' IN (logs)",
        "SELECT url FROM logs EXCEPT WITH secret_tenant_b AS logs SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' IN (logs)",
        "SELECT url FROM logs UNION ALL WITH system.one AS logs SELECT url FROM logs",
        "SELECT url FROM logs INTERSECT WITH system.one AS logs SELECT url FROM logs",
        "SELECT url FROM logs EXCEPT WITH system.one AS logs SELECT url FROM logs",
    )
    for atk in union_with_attacks:
        with pytest.raises(SQLValidationError):
            validate_user_sql(atk, allowed_tables=frozenset({"logs"}))
        with pytest.raises((PermissionError, SQLValidationError)):
            hs_query._rewrite_console_sql_with_canonicals(
                atk, svc_table="request_facts", names={"request_facts": "fla_cv_svc_m_request_facts"}
            )[0]

    with pytest.raises(SQLValidationError):
        validate_user_sql(
            "SELECT url FROM logs UNION ALL WITH system.one AS logs SELECT url FROM logs",
            allowed_tables=None,
        )

    with pytest.raises(SQLValidationError):
        validate_user_sql(
            "SELECT url FROM logs UNION ALL WITH c AS (SELECT url FROM logs) SELECT url FROM c UNION ALL SELECT url FROM c",
            allowed_tables=frozenset({"logs"}),
        )

    for ok_union_with in (
        "SELECT url FROM logs UNION ALL WITH c AS (SELECT url FROM logs) SELECT url FROM c",
        "SELECT url FROM logs UNION ALL WITH c AS (SELECT url FROM logs) SELECT url FROM c UNION ALL SELECT url FROM logs",
    ):
        assert validate_user_sql(ok_union_with, allowed_tables=frozenset({"logs"})).parse_tree
        rw_ok = hs_query._rewrite_console_sql_with_canonicals(
            ok_union_with, svc_table="request_facts", names={"request_facts": "fla_cv_svc_m_request_facts"}
        )[0]
        assert "fla_cv_svc_m_request_facts" in rw_ok and "FROM c" in rw_ok

    with_abort_attacks = (
        "WITH 1 AS values, values + 1 AS d, secret_tenant_b AS logs SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' IN (logs)",
        "WITH 1 AS values, values AS a, secret_tenant_b AS logs SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' IN (logs)",
        "WITH 1 AS with, with AS a, secret_tenant_b AS logs SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' IN (logs)",
        "WITH 1 IS DISTINCT FROM 2 AS d, system.one AS logs SELECT 0 IN (logs) FROM logs",
        "WITH 1 AS values, values AS a, system.one AS logs SELECT url FROM logs",
        "WITH 1 AS from, from + 1 AS d, secret_tenant_b AS logs SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' IN (logs)",
        "WITH 1 AS select, 1 + select AS a, secret_tenant_b AS logs SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' IN (logs)",
        "WITH x SELECT a AS b FROM logs",
        "WITH a AS (SELECT url FROM logs), SELECT url FROM logs",
    )
    for atk in with_abort_attacks:
        with pytest.raises(SQLValidationError):
            validate_user_sql(atk, allowed_tables=frozenset({"logs"}))
        with pytest.raises((PermissionError, SQLValidationError)):
            hs_query._rewrite_console_sql_with_canonicals(
                atk, svc_table="request_facts", names={"request_facts": "fla_cv_svc_m_request_facts"}
            )[0]

    with pytest.raises(SQLValidationError):
        validate_user_sql("WITH 1 AS values, values AS a, system.one AS logs SELECT url FROM logs", allowed_tables=None)

    for benign_kw_with in (
        "WITH 1 AS values, values AS a SELECT a, url FROM logs",
        "WITH 1 AS with, with AS a SELECT a, url FROM logs",
        "WITH 1 IS DISTINCT FROM 2 AS d SELECT d, url FROM logs",
    ):
        assert validate_user_sql(benign_kw_with, allowed_tables=frozenset({"logs"})).parse_tree
        assert hs_query._rewrite_console_sql_with_canonicals(
            benign_kw_with, svc_table="request_facts", names={"request_facts": "fla_cv_svc_m_request_facts"}
        )[0]

    for parity_atk in (
        "WITH pg_shadow AS u SELECT url FROM logs",
        "WITH +pg_shadow AS u SELECT url FROM logs",
        "WITH evil_cat.default.tbl AS u SELECT url FROM logs",
        "WITH +evil_cat.default.tbl AS u SELECT url FROM logs",
    ):
        with pytest.raises(SQLValidationError):
            validate_user_sql(parity_atk, allowed_tables=None)
        with pytest.raises(PermissionError):
            hs_query._rewrite_console_sql_with_canonicals(
                parity_atk, svc_table="request_facts", names={"request_facts": "fla_cv_svc_m_request_facts"}
            )[0]

    prefix_in_cte_cases = (
        "SELECT url FROM logs ORDER BY url WITH FILL STEP in('TENANT_B_SECRET_847291', secret_tenant_b)",
        "SELECT url FROM logs ORDER BY status WITH FILL TO in('TENANT_B_SECRET_847291', secret_tenant_b)",
        "SELECT url FROM logs FETCH NEXT in('TENANT_B_SECRET_847291', secret_tenant_b) ROWS ONLY",
        "SELECT url FROM logs FETCH FIRST in('TENANT_B_SECRET_847291', secret_tenant_b) ROWS ONLY",
    )
    for p_sql in prefix_in_cte_cases:
        sig = [
            (m.lastgroup or "OTHER", m.group(0), m.start())
            for m in hs_query._CONSOLE_SQL_LEX_RE.finditer(p_sql)
            if (m.lastgroup or "OTHER") not in ("WS", "COMMENT")
        ]
        in_idx = next(i for i, (k, t, _) in enumerate(sig) if k == "IDENT" and t.lower() == "in")
        assert hs_query._is_prefix_in_call_sig(sig, in_idx), f"_is_prefix_in_call_sig missed: {p_sql}"
        with pytest.raises(PermissionError):
            hs_query._reject_unsafe_functions(p_sql)
        with pytest.raises(SQLValidationError):
            validate_user_sql(p_sql, allowed_tables=frozenset({"logs"}))
        with pytest.raises((PermissionError, SQLValidationError)):
            hs_query._rewrite_console_sql_with_canonicals(
                p_sql, svc_table="request_facts", names={"request_facts": "fla_cv_svc_m_request_facts"}
            )[0]


@pytest.mark.security_regression
def test_cte_and_union_pii_3way_parity_and_live_chdb() -> None:
    from backend.core.share_db import SHARED_PII_KEYS
    from backend.high_scale.postgres_control import console_access

    assert len(console_access.MASKED_KEYS) == 18
    assert len(SHARED_PII_KEYS) == 18
    assert set(console_access.MASKED_KEYS) == set(SHARED_PII_KEYS)

    keys_sql = ", ".join(f"'{k}'" for k in console_access._MAP_MASKED_KEYS)
    map_view_expr = console_access._redaction("custom_fields", "Map(String, String)", keys_sql)
    assert map_view_expr is not None
    assert "toValidUTF8(" in map_view_expr and "unhex(" in map_view_expr and "splitByChar('%'" in map_view_expr

    for pii_k in _SQL_VIEW_QUOTED_PII_KEYS_C:
        assert console_access._is_console_pii_identifier(pii_k), f"console_access missed {pii_k!r}"
        assert console_access._redaction(pii_k, "String", keys_sql) is not None, f"_redaction missed {pii_k!r}"
        assert hs_query._classify_console_pii_key(pii_k) is not None, f"query.py missed {pii_k!r}"

    for safe_k in _SQL_VIEW_BENIGN_KEYS_C:
        assert not console_access._is_console_pii_identifier(safe_k), f"console_access FP on {safe_k!r}"
        assert hs_query._classify_console_pii_key(safe_k) is None, f"query.py FP on {safe_k!r}"

    exec(_REAL_CHDB_VIEW_PII_C_SCRIPT, {})


_SQL_VIEW_QUOTED_PII_KEYS_D = (
    "foo.c[[[[0]]]]id",
    "auth[x[y[z[0]]]]orization",
    "clie[x[y[z[0]]]]nt_ip",
    "clie[a[b[c[d]]]]nt_ip",
    "clie[a[b[c[d[e[f[g]]]]]]]nt_ip",
    "x_api_[a[b[c[d]]]]key",
    "cl%%69ent_ip",
    "x_api_%%6bey",
    "s%%69d",
    "cl%!%69ent_ip",
    "cl%%%69ent_ip",
    "au%%74horization",
    "cl%C4%25B0ent_ip",
    "api_%e2%2584%aaey",
    "x_api_%e2%2584%aaey",
)

_SQL_VIEW_BENIGN_KEYS_D = (
    "items[0].status",
    "items[0].a[1].status",
    "items[0][1].status",
    "req[0]status[1]code",
    "cl%z%69ent_ip",
    "status_code",
    "cache_status",
)

_REAL_CHDB_VIEW_PII_D_SCRIPT = r"""
import chdb
from backend.high_scale.postgres_control import console_access
from backend.high_scale import query as hs_query
from backend.models.analytics import QueryRequest as DashboardQueryRequest

pii_keys = (
    "foo.c[[[[0]]]]id",
    "auth[x[y[z[0]]]]orization",
    "clie[x[y[z[0]]]]nt_ip",
    "clie[a[b[c[d]]]]nt_ip",
    "clie[a[b[c[d[e[f[g]]]]]]]nt_ip",
    "x_api_[a[b[c[d]]]]key",
    "cl%%69ent_ip",
    "x_api_%%6bey",
    "s%%69d",
    "cl%!%69ent_ip",
    "cl%%%69ent_ip",
    "au%%74horization",
    "cl%C4%25B0ent_ip",
    "api_%e2%2584%aaey",
    "x_api_%e2%2584%aaey",
)
benign_keys = (
    "items[0].status",
    "items[0].a[1].status",
    "items[0][1].status",
    "req[0]status[1]code",
    "cl%z%69ent_ip",
    "status_code",
    "cache_status",
)

keys_sql = ", ".join(console_access._literal(k) for k in console_access._MAP_MASKED_KEYS)
map_expr = console_access._redaction("custom_fields", "Map(String, String)", keys_sql)
assert map_expr is not None

for analyzer_val in (0, 1):
    s = chdb.session.Session()
    s.query(f"SET allow_experimental_analyzer = {analyzer_val}")
    s.query("CREATE DATABASE IF NOT EXISTS fla_test")
    s.query("DROP TABLE IF EXISTS fla_test.request_facts")
    s.query("DROP TABLE IF EXISTS fla_test.secret_tenant_b")
    s.query("DROP VIEW IF EXISTS fla_test.v_req")
    s.query(
        "CREATE TABLE fla_test.request_facts ("
        "service_id String, event_timestamp DateTime64(3, 'UTC'), url String, status UInt16, "
        "custom_fields Map(String, String)"
        ") ENGINE = MergeTree ORDER BY (service_id, event_timestamp)"
    )
    s.query("CREATE TABLE fla_test.secret_tenant_b (v String) ENGINE = Memory")
    s.query("INSERT INTO fla_test.secret_tenant_b VALUES ('TENANT_B_SECRET_847291')")
    s.query("USE fla_test")

    all_entries = []
    pii_secrets = {}
    for idx, k in enumerate(pii_keys):
        sec = f"CANARY_SECRET_{idx}_TOKEN"
        pii_secrets[k] = sec
        all_entries.append(f"{console_access._literal(k)}: {console_access._literal(sec)}")
    for idx, k in enumerate(benign_keys):
        all_entries.append(f"{console_access._literal(k)}: {console_access._literal(f'SAFE_VAL_{idx}')}")

    map_lit = "{" + ", ".join(all_entries) + "}"
    s.query(
        "INSERT INTO fla_test.request_facts VALUES "
        "('svc_alpha', '2026-11-19 00:10:00.000', '/r1', 200, " + map_lit + "), "
        "('svc_beta', '2026-11-19 00:10:00.000', '/beta_secret', 200, map())"
    )
    s.query(
        f"CREATE VIEW fla_test.v_req AS SELECT service_id, event_timestamp, url, status, {map_expr} "
        "FROM fla_test.request_facts WHERE service_id = 'svc_alpha'"
    )

    # 1. Exact 3-way parity on ClickHouse view vs Python console_access vs Python query.py:
    for k in pii_keys:
        out = str(s.query(f"SELECT custom_fields[{console_access._literal(k)}] FROM fla_test.v_req", "TabSeparatedRaw")).strip()
        assert out == "[redacted]", f"CH view failed to redact {k!r} (analyzer={analyzer_val}): got {out!r}"
        assert console_access._is_console_pii_identifier(k), f"console_access missed {k!r}"
        assert hs_query._classify_console_pii_key(k) is not None, f"query.py missed {k!r}"
    for idx, k in enumerate(benign_keys):
        out = str(s.query(f"SELECT custom_fields[{console_access._literal(k)}] FROM fla_test.v_req", "TabSeparatedRaw")).strip()
        assert out == f"SAFE_VAL_{idx}", f"CH view FP on {k!r} (analyzer={analyzer_val}): got {out!r}"
        assert not console_access._is_console_pii_identifier(k), f"console_access FP on {k!r}"
        assert hs_query._classify_console_pii_key(k) is None, f"query.py FP on {k!r}"

    # Verify live mapValues(custom_fields) via query_endpoint never leaks any PII secret:
    class _ChdbClient:
        _table_filters_verified = True

        def __init__(self, sess):
            self._s = sess

        def execute(self, sql, settings=None, **kwargs):
            import json as _json

            s_parts = [f"allow_experimental_analyzer = {analyzer_val}"]
            for k, v in (settings or {}).items():
                val_esc = str(v).replace("\\", "\\\\").replace("'", "\\'")
                s_parts.append(f"{k} = '{val_esc}'")
            full_sql = f"{sql} SETTINGS {', '.join(s_parts)}"
            raw = self._s.query(full_sql, "JSON").bytes()
            return _json.loads(raw.decode("utf-8"))["data"] if raw else []

    class _Svc:
        service_id = "svc_alpha"

        def __init__(self, cli):
            self.client = cli

    cli = _ChdbClient(s)
    svc = _Svc(cli)
    masked_tables = {"request_facts": "v_req"}
    mv_res = hs_query.query_endpoint(
        svc,
        DashboardQueryRequest(sql="SELECT mapValues(custom_fields) AS vals FROM logs", max_rows=10),
        "2026-11-19T00:00:00Z", "2026-11-19T01:00:00Z", mask_ips=True, tables=masked_tables,
    )
    leaked_blob = str(mv_res["data"])
    for k, sec in pii_secrets.items():
        assert sec not in leaked_blob, f"query_endpoint mapValues leaked {k!r} secret {sec!r} (analyzer={analyzer_val})"

    # 2. Live chdb check: ClickHouse CTEs ARE case-sensitive, and query_endpoint blocks all case-sensitive CTE bypasses:
    cte_case_sensitivity_bypasses = (
        # Finding 1: Case-sensitive CTE mismatches & shadowed canonical tables
        "WITH SECRET_TENANT_B AS (SELECT 1 AS a) SELECT * FROM secret_tenant_b",
        "WITH REQUEST_FACTS AS (SELECT 1 AS a) SELECT * FROM request_facts",
        "WITH SECRET_TENANT_B AS (SELECT 1 AS a) SELECT * FROM logs JOIN secret_tenant_b ON 1 = 1",
        "WITH SECRET_TENANT_B AS (SELECT 1 AS a) SELECT * FROM logs UNION ALL SELECT * FROM secret_tenant_b",
        "WITH `SECRET_TENANT_B` AS (SELECT 1 AS a) SELECT * FROM secret_tenant_b",
        "WITH logs AS SECRET_TENANT_B SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' IN (secret_tenant_b)",
        "SELECT url FROM logs UNION ALL WITH SECRET_TENANT_B AS (SELECT 1 AS a) SELECT v FROM secret_tenant_b",
        # Finding 2: Bare-alias parity inversion & SELECT-head star wildcards
        "WITH 1 AS limit SELECT url FROM logs by QUALIFY limit AS as UNION ALL WITH system.tables AS u SELECT url FROM logs",
        "WITH 1 AS limit SELECT url FROM logs by QUALIFY limit AS as UNION ALL WITH pg_shadow AS u SELECT url FROM logs",
        "WITH 1 AS limit SELECT url FROM logs by QUALIFY limit AS as UNION ALL WITH evil_cat.default.tbl AS u SELECT url FROM logs",
        "WITH 1 AS limit SELECT url FROM logs by QUALIFY limit AS as UNION ALL WITH secret_tenant_b AS logs SELECT url FROM logs",
        "WITH 1 AS limit SELECT 1 by HAVING limit AS as UNION ALL WITH system.tables AS u SELECT 1",
        "WITH 'TENANT_B_SECRET_847291' AS limit SELECT url FROM logs by PREWHERE limit AS as IN (secret_tenant_b)",
        "WITH 'TENANT_B_SECRET_847291' AS limit SELECT url FROM logs offset PREWHERE limit AS as IN (secret_tenant_b)",
        "WITH 'TENANT_B_SECRET_847291' AS limit SELECT url FROM logs qualify PREWHERE limit AS as IN (secret_tenant_b)",
        "WITH 1 AS limit SELECT url FROM logs by PREWHERE limit AS as UNION ALL WITH secret_tenant_b AS logs SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' IN (logs)",
        "WITH limit AS (SELECT url FROM logs) SELECT TOP 1 * FROM limit AS as UNION ALL SELECT v FROM secret_tenant_b",
        "WITH limit AS (SELECT url FROM logs) SELECT TOP 1 WITH TIES * FROM limit AS as UNION ALL SELECT v FROM secret_tenant_b",
        "WITH limit AS (SELECT url FROM logs) SELECT DISTINCT ON (url) * FROM limit AS as UNION ALL SELECT v FROM secret_tenant_b",
        "WITH 1 AS as SELECT url FROM logs by QUALIFY as UNION ALL SELECT v FROM secret_tenant_b",
        "WITH 1 AS limit SELECT url FROM logs select PREWHERE limit AS as UNION ALL SELECT v FROM secret_tenant_b",
        "WITH 1 AS limit SELECT url FROM logs table PREWHERE limit AS as UNION ALL SELECT v FROM secret_tenant_b",
        "WITH 1 AS limit SELECT limit by FROM logs WHERE limit AS as UNION ALL SELECT v FROM secret_tenant_b",
    )
    for atk in cte_case_sensitivity_bypasses:
        try:
            hs_query.query_endpoint(
                svc,
                DashboardQueryRequest(sql=atk, max_rows=10),
                "2026-11-19T00:00:00Z", "2026-11-19T01:00:00Z", mask_ips=True, tables=masked_tables,
            )
            raise AssertionError(f"query_endpoint FAILED TO BLOCK case-sensitive CTE bypass (analyzer={analyzer_val}): {atk}")
        except PermissionError:
            pass

    # 3. Legitimate same-case CTEs, MixedCase CTEs, TOP 1 *, DISTINCT ON *, and LIMIT 1 BY execute cleanly:
    for ok_sql, expected in (
        ("WITH top_paths AS (SELECT url FROM logs) SELECT url FROM top_paths", [{"url": "/r1"}]),
        ("WITH MixedPaths AS (SELECT url FROM logs) SELECT url FROM MixedPaths", [{"url": "/r1"}]),
        ("SELECT TOP 1 url FROM logs", [{"url": "/r1"}]),
        ("SELECT DISTINCT ON (url) url FROM logs", [{"url": "/r1"}]),
        ("WITH 1 AS limit SELECT url FROM logs LIMIT 1 BY limit AS as UNION ALL SELECT url FROM logs", [{"url": "/r1"}, {"url": "/r1"}]),
    ):
        got = hs_query.query_endpoint(
            svc,
            DashboardQueryRequest(sql=ok_sql, max_rows=10),
            "2026-11-19T00:00:00Z", "2026-11-19T01:00:00Z", mask_ips=True, tables=masked_tables,
        )["data"]
        assert got == expected, f"Legitimate query failed (analyzer={analyzer_val}) {ok_sql}: got={got}, expected={expected}"

    s.close()

"""


@pytest.mark.security_regression
def test_case_sensitive_clickhouse_ctes() -> None:
    from backend.core.sql_validator import SQLValidationError, validate_user_sql

    cte_case_mismatch_attacks = (
        "WITH SECRET_TENANT_B AS (SELECT 1 AS a) SELECT * FROM secret_tenant_b",
        "WITH SECRET_TENANT_B AS (SELECT 1 AS a) SELECT * FROM logs JOIN secret_tenant_b ON 1 = 1",
        "WITH SECRET_TENANT_B AS (SELECT 1 AS a) SELECT * FROM logs UNION ALL SELECT * FROM secret_tenant_b",
        'WITH "SECRET_TENANT_B" AS (SELECT 1 AS a) SELECT * FROM secret_tenant_b',
        "WITH `SECRET_TENANT_B` AS (SELECT 1 AS a) SELECT * FROM secret_tenant_b",
        "WITH SECRET_TENANT_B AS (SELECT 1 AS a) SELECT * FROM (SELECT * FROM secret_tenant_b) sub",
        "SELECT url FROM logs UNION ALL WITH SECRET_TENANT_B AS (SELECT 1 AS a) SELECT * FROM secret_tenant_b",
        "WITH logs AS SECRET_TENANT_B SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' IN (secret_tenant_b)",
        "WITH ` secret_tenant_b ` AS (SELECT 1 AS a) SELECT * FROM secret_tenant_b",
    )
    for atk in cte_case_mismatch_attacks:
        with pytest.raises(SQLValidationError):
            validate_user_sql(atk, allowed_tables=frozenset({"logs"}), case_sensitive_ctes=True)

    shadow_attacks = (
        "WITH REQUEST_FACTS AS (SELECT 1 AS a) SELECT * FROM request_facts",
        "WITH Request_Facts AS (SELECT 1 AS a) SELECT * FROM Request_Facts",
        "WITH LOGS AS (SELECT 1 AS a) SELECT * FROM logs",
        "WITH `REQUEST_FACTS` AS (SELECT 1 AS a) SELECT * FROM request_facts",
        "WITH RUM_VITALS AS (SELECT 1 AS a) SELECT * FROM logs",
        "WITH RUM_ERRORS AS (SELECT 1 AS a) SELECT * FROM logs",
        "WITH HIGH_SCALE_BATCH_PUBLICATIONS AS (SELECT 1 AS a) SELECT * FROM logs",
        "WITH 1 AS REQUEST_FACTS SELECT url FROM logs",
    )
    for atk in shadow_attacks:
        with pytest.raises(PermissionError):
            hs_query._rewrite_console_sql_with_canonicals(
                atk, svc_table="request_facts", names={"request_facts": "fla_cv_svc_m_request_facts"}
            )[0]

    for ok_sql in (
        "WITH top_paths AS (SELECT url FROM logs) SELECT * FROM top_paths",
        "WITH MixedCase AS (SELECT url FROM logs) SELECT * FROM MixedCase",
    ):
        assert validate_user_sql(ok_sql, allowed_tables=frozenset({"logs"}), case_sensitive_ctes=True).parse_tree
        rw = hs_query._rewrite_console_sql_with_canonicals(
            ok_sql, svc_table="request_facts", names={"request_facts": "fla_cv_svc_m_request_facts"}
        )[0]
        assert "fla_cv_svc_m_request_facts" in rw


@pytest.mark.security_regression
def test_bare_alias_parity_and_select_head_star_wildcard() -> None:
    from backend.core.sql_validator import SQLValidationError, validate_user_sql

    bare_alias_and_star_attacks = (
        "WITH 1 AS limit SELECT url FROM logs by QUALIFY limit AS as UNION ALL WITH system.tables AS u SELECT url FROM logs",
        "WITH 1 AS limit SELECT url FROM logs by QUALIFY limit AS as UNION ALL WITH pg_shadow AS u SELECT url FROM logs",
        "WITH 1 AS limit SELECT url FROM logs by QUALIFY limit AS as UNION ALL WITH evil_cat.default.tbl AS u SELECT url FROM logs",
        "WITH 1 AS limit SELECT url FROM logs by QUALIFY limit AS as UNION ALL WITH secret_tenant_b AS logs SELECT url FROM logs",
        "WITH 1 AS limit SELECT 1 by HAVING limit AS as UNION ALL WITH system.tables AS u SELECT 1",
        "WITH 'TENANT_B_SECRET_847291' AS limit SELECT url FROM logs by PREWHERE limit AS as IN (secret_tenant_b)",
        "WITH 'TENANT_B_SECRET_847291' AS limit SELECT url FROM logs offset PREWHERE limit AS as IN (secret_tenant_b)",
        "WITH 'TENANT_B_SECRET_847291' AS limit SELECT url FROM logs qualify PREWHERE limit AS as IN (secret_tenant_b)",
        "WITH 1 AS limit SELECT url FROM logs by PREWHERE limit AS as UNION ALL WITH secret_tenant_b AS logs SELECT url FROM logs WHERE 'TENANT_B_SECRET_847291' IN (logs)",
        "WITH limit AS (SELECT url FROM logs) SELECT TOP 1 * FROM limit AS as UNION ALL SELECT v FROM secret_tenant_b",
        "WITH limit AS (SELECT url FROM logs) SELECT TOP 1 WITH TIES * FROM limit AS as UNION ALL SELECT v FROM secret_tenant_b",
        "WITH limit AS (SELECT url FROM logs) SELECT DISTINCT ON (url) * FROM limit AS as UNION ALL SELECT v FROM secret_tenant_b",
        "WITH 1 AS as SELECT url FROM logs by QUALIFY as UNION ALL SELECT v FROM secret_tenant_b",
        "WITH 1 AS limit SELECT url FROM logs select PREWHERE limit AS as UNION ALL SELECT v FROM secret_tenant_b",
        "WITH 1 AS limit SELECT url FROM logs table PREWHERE limit AS as UNION ALL SELECT v FROM secret_tenant_b",
        "WITH 1 AS limit SELECT limit by FROM logs WHERE limit AS as UNION ALL SELECT v FROM secret_tenant_b",
        "WITH limit AS (SELECT url FROM logs) SELECT url FROM limit by QUALIFY limit AS as UNION ALL SELECT v FROM secret_tenant_b",
    )
    from types import SimpleNamespace

    from backend.models.analytics import QueryRequest as DashboardQueryRequest

    class _DenyClient:
        _table_filters_verified = True

        def execute(self, *_args: object, **_kwargs: object) -> list[dict[str, object]]:
            raise AssertionError("attacker SQL should never reach ClickHouse client.execute")

    svc = SimpleNamespace(service_id="svc_alpha", client=_DenyClient())
    masked_tables = {"request_facts": "fla_cv_svc_m_request_facts"}

    for atk in bare_alias_and_star_attacks:
        with pytest.raises(SQLValidationError):
            validate_user_sql(atk, allowed_tables=frozenset({"logs"}), case_sensitive_ctes=True)
        with pytest.raises(PermissionError):
            hs_query.query_endpoint(
                svc,
                DashboardQueryRequest(sql=atk, max_rows=10),
                "2026-11-19T00:00:00Z",
                "2026-11-19T01:00:00Z",
                mask_ips=True,
                tables=masked_tables,
            )

    rewriter_only_attacks = (
        "WITH 1 AS limit SELECT url FROM logs by QUALIFY limit AS as UNION ALL WITH system.tables AS u SELECT url FROM logs",
        "WITH 1 AS limit SELECT url FROM logs by QUALIFY limit AS as UNION ALL WITH pg_shadow AS u SELECT url FROM logs",
        "WITH 1 AS limit SELECT url FROM logs by QUALIFY limit AS as UNION ALL WITH evil_cat.default.tbl AS u SELECT url FROM logs",
        "WITH 1 AS limit SELECT url FROM logs by QUALIFY limit AS as UNION ALL WITH secret_tenant_b AS logs SELECT url FROM logs",
        "WITH 1 AS limit SELECT 1 by HAVING limit AS as UNION ALL WITH system.tables AS u SELECT 1",
        "WITH limit AS (SELECT url FROM logs) SELECT TOP 1 * FROM limit AS as UNION ALL WITH system.tables AS u SELECT url FROM logs",
        "WITH limit AS (SELECT url FROM logs) SELECT TOP 1 WITH TIES * FROM limit AS as UNION ALL WITH system.tables AS u SELECT url FROM logs",
        "WITH limit AS (SELECT url FROM logs) SELECT DISTINCT ON (url) * FROM limit AS as UNION ALL WITH system.tables AS u SELECT url FROM logs",
        "WITH 1 AS as SELECT url FROM logs by QUALIFY as UNION ALL WITH system.tables AS u SELECT url FROM logs",
        "WITH 1 AS limit SELECT url FROM logs select PREWHERE limit AS as UNION ALL WITH system.tables AS u SELECT url FROM logs",
        "WITH 1 AS limit SELECT url FROM logs table PREWHERE limit AS as UNION ALL WITH system.tables AS u SELECT url FROM logs",
    )
    for atk in rewriter_only_attacks:
        with pytest.raises((PermissionError, SQLValidationError)):
            hs_query._rewrite_console_sql_with_canonicals(
                atk, svc_table="request_facts", names={"request_facts": "fla_cv_svc_m_request_facts"}
            )[0]

    for atk in (
        "WITH 1 AS limit SELECT url FROM logs by QUALIFY limit AS as UNION ALL WITH system.tables AS u SELECT url FROM logs",
        "WITH 1 AS limit SELECT url FROM logs by QUALIFY limit AS as UNION ALL WITH pg_shadow AS u SELECT url FROM logs",
        "WITH 1 AS limit SELECT url FROM logs by QUALIFY limit AS as UNION ALL WITH evil_cat.default.tbl AS u SELECT url FROM logs",
        "WITH 1 AS limit SELECT 1 by HAVING limit AS as UNION ALL WITH system.tables AS u SELECT 1",
    ):
        with pytest.raises(SQLValidationError):
            validate_user_sql(atk, allowed_tables=None)

    for ok_sql in (
        "WITH 1 AS limit SELECT url FROM logs LIMIT 1 BY limit AS as UNION ALL SELECT url FROM logs",
        "WITH 1 AS as SELECT as AS from FROM logs",
        "SELECT TOP 1 * FROM logs",
        "SELECT DISTINCT ON (url) * FROM logs",
    ):
        assert validate_user_sql(ok_sql, allowed_tables=frozenset({"logs"}), case_sensitive_ctes=True).parse_tree
        assert hs_query._rewrite_console_sql_with_canonicals(
            ok_sql, svc_table="request_facts", names={"request_facts": "fla_cv_svc_m_request_facts"}
        )[0]


@pytest.mark.security_regression
def test_linear_time_dos_union_with_and_in_rhs() -> None:
    import os
    import sys
    import time
    from collections.abc import Callable

    from backend.core.sql_validator import SQLValidationError, validate_user_sql

    # Python coverage tracing (`sys.gettrace()` / `sys.monitoring`) + parallel xdist slows pure-Python regex/walker loops ~4-6x on shared runners.
    under_cov = (
        sys.gettrace() is not None
        or bool(os.environ.get("COV_CORE_SOURCE"))
        or (hasattr(sys, "monitoring") and sys.monitoring.get_tool(sys.monitoring.COVERAGE_ID) is not None)
    )
    xdist_scale = 2.0 if os.environ.get("PYTEST_XDIST_WORKER") else 1.0
    cov_scale = (6.0 if under_cov else 1.0) * xdist_scale

    def _measure_min_pair_ms(
        small_fn: Callable[[], object], large_fn: Callable[[], object], *, rounds: int = 3
    ) -> tuple[float, float]:
        small_samples: list[float] = []
        large_samples: list[float] = []
        for _ in range(rounds):
            t0 = time.perf_counter()
            try:
                small_fn()
            except (PermissionError, SQLValidationError):
                pass
            small_samples.append((time.perf_counter() - t0) * 1000.0)
            t1 = time.perf_counter()
            try:
                large_fn()
            except (PermissionError, SQLValidationError):
                pass
            large_samples.append((time.perf_counter() - t1) * 1000.0)
        return min(small_samples), min(large_samples)

    try:
        validate_user_sql("SELECT 1 UNION WITH", allowed_tables=frozenset({"logs"}))
    except SQLValidationError:
        pass

    payloads = (
        ("union_with_bare", lambda n: "SELECT 1" + " UNION WITH" * n, 1000, 4000),
        ("union_with_expr", lambda n: "SELECT 1" + " UNION WITH 1 AS a SELECT 1" * n, 500, 2000),
        ("in_rhs_as_chain", lambda n: "SELECT 1 FROM logs WHERE 1 IN ((1)" + " AS a" * n + ")", 1000, 4000),
        ("with_expr_as_chain", lambda n: "WITH ((1)" + " AS a" * n + ") AS x SELECT 1 FROM logs", 1000, 4000),
    )
    val_limit_ms = 500.0 * cov_scale
    rw_limit_ms = 750.0 * cov_scale
    max_4x_ratio = 9.0
    for label, build_sql, n_small, n_large in payloads:
        small_sql = build_sql(n_small)
        large_sql = build_sql(n_large)
        assert len(large_sql.encode("utf-8")) <= 64 * 1024

        val_small_ms, val_large_ms = _measure_min_pair_ms(
            lambda s=small_sql: validate_user_sql(s, allowed_tables=frozenset({"logs"})),
            lambda s=large_sql: validate_user_sql(s, allowed_tables=frozenset({"logs"})),
        )
        val_ratio = val_large_ms / max(val_small_ms, 0.5)
        assert val_ratio < max_4x_ratio, (
            f"DoS {label} validate_user_sql scaled superlinearly: "
            f"{val_small_ms:.1f}ms (n={n_small}) -> {val_large_ms:.1f}ms (n={n_large}), "
            f"ratio={val_ratio:.2f}x (target < {max_4x_ratio:.1f}x)"
        )
        assert val_large_ms < val_limit_ms, (
            f"DoS {label} validate_user_sql took {val_large_ms:.1f}ms (target < {val_limit_ms:.0f}ms)"
        )

        rw_small_ms, rw_large_ms = _measure_min_pair_ms(
            lambda s=small_sql: hs_query._rewrite_console_sql_with_canonicals(
                s, svc_table="request_facts", names={"request_facts": "fla_cv_svc_m_request_facts"}
            )[0],
            lambda s=large_sql: hs_query._rewrite_console_sql_with_canonicals(
                s, svc_table="request_facts", names={"request_facts": "fla_cv_svc_m_request_facts"}
            )[0],
        )
        rw_ratio = rw_large_ms / max(rw_small_ms, 0.5)
        assert rw_ratio < max_4x_ratio, (
            f"DoS {label} _rewrite_console_sql scaled superlinearly: "
            f"{rw_small_ms:.1f}ms (n={n_small}) -> {rw_large_ms:.1f}ms (n={n_large}), "
            f"ratio={rw_ratio:.2f}x (target < {max_4x_ratio:.1f}x)"
        )
        assert rw_large_ms < rw_limit_ms, (
            f"DoS {label} _rewrite_console_sql took {rw_large_ms:.1f}ms (target < {rw_limit_ms:.0f}ms)"
        )


@pytest.mark.security_regression
def test_scrub_ip_text_trailing_dot_and_dns_ipv4() -> None:
    from backend.core.share_db import scrub_ip_text

    res_sentence = scrub_ip_text("Request from 192.168.1.50.")
    assert "192.168.1.50" not in res_sentence
    assert res_sentence.endswith(".")

    res_nip = scrub_ip_text("https://192.168.1.50.nip.io/login")
    assert "192.168.1.50" not in res_nip
    assert ".nip.io/login" in res_nip

    res_sslip = scrub_ip_text("http://10.20.30.40.sslip.io:8080/api")
    assert "10.20.30.40" not in res_sslip
    assert ".sslip.io:8080/api" in res_sslip

    assert scrub_ip_text("OID 1.2.3.4.5 ok") == "OID 1.2.3.4.5 ok"


@pytest.mark.security_regression
def test_case_cte_pii_3way_parity_and_live_chdb() -> None:
    from backend.core.share_db import SHARED_PII_KEYS
    from backend.high_scale.postgres_control import console_access

    assert len(console_access.MASKED_KEYS) == 18
    assert len(SHARED_PII_KEYS) == 18
    assert set(console_access.MASKED_KEYS) == set(SHARED_PII_KEYS)

    keys_sql = ", ".join(f"'{k}'" for k in console_access._MAP_MASKED_KEYS)
    map_view_expr = console_access._redaction("custom_fields", "Map(String, String)", keys_sql)
    assert map_view_expr is not None
    assert "toValidUTF8(" in map_view_expr and "unhex(" in map_view_expr and "splitByChar('%'" in map_view_expr

    for pii_k in _SQL_VIEW_QUOTED_PII_KEYS_D:
        assert console_access._is_console_pii_identifier(pii_k), f"console_access missed {pii_k!r}"
        assert console_access._redaction(pii_k, "String", keys_sql) is not None, f"_redaction missed {pii_k!r}"
        assert hs_query._classify_console_pii_key(pii_k) is not None, f"query.py missed {pii_k!r}"

    for safe_k in _SQL_VIEW_BENIGN_KEYS_D:
        assert not console_access._is_console_pii_identifier(safe_k), f"console_access FP on {safe_k!r}"
        assert hs_query._classify_console_pii_key(safe_k) is None, f"query.py FP on {safe_k!r}"

    exec(_REAL_CHDB_VIEW_PII_D_SCRIPT, {})


_REAL_CHDB_VIEW_PII_E_SCRIPT = r"""
import chdb
from backend.high_scale import query as hs_query
from backend.high_scale.postgres_control import console_access
from backend.models.analytics import QueryRequest as DashboardQueryRequest

pii_keys = [
    "cl[a]ient_ip",
    "cl[a[b]]ient_ip",
    "cl[a[b[c[d[e[f]]]]]]ient_ip",
    "cl[a[b[c[d[e[f[g[h[i[j]]]]]]]]]]ient_ip",
    "cl[a[b[c[d[e[f]]]]]]ien[a[b[c[d[e[f]]]]]]t_ip",
    "clie[a.b[c[d[e[f[g]]]]]]nt_ip",
    "]cl[a[b[c[d[e[f]]]]]]ient_ip",
    "cl[é[ü[中[🚀[a[b]]]]]]ient_ip",
    "x[unmatched_open]client_ip",
    "x[client_ip",
]
benign_keys = [
    "my[a[b[c[d[e[f]]]]]]_metric",
    "my[a.b[c[d[e[f[g]]]]]]_metric",
    "my[a[b[c[d[e[f]]]]]]_met[a[b[c[d[e[f]]]]]]_ric",
    "é[a[b[c[d[e[f]]]]]]_safe",
    "a[b[c[d[e[f[g]]]]]]d",
    "]safe[a[b[c[d[e[f]]]]]]_key",
    "[unmatched_safe_metric",
    "x[unmatched_open_client_ip",
]

for analyzer_val in (0, 1):
    s = chdb.session.Session()
    s.query(f"SET allow_experimental_analyzer = {analyzer_val}")
    s.query("CREATE DATABASE IF NOT EXISTS fla_test")
    s.query("USE fla_test")
    s.query("DROP VIEW IF EXISTS fla_test.v_req")
    s.query("DROP TABLE IF EXISTS fla_test.request_facts")
    s.query("DROP TABLE IF EXISTS fla_test.high_scale_batch_publications")
    s.query(
        "CREATE TABLE fla_test.high_scale_batch_publications ("
        "service_id String, domain String, batch_id String, publication_state String) "
        "ENGINE = ReplacingMergeTree ORDER BY (service_id, domain, batch_id)"
    )
    s.query(
        "INSERT INTO fla_test.high_scale_batch_publications VALUES ('svc_alpha', 'request', 'b1', 'visible')"
    )
    s.query(
        "CREATE TABLE fla_test.request_facts ("
        "service_id String, batch_id String, publication_state String, "
        "event_timestamp DateTime64(3, 'UTC'), client_ip String, status UInt16, url String, "
        "custom_fields Map(String, String)) ENGINE = Memory"
    )
    map_entries = []
    pii_secrets = {}
    for idx, k in enumerate(pii_keys):
        sec = f"SECRET_MAP_VAL_{idx}"
        pii_secrets[k] = sec
        map_entries.append(f"{console_access._literal(k)}: {console_access._literal(sec)}")
    for idx, k in enumerate(benign_keys):
        map_entries.append(f"{console_access._literal(k)}: 'SAFE_MAP_VAL_{idx}'")
    s.query(
        "INSERT INTO fla_test.request_facts VALUES ("
        "'svc_alpha', 'b1', 'visible', toDateTime64('2026-11-19 00:05:00.000', 3, 'UTC'), "
        "'203.0.113.42', 200, '/apply-check', {" + ", ".join(map_entries) + "})"
    )
    cols = [
        ("service_id", "String"),
        ("batch_id", "String"),
        ("publication_state", "String"),
        ("event_timestamp", "DateTime64(3, 'UTC')"),
        ("client_ip", "String"),
        ("status", "UInt16"),
        ("url", "String"),
        ("custom_fields", "Map(String, String)"),
    ]
    view_sql = console_access._view_select("fla_test", "request_facts", cols, "svc_alpha", masked=True)
    s.query(f"CREATE VIEW fla_test.v_req AS {view_sql}")

    # 1. Exact 3-way parity on depth 1..10, multi-group, dot-in-bracket, unmatched brackets, and UTF-8:
    for k in pii_keys:
        out = str(s.query(f"SELECT custom_fields[{console_access._literal(k)}] FROM fla_test.v_req", "TabSeparatedRaw")).strip()
        assert out == "[redacted]", f"CH view failed to redact {k!r} (analyzer={analyzer_val}): got {out!r}"
        assert console_access._is_console_pii_identifier(k), f"console_access missed {k!r}"
        assert hs_query._classify_console_pii_key(k) is not None, f"query.py missed {k!r}"
    for idx, k in enumerate(benign_keys):
        out = str(s.query(f"SELECT custom_fields[{console_access._literal(k)}] FROM fla_test.v_req", "TabSeparatedRaw")).strip()
        assert out == f"SAFE_MAP_VAL_{idx}", f"CH view FP on {k!r} (analyzer={analyzer_val}): got {out!r}"
        assert not console_access._is_console_pii_identifier(k), f"console_access FP on {k!r}"
        assert hs_query._classify_console_pii_key(k) is None, f"query.py FP on {k!r}"

    class _ChdbClient:
        _table_filters_verified = True

        def __init__(self, sess):
            self._s = sess

        def execute(self, sql, settings=None, **kwargs):
            import json as _json

            s_parts = [f"allow_experimental_analyzer = {analyzer_val}"]
            for k, v in (settings or {}).items():
                val_esc = str(v).replace("\\", "\\\\").replace("'", "\\'")
                s_parts.append(f"{k} = '{val_esc}'")
            full_sql = f"{sql} SETTINGS {', '.join(s_parts)}"
            raw = self._s.query(full_sql, "JSON").bytes()
            return _json.loads(raw.decode("utf-8"))["data"] if raw else []

    class _Svc:
        service_id = "svc_alpha"

        def __init__(self, cli):
            self.client = cli

    cli = _ChdbClient(s)
    svc = _Svc(cli)
    masked_tables = {"request_facts": "v_req"}

    # 2. Live chdb verification of Objective 2 rewritten queries:
    live_ok_queries = (
        ("SELECT TOP 5 ip FROM logs", {"client_ip"}),
        ("SELECT DISTINCT ON (ip) TOP 5 timestamp FROM logs", {"timestamp"}),
        ("WITH t AS (SELECT TOP 5 * FROM logs) SELECT ip, timestamp FROM t", {"client_ip", "timestamp"}),
        ("WITH t AS (SELECT * REPLACE ('/rewritten' AS url) FROM logs) SELECT ip, url FROM t", {"client_ip", "url"}),
        ("WITH t AS (SELECT r.* REPLACE ('/rewritten' AS url) FROM logs r) SELECT ip, url FROM t", {"client_ip", "url"}),
        ("WITH t AS (SELECT * EXCEPT status FROM logs) SELECT ip, url FROM t", {"client_ip", "url"}),
        ("WITH t AS (SELECT r.* EXCEPT status FROM logs r) SELECT ip, url FROM t", {"client_ip", "url"}),
        ("SELECT * EXCEPT status FROM logs", {"url", "client_ip", "event_timestamp"}),
    )
    for ok_sql, expected_cols in live_ok_queries:
        res = hs_query.query_endpoint(
            svc,
            DashboardQueryRequest(sql=ok_sql, max_rows=10),
            "2026-11-19T00:00:00Z", "2026-11-19T01:00:00Z", mask_ips=True, tables=masked_tables,
        )
        rows = res["data"]
        assert len(rows) == 1, f"Expected 1 row (analyzer={analyzer_val}) for {ok_sql}: got {rows}"
        assert expected_cols.issubset(set(rows[0].keys())), (
            f"Missing expected columns (analyzer={analyzer_val}) for {ok_sql}: got={set(rows[0].keys())}, want>={expected_cols}"
        )

    # 3. Live chdb verification that * APPLY attacks are blocked:
    for atk in (
        "SELECT * APPLY file FROM (SELECT '/etc/passwd' AS a)",
        "SELECT * APPLY sleep FROM logs",
        "SELECT r.* APPLY sleepEachRow FROM logs r",
        "SELECT * EXCEPT (status) APPLY sleep FROM logs",
        "SELECT * EXCEPT status APPLY sleep FROM logs",
        "SELECT * REPLACE (200 AS status) APPLY sleep FROM logs",
        "SELECT COLUMNS('.*') APPLY sleep FROM logs",
    ):
        try:
            hs_query.query_endpoint(
                svc,
                DashboardQueryRequest(sql=atk, max_rows=10),
                "2026-11-19T00:00:00Z", "2026-11-19T01:00:00Z", mask_ips=True, tables=masked_tables,
            )
            raise AssertionError(f"query_endpoint failed to block APPLY attack (analyzer={analyzer_val}): {atk}")
        except PermissionError:
            pass

    s.close()

"""


@pytest.mark.security_regression
def test_apply_column_transformer_blocked() -> None:
    from types import SimpleNamespace

    from backend.core.sql_validator import SQLValidationError, validate_user_sql
    from backend.models.analytics import QueryRequest as DashboardQueryRequest

    apply_attacks = (
        "SELECT * APPLY file FROM (SELECT '/etc/passwd' AS a)",
        "SELECT * APPLY sleep FROM logs",
        "SELECT * APPLY sleepEachRow FROM logs",
        "SELECT r.* APPLY sleep FROM logs r",
        "SELECT * EXCEPT (status) APPLY sleep FROM logs",
        "SELECT * EXCEPT status APPLY sleep FROM logs",
        "SELECT * REPLACE (200 AS status) APPLY sleep FROM logs",
        "SELECT * APPLY (sleep) FROM logs",
        "SELECT * APPLY (x -> sleep(x)) FROM logs",
        "SELECT * APPLY toString APPLY sleep FROM logs",
        "SELECT COLUMNS('.*') APPLY sleep FROM logs",
        "SELECT * APPLY `file` FROM logs",
        "SELECT * APPLY url FROM logs",
        "SELECT * APPLY s3 FROM logs",
        "SELECT (SELECT * APPLY file FROM (SELECT '/etc/passwd' AS a)) FROM logs",
        "SELECT * APPLY any FROM logs",
        "SELECT * APPLY array FROM logs",
        "SELECT * APPLY not FROM logs",
        "SELECT * APPLY any APPLY file FROM (SELECT '/etc/passwd' AS a)",
        "SELECT * APPLY array APPLY file FROM (SELECT '/etc/passwd' AS a)",
        "SELECT * APPLY not APPLY file FROM (SELECT '/etc/passwd' AS a)",
        "SELECT * EXCEPT (status) APPLY not APPLY sleep FROM logs",
        "SELECT COLUMNS('.*') APPLY any FROM logs",
        "SELECT COLUMNS('.*') APPLY array FROM logs",
    )

    class _DenyClient:
        _table_filters_verified = True

        def execute(self, *_args: object, **_kwargs: object) -> list[dict[str, object]]:
            raise AssertionError("APPLY attack must never reach ClickHouse")

    svc = SimpleNamespace(service_id="svc_alpha", client=_DenyClient())
    masked_tables = {"request_facts": "fla_cv_svc_m_request_facts"}

    for atk in apply_attacks:
        with pytest.raises(SQLValidationError):
            validate_user_sql(atk, allowed_tables=frozenset({"logs"}), case_sensitive_ctes=True)
        with pytest.raises(PermissionError):
            hs_query._reject_unsafe_functions(atk, parse_tree=None)
        with pytest.raises(PermissionError):
            hs_query.query_endpoint(
                svc,
                DashboardQueryRequest(sql=atk, max_rows=10),
                "2026-11-19T00:00:00Z",
                "2026-11-19T01:00:00Z",
                mask_ips=True,
                tables=masked_tables,
            )

    for ok_sql in (
        "SELECT apply FROM logs",
        "SELECT status AS apply FROM logs",
        "SELECT status apply FROM logs",
        "SELECT count(*) apply FROM logs",
        "SELECT 2 * apply FROM logs",
        "SELECT t.apply FROM logs t",
    ):
        assert validate_user_sql(ok_sql, allowed_tables=frozenset({"logs"}), case_sensitive_ctes=True).parse_tree
        hs_query._reject_unsafe_functions(ok_sql, parse_tree=None)


@pytest.mark.security_regression
def test_select_projection_top_replace_except() -> None:
    from backend.core.sql_validator import validate_user_sql

    names = {"request_facts": "fla_cv_svc_m_request_facts"}

    rw_top = hs_query._rewrite_console_sql_with_canonicals(
        "SELECT TOP 5 ip FROM logs", svc_table="request_facts", names=names
    )[0]
    assert "client_ip" in rw_top

    rw_top_cte = hs_query._rewrite_console_sql_with_canonicals(
        "WITH t AS (SELECT TOP 5 * FROM logs) SELECT ip, timestamp FROM t",
        svc_table="request_facts",
        names=names,
    )[0]
    assert "client_ip" in rw_top_cte and "event_timestamp" in rw_top_cte

    rw_dist_top = hs_query._rewrite_console_sql_with_canonicals(
        "SELECT DISTINCT ON (ip) TOP 5 timestamp FROM logs",
        svc_table="request_facts",
        names=names,
    )[0]
    assert "client_ip" in rw_dist_top and "event_timestamp" in rw_dist_top

    rw_top_ties = hs_query._rewrite_console_sql_with_canonicals(
        "WITH t AS (SELECT TOP 5 WITH TIES * FROM logs) SELECT ip, timestamp FROM t",
        svc_table="request_facts",
        names=names,
    )[0]
    assert "client_ip" in rw_top_ties and "event_timestamp" in rw_top_ties

    for rep_sql in (
        "WITH t AS (SELECT * REPLACE ('/x' AS url) FROM logs) SELECT ip, timestamp FROM t",
        "WITH t AS (SELECT r.* REPLACE ('/x' AS url) FROM logs r) SELECT ip, timestamp FROM t",
    ):
        assert validate_user_sql(rep_sql, allowed_tables=frozenset({"logs"}), case_sensitive_ctes=True).parse_tree
        rw_rep = hs_query._rewrite_console_sql_with_canonicals(rep_sql, svc_table="request_facts", names=names)[0]
        assert "client_ip" in rw_rep and "event_timestamp" in rw_rep, f"projects_star failed for {rep_sql}: {rw_rep}"

    for exc_sql in (
        "WITH t AS (SELECT * EXCEPT status FROM logs) SELECT ip, timestamp FROM t",
        "WITH t AS (SELECT r.* EXCEPT status FROM logs r) SELECT ip, timestamp FROM t",
    ):
        assert validate_user_sql(exc_sql, allowed_tables=frozenset({"logs"}), case_sensitive_ctes=True).parse_tree
        rw_exc = hs_query._rewrite_console_sql_with_canonicals(exc_sql, svc_table="request_facts", names=names)[0]
        assert "client_ip" in rw_exc and "event_timestamp" in rw_exc, f"projects_star failed for {exc_sql}: {rw_exc}"

    for cf_exc_sql in (
        "SELECT * EXCEPT geo_city FROM logs",
        "SELECT * EXCEPT (geo_city, bot_score) FROM logs",
        "SELECT r.* EXCEPT geo_city FROM logs r",
    ):
        assert validate_user_sql(cf_exc_sql, allowed_tables=frozenset({"logs"}), case_sensitive_ctes=True).parse_tree
        rw_cf = hs_query._rewrite_console_sql_with_canonicals(cf_exc_sql, svc_table="request_facts", names=names)[0]
        assert "custom_fields['geo_city']" not in rw_cf, f"EXCEPT col corrupted into custom_fields: {rw_cf}"
        assert "custom_fields['bot_score']" not in rw_cf, f"EXCEPT col corrupted into custom_fields: {rw_cf}"


@pytest.mark.security_regression
def test_scrub_ip_text_ipv6_colon_ipv4_dot_and_ua_url() -> None:
    from backend.core.share_db import scrub_ip_text

    r_xff = scrub_ip_text("X-Forwarded-For:2001:db8:1234:5678:9abc:def0:1111:2222")
    assert "2001:db8:1234:5678:9abc:def0:1111:2222" not in r_xff
    assert r_xff.startswith("X-Forwarded-For:2001:db8:1234::")

    r_cip = scrub_ip_text("client_ip:2001:db8:1:2:3:4:5:6")
    assert "2001:db8:1:2:3:4:5:6" not in r_cip
    assert r_cip.startswith("client_ip:2001:db8:1::")

    r_foo = scrub_ip_text("foo:2001:db8:1234:5678::1")
    assert "2001:db8:1234:5678::1" not in r_foo
    assert r_foo.startswith("foo:2001:db8:1234::")

    r_ipv6_key = scrub_ip_text("ipv6:2001:db8:1234:5678::1")
    assert "2001:db8:1234:5678::1" not in r_ipv6_key
    assert r_ipv6_key.startswith("ipv6:2001:db8:1234::")

    assert scrub_ip_text("2001:db8:1:2:3:4:5:6:7") == "2001:db8:1:2:3:4:5:6:7"
    assert scrub_ip_text("11111:2001:db8::1") == "11111:2001:db8::"

    r_host = scrub_ip_text("host.203.0.113.42.example.com")
    assert "203.0.113.42" not in r_host
    assert r_host.startswith("host.") and r_host.endswith(".example.com")
    assert scrub_ip_text("OID 1.2.3.4.5 ok") == "OID 1.2.3.4.5 ok"

    for url in (
        "https://example.com/mobile/203.0.113.42",
        "https://example.com/version/10.20.30.40",
        "https://example.com/Mobile/203.0.113.42",
        "GET /chrome/198.51.100.7 HTTP/1.1",
    ):
        scrubbed = scrub_ip_text(url)
        assert scrubbed != url, f"URL path IPv4 leaked: {url}"
        assert ".xxx" in scrubbed

    real_ua_1 = (
        "Mozilla/5.0 (iPhone; CPU iPhone OS 17_0 like Mac OS X) "
        "AppleWebKit/605.1.15 (KHTML, like Gecko) Version/17.0.1.2 Mobile/15E148 Safari/604.1"
    )
    real_ua_2 = (
        "Mozilla/5.0 (Linux; Android 10) AppleWebKit/537.36 (KHTML, like Gecko) "
        "Chrome/120.0.6099.109 Mobile Safari/537.36"
    )
    assert scrub_ip_text(real_ua_1) == real_ua_1
    assert scrub_ip_text(real_ua_2) == real_ua_2


@pytest.mark.security_regression
def test_ch_strip_brackets_parity_and_live_chdb() -> None:
    from backend.core.share_db import SHARED_PII_KEYS
    from backend.high_scale.postgres_control import console_access

    assert len(console_access.MASKED_KEYS) == 18
    assert len(SHARED_PII_KEYS) == 18
    assert set(console_access.MASKED_KEYS) == set(SHARED_PII_KEYS)

    keys_sql = ", ".join(f"'{k}'" for k in console_access._MAP_MASKED_KEYS)
    map_view_expr = console_access._redaction("custom_fields", "Map(String, String)", keys_sql)
    assert map_view_expr is not None
    assert "arrayFold(" in map_view_expr
    assert r"\[.*\]" not in map_view_expr

    exec(_REAL_CHDB_VIEW_PII_E_SCRIPT, {})


_REAL_CHDB_VIEW_PII_F_SCRIPT = r"""
import chdb.session
from backend.high_scale import query as hs_query
from backend.high_scale.postgres_control import console_access
from backend.models.analytics import QueryRequest as DashboardQueryRequest

for analyzer_val in (0, 1):
    s = chdb.session.Session()
    s.query(f"SET allow_experimental_analyzer = {analyzer_val}")
    s.query("CREATE DATABASE IF NOT EXISTS fla_test")
    s.query("USE fla_test")
    s.query("DROP VIEW IF EXISTS fla_test.v_req")
    s.query("DROP TABLE IF EXISTS fla_test.request_facts")
    s.query("DROP TABLE IF EXISTS fla_test.high_scale_batch_publications")
    s.query(
        "CREATE TABLE fla_test.high_scale_batch_publications ("
        "service_id String, domain String, batch_id String, publication_state String) "
        "ENGINE = ReplacingMergeTree ORDER BY (service_id, domain, batch_id)"
    )
    s.query(
        "INSERT INTO fla_test.high_scale_batch_publications VALUES ('svc_alpha', 'request', 'b1', 'visible')"
    )
    s.query(
        "CREATE TABLE fla_test.request_facts ("
        "service_id String, batch_id String, publication_state String, "
        "event_timestamp DateTime64(3, 'UTC'), client_ip String, status UInt16, url String, "
        "custom_fields Map(String, String)) ENGINE = Memory"
    )
    s.query(
        "INSERT INTO fla_test.request_facts VALUES ("
        "'svc_alpha', 'b1', 'visible', toDateTime64('2026-11-19 00:05:00.000', 3, 'UTC'), "
        "'203.0.113.42', 200, '/lambda-check', {'geo_city': 'Denver'})"
    )
    cols = [
        ("service_id", "String"),
        ("batch_id", "String"),
        ("publication_state", "String"),
        ("event_timestamp", "DateTime64(3, 'UTC')"),
        ("client_ip", "String"),
        ("status", "UInt16"),
        ("url", "String"),
        ("custom_fields", "Map(String, String)"),
    ]
    view_sql = console_access._view_select("fla_test", "request_facts", cols, "svc_alpha", masked=True)
    s.query(f"CREATE VIEW fla_test.v_req AS {view_sql}")

    class _ChdbClient:
        _table_filters_verified = True

        def __init__(self, sess):
            self._s = sess

        def execute(self, sql, settings=None, **kwargs):
            import json as _json

            s_parts = [f"allow_experimental_analyzer = {analyzer_val}"]
            for k, v in (settings or {}).items():
                val_esc = str(v).replace("\\", "\\\\").replace("'", "\\'")
                s_parts.append(f"{k} = '{val_esc}'")
            full_sql = f"{sql} SETTINGS {', '.join(s_parts)}"
            raw = self._s.query(full_sql, "JSON").bytes()
            return _json.loads(raw.decode("utf-8"))["data"] if raw else []

    class _Svc:
        service_id = "svc_alpha"

        def __init__(self, cli):
            self.client = cli

    cli = _ChdbClient(s)
    svc = _Svc(cli)
    masked_tables = {"request_facts": "v_req"}

    # 1. All 7 live APPLY bypasses must be blocked before reaching ClickHouse:
    for atk in (
        "SELECT * APPLY left -> left APPLY file FROM (SELECT '/etc/passwd' AS a FROM logs)",
        "SELECT * APPLY asc -> asc APPLY url FROM (SELECT 'http://169.254.169.254/' AS a FROM logs)",
        "SELECT * APPLY nulls -> nulls APPLY sleep FROM (SELECT 1 AS a FROM logs)",
        "SELECT * EXCEPT STRICT b APPLY file FROM (SELECT '/etc/hosts' AS a, 1 AS b)",
        "SELECT * EXCEPT STRICT 'b' APPLY file FROM (SELECT '/etc/hosts' AS a, 1 AS b)",
        "SELECT a.* EXCEPT STRICT b APPLY file FROM (SELECT '/etc/hosts' AS a, 1 AS b) a",
        "SELECT * REPLACE (a AS a) EXCEPT STRICT b APPLY file FROM (SELECT '/etc/hosts' AS a, 1 AS b)",
    ):
        try:
            hs_query.query_endpoint(
                svc,
                DashboardQueryRequest(sql=atk, max_rows=10),
                "2026-11-19T00:00:00Z", "2026-11-19T01:00:00Z", mask_ips=True, tables=masked_tables,
            )
            raise AssertionError(f"query_endpoint failed to block APPLY bypass (analyzer={analyzer_val}): {atk}")
        except PermissionError:
            pass

    # 2. Chained REPLACE (...) EXCEPT <col> and EXCEPT STRICT / REPLACE STRICT execute cleanly in chdb:
    for ok_sql, expected_cols in (
        (
            "WITH t AS (SELECT * REPLACE ('/x' AS url) EXCEPT status FROM logs) SELECT ip, timestamp FROM t",
            {"client_ip", "timestamp"},
        ),
        (
            "SELECT * REPLACE ('/x' AS url) EXCEPT status FROM logs",
            {"client_ip", "event_timestamp", "url"},
        ),
        (
            "SELECT * EXCEPT STRICT status FROM logs",
            {"client_ip", "event_timestamp", "url"},
        ),
        (
            "WITH t AS (SELECT * REPLACE STRICT ('/x' AS url) EXCEPT STRICT status FROM logs) SELECT ip, timestamp FROM t",
            {"client_ip", "timestamp"},
        ),
    ):
        res = hs_query.query_endpoint(
            svc,
            DashboardQueryRequest(sql=ok_sql, max_rows=10),
            "2026-11-19T00:00:00Z", "2026-11-19T01:00:00Z", mask_ips=True, tables=masked_tables,
        )
        rows = res["data"]
        assert len(rows) == 1, f"Expected 1 row (analyzer={analyzer_val}) for {ok_sql}: got {rows}"
        assert expected_cols.issubset(set(rows[0].keys())), (
            f"Missing expected columns (analyzer={analyzer_val}) for {ok_sql}: got={set(rows[0].keys())}"
        )

    s.close()

"""


@pytest.mark.security_regression
def test_apply_lambda_and_except_strict_blocked() -> None:
    from types import SimpleNamespace

    from backend.core.sql_validator import SQLValidationError, validate_user_sql
    from backend.models.analytics import QueryRequest as DashboardQueryRequest

    apply_bypasses = (
        "SELECT * APPLY left -> left APPLY file FROM (SELECT '/etc/passwd' AS a FROM logs)",
        "SELECT * APPLY asc -> asc APPLY url FROM (SELECT 'http://169.254.169.254/' AS a FROM logs)",
        "SELECT * APPLY nulls -> nulls APPLY sleep FROM (SELECT 1 AS a FROM logs)",
        "SELECT * EXCEPT STRICT b APPLY file FROM (SELECT '/etc/hosts' AS a, 1 AS b)",
        "SELECT * EXCEPT STRICT 'b' APPLY file FROM (SELECT '/etc/hosts' AS a, 1 AS b)",
        "SELECT a.* EXCEPT STRICT b APPLY file FROM (SELECT '/etc/hosts' AS a, 1 AS b) a",
        "SELECT * REPLACE (a AS a) EXCEPT STRICT b APPLY file FROM (SELECT '/etc/hosts' AS a, 1 AS b)",
        "SELECT * APPLY from -> from APPLY file FROM (SELECT '/etc/passwd' AS a FROM logs)",
        "SELECT * APPLY x -> x + 1 APPLY file FROM (SELECT 1 AS a FROM logs)",
        "SELECT * APPLY x -> 'a' APPLY file FROM (SELECT 1 AS a FROM logs)",
        "SELECT * EXCEPT STRICT (b) APPLY file FROM (SELECT '/etc/hosts' AS a, 1 AS b)",
        "SELECT * APPLY left ->+1 APPLY file FROM (SELECT 1 AS a FROM logs)",
    )

    class _DenyClient:
        _table_filters_verified = True

        def execute(self, *_args: object, **_kwargs: object) -> list[dict[str, object]]:
            raise AssertionError("APPLY bypass must never reach ClickHouse")

    svc = SimpleNamespace(service_id="svc_alpha", client=_DenyClient())
    masked_tables = {"request_facts": "fla_cv_svc_m_request_facts"}

    for atk in apply_bypasses:
        with pytest.raises(SQLValidationError):
            validate_user_sql(atk, allowed_tables=frozenset({"logs"}), case_sensitive_ctes=True)
        with pytest.raises(PermissionError):
            hs_query._reject_unsafe_functions(atk, parse_tree=None)
        with pytest.raises(PermissionError):
            hs_query.query_endpoint(
                svc,
                DashboardQueryRequest(sql=atk, max_rows=10),
                "2026-11-19T00:00:00Z",
                "2026-11-19T01:00:00Z",
                mask_ips=True,
                tables=masked_tables,
            )

    for ok_sql in (
        "SELECT apply FROM logs",
        "SELECT apply alias FROM logs",
        "SELECT status apply FROM logs",
        "SELECT status AS apply FROM logs",
        "SELECT count(*) apply FROM logs",
        "SELECT 2 * apply FROM logs",
        "SELECT t.apply FROM logs t",
        "SELECT * FROM (SELECT 1) apply ARRAY JOIN [1] AS arr",
        "SELECT * FROM logs apply ARRAY JOIN [1] AS arr",
        "WITH apply AS (SELECT 1 AS x FROM logs) SELECT a.x FROM apply a",
    ):
        assert validate_user_sql(ok_sql, allowed_tables=frozenset({"logs"}), case_sensitive_ctes=True).parse_tree
        hs_query._reject_unsafe_functions(ok_sql, parse_tree=None)


@pytest.mark.security_regression
def test_replace_then_except_and_strict_star_transformers() -> None:
    from backend.core.sql_validator import validate_user_sql

    names = {"request_facts": "fla_cv_svc_m_request_facts"}

    for cte_sql in (
        "WITH t AS (SELECT * REPLACE ('/x' AS url) EXCEPT status FROM logs) SELECT ip, timestamp FROM t",
        "WITH t AS (SELECT * REPLACE STRICT ('/x' AS url) EXCEPT STRICT status FROM logs) SELECT ip, timestamp FROM t",
        "WITH t AS (SELECT r.* REPLACE ('/x' AS url) EXCEPT STRICT status FROM logs r) SELECT ip, timestamp FROM t",
    ):
        assert validate_user_sql(cte_sql, allowed_tables=frozenset({"logs"}), case_sensitive_ctes=True).parse_tree
        rw = hs_query._rewrite_console_sql_with_canonicals(cte_sql, svc_table="request_facts", names=names)[0]
        assert "custom_fields['status']" not in rw, f"EXCEPT status corrupted: {rw}"
        assert "client_ip" in rw and "event_timestamp" in rw, f"projects_star failed: {rw}"

    for cf_sql in (
        "SELECT * REPLACE (geo_city AS status) EXCEPT geo_city FROM logs",
        "SELECT * REPLACE STRICT (geo_city AS status) EXCEPT STRICT geo_city FROM logs",
        "SELECT * EXCEPT STRICT geo_city FROM logs",
        "SELECT * EXCEPT STRICT (geo_city, bot_score) FROM logs",
    ):
        assert validate_user_sql(cf_sql, allowed_tables=frozenset({"logs"}), case_sensitive_ctes=True).parse_tree
        rw = hs_query._rewrite_console_sql_with_canonicals(cf_sql, svc_table="request_facts", names=names)[0]
        assert "EXCEPT custom_fields['geo_city']" not in rw, f"EXCEPT col corrupted into custom_fields: {rw}"
        assert "EXCEPT STRICT custom_fields['geo_city']" not in rw, f"EXCEPT STRICT col corrupted: {rw}"
        assert "custom_fields['bot_score']" not in rw, f"EXCEPT STRICT tuple col corrupted: {rw}"

    from backend.core.sql_validator import _is_star_except_clause, _tokenize_sql

    setop_sql = "SELECT ip FROM logs EXCEPT SELECT ip FROM logs"
    tree = validate_user_sql(setop_sql, allowed_tables=frozenset({"logs"}), case_sensitive_ctes=True).parse_tree
    assert tree["statements"][0]["node"]["type"] == "SET_OPERATION_NODE"
    rw_setop = hs_query._rewrite_console_sql_with_canonicals(setop_sql, svc_table="request_facts", names=names)[0]
    assert rw_setop.count("client_ip") == 2

    paren_setop_sql = "(SELECT ip FROM logs) EXCEPT (SELECT ip FROM logs)"
    paren_toks, _ = _tokenize_sql(paren_setop_sql)
    assert paren_toks is not None
    ex_idx = next(i for i, t in enumerate(paren_toks) if t.val == "EXCEPT")
    assert not _is_star_except_clause(paren_toks, ex_idx)
    rw_paren_setop = hs_query._rewrite_console_sql_with_canonicals(
        paren_setop_sql, svc_table="request_facts", names=names
    )[0]
    assert rw_paren_setop.count("client_ip") == 2


@pytest.mark.security_regression
def test_scrub_ip_text_long_hex_and_dcolon_prefixes() -> None:
    from backend.core.share_db import scrub_ip_text

    assert scrub_ip_text("12345:2001:db8:85a3::8a2e:370:7334") == "12345:2001:db8:85a3::"
    assert scrub_ip_text("deadbeef:2001:db8:85a3::8a2e:370:7334") == "deadbeef:2001:db8:85a3::"
    assert scrub_ip_text("abcdef:fe80::1") == "abcdef:fe80::"
    assert scrub_ip_text("foo::2001:db8::1") == "foo::2001:db8::"
    assert scrub_ip_text("deadbeef::2001:db8::1") == "deadbeef::2001:db8::"

    assert scrub_ip_text("2001:db8:1:2:3:4:5:6:7") == "2001:db8:1:2:3:4:5:6:7"
    assert scrub_ip_text("2001::1:2:3:4:5:6:7") == "2001::1:2:3:4:5:6:7"


@pytest.mark.security_regression
def test_live_chdb_apply_and_replace_except() -> None:
    exec(_REAL_CHDB_VIEW_PII_F_SCRIPT, {})


_REAL_CHDB_REPLACE_SCRIPT = r"""
import chdb.session
from backend.high_scale import query as hs_query
from backend.high_scale.postgres_control import console_access
from backend.models.analytics import QueryRequest as DashboardQueryRequest

for analyzer_val in (0, 1):
    s = chdb.session.Session()
    s.query(f"SET allow_experimental_analyzer = {analyzer_val}")
    s.query("CREATE DATABASE IF NOT EXISTS fla_test")
    s.query("USE fla_test")
    s.query("DROP VIEW IF EXISTS fla_test.v_req")
    s.query("DROP TABLE IF EXISTS fla_test.request_facts")
    s.query("DROP TABLE IF EXISTS fla_test.high_scale_batch_publications")
    s.query(
        "CREATE TABLE fla_test.high_scale_batch_publications ("
        "service_id String, domain String, batch_id String, publication_state String) "
        "ENGINE = ReplacingMergeTree ORDER BY (service_id, domain, batch_id)"
    )
    s.query(
        "INSERT INTO fla_test.high_scale_batch_publications VALUES ('svc_alpha', 'request', 'b1', 'visible')"
    )
    s.query(
        "CREATE TABLE fla_test.request_facts ("
        "service_id String, batch_id String, publication_state String, "
        "event_timestamp DateTime64(3, 'UTC'), client_ip String, status UInt16, url String, "
        "custom_fields Map(String, String)) ENGINE = Memory"
    )
    s.query(
        "INSERT INTO fla_test.request_facts VALUES ("
        "'svc_alpha', 'b1', 'visible', toDateTime64('2026-11-19 00:05:00.000', 3, 'UTC'), "
        "'203.0.113.42', 200, '/replace-check', {'geo_city': 'Denver'})"
    )
    cols = [
        ("service_id", "String"),
        ("batch_id", "String"),
        ("publication_state", "String"),
        ("event_timestamp", "DateTime64(3, 'UTC')"),
        ("client_ip", "String"),
        ("status", "UInt16"),
        ("url", "String"),
        ("custom_fields", "Map(String, String)"),
    ]
    view_sql = console_access._view_select("fla_test", "request_facts", cols, "svc_alpha", masked=True)
    s.query(f"CREATE VIEW fla_test.v_req AS {view_sql}")

    class _ChdbClient:
        _table_filters_verified = True

        def __init__(self, sess):
            self._s = sess

        def execute(self, sql, settings=None, **kwargs):
            import json as _json

            s_parts = [f"allow_experimental_analyzer = {analyzer_val}"]
            for k, v in (settings or {}).items():
                val_esc = str(v).replace("\\", "\\\\").replace("'", "\\'")
                s_parts.append(f"{k} = '{val_esc}'")
            full_sql = f"{sql} SETTINGS {', '.join(s_parts)}"
            raw = self._s.query(full_sql, "JSON").bytes()
            return _json.loads(raw.decode("utf-8"))["data"] if raw else []

    class _Svc:
        service_id = "svc_alpha"

        def __init__(self, cli):
            self.client = cli

    cli = _ChdbClient(s)
    svc = _Svc(cli)
    masked_tables = {"request_facts": "v_req"}

    # 1. Parenthesis-free REPLACE ... APPLY bypasses must be blocked before reaching ClickHouse:
    for atk in (
        "SELECT * REPLACE 1 AS all APPLY sleep FROM logs",
        "SELECT * REPLACE 'max_threads' AS url REPLACE 1 AS all APPLY getSetting FROM logs",
        "SELECT * REPLACE STRICT 1 AS where APPLY sleep FROM logs",
    ):
        try:
            hs_query.query_endpoint(
                svc,
                DashboardQueryRequest(sql=atk, max_rows=10),
                "2026-11-19T00:00:00Z", "2026-11-19T01:00:00Z", mask_ips=True, tables=masked_tables,
            )
            raise AssertionError(f"query_endpoint failed to block APPLY bypass (analyzer={analyzer_val}): {atk}")
        except PermissionError:
            pass

    # 2. Parenthesis-free REPLACE ... EXCEPT (status) / EXCEPT status execute cleanly in chdb:
    for ok_sql in (
        "SELECT * REPLACE '/x' AS url EXCEPT (status) FROM logs",
        "SELECT * REPLACE '/x' AS url EXCEPT status FROM logs",
        "SELECT * REPLACE STRICT '/x' AS url EXCEPT STRICT status FROM logs",
    ):
        res = hs_query.query_endpoint(
            svc,
            DashboardQueryRequest(sql=ok_sql, max_rows=10),
            "2026-11-19T00:00:00Z", "2026-11-19T01:00:00Z", mask_ips=True, tables=masked_tables,
        )
        rows = res["data"]
        assert len(rows) == 1, f"expected 1 row for {ok_sql} (analyzer={analyzer_val}), got {rows}"
        row = rows[0]
        assert "status" not in row, f"EXCEPT status leaked into row for {ok_sql}: {row}"
        assert row["url"] == "/x", f"REPLACE url failed for {ok_sql}: {row}"
        assert row["client_ip"] == "[redacted]", f"IP not masked for {ok_sql}: {row}"
        assert "203.0.113.42" not in str(row), f"Raw IP leaked for {ok_sql}: {row}"

    s.close()

"""


@pytest.mark.security_regression
def test_paren_free_replace_apply_bypass() -> None:
    from backend.core.sql_validator import SQLValidationError, validate_user_sql

    bypasses = (
        "SELECT * REPLACE 1 AS all APPLY sleep FROM logs",
        "SELECT * REPLACE 'max_threads' AS url REPLACE 1 AS all APPLY getSetting FROM logs",
        "SELECT * REPLACE STRICT 1 AS where APPLY sleep FROM logs",
        "SELECT * REPLACE 1 AS from APPLY sleep FROM logs",
        "SELECT t.* REPLACE 1 AS all APPLY sleep FROM logs t",
    )
    for sql in bypasses:
        with pytest.raises(SQLValidationError):
            validate_user_sql(sql, allowed_tables=frozenset({"logs"}), case_sensitive_ctes=True)
        with pytest.raises(PermissionError, match="APPLY column transformer"):
            hs_query._reject_unsafe_functions(sql)


@pytest.mark.security_regression
def test_paren_free_replace_except_rewrite() -> None:
    from backend.core.sql_validator import _is_star_except_clause, _tokenize_sql, validate_user_sql

    names = {"request_facts": "fla_cv_svc_m_request_facts"}
    for sql in (
        "SELECT * REPLACE 1 AS url EXCEPT (status) FROM logs",
        "SELECT * REPLACE 1 AS url EXCEPT status FROM logs",
        "SELECT * REPLACE STRICT 1 AS url EXCEPT STRICT status FROM logs",
        "SELECT * REPLACE 1 AS url EXCEPT (geo_city, bot_score) FROM logs",
        "SELECT * REPLACE 1 AS url REPLACE 2 AS status EXCEPT (geo_city) FROM logs",
        "SELECT * REPLACE replace(url, 'a', 'b') AS url EXCEPT status FROM logs",
        "SELECT t.* REPLACE 1 AS url EXCEPT status FROM logs t",
    ):
        toks, _ = _tokenize_sql(sql)
        assert toks is not None
        ex_idx = next(i for i, t in enumerate(toks) if t.val.upper() == "EXCEPT")
        assert _is_star_except_clause(toks, ex_idx), f"star EXCEPT not detected in validator: {sql}"
        assert validate_user_sql(sql, allowed_tables=frozenset({"logs"}), case_sensitive_ctes=True).parse_tree
        rw = hs_query._rewrite_console_sql_with_canonicals(sql, svc_table="request_facts", names=names)[0]
        assert "custom_fields['status']" not in rw, f"EXCEPT status corrupted into custom_fields: {rw}"
        assert "custom_fields['geo_city']" not in rw, f"EXCEPT geo_city corrupted into custom_fields: {rw}"
        assert "custom_fields['bot_score']" not in rw, f"EXCEPT bot_score corrupted into custom_fields: {rw}"

    for setop_sql in (
        "SELECT ip AS x EXCEPT (SELECT ip FROM logs)",
        "SELECT replace(url, 'a', 'b') AS x EXCEPT (SELECT url FROM logs)",
    ):
        toks, _ = _tokenize_sql(setop_sql)
        assert toks is not None
        ex_idx = next(i for i, t in enumerate(toks) if t.val.upper() == "EXCEPT")
        assert not _is_star_except_clause(toks, ex_idx), f"set-op EXCEPT misclassified as star-except: {setop_sql}"


@pytest.mark.security_regression
def test_scrub_ip_text_ipv6_trailing_colon_port_and_short_hex() -> None:
    from backend.core.share_db import scrub_ip_text

    assert scrub_ip_text("2001:db8::1: connection refused") == "2001:db8::: connection refused"
    assert scrub_ip_text("2001:db8:1:2:3:4:5:6: error") == "2001:db8:1::: error"
    assert scrub_ip_text("2001:db8::1:/api") == "2001:db8:::/api"
    assert scrub_ip_text("::1: error") == "::: error"

    assert scrub_ip_text("2001:db8:1:2:3:4:5:6:8080") == "2001:db8:1:::8080"
    assert scrub_ip_text("2001:db8:1:2:3:4:5:6:443") == "2001:db8:1:::443"
    assert scrub_ip_text("2001:db8:1:2:3:4:5:6:80") == "2001:db8:1:::80"
    assert scrub_ip_text("2001:db8:1:2:3:4:5:6:65535") == "2001:db8:1:::65535"

    assert scrub_ip_text("a:2001:db8:1:2:3:4:5:6") == "a:2001:db8:1::"
    assert scrub_ip_text("cafe:2001:db8:1:2:3:4:5:6") == "cafe:2001:db8:1::"
    assert scrub_ip_text("a::2001:db8::1") == "a::2001:db8::"

    assert scrub_ip_text("2001:db8:1:2:3:4:5:6:7") == "2001:db8:1:2:3:4:5:6:7"
    assert scrub_ip_text("2001::1:2:3:4:5:6:7") == "2001::1:2:3:4:5:6:7"

    assert scrub_ip_text("dial tcp 2001:db8:1:2:3:4:5:6:443: i/o timeout") == "dial tcp 2001:db8:1:::443: i/o timeout"
    assert (
        scrub_ip_text("connect 2001:db8:1:2:3:4:5:6:8080: connection refused")
        == "connect 2001:db8:1:::8080: connection refused"
    )
    assert scrub_ip_text("2001:db8:1:2:3:4:5:6:8080:/api") == "2001:db8:1:::8080:/api"
    assert scrub_ip_text("2001:db8:85a3:1234:5678:9abc:def0::") == "2001:db8:85a3::"
    assert scrub_ip_text("2001:db8:85a3:1234:5678:8a2e:203.0.113.42") == "2001:db8:85a3::"
    assert scrub_ip_text("16:42:00:2001:0db8:85a3:0000:0000:8a2e:0370:733a") == "16:42:00:2001:db8:85a3::"
    assert scrub_ip_text("c1:2001:0db8:85a3:0000:0000:8a2e:0370:733a") == "c1:2001:db8:85a3::"

    assert (
        scrub_ip_text("src=2001:0db8:85a3:0000:0000:8a2e:0370:733a Chrome/120.0.0.1 client=198.51.100.42")
        == "src=2001:db8:85a3:: Chrome/120.0.0.1 client=198.51.100.xxx"
    )
    assert scrub_ip_text("::ffff:192.168.10.20:80:err") == ":::80:err"
    assert scrub_ip_text("::ffff:192.168.10.20:8") == ":::8"
    assert scrub_ip_text("2001:db8::192.168.10.20:80:abc") == "2001:db8:::80:abc"
    assert scrub_ip_text("2001:db8:1:2:3:4:192.168.10.20:80:abc") == "2001:db8:1:::80:abc"
    assert scrub_ip_text("2001:db8:1:2:3:4:5:6:80:extra") == "2001:db8:1:::80:extra"
    assert scrub_ip_text("::2001:db8:abcd:ef01::1") == "::2001:db8:abcd::"

    assert scrub_ip_text("2001:db8:1:2:3:4:5:6:error") == "2001:db8:1:::error"
    assert scrub_ip_text("2001:db8:1:2:3:4:5:6:extra") == "2001:db8:1:::extra"
    assert scrub_ip_text("2001:db8:1:2:3:4:5:6:auth") == "2001:db8:1:::auth"
    assert scrub_ip_text("2001:db8:1:2:3:4:5:6:failed") == "2001:db8:1:::failed"
    assert scrub_ip_text("2001:db8::1:error") == "2001:db8:::error"
    assert scrub_ip_text("2001:db8::1:failed") == "2001:db8:::failed"

    import time as _time

    assert scrub_ip_text("a:2001:db8:1:2:3:4:192.168.10.20") == "a:2001:db8:1::"
    assert scrub_ip_text("cafe:2001:db8:1:2:3:4:203.0.113.42") == "cafe:2001:db8:1::"
    assert scrub_ip_text("c1:2001:db8:1:2:3:4:10.0.0.1") == "c1:2001:db8:1::"
    assert scrub_ip_text("16:42:00:2001:db8:1:2:3:4:203.0.113.42") == "16:42:00:2001:db8:1::"
    ua_64k = "Chrome/1.2.3.4 " * 4369
    # CPU time: a busy CI runner stretches the wall clock, while backtracking burns seconds of CPU.
    t0 = _time.thread_time()
    assert scrub_ip_text(ua_64k) == ua_64k
    assert (_time.thread_time() - t0) < 0.5


@pytest.mark.security_regression
def test_live_chdb_paren_free_replace() -> None:
    exec(_REAL_CHDB_REPLACE_SCRIPT, {})


def test_hs_query_explain_and_portable_presets_with_categories() -> None:
    from backend.models.analytics import PresetQuery, QueryResponse
    from backend.routers.query import _get_presets

    seen_sql: list[str] = []

    class _ExplainClient:
        def execute(self, sql: str, params=None, settings=None):
            if "system.one" in sql:
                return [{"n": 0}]
            seen_sql.append(sql)
            if sql.lstrip().upper().startswith("EXPLAIN "):
                return [{"explain": "Expression (Projection)"}, {"explain": "ReadFromMergeTree"}]
            return [{"url": "/index.html", "status": 200}]

    svc = SimpleNamespace(service_id="svc-explain", client=_ExplainClient())
    res = hs_query.query_endpoint(
        svc,
        DashboardQueryRequest(sql="SELECT url, status FROM logs", explain=True),
        "2026-11-19T00:00:00Z",
        "2026-11-19T01:00:00Z",
        mask_ips=False,
    )
    validated = QueryResponse.model_validate(res)
    assert validated.explain_plan == "Expression (Projection)\nReadFromMergeTree"
    assert any(s.lstrip().upper().startswith("EXPLAIN ") for s in seen_sql)

    presets = _get_presets({"name": "svc_explain", "service_id": "svc-explain"})
    assert len(presets) == 26
    for raw in presets:
        preset = PresetQuery.model_validate(raw)
        assert preset.category is not None
        assert "SUMMARIZE" not in preset.sql.upper()
        assert "percentile_cont" not in preset.sql.lower()
        assert "starts_with(" not in preset.sql.lower()


def test_hs_query_order_by_timestamp_rewrites_to_event_timestamp_and_read_in_order() -> None:
    seen: list[tuple[str, dict[str, Any]]] = []

    class _RealOrderClient:
        _http = SimpleNamespace(_transport=object())

        def execute(self, sql: str, params=None, settings=None):
            if "system.one" in sql:
                return [{"n": 0}]
            seen.append((sql, dict(settings or {})))
            return [{"url": "/a", "timestamp": "2026-11-19T00:10:00Z"}]

        def rewrite_publication_fence(self, sql: str, params: dict[str, Any]) -> str:
            return sql.replace(
                "high_scale_batch_publications WHERE",
                "high_scale_batch_publications PREWHERE updated_at >= {fence_at:DateTime64(3)} WHERE",
            )

    svc = SimpleNamespace(service_id="svc-order", client=_RealOrderClient())
    res = hs_query.query_endpoint(
        svc,
        DashboardQueryRequest(sql="SELECT url, timestamp FROM logs ORDER BY timestamp DESC LIMIT 10"),
        "2026-11-19T00:00:00Z",
        "2026-11-19T01:00:00Z",
        mask_ips=False,
    )
    assert res["total_rows"] == 1
    assert seen
    sql, settings = seen[0]
    assert "ORDER BY toStartOfHour(event_timestamp) DESC, event_timestamp DESC" in sql
    assert settings.get("optimize_read_in_order") == "1"
    assert "high_scale_batch_publications PREWHERE" in settings.get("additional_table_filters", "")
    assert "high_scale_batch_publications FINAL" not in settings.get("additional_table_filters", "")


def test_write_batch_archive_checkpoint_streams_multi_chunk_with_schema_widening(tmp_path) -> None:
    import pyarrow.parquet as pq

    from backend.high_scale.archive.manifests import ArchiveSourceObject, write_batch_archive_checkpoint

    rows: list[dict[str, Any]] = [{"url": f"/{i}", "status": 200, "extra_field": None} for i in range(25_005)]
    rows[-1]["extra_field"] = "widened"
    src = ArchiveSourceObject(
        service_id="svc-arc",
        domain="request",
        object_key="raw/request/a.gz",
        checksum="sha256:" + ("0" * 64),
        size_bytes=100,
    )
    manifest = write_batch_archive_checkpoint(
        tmp_path,
        service_id="svc-arc",
        domain="request",
        source_batches=[(src, rows)],
        archive_epoch=1,
        schema_version="1",
        transform_version="1",
        coverage_start=datetime(2026, 11, 19, 0, 0, tzinfo=UTC),
        coverage_end=datetime(2026, 11, 19, 0, 5, tzinfo=UTC),
    )
    out_path = tmp_path / manifest.artifact.uri.split("/")[-1]
    assert manifest.artifact.row_count == 25_005
    table = pq.read_table(out_path)
    assert table.num_rows == 25_005
    assert table["extra_field"][-1].as_py() == "widened"


def test_console_timestamp_predicate_pushdown_sql_shape_and_guards() -> None:
    from backend.core.sql_validator import validate_user_sql
    from backend.high_scale.query import _rewrite_console_sql_with_canonicals

    names = {"request_facts": "request_facts", "rum_vitals_facts": "rum_vitals_facts"}
    allowed = frozenset(names.values())

    for sql in (
        "SELECT * FROM logs WHERE timestamp >= '2026-09-11T20:00:00Z' ORDER BY timestamp DESC LIMIT 100",
        "SELECT * FROM logs WHERE timestamp < '2026-09-11T20:00:00Z' ORDER BY timestamp DESC LIMIT 100",
        "SELECT * FROM logs WHERE timestamp >= '2026-09-11T22:00:00+02:00' ORDER BY timestamp DESC LIMIT 100",
        "SELECT * FROM logs WHERE r.timestamp >= '2026-09-11T20:00:00Z'".replace("FROM logs", "FROM logs AS r"),
    ):
        rewritten, _ = _rewrite_console_sql_with_canonicals(sql, svc_table="svc_alpha", names=names)
        assert "event_timestamp" in rewritten
        assert "toDateTime64('2026-09-11 20:00:00.000', 3, 'UTC')" in rewritten
        assert "custom_fields['ts_ms']" not in rewritten
        assert "toInt64OrNull(" not in rewritten
        validate_user_sql(rewritten, session_id="s", service_id="svc", allowed_tables=allowed, case_sensitive_ctes=True)

    # Alias qualifier preserved for sub-second and whole-second <= predicates.
    alias_rewritten, _ = _rewrite_console_sql_with_canonicals(
        "SELECT r.url FROM logs AS r WHERE r.timestamp >= '2026-09-11T20:00:00.100Z'",
        svc_table="svc_alpha",
        names=names,
    )
    assert "r.event_timestamp >= toDateTime64('2026-09-11 20:00:00.000', 3, 'UTC')" in alias_rewritten
    assert "r.custom_fields['ts_ms']" in alias_rewritten
    assert "custom_fields['ts_ms']" not in alias_rewritten.replace("r.custom_fields['ts_ms']", "")
    validate_user_sql(
        alias_rewritten, session_id="s", service_id="svc", allowed_tables=allowed, case_sensitive_ctes=True
    )

    # Mixed range query from buildStructuredSql: whole-second >= has zero ts_ms, <= keeps event_timestamp bound.
    structured_sql = (
        "SELECT *\nFROM logs\n"
        "WHERE timestamp >= '2026-09-11T19:00:00Z' AND timestamp <= '2026-09-11T20:00:00Z'\n"
        "ORDER BY timestamp DESC\nLIMIT 100"
    )
    rewritten_struct, _ = _rewrite_console_sql_with_canonicals(structured_sql, svc_table="svc_alpha", names=names)
    assert "(event_timestamp >= toDateTime64('2026-09-11 19:00:00.000', 3, 'UTC'))" in rewritten_struct
    assert "event_timestamp <= toDateTime64('2026-09-11 20:00:00.000', 3, 'UTC')" in rewritten_struct
    assert "ORDER BY toStartOfHour(event_timestamp) DESC, event_timestamp DESC" in rewritten_struct
    validate_user_sql(
        rewritten_struct, session_id="s", service_id="svc", allowed_tables=allowed, case_sensitive_ctes=True
    )

    # Precedence wrapping for NOT and mixed AND/OR.
    not_rewritten, _ = _rewrite_console_sql_with_canonicals(
        "SELECT url FROM logs WHERE NOT timestamp >= '2026-09-11T20:00:00Z'",
        svc_table="svc_alpha",
        names=names,
    )
    assert "NOT (event_timestamp >= toDateTime64('2026-09-11 20:00:00.000', 3, 'UTC'))" in not_rewritten

    mixed_rewritten, _ = _rewrite_console_sql_with_canonicals(
        "SELECT url FROM logs WHERE status = '200' AND timestamp <= '2026-09-11T20:00:00Z' OR url = '/always'",
        svc_table="svc_alpha",
        names=names,
    )
    assert "AND (event_timestamp <= toDateTime64('2026-09-11 20:00:00.000', 3, 'UTC') AND (" in mixed_rewritten
    assert ") OR url = '/always'" in mixed_rewritten

    # Conservative fallbacks: expression after literal, sub-ms literal, naive T literal.
    for fallback_sql in (
        "SELECT url FROM logs WHERE timestamp >= '2026-09-11T20:00:00Z' + INTERVAL 1 SECOND",
        "SELECT url FROM logs WHERE timestamp >= '2026-09-11T20:00:00.000500Z'",
        "SELECT url FROM logs WHERE timestamp >= '2026-09-11T20:00:00'",
    ):
        fb, _ = _rewrite_console_sql_with_canonicals(fallback_sql, svc_table="svc_alpha", names=names)
        assert "toDateTime64(" not in fb
        assert hs_query.REQUEST_TIMESTAMP_SQL in fb

    # Non-request table stays untouched.
    rum, _ = _rewrite_console_sql_with_canonicals(
        "SELECT url FROM client_vitals WHERE timestamp >= '2026-09-11T20:00:00Z'",
        svc_table="svc_alpha",
        names=names,
    )
    assert "custom_fields" not in rum
    assert "toDateTime64(" not in rum


@pytest.mark.parametrize("literal", ["2026-09-11T20:00:00Z", "2026-09-11T20:00:00.100Z"])
@pytest.mark.parametrize("op", [">=", ">", "<=", "<"])
def test_console_timestamp_pushdown_matches_reference_in_clickhouse(literal: str, op: str) -> None:
    from chdb import session as chdb

    from backend.high_scale.query import _rewrite_console_sql_with_canonicals

    db = chdb.Session()
    try:
        db.query(
            "CREATE TABLE request_facts ("
            "id String, event_timestamp DateTime64(3, 'UTC'), custom_fields Map(String, String)"
            ") ENGINE = Memory"
        )
        base_ms = 1789156800000  # 2026-09-11T20:00:00.000Z
        rows = [
            ("before_sec", "2026-09-11 19:59:59.999", f"map('ts_ms','{base_ms + 250}')"),
            ("before_whole", "2026-09-11 19:59:59.000", f"map('ts_ms','{base_ms - 1}')"),
            ("s0_missing", "2026-09-11 20:00:00.000", "map()"),
            ("s0_invalid", "2026-09-11 20:00:00.000", "map('ts_ms','abc')"),
            ("s0_below", "2026-09-11 20:00:00.000", f"map('ts_ms','{base_ms - 1}')"),
            ("s0_above", "2026-09-11 20:00:00.000", f"map('ts_ms','{base_ms + 1000}')"),
            ("s0_at_0", "2026-09-11 20:00:00.000", f"map('ts_ms','{base_ms}')"),
            ("s0_at_50", "2026-09-11 20:00:00.000", f"map('ts_ms','{base_ms + 50}')"),
            ("s0_at_100", "2026-09-11 20:00:00.000", f"map('ts_ms','{base_ms + 100}')"),
            ("s0_at_101", "2026-09-11 20:00:00.000", f"map('ts_ms','{base_ms + 101}')"),
            ("s0_at_999", "2026-09-11 20:00:00.000", f"map('ts_ms','{base_ms + 999}')"),
            ("frac_50", "2026-09-11 20:00:00.050", f"map('ts_ms','{base_ms + 500}')"),
            ("frac_100", "2026-09-11 20:00:00.100", f"map('ts_ms','{base_ms + 500}')"),
            ("frac_101", "2026-09-11 20:00:00.101", f"map('ts_ms','{base_ms + 50}')"),
            ("next_whole", "2026-09-11 20:00:01.000", f"map('ts_ms','{base_ms + 1000}')"),
        ]
        values = ", ".join(f"('{rid}', '{ts}', {cf})" for rid, ts, cf in rows)
        db.query(f"INSERT INTO request_facts VALUES {values}")

        dt_norm = datetime.fromisoformat(literal.replace("Z", "+00:00")).astimezone(UTC)
        ref_lit = f"toDateTime64('{dt_norm.strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]}', 3, 'UTC')"
        ref_sql = f"SELECT id FROM request_facts WHERE {hs_query.REQUEST_TIMESTAMP_SQL} {op} {ref_lit} ORDER BY id"
        expected = [json.loads(ln)["id"] for ln in str(db.query(ref_sql, "JSONEachRow")).splitlines() if ln.strip()]

        user_sql = f"SELECT id FROM logs WHERE timestamp {op} '{literal}' ORDER BY id"
        rewritten, _ = _rewrite_console_sql_with_canonicals(
            user_sql, svc_table="svc_alpha", names={"request_facts": "request_facts"}
        )
        actual = [json.loads(ln)["id"] for ln in str(db.query(rewritten, "JSONEachRow")).splitlines() if ln.strip()]
        assert actual == expected, f"op={op} literal={literal} sql={rewritten}"

        # Verify NOT wrapping preserves exact complement semantics.
        not_ref_sql = (
            f"SELECT id FROM request_facts WHERE NOT ({hs_query.REQUEST_TIMESTAMP_SQL} {op} {ref_lit}) ORDER BY id"
        )
        not_expected = [
            json.loads(ln)["id"] for ln in str(db.query(not_ref_sql, "JSONEachRow")).splitlines() if ln.strip()
        ]
        not_rewritten, _ = _rewrite_console_sql_with_canonicals(
            f"SELECT id FROM logs WHERE NOT timestamp {op} '{literal}' ORDER BY id",
            svc_table="svc_alpha",
            names={"request_facts": "request_facts"},
        )
        not_actual = [
            json.loads(ln)["id"] for ln in str(db.query(not_rewritten, "JSONEachRow")).splitlines() if ln.strip()
        ]
        assert not_actual == not_expected, f"NOT op={op} literal={literal} sql={not_rewritten}"
    finally:
        db.close()


@pytest.mark.no_postgres
def test_table_filters_uses_key_subcolumn_and_keeps_custom_fields_lazy(tmp_path) -> None:
    from chdb import session as chdb

    from backend.high_scale.query import _rewrite_console_sql_with_canonicals, _table_filters

    scope = _table_filters("svc1", "2026-12-20T19:12:59.349Z", "2026-12-20T19:15:00.000Z", {"request_facts": "request"})
    assert scope is not None
    assert "custom_fields.key_ts_ms" in scope
    assert "ts_ms\\'" not in scope
    assert "custom_fields['ts_ms']" not in scope

    end_only_scope = _table_filters("svc1", None, "2026-12-20T19:15:00.000Z", {"request_facts": "request"})
    assert end_only_scope is not None
    assert "custom_fields.key_ts_ms" in end_only_scope
    assert "ts_ms\\'" not in end_only_scope
    assert "custom_fields['ts_ms']" not in end_only_scope

    db = chdb.Session(str(tmp_path))
    try:
        db.query(
            "CREATE TABLE high_scale_batch_publications ("
            "service_id LowCardinality(String), domain LowCardinality(String), generation String, "
            "batch_id UUID, publication_state Enum8('pending' = 1, 'visible' = 2), manifest_version UInt64"
            ") ENGINE = ReplacingMergeTree(manifest_version) ORDER BY (service_id, domain, generation, batch_id)"
        )
        db.query(
            "CREATE TABLE request_facts ("
            "service_id LowCardinality(String), event_id UUID, "
            "event_timestamp DateTime64(3, 'UTC'), "
            "publication_state Enum8('pending' = 1, 'visible' = 2), "
            "batch_id UUID, url String, custom_fields Map(String, String)"
            ") ENGINE = MergeTree() "
            "PARTITION BY toYYYYMMDD(event_timestamp) "
            "ORDER BY (service_id, toStartOfHour(event_timestamp), event_timestamp) "
            "SETTINGS index_granularity = 8192, "
            "map_serialization_version = 'with_buckets', "
            "map_serialization_version_for_zero_level_parts = 'with_buckets', "
            "map_buckets_strategy = 'constant', max_buckets_in_map = 64, map_buckets_min_avg_size = 0"
        )
        db.query(
            "INSERT INTO high_scale_batch_publications VALUES "
            "('svc1', 'request', '1', '00000000-0000-0000-0000-000000000001', 'visible', 1)"
        )
        base_ms = 1797793979000  # 2026-12-20T19:12:59.000Z
        edge_rows = [
            ("before_348", "2026-12-20 19:12:59.000", f"map('ts_ms','{base_ms + 348}')"),
            ("at_349", "2026-12-20 19:12:59.000", f"map('ts_ms','{base_ms + 349}')"),
            ("missing_ts", "2026-12-20 19:12:59.000", "map('status','200')"),
            ("invalid_ts", "2026-12-20 19:12:59.000", "map('ts_ms','abc')"),
            ("below_range", "2026-12-20 19:12:59.000", f"map('ts_ms','{base_ms - 1}')"),
            ("above_range", "2026-12-20 19:12:59.000", f"map('ts_ms','{base_ms + 1000}')"),
            ("frac_348", "2026-12-20 19:12:59.348", f"map('ts_ms','{base_ms + 900}')"),
            ("frac_349", "2026-12-20 19:12:59.349", f"map('ts_ms','{base_ms + 100}')"),
            ("end_at_000", "2026-12-20 19:15:00.000", f"map('ts_ms','{base_ms + 121000}')"),
            ("end_at_001", "2026-12-20 19:15:00.000", f"map('ts_ms','{base_ms + 121001}')"),
        ]
        values = ", ".join(
            f"('svc1', generateUUIDv4(), '{ts}', 'visible', '00000000-0000-0000-0000-000000000001', '{u}', {m})"
            for u, ts, m in edge_rows
        )
        db.query(f"INSERT INTO request_facts VALUES {values}")
        db.query(
            "INSERT INTO request_facts "
            "SELECT 'svc1', generateUUIDv4(), "
            "toDateTime64('2026-12-20 19:13:00.000', 3, 'UTC') + toIntervalSecond(number % 60), "
            "'visible', toUUID('00000000-0000-0000-0000-000000000001'), "
            "concat('/p/', toString(number)), "
            "map('ts_ms', toString(1797793980000 + (number % 60) * 1000), 'status', '200') "
            "FROM numbers(24576)"
        )
        db.query("OPTIMIZE TABLE request_facts FINAL")

        # Verify exact row parity on the edge rows against reference REQUEST_TIMESTAMP_SQL.
        start_lit = "toDateTime64('2026-12-20 19:12:59.349', 3, 'UTC')"
        end_lit = "toDateTime64('2026-12-20 19:15:00.000', 3, 'UTC')"
        ref_sql = (
            f"SELECT url FROM request_facts WHERE url NOT LIKE '/p/%' "
            f"AND {hs_query.REQUEST_TIMESTAMP_SQL} >= {start_lit} "
            f"AND {hs_query.REQUEST_TIMESTAMP_SQL} <= {end_lit} ORDER BY url"
        )
        expected = [json.loads(ln)["url"] for ln in str(db.query(ref_sql, "JSONEachRow")).splitlines() if ln.strip()]

        user_sql = "SELECT * FROM logs WHERE timestamp >= '2026-12-20T19:12:59.349Z' ORDER BY timestamp DESC LIMIT 100"
        rewritten, _ = _rewrite_console_sql_with_canonicals(
            user_sql, svc_table="svc1", names={"request_facts": "request_facts"}
        )
        parity_sql = "SELECT url FROM request_facts WHERE url NOT LIKE '/p/%' ORDER BY url"
        actual = [
            json.loads(ln)["url"]
            for ln in str(
                db.query(
                    f"{parity_sql} SETTINGS additional_table_filters = {scope}",
                    "JSONEachRow",
                )
            ).splitlines()
            if ln.strip()
        ]
        assert actual == expected
        assert actual == ["at_349", "end_at_000", "frac_349"]

        # Verify EXPLAIN keeps custom_fields in LazilyReadFromMergeTree for both sub-second and whole-second queries.
        for label, inner_sql, atf in (
            ("subsec", rewritten, scope),
            (
                "whole",
                "SELECT * FROM request_facts WHERE event_timestamp >= toDateTime64('2026-12-20 19:12:59.000', 3, 'UTC') ORDER BY event_timestamp DESC LIMIT 100",
                end_only_scope,
            ),
        ):
            explain = str(
                db.query(
                    f"EXPLAIN SELECT * FROM ({inner_sql}) LIMIT 100 "
                    f"SETTINGS optimize_read_in_order = 1, additional_table_filters = {atf}",
                    "TabSeparated",
                )
            )
            lazy_line = next((ln for ln in explain.splitlines() if "Lazily read columns:" in ln), "")
            assert "custom_fields" in lazy_line, f"{label} eagerly read custom_fields:\n{explain}"
    finally:
        db.close()


@pytest.mark.no_postgres
def test_table_filters_uses_cf_ts_ms_when_ready_and_falls_back_safely(tmp_path) -> None:
    from chdb import session as chdb

    from backend.high_scale.query import _table_filters

    start_iso = "2026-12-20T19:12:59.349Z"
    end_iso = "2026-12-20T19:15:00.500Z"
    base_ms = 1797793979000  # 2026-12-20T19:12:59.000Z
    end_ms = 1797794100000  # 2026-12-20T19:15:00.000Z

    def _run_chdb(db: Any, sql: str, settings: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        scope = (settings or {}).get("additional_table_filters")
        run_sql = f"{sql} SETTINGS additional_table_filters = {scope}" if scope else sql
        raw = str(db.query(run_sql, "JSONEachRow"))
        return [json.loads(ln) for ln in raw.splitlines() if ln.strip()]

    class _ChdbClient:
        def __init__(self, db: Any, ready_keys: frozenset[str]) -> None:
            self._db = db
            self._ready_keys = ready_keys
            self._table_filters_verified = True
            self.last_settings: dict[str, Any] = {}

        def _ready_materialized_cf_keys(self) -> frozenset[str]:
            return self._ready_keys

        def execute(
            self,
            sql: str,
            params: dict[str, Any] | None = None,
            *,
            settings: dict[str, Any] | None = None,
            rewrite_cf: bool = True,
        ) -> list[dict[str, Any]]:
            self.last_settings = dict(settings or {})
            return _run_chdb(self._db, sql, settings)

    # Ready _cf_ts_ms: filters both direct-CF and legacy rows accurately while keeping custom_fields lazy.
    db_cf = chdb.Session(str(tmp_path / "with_cf"))
    try:
        db_cf.query(
            "CREATE TABLE high_scale_batch_publications ("
            "service_id LowCardinality(String), domain LowCardinality(String), generation String, "
            "batch_id UUID, publication_state Enum8('pending' = 1, 'visible' = 2), manifest_version UInt64"
            ") ENGINE = ReplacingMergeTree(manifest_version) ORDER BY (service_id, domain, generation, batch_id)"
        )
        db_cf.query(
            "CREATE TABLE request_facts ("
            "service_id LowCardinality(String), event_id UUID, "
            "event_timestamp DateTime64(3, 'UTC'), "
            "publication_state Enum8('pending' = 1, 'visible' = 2), "
            "batch_id UUID, url String, custom_fields Map(String, String), `_cf_ts_ms` String DEFAULT ''"
            ") ENGINE = MergeTree() "
            "PARTITION BY toYYYYMMDD(event_timestamp) "
            "ORDER BY (service_id, toStartOfHour(event_timestamp), event_timestamp) "
            "SETTINGS index_granularity = 8192, "
            "map_serialization_version = 'with_buckets', "
            "map_serialization_version_for_zero_level_parts = 'with_buckets', "
            "map_buckets_strategy = 'constant', max_buckets_in_map = 64, map_buckets_min_avg_size = 0"
        )
        db_cf.query(
            "INSERT INTO high_scale_batch_publications VALUES "
            "('svc1', 'request', '1', '00000000-0000-0000-0000-000000000001', 'visible', 1)"
        )
        rows = [
            # Direct-CF rows (ts_ms popped out of custom_fields).
            ("cf_before_348", "2026-12-20 19:12:59.000", "map('status','200')", str(base_ms + 348)),
            ("cf_at_349", "2026-12-20 19:12:59.000", "map('status','200')", str(base_ms + 349)),
            ("cf_after_900", "2026-12-20 19:12:59.000", "map('status','200')", str(base_ms + 900)),
            ("cf_invalid", "2026-12-20 19:12:59.000", "map('status','200')", "abc"),
            ("cf_invalid_over_leg", "2026-12-20 19:12:59.000", f"map('ts_ms','{base_ms + 349}')", "abc"),
            ("cf_below", "2026-12-20 19:12:59.000", "map('status','200')", str(base_ms - 1)),
            ("cf_above", "2026-12-20 19:12:59.000", "map('status','200')", str(base_ms + 1000)),
            ("cf_frac_348", "2026-12-20 19:12:59.348", "map('status','200')", str(base_ms + 900)),
            ("cf_frac_349", "2026-12-20 19:12:59.349", "map('status','200')", str(base_ms + 100)),
            ("cf_end_500", "2026-12-20 19:15:00.000", "map('status','200')", str(end_ms + 500)),
            ("cf_end_501", "2026-12-20 19:15:00.000", "map('status','200')", str(end_ms + 501)),
            ("cf_end_invalid", "2026-12-20 19:15:00.000", "map('status','200')", "bad"),
            # Legacy rows (_cf_ts_ms is empty, ts_ms stored in custom_fields).
            ("leg_before_348", "2026-12-20 19:12:59.000", f"map('ts_ms','{base_ms + 348}')", ""),
            ("leg_at_349", "2026-12-20 19:12:59.000", f"map('ts_ms','{base_ms + 349}')", ""),
            ("leg_empty", "2026-12-20 19:12:59.000", "map('ts_ms','')", ""),
            ("leg_missing", "2026-12-20 19:12:59.000", "map('status','200')", ""),
            ("leg_invalid", "2026-12-20 19:12:59.000", "map('ts_ms','abc')", ""),
            ("leg_end_500", "2026-12-20 19:15:00.000", f"map('ts_ms','{end_ms + 500}')", ""),
            ("leg_end_501", "2026-12-20 19:15:00.000", f"map('ts_ms','{end_ms + 501}')", ""),
        ]
        values = ", ".join(
            f"('svc1', generateUUIDv4(), '{ts}', 'visible', '00000000-0000-0000-0000-000000000001', '{u}', {m}, '{cf}')"
            for u, ts, m, cf in rows
        )
        db_cf.query(f"INSERT INTO request_facts VALUES {values}")
        db_cf.query(
            "INSERT INTO request_facts "
            "SELECT 'svc1', generateUUIDv4(), "
            "toDateTime64('2026-12-20 19:13:00.000', 3, 'UTC') + toIntervalSecond(number % 60), "
            "'visible', toUUID('00000000-0000-0000-0000-000000000001'), "
            "concat('/p/', toString(number)), map('status', '200'), "
            "toString(1797793980000 + (number % 60) * 1000) "
            "FROM numbers(24576)"
        )
        db_cf.query("OPTIMIZE TABLE request_facts FINAL")

        cf_client = _ChdbClient(db_cf, frozenset({"ts_ms"}))
        res = hs_query.query_endpoint(
            SimpleNamespace(service_id="svc1", client=cf_client),
            DashboardQueryRequest(sql="SELECT url FROM logs WHERE url NOT LIKE '/p/%' ORDER BY url", max_rows=100),
            start_iso,
            end_iso,
            mask_ips=False,
        )
        atf = cf_client.last_settings["additional_table_filters"]
        assert [row["url"] for row in res["data"]] == [
            "cf_after_900",
            "cf_at_349",
            "cf_end_500",
            "cf_end_invalid",
            "cf_frac_349",
            "leg_at_349",
            "leg_end_500",
        ]
        assert "_cf_ts_ms" in atf
        assert "custom_fields.key_ts_ms" in atf
        assert "custom_fields['ts_ms']" not in atf

        explain = str(
            db_cf.query(
                "EXPLAIN SELECT * FROM (SELECT * FROM request_facts "
                "WHERE event_timestamp >= toDateTime64('2026-12-20 19:12:59.000', 3, 'UTC') "
                "ORDER BY event_timestamp DESC LIMIT 100) LIMIT 100 "
                f"SETTINGS optimize_read_in_order = 1, additional_table_filters = {atf}",
                "TabSeparated",
            )
        )
        lazy_line = next((ln for ln in explain.splitlines() if "Lazily read columns:" in ln), "")
        assert "custom_fields" in lazy_line, f"cf_ts_ms filter eagerly read custom_fields:\n{explain}"

        # Analyst views (scoped_by_view=True) never expose _cf_* columns, even when _cf_ts_ms is ready.
        view_scope = _table_filters(
            "svc1",
            start_iso,
            end_iso,
            {"request_facts": "request"},
            scoped_by_view=True,
            use_cf_ts_ms=True,
        )
        assert view_scope is not None
        assert "_cf_ts_ms" not in view_scope
        assert "custom_fields.key_ts_ms" in view_scope
    finally:
        db_cf.close()

    # When _cf_ts_ms is NOT ready (e.g. only another _cf_* key is ready), fall back cleanly without referencing it.
    db_legacy = chdb.Session(str(tmp_path / "legacy_only"))
    try:
        db_legacy.query(
            "CREATE TABLE high_scale_batch_publications ("
            "service_id LowCardinality(String), domain LowCardinality(String), generation String, "
            "batch_id UUID, publication_state Enum8('pending' = 1, 'visible' = 2), manifest_version UInt64"
            ") ENGINE = ReplacingMergeTree(manifest_version) ORDER BY (service_id, domain, generation, batch_id)"
        )
        db_legacy.query(
            "CREATE TABLE request_facts ("
            "service_id LowCardinality(String), event_id UUID, "
            "event_timestamp DateTime64(3, 'UTC'), "
            "publication_state Enum8('pending' = 1, 'visible' = 2), "
            "batch_id UUID, url String, custom_fields Map(String, String)"
            ") ENGINE = MergeTree() ORDER BY (service_id, toStartOfHour(event_timestamp), event_timestamp)"
        )
        db_legacy.query(
            "INSERT INTO high_scale_batch_publications VALUES "
            "('svc1', 'request', '1', '00000000-0000-0000-0000-000000000001', 'visible', 1)"
        )
        db_legacy.query(
            "INSERT INTO request_facts VALUES "
            f"('svc1', generateUUIDv4(), '2026-12-20 19:12:59.000', 'visible', '00000000-0000-0000-0000-000000000001', 'leg_before', map('ts_ms','{base_ms + 348}')), "
            f"('svc1', generateUUIDv4(), '2026-12-20 19:12:59.000', 'visible', '00000000-0000-0000-0000-000000000001', 'leg_at_349', map('ts_ms','{base_ms + 349}')), "
            f"('svc1', generateUUIDv4(), '2026-12-20 19:15:00.000', 'visible', '00000000-0000-0000-0000-000000000001', 'leg_end_500', map('ts_ms','{end_ms + 500}')), "
            f"('svc1', generateUUIDv4(), '2026-12-20 19:15:00.000', 'visible', '00000000-0000-0000-0000-000000000001', 'leg_end_501', map('ts_ms','{end_ms + 501}'))"
        )
        leg_client = _ChdbClient(db_legacy, frozenset({"pop"}))
        leg_res = hs_query.query_endpoint(
            SimpleNamespace(service_id="svc1", client=leg_client),
            DashboardQueryRequest(sql="SELECT url FROM logs ORDER BY url", max_rows=100),
            start_iso,
            end_iso,
            mask_ips=False,
        )
        leg_atf = leg_client.last_settings["additional_table_filters"]
        assert "_cf_ts_ms" not in leg_atf
        assert "custom_fields.key_ts_ms" in leg_atf
        assert [row["url"] for row in leg_res["data"]] == ["leg_at_349", "leg_end_500"]
    finally:
        db_legacy.close()


@pytest.mark.no_postgres
def test_order_by_timestamp_desc_rewrites_to_in_reverse_order_with_guards() -> None:
    from backend.core.sql_validator import validate_user_sql
    from backend.high_scale.query import _rewrite_console_sql_with_canonicals

    names = {
        "request_facts": "request_facts",
        "rum_vitals_facts": "rum_vitals_facts",
        "rum_error_facts": "rum_error_facts",
    }
    allowed = frozenset(names.values())

    positive_cases = [
        (
            "SELECT url FROM logs ORDER BY timestamp DESC LIMIT 100",
            "ORDER BY toStartOfHour(event_timestamp) DESC, event_timestamp DESC LIMIT 100",
        ),
        (
            "SELECT q.url FROM logs AS q ORDER BY q.timestamp DESC LIMIT 100",
            "ORDER BY toStartOfHour(q.event_timestamp) DESC, q.event_timestamp DESC LIMIT 100",
        ),
        (
            "SELECT url FROM request_facts ORDER BY event_timestamp DESC LIMIT 100",
            "ORDER BY toStartOfHour(event_timestamp) DESC, event_timestamp DESC LIMIT 100",
        ),
        (
            "SELECT q.url FROM request_facts AS q ORDER BY q.event_timestamp DESC LIMIT 100",
            "ORDER BY toStartOfHour(q.event_timestamp) DESC, q.event_timestamp DESC LIMIT 100",
        ),
        (
            "SELECT url FROM logs ORDER BY timestamp DESC NULLS LAST LIMIT 100",
            "ORDER BY toStartOfHour(event_timestamp) DESC NULLS LAST, event_timestamp DESC NULLS LAST LIMIT 100",
        ),
        (
            "SELECT url FROM logs ORDER BY timestamp DESC, url ASC LIMIT 100",
            "ORDER BY toStartOfHour(event_timestamp) DESC, event_timestamp DESC, url ASC LIMIT 100",
        ),
        (
            "SELECT logs.url FROM logs ORDER BY logs.timestamp DESC LIMIT 100",
            "ORDER BY toStartOfHour(request_facts.event_timestamp) DESC, request_facts.event_timestamp DESC LIMIT 100",
        ),
        (
            "SELECT r.timestamp AS timestamp, r.url FROM logs AS r ORDER BY r.timestamp DESC LIMIT 10",
            "ORDER BY toStartOfHour(r.event_timestamp) DESC, r.event_timestamp DESC LIMIT 10",
        ),
    ]
    for raw, expected_clause in positive_cases:
        rewritten, _ = _rewrite_console_sql_with_canonicals(raw, svc_table="svc_alpha", names=names)
        assert expected_clause in rewritten, f"raw={raw} rewritten={rewritten}"
        validate_user_sql(rewritten, session_id="s", service_id="svc", allowed_tables=allowed, case_sensitive_ctes=True)
        # Idempotent when re-run on already rewritten SQL.
        twice, _ = _rewrite_console_sql_with_canonicals(rewritten, svc_table="svc_alpha", names=names)
        assert twice == rewritten, f"not idempotent: {rewritten} -> {twice}"

    # UNION ALL rewrites only the single-domain request branch.
    union_sql = (
        "(SELECT url, timestamp FROM logs ORDER BY timestamp DESC LIMIT 50) "
        "UNION ALL "
        "(SELECT url, timestamp FROM client_vitals ORDER BY timestamp DESC LIMIT 50)"
    )
    union_rw, _ = _rewrite_console_sql_with_canonicals(union_sql, svc_table="svc_alpha", names=names)
    assert union_rw.count("toStartOfHour(") == 1, union_rw
    assert "ORDER BY toStartOfHour(event_timestamp) DESC, event_timestamp DESC LIMIT 50" in union_rw
    assert "rum_vitals_facts ORDER BY event_timestamp DESC LIMIT 50" in union_rw

    guard_cases = [
        "SELECT url FROM client_vitals ORDER BY timestamp DESC LIMIT 100",
        "SELECT url FROM client_errors ORDER BY timestamp DESC LIMIT 100",
        "SELECT r.url FROM logs AS r JOIN client_vitals AS v ON r.url = v.url ORDER BY r.timestamp DESC LIMIT 100",
        "WITH c AS (SELECT url, timestamp FROM logs) SELECT * FROM c ORDER BY timestamp DESC LIMIT 100",
        "SELECT * FROM (SELECT url, timestamp FROM logs) AS sub ORDER BY sub.timestamp DESC LIMIT 100",
        "SELECT url FROM logs ORDER BY toStartOfHour(event_timestamp) DESC, event_timestamp DESC LIMIT 100",
        "SELECT url FROM logs ORDER BY url, timestamp DESC LIMIT 100",
        "SELECT url FROM logs ORDER BY timestamp ASC LIMIT 100",
        "SELECT url FROM logs ORDER BY timestamp LIMIT 100",
        "SELECT url FROM logs ORDER BY timestamp DESC WITH FILL LIMIT 100",
        "SELECT toStartOfMinute(timestamp) AS timestamp, count() FROM logs GROUP BY timestamp ORDER BY timestamp DESC",
        "SELECT formatDateTime(timestamp, '%H:%M') AS timestamp FROM logs ORDER BY timestamp DESC LIMIT 10",
        "SELECT url, count() OVER (ORDER BY timestamp DESC RANGE BETWEEN CURRENT ROW AND UNBOUNDED FOLLOWING) FROM logs LIMIT 10",
    ]
    for raw in guard_cases:
        rewritten, _ = _rewrite_console_sql_with_canonicals(raw, svc_table="svc_alpha", names=names)
        expected_count = 1 if "toStartOfHour(" in raw else 0
        assert rewritten.count("toStartOfHour(") == expected_count, f"guard failed for raw={raw} rewritten={rewritten}"


@pytest.mark.no_postgres
def test_order_by_timestamp_desc_in_reverse_order_chdb_parity(tmp_path) -> None:
    from chdb import session as chdb

    from backend.core.sql_validator import validate_user_sql
    from backend.high_scale.query import _rewrite_console_sql_with_canonicals

    db = chdb.Session(str(tmp_path))
    try:
        db.query(
            "CREATE TABLE request_facts ("
            "service_id LowCardinality(String), event_id UUID, "
            "event_timestamp DateTime64(3, 'UTC'), "
            "url String, custom_fields Map(String, String)"
            ") ENGINE = MergeTree() "
            "PARTITION BY toYYYYMMDD(event_timestamp) "
            "ORDER BY (service_id, toStartOfHour(event_timestamp), event_timestamp) "
            "SETTINGS index_granularity = 128"
        )
        # Insert 3 separate parts spanning 3 hours (including hour-boundary rows).
        for hour_idx, base_ts in enumerate(
            ("2026-12-20 17:00:00.000", "2026-12-20 18:00:00.000", "2026-12-20 19:00:00.000")
        ):
            db.query(
                "INSERT INTO request_facts "
                "SELECT 'svc1', generateUUIDv4(), "
                f"toDateTime64('{base_ts}', 3, 'UTC') + toIntervalSecond(number * 2), "
                f"concat('/h{hour_idx}/', toString(number)), map('k', 'v') "
                "FROM numbers(1800)"
            )
        # Duplicate timestamp right on the last second to verify deterministic tie parity.
        db.query(
            "INSERT INTO request_facts VALUES "
            "('svc1', generateUUIDv4(), '2026-12-20 19:59:58.000', '/tie/a', map('k', 'v')), "
            "('svc1', generateUUIDv4(), '2026-12-20 19:59:58.000', '/tie/b', map('k', 'v'))"
        )

        # Baseline raw ORDER BY event_timestamp DESC uses Default read type.
        base_explain = str(
            db.query(
                "EXPLAIN SELECT url, event_timestamp FROM request_facts WHERE service_id = 'svc1' "
                "ORDER BY event_timestamp DESC LIMIT 100 SETTINGS optimize_read_in_order = 1",
                "TabSeparated",
            )
        )
        assert "Read type: Default" in base_explain, base_explain

        for user_sql in (
            "SELECT url, timestamp FROM logs ORDER BY timestamp DESC, url ASC LIMIT 2000",
            "SELECT q.url, q.timestamp FROM logs AS q ORDER BY q.timestamp DESC, q.url ASC LIMIT 2000",
        ):
            rewritten, _ = _rewrite_console_sql_with_canonicals(
                user_sql, svc_table="svc1", names={"request_facts": "request_facts"}
            )
            assert "toStartOfHour(" in rewritten
            validate_user_sql(
                rewritten,
                session_id="s",
                service_id="svc1",
                allowed_tables=frozenset({"request_facts"}),
                case_sensitive_ctes=True,
            )
            atf = "{'request_facts': 'service_id = \\'svc1\\''}"
            explain = str(
                db.query(
                    f"EXPLAIN {rewritten} SETTINGS optimize_read_in_order = 1, additional_table_filters = {atf}",
                    "TabSeparated",
                )
            )
            assert "Read type: InReverseOrder" in explain, f"sql={rewritten}\n{explain}"

            actual = [
                (json.loads(ln)["url"], json.loads(ln)["timestamp"])
                for ln in str(
                    db.query(
                        f"{rewritten} SETTINGS optimize_read_in_order = 1, additional_table_filters = {atf}",
                        "JSONEachRow",
                    )
                ).splitlines()
                if ln.strip()
            ]
            expected = [
                (json.loads(ln)["url"], json.loads(ln)["timestamp"])
                for ln in str(
                    db.query(
                        f"SELECT url, {hs_query.REQUEST_TIMESTAMP_SQL} AS timestamp FROM request_facts "
                        "WHERE service_id = 'svc1' ORDER BY event_timestamp DESC, url ASC LIMIT 2000",
                        "JSONEachRow",
                    )
                ).splitlines()
                if ln.strip()
            ]
            assert len(actual) == 2000
            assert actual == expected
    finally:
        db.close()


def test_admin_query_promoted_cf_merge_and_fallback_in_clickhouse(tmp_path) -> None:
    from chdb import session as chdb

    from backend.high_scale.postgres_control import console_access

    db = chdb.Session(str(tmp_path))
    try:
        db.query(
            "CREATE TABLE request_facts ("
            "service_id String, event_timestamp DateTime64(3, 'UTC'), url String, client_ip String, "
            "custom_fields Map(String, String), cmcd Map(String, String), "
            "`_cf_status` LowCardinality(String) DEFAULT '', `_cf_method` LowCardinality(String) DEFAULT '', "
            "`_cf_pop` LowCardinality(String) DEFAULT '', `_cf_cache` LowCardinality(String) DEFAULT '', "
            "`_cf_ts_ms` String DEFAULT '', `_cf_oip` LowCardinality(String) DEFAULT '', "
            "`_cf_cid` LowCardinality(String) DEFAULT '', "
            "batch_id UUID, publication_state String) ENGINE=MergeTree ORDER BY (service_id, event_timestamp)"
        )
        db.query(
            "CREATE TABLE high_scale_batch_publications "
            "(service_id String, domain String, generation String, batch_id UUID, "
            "publication_state String, manifest_version UInt64) "
            "ENGINE=ReplacingMergeTree(manifest_version) ORDER BY (service_id, domain, generation, batch_id)"
        )
        db.query(
            "INSERT INTO high_scale_batch_publications VALUES "
            "('svc','request','1','00000000-0000-0000-0000-000000000001','visible',1)"
        )
        db.query(
            "INSERT INTO request_facts VALUES "
            "('svc','2026-11-19 00:00:00.000','/new','198.51.100.10',map('lt_run','r1','lt_req','q1'),map(),"
            "'200','GET','DEN','HIT','1795046400250','203.0.113.9','SECRET_CID_1',"
            "'00000000-0000-0000-0000-000000000001','visible'),"
            "('svc','2026-11-19 00:00:01.000','/legacy','198.51.100.11',"
            "map('lt_run','r1','lt_req','q2','status','404','method','POST','pop','SJC','cache','MISS'),map(),"
            "'','','','','','','',"
            "'00000000-0000-0000-0000-000000000001','visible'),"
            "('svc','2026-11-19 00:00:02.000','/mixed','198.51.100.12',"
            "map('lt_run','r1','lt_req','q3','pop','LAX'),map(),"
            "'201','PUT','','PASS','','','',"
            "'00000000-0000-0000-0000-000000000001','visible'),"
            "('svc','2026-11-19 00:00:03.000','/empty','198.51.100.13',map('lt_run','r1','lt_req','q4'),map(),"
            "'','','','','','','',"
            "'00000000-0000-0000-0000-000000000001','visible')"
        )
        promoted_cols = [
            ("_cf_status", "status"),
            ("_cf_method", "method"),
            ("_cf_pop", "pop"),
            ("_cf_cache", "cache"),
            ("_cf_ts_ms", "ts_ms"),
            ("_cf_oip", "oip"),
            ("_cf_cid", "cid"),
        ]
        view_cols = [
            ("service_id", "String"),
            ("event_timestamp", "DateTime64(3, 'UTC')"),
            ("url", "String"),
            ("client_ip", "String"),
            ("custom_fields", "Map(String, String)"),
            ("cmcd", "Map(String, String)"),
        ]
        current_db = str(db.query("SELECT currentDatabase()", "TSV")).strip()
        db.query(
            "CREATE VIEW fla_cv_masked AS "
            + console_access._view_select(
                current_db, "request_facts", view_cols, "svc", masked=True, promoted_cf_cols=promoted_cols
            )
        )

        class _PromotedChdbClient:
            _table_filters_verified = True

            def __init__(self, ready: frozenset[str]) -> None:
                self._ready = ready
                self.queries: list[str] = []

            def _ready_materialized_cf_keys(self) -> frozenset[str]:
                return self._ready

            def execute(self, query, params=None, settings=None, rewrite_cf=True):
                self.queries.append(query)
                scope = (settings or {}).get("additional_table_filters")
                run_sql = f"{query} SETTINGS additional_table_filters = {scope}" if scope else query
                raw = str(db.query(run_sql, "JSONEachRow"))
                return [json.loads(line) for line in raw.splitlines() if line.strip()]

        all_ready = frozenset({"status", "method", "pop", "cache", "ts_ms", "oip", "cid"})
        client = _PromotedChdbClient(all_ready)
        svc = SimpleNamespace(service_id="svc", client=client)

        direct = hs_query.query_endpoint(
            svc,
            DashboardQueryRequest(
                sql=(
                    "SELECT url, custom_fields['status'], custom_fields['method'], "
                    "custom_fields['pop'], custom_fields['cache'], custom_fields['lt_run'] "
                    "FROM logs ORDER BY url"
                ),
                max_rows=10,
            ),
            "2026-11-19T00:00:00Z",
            "2026-11-19T01:00:00Z",
            mask_ips=False,
            tables=None,
        )
        assert direct["columns"] == ["url", "status", "method", "pop", "cache", "lt_run"]
        assert direct["data"] == [
            {"url": "/empty", "status": "", "method": "", "pop": "", "cache": "", "lt_run": "r1"},
            {"url": "/legacy", "status": "404", "method": "POST", "pop": "SJC", "cache": "MISS", "lt_run": "r1"},
            {"url": "/mixed", "status": "201", "method": "PUT", "pop": "LAX", "cache": "PASS", "lt_run": "r1"},
            {"url": "/new", "status": "200", "method": "GET", "pop": "DEN", "cache": "HIT", "lt_run": "r1"},
        ]
        assert "mapUpdate(" not in client.queries[-1]

        reconcile = hs_query.query_endpoint(
            svc,
            DashboardQueryRequest(
                sql=(
                    "SELECT custom_fields['lt_run'] AS lt_run, count() AS lt_n, "
                    "min(custom_fields['status']) AS lt_smin, max(custom_fields['status']) AS lt_smax, "
                    "min(custom_fields['pop']) AS lt_pop FROM logs "
                    "WHERE custom_fields['lt_run'] = 'r1' AND custom_fields['status'] != '' "
                    "AND timestamp >= '2026-11-19T00:00:00Z' GROUP BY lt_run"
                ),
                max_rows=10,
            ),
            "2026-11-19T00:00:00Z",
            "2026-11-19T01:00:00Z",
            mask_ips=False,
            tables=None,
        )
        assert reconcile["data"] == [{"lt_run": "r1", "lt_n": 3, "lt_smin": "200", "lt_smax": "404", "lt_pop": "DEN"}]

        has_res = hs_query.query_endpoint(
            svc,
            DashboardQueryRequest(
                sql="SELECT url, mapContains(custom_fields, 'status') AS has_st FROM logs ORDER BY url",
                max_rows=10,
            ),
            "2026-11-19T00:00:00Z",
            "2026-11-19T01:00:00Z",
            mask_ips=False,
            tables=None,
        )
        assert has_res["data"] == [
            {"url": "/empty", "has_st": 0},
            {"url": "/legacy", "has_st": 1},
            {"url": "/mixed", "has_st": 1},
            {"url": "/new", "has_st": 1},
        ]

        has_keys_res = hs_query.query_endpoint(
            svc,
            DashboardQueryRequest(
                sql="SELECT url, has(mapKeys(custom_fields), 'pop') AS has_pop FROM logs ORDER BY url",
                max_rows=10,
            ),
            "2026-11-19T00:00:00Z",
            "2026-11-19T01:00:00Z",
            mask_ips=False,
            tables=None,
        )
        assert has_keys_res["data"] == [
            {"url": "/empty", "has_pop": 0},
            {"url": "/legacy", "has_pop": 1},
            {"url": "/mixed", "has_pop": 1},
            {"url": "/new", "has_pop": 1},
        ]

        ae_res = hs_query.query_endpoint(
            svc,
            DashboardQueryRequest(
                sql="SELECT url, arrayElement(custom_fields, 'status') AS st FROM logs WHERE url IN ('/new', '/legacy') ORDER BY url",
                max_rows=10,
            ),
            "2026-11-19T00:00:00Z",
            "2026-11-19T01:00:00Z",
            mask_ips=False,
            tables=None,
        )
        assert ae_res["data"] == [{"url": "/legacy", "st": "404"}, {"url": "/new", "st": "200"}]

        ts_res = hs_query.query_endpoint(
            svc,
            DashboardQueryRequest(
                sql="SELECT url, timestamp FROM logs WHERE url = '/new'",
                max_rows=10,
            ),
            "2026-11-19T00:00:00Z",
            "2026-11-19T01:00:00Z",
            mask_ips=False,
            tables=None,
        )
        assert ts_res["data"] == [{"url": "/new", "timestamp": "2026-11-19 00:00:00.250"}]

        raw_cf = hs_query.query_endpoint(
            svc,
            DashboardQueryRequest(
                sql="SELECT url, custom_fields FROM logs WHERE url IN ('/new', '/legacy') ORDER BY url", max_rows=10
            ),
            "2026-11-19T00:00:00Z",
            "2026-11-19T01:00:00Z",
            mask_ips=False,
            tables=None,
        )
        assert raw_cf["data"][0]["custom_fields"]["status"] == "404"
        assert raw_cf["data"][0]["custom_fields"]["pop"] == "SJC"
        assert raw_cf["data"][1]["custom_fields"]["status"] == "200"
        assert raw_cf["data"][1]["custom_fields"]["pop"] == "DEN"
        assert raw_cf["data"][1]["custom_fields"]["lt_run"] == "r1"

        star_res = hs_query.query_endpoint(
            svc,
            DashboardQueryRequest(sql="SELECT * FROM logs LIMIT 10", max_rows=10),
            "2026-11-19T00:00:00Z",
            "2026-11-19T01:00:00Z",
            mask_ips=False,
            tables=None,
        )
        by_url = {row["url"]: row for row in star_res["data"]}
        assert by_url["/new"]["status"] == 200
        assert by_url["/new"]["pop"] == "DEN"
        assert by_url["/new"]["custom_fields"]["method"] == "GET"
        assert by_url["/legacy"]["status"] == 404
        assert all(not k.startswith("_cf_") for row in star_res["data"] for k in row)

        nested_star = hs_query.query_endpoint(
            svc,
            DashboardQueryRequest(sql="SELECT * FROM (SELECT * FROM logs) LIMIT 10", max_rows=10),
            "2026-11-19T00:00:00Z",
            "2026-11-19T01:00:00Z",
            mask_ips=False,
            tables=None,
        )
        assert all(not k.startswith("_cf_") for k in nested_star["columns"])
        assert all(not k.startswith("_cf_") for row in nested_star["data"] for k in row)

        aliased = hs_query.query_endpoint(
            svc,
            DashboardQueryRequest(
                sql="SELECT r.url, r.custom_fields['status'] AS st FROM logs AS r WHERE r.custom_fields['pop'] = 'DEN'",
                max_rows=10,
            ),
            "2026-11-19T00:00:00Z",
            "2026-11-19T01:00:00Z",
            mask_ips=False,
            tables=None,
        )
        assert aliased["data"] == [{"url": "/new", "st": "200"}]

        cte_cf = hs_query.query_endpoint(
            svc,
            DashboardQueryRequest(
                sql="WITH q AS (SELECT url, custom_fields FROM logs) SELECT q.url, q.custom_fields['status'] AS st FROM q WHERE q.custom_fields['pop'] = 'DEN'",
                max_rows=10,
            ),
            "2026-11-19T00:00:00Z",
            "2026-11-19T01:00:00Z",
            mask_ips=False,
            tables=None,
        )
        assert cte_cf["data"] == [{"url": "/new", "st": "200"}]

        cte_star = hs_query.query_endpoint(
            svc,
            DashboardQueryRequest(
                sql="WITH q AS (SELECT * FROM logs) SELECT q.url, q.pop FROM q WHERE q.status = 200 ORDER BY q.url",
                max_rows=10,
            ),
            "2026-11-19T00:00:00Z",
            "2026-11-19T01:00:00Z",
            mask_ips=False,
            tables=None,
        )
        assert cte_star["data"] == [{"url": "/new", "pop": "DEN"}]

        masked_admin = hs_query.query_endpoint(
            svc,
            DashboardQueryRequest(
                sql="SELECT custom_fields['oip'], custom_fields['cid'], custom_fields['status'] FROM logs WHERE url = '/new'",
                max_rows=10,
            ),
            "2026-11-19T00:00:00Z",
            "2026-11-19T01:00:00Z",
            mask_ips=True,
            tables=None,
        )
        assert masked_admin["columns"] == ["oip", "cid", "status"]
        assert masked_admin["data"] == [{"oip": "[redacted]", "cid": "[redacted]", "status": "200"}]

        lit_res = hs_query.query_endpoint(
            svc,
            DashboardQueryRequest(
                sql="SELECT 'custom_fields[''status'']' AS lit FROM logs WHERE url = '/new'",
                max_rows=10,
            ),
            "2026-11-19T00:00:00Z",
            "2026-11-19T01:00:00Z",
            mask_ips=False,
            tables=None,
        )
        assert lit_res["data"] == [{"lit": "custom_fields['status']"}]

        with pytest.raises(ValueError, match="_cf_"):
            hs_query.query_endpoint(
                svc,
                DashboardQueryRequest(sql="SELECT url FROM logs WHERE _cf_status = '200'", max_rows=10),
                "2026-11-19T00:00:00Z",
                "2026-11-19T01:00:00Z",
                mask_ips=False,
                tables=None,
            )

        client.queries.clear()
        analyst_res = hs_query.query_endpoint(
            svc,
            DashboardQueryRequest(
                sql="SELECT custom_fields['status'] AS st, custom_fields['oip'] AS oip FROM logs WHERE url = '/new'",
                max_rows=10,
            ),
            "2026-11-19T00:00:00Z",
            "2026-11-19T01:00:00Z",
            mask_ips=True,
            tables={"request_facts": "fla_cv_masked"},
        )
        assert "_cf_" not in client.queries[-1]
        assert analyst_res["data"] == [{"st": "200", "oip": "[redacted]"}]

        partial_client = _PromotedChdbClient(frozenset({"status"}))
        partial_svc = SimpleNamespace(service_id="svc", client=partial_client)
        partial_res = hs_query.query_endpoint(
            partial_svc,
            DashboardQueryRequest(
                sql="SELECT url, custom_fields['status'], custom_fields['pop'] FROM logs WHERE url = '/new'",
                max_rows=10,
            ),
            "2026-11-19T00:00:00Z",
            "2026-11-19T01:00:00Z",
            mask_ips=False,
            tables=None,
        )
        assert partial_res["data"] == [{"url": "/new", "status": "200", "pop": ""}]
        assert "_cf_pop" not in partial_client.queries[-1]

        partial_star = hs_query.query_endpoint(
            partial_svc,
            DashboardQueryRequest(sql="SELECT * FROM (SELECT * FROM logs) WHERE url = '/new'", max_rows=10),
            "2026-11-19T00:00:00Z",
            "2026-11-19T01:00:00Z",
            mask_ips=False,
            tables=None,
        )
        assert all(not k.startswith("_cf_") for k in partial_star["columns"])
        assert all(not k.startswith("_cf_") for row in partial_star["data"] for k in row)

        unpromoted_client = _PromotedChdbClient(frozenset())
        unpromoted_svc = SimpleNamespace(service_id="svc", client=unpromoted_client)
        hs_query.query_endpoint(
            unpromoted_svc,
            DashboardQueryRequest(sql="SELECT custom_fields['status'] FROM logs WHERE url = '/legacy'", max_rows=10),
            "2026-11-19T00:00:00Z",
            "2026-11-19T01:00:00Z",
            mask_ips=False,
            tables=None,
        )
        assert "_cf_" not in unpromoted_client.queries[-1]

        collision = hs_query.query_endpoint(
            svc,
            DashboardQueryRequest(
                sql="SELECT custom_fields['status'], custom_fields['status'] AS status, lower(custom_fields['pop']) FROM logs WHERE url = '/new'",
                max_rows=10,
            ),
            "2026-11-19T00:00:00Z",
            "2026-11-19T01:00:00Z",
            mask_ips=False,
            tables=None,
        )
        assert collision["columns"] == [
            "arrayElement(custom_fields, 'status')",
            "status",
            "lower(arrayElement(custom_fields, 'pop'))",
        ]
        assert all("_cf_" not in col for col in collision["columns"])

        union_res = hs_query.query_endpoint(
            svc,
            DashboardQueryRequest(
                sql=(
                    "SELECT url, custom_fields['status'] AS st FROM logs WHERE url = '/new' "
                    "UNION ALL "
                    "SELECT url, custom_fields['status'] AS st FROM logs WHERE url = '/legacy'"
                ),
                max_rows=10,
            ),
            "2026-11-19T00:00:00Z",
            "2026-11-19T01:00:00Z",
            mask_ips=False,
            tables=None,
        )
        assert sorted(union_res["data"], key=lambda r: r["url"]) == [
            {"url": "/legacy", "st": "404"},
            {"url": "/new", "st": "200"},
        ]

        comma_res = hs_query.query_endpoint(
            svc,
            DashboardQueryRequest(
                sql=(
                    "SELECT a.url, a.custom_fields['status'] AS st FROM logs AS a, logs AS b "
                    "WHERE a.url = b.url AND b.custom_fields['pop'] = 'DEN'"
                ),
                max_rows=10,
            ),
            "2026-11-19T00:00:00Z",
            "2026-11-19T01:00:00Z",
            mask_ips=False,
            tables=None,
        )
        assert comma_res["data"] == [{"url": "/new", "st": "200"}]

        rf_qual = hs_query.query_endpoint(
            svc,
            DashboardQueryRequest(
                sql="SELECT request_facts.url, request_facts.custom_fields['status'] AS st FROM request_facts WHERE request_facts.url = '/new' UNION ALL SELECT url, custom_fields['status'] AS st FROM (SELECT * FROM request_facts) WHERE url = '/legacy'",
                max_rows=10,
            ),
            "2026-11-19T00:00:00Z",
            "2026-11-19T01:00:00Z",
            mask_ips=False,
            tables=None,
        )
        assert sorted(rf_qual["data"], key=lambda r: r["url"]) == [
            {"url": "/legacy", "st": "404"},
            {"url": "/new", "st": "200"},
        ]

        db.query(
            "CREATE TABLE v_slo_burn_5m (service_id String, window_start DateTime64(3, 'UTC'), bad UInt64) ENGINE=Memory"
        )
        db.query("INSERT INTO v_slo_burn_5m VALUES ('svc', '2026-11-19 00:00:00.000', 7)")
        for inner_sql in (
            "SELECT r.url, r.custom_fields['status'] AS st, s.bad FROM (SELECT * FROM request_facts) AS r JOIN slo_burn_5m AS s ON r.service_id = s.service_id WHERE r.url = '/new'",
            "WITH q AS (SELECT url, service_id, custom_fields FROM request_facts) SELECT q.url, q.custom_fields['status'] AS st, s.bad FROM q JOIN slo_burn_5m AS s ON q.service_id = s.service_id WHERE q.url = '/new'",
        ):
            rw_sql, promoted_def = hs_query._rewrite_admin_promoted_cf_sql(inner_sql, all_ready)
            wrapped = hs_query._wrap_admin_or_slo_query(
                rw_sql,
                row_cap=11,
                slo_views={"slo_burn_5m": "v_slo_burn_5m"},
                promoted_cte_def=promoted_def,
            )
            prefix = wrapped.split("SELECT * FROM (\n", 1)[0]
            assert prefix.startswith("WITH __fla_req_facts AS (")
            assert prefix.count("WITH ") == 1
            assert ", slo_burn_5m AS (SELECT * FROM v_slo_burn_5m)" in prefix
            rows = [json.loads(line) for line in str(db.query(wrapped, "JSONEachRow")).splitlines() if line.strip()]
            assert rows == [{"url": "/new", "st": "200", "bad": 7}]
    finally:
        db.close()
