"""Wave 2d gated ``request_facts_v2`` read support tests (HIGH_SCALE_REQUEST_FACTS_V2_READ)."""

from __future__ import annotations

import json
import re
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock
from uuid import uuid4

import pytest

from backend.core.clickhouse.constants import (
    REQUEST_FACTS_TABLE,
    REQUEST_FACTS_V2_TABLE,
    request_facts_read_table,
)
from backend.core.clickhouse.params import _date_value
from backend.high_scale import aggregate_query
from backend.high_scale import query as hs_query
from backend.high_scale._common import REQUEST_FACTS_V2_CLIENT_IP_SQL, v2_typed_cf_string_expr
from backend.high_scale.archive.clickhouse_batch import prepare_schema_sql
from backend.high_scale.ingest_controller import service as hs_service
from backend.high_scale.postgres_control import console_access
from backend.models.analytics import AssetsRequest, QueryRequest
from backend.models.common import Alert
from backend.repositories import control_room as cr_repo
from backend.routers import alerts as alerts_mod
from backend.routers.session_scoring import scoring_admin, scoring_analytics
from backend.services import log_accounting
from backend.utils.bot_sources import rdns as rdns_mod

pytestmark = pytest.mark.no_postgres

_SQL_ROOT = Path(__file__).resolve().parents[2] / "backend" / "high_scale" / "sql"
_ROW_PUB_STATE_RE = re.compile(r"publication_state\s*=\s*'visible'")
_SUBQUERY_FENCE_RE = re.compile(r"SELECT\b[^)]*\bFROM\s+[`a-zA-Z0-9_.]*high_scale_batch_publications\b[^)]*")
_B_VIS = "11111111-1111-4111-8111-111111111111"
_B_PEND = "22222222-2222-4222-8222-222222222222"


def _has_row_pub_state(sql: str) -> bool:
    return bool(_ROW_PUB_STATE_RE.search(_SUBQUERY_FENCE_RE.sub("", sql)))


class _ChdbClient:
    """Minimal ClickHouseClient stand-in backed by an in-memory chDB session."""

    def __init__(
        self,
        db,
        *,
        ready_cf: frozenset[str] = frozenset(),
        verify_table_filters: bool = True,
        real_ch: bool = False,
    ) -> None:
        self.db = db
        self._ready_cf = ready_cf
        self._table_filters_verified = verify_table_filters
        self.executed: list[tuple[str, dict | None]] = []
        if real_ch:
            self._http = SimpleNamespace(_transport=SimpleNamespace())

    def _ready_materialized_cf_keys(self, table: str | None = None) -> frozenset[str]:
        return self._ready_cf

    def execute(self, sql: str, params: dict | None = None, *, settings: dict | None = None) -> list[dict]:
        self.executed.append((sql, settings))
        bound = {k: _date_value(v) if isinstance(v, datetime) else str(v) for k, v in (params or {}).items()}
        run_sql = sql
        if settings and settings.get("additional_table_filters"):
            run_sql = f"{run_sql}\nSETTINGS additional_table_filters = {settings['additional_table_filters']}"
        raw = str(self.db.query(run_sql, "JSON", params=bound)).strip()
        return json.loads(raw)["data"] if raw else []


@contextmanager
def _v2_chdb(service_id: str = "svc-w2d"):
    chdb_session = pytest.importorskip("chdb.session")
    now = datetime.now(UTC).replace(microsecond=0)
    ts = (now - timedelta(minutes=5)).strftime("%Y-%m-%d %H:%M:%S.123")
    ts_old = (now - timedelta(minutes=12)).strftime("%Y-%m-%d %H:%M:%S.456")
    db_name = f"w2d_{uuid4().hex[:12]}"
    with chdb_session.Session() as db:
        db.query(f"CREATE DATABASE {db_name}")
        db.query(f"USE {db_name}")
        db.query("SET session_timezone='UTC'")
        try:
            for filename, table_name in (
                ("request_facts_v2_schema.sql", REQUEST_FACTS_V2_TABLE),
                ("publication_schema.sql", "high_scale_batch_publications"),
            ):
                ddl = prepare_schema_sql((_SQL_ROOT / filename).read_text("utf-8"), replicated=False)
                for stmt in ddl.split(";"):
                    cleaned = "\n".join(ln for ln in stmt.splitlines() if not ln.lstrip().startswith("--")).strip()
                    if cleaned.startswith(f"CREATE TABLE IF NOT EXISTS {table_name}"):
                        db.query(cleaned)
            db.query(
                "INSERT INTO high_scale_batch_publications "
                "(batch_id, service_id, domain, generation, batch_digest, expected_rows, visible_rows, "
                "quorum_acked, publication_state, manifest_version, updated_at) VALUES "
                f"('{_B_VIS}', '{service_id}', 'request', 'g1', 'd1', 3, 3, 1, 'visible', 1, toDateTime64('{ts}', 3, 'UTC')), "
                f"('{_B_PEND}', '{service_id}', 'request', 'g1', 'd2', 1, 0, 0, 'pending', 1, toDateTime64('{ts}', 3, 'UTC'))"
            )
            from backend.high_scale.capture import capture_mask

            cap_ttl = capture_mask("ttl")
            db.query(
                "INSERT INTO request_facts_v2 "
                "(service_id, event_id, event_timestamp, ingest_timestamp, batch_id, country, client_ip, url, "
                "custom_fields, capture_v1, `_cf_status`, `_cf_edge`, `_cf_elapsed`, `_cf_ottfb`, `_cf_resp_bytes`, "
                "`_cf_req_bytes`, `_cf_req_header_bytes`, `_cf_ttl`, `_cf_ttfb`, `_cf_asn`, "
                "`_cf__fla_encoding_captured_v1`, `_cf_edge_score`, `_cf_edge_score_l1`, `_cf_edge_score_l2`, "
                "`_cf_edge_score_rtt_us`, `_cf_edge_score_exec_us`, `_cf_cache`, `_cf_pop`, `_cf_ua`, "
                "`_cf_method`, `_cf_referer`, `_cf_edge_sid`, `_cf_edge_score_reason`, "
                "`_cf_edge_cookie_compliance`, `_cf_resp_header_content_encoding`, `_cf_waf_req_id`, `_cf_waf_sig`) "
                "VALUES "
                # Visible 500 edge scored row (IPv4-mapped IPv6)
                f"('{service_id}', 'aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaa1', toDateTime64('{ts}', 3, 'UTC'), "
                f"toDateTime64('{ts}', 3, 'UTC'), toUUID('{_B_VIS}'), 'US', toIPv6OrNull('198.51.100.10'), "
                "'/assets/app.js', map('cache','MISS','pop','IAD','ua','bot/1','method','GET','referer','https://ex/',"
                "'edge_sid','sid-1','edge_score_reason','compute-unavailable','edge_cookie_compliance','missing',"
                "'resp_header_content_encoding','','waf_req_id','wreq-1','waf_sig','VERIFIED-BOT'), "
                f"{cap_ttl}, 500, 1, 250000, 120000, 20480, 1024, 512, 60.0, 0.25, 13335, 1, 80.5, 40.0, 60.0, 1500, 800, "
                "'MISS', 'IAD', 'bot/1', 'GET', 'https://ex/', 'sid-1', 'compute-unavailable', 'missing', '', "
                "'wreq-1', 'VERIFIED-BOT'), "
                # Visible 200 origin row with NULL typed columns
                f"('{service_id}', 'aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaa2', toDateTime64('{ts_old}', 3, 'UTC'), "
                f"toDateTime64('{ts_old}', 3, 'UTC'), toUUID('{_B_VIS}'), 'GB', toIPv6OrNull('2001:db8::1'), "
                "'/page.html', map('cache','HIT','pop','LHR','ua','Mozilla/5','method','GET'), "
                f"{cap_ttl}, 200, 0, NULL, NULL, NULL, NULL, NULL, NULL, NULL, NULL, 1, NULL, NULL, NULL, NULL, NULL, "
                "'HIT', 'LHR', 'Mozilla/5', 'GET', '', '', '', '', '', '', ''), "
                # Other-service visible row (isolation check)
                f"('other-svc', 'aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaa3', toDateTime64('{ts}', 3, 'UTC'), "
                f"toDateTime64('{ts}', 3, 'UTC'), toUUID('{_B_VIS}'), 'FR', toIPv6OrNull('203.0.113.9'), "
                "'/other', map('cache','HIT','pop','CDG'), 0, 503, 1, 1000, 500, 500, 100, 50, 10.0, 0.1, 64500, 1, "
                "99.0, 99.0, 99.0, 10, 10, 'HIT', 'CDG', 'other', 'GET', '', 'sid-x', '', '', '', '', ''), "
                # Pending batch row (must be hidden by publication fence)
                f"('{service_id}', 'aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaa4', toDateTime64('{ts}', 3, 'UTC'), "
                f"toDateTime64('{ts}', 3, 'UTC'), toUUID('{_B_PEND}'), 'DE', toIPv6OrNull('192.0.2.5'), "
                "'/pending.js', map('cache','MISS','pop','FRA','waf_req_id','wreq-pend','waf_sig','VERIFIED-BOT'), "
                "0, 502, 1, 900000, 500000, 50000, 500, 200, 5.0, 0.9, 64512, 1, 95.0, 90.0, 90.0, 50, 50, "
                "'MISS', 'FRA', 'pend', 'GET', '', 'sid-p', 'compute-unavailable', 'tampered', '', 'wreq-pend', 'VERIFIED-BOT')"
            )
            yield db, db_name, now
        finally:
            db.query(f"DROP DATABASE IF EXISTS {db_name}")


def test_ingest_service_watermark_and_assets_v2_gating_and_chdb(monkeypatch) -> None:
    svc_id = "svc-w2d"
    now = datetime.now(UTC).replace(microsecond=0)
    start_iso = (now - timedelta(hours=1)).isoformat()
    end_iso = (now + timedelta(minutes=1)).isoformat()

    monkeypatch.delenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", raising=False)
    monkeypatch.delenv("HIGH_SCALE_ASSETS_ROLLUP_READ", raising=False)
    mock_v1 = MagicMock(spec=["execute"])
    mock_v1.execute.return_value = []
    hs_service._WATERMARK_CACHE.clear()
    hs_service._memo.cache.clear()
    hs_service._memo._telemetry_cache.clear()
    hs_service._watermark(mock_v1, svc_id, "request", owner_epoch=1)
    wm_v1_sql = mock_v1.execute.call_args.args[0]
    assert "FROM request_facts " in wm_v1_sql
    assert _has_row_pub_state(wm_v1_sql)
    assert hs_service._assets_from_clause(["a=1"], [], [], is_real_ch=True) == "FROM request_facts PREWHERE a=1"

    mock_v1.execute.reset_mock()
    hs_service.assets_aggregates(
        SimpleNamespace(service_id=svc_id, client=mock_v1), AssetsRequest(), start_iso, end_iso
    )
    v1_asset_sqls = [call.args[0] for call in mock_v1.execute.call_args_list]
    assert all("FROM request_facts " in sql and _has_row_pub_state(sql) for sql in v1_asset_sqls)

    with _v2_chdb(svc_id) as (db, _db_name, ch_now):
        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
        hs_service._WATERMARK_CACHE.clear()
        hs_service._memo.cache.clear()
        hs_service._memo._telemetry_cache.clear()
        client = _ChdbClient(db)
        wm = hs_service._watermark(client, svc_id, "request", owner_epoch=1)
        assert wm.last_visible_event_id == "aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaa1"
        assert "FROM request_facts_v2 " in client.executed[0][0]
        assert not _has_row_pub_state(client.executed[0][0])

        # Non-real-CH dims + hotspots path
        import backend.config as svcconfig

        monkeypatch.setattr(svcconfig, "load_config", lambda sid: {})
        monkeypatch.setattr(svcconfig, "active_log_field_ids", lambda cfg: ["ttl", "resp_header_content_encoding"])
        client.executed.clear()
        resp = hs_service.assets_aggregates(
            SimpleNamespace(service_id=svc_id, client=client),
            AssetsRequest(),
            (ch_now - timedelta(hours=1)).isoformat(),
            (ch_now + timedelta(minutes=1)).isoformat(),
        )
        assert len(client.executed) == 2
        for sql, _ in client.executed:
            assert "FROM request_facts_v2 " in sql
            assert not _has_row_pub_state(sql)
            assert "`_cf_resp_bytes`" in sql
        assert len(resp.large_uncompressed_assets) == 1
        assert resp.large_uncompressed_assets[0].url == "/assets/app.js"
        assert resp.large_uncompressed_assets[0].status == 500
        assert len(resp.low_ttl_assets) == 1
        assert resp.low_ttl_assets[0].url == "/assets/app.js"

        # Real-CH combined GROUPING SETS path + cache key separation via "rt"
        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "0")
        assert hs_service._assets_from_clause(["a=1"], [], [], is_real_ch=True) == "FROM request_facts PREWHERE a=1"
        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
        hs_service._memo.cache.clear()
        hs_service._memo._telemetry_cache.clear()
        real_client = _ChdbClient(db, real_ch=True)
        resp_real = hs_service.assets_aggregates(
            SimpleNamespace(service_id=svc_id, client=real_client),
            AssetsRequest(),
            (ch_now - timedelta(hours=1)).isoformat(),
            (ch_now + timedelta(minutes=1)).isoformat(),
        )
        combined_sql = real_client.executed[0][0]
        assert "FROM request_facts_v2 " in combined_sql
        assert not _has_row_pub_state(combined_sql)
        assert "`_cf__fla_encoding_captured_v1`" in combined_sql
        assert "`_cf_status`" in combined_sql
        assert "`_cf_ttl`" in combined_sql
        assert len(resp_real.large_uncompressed_assets) == 1


def test_aggregate_query_fact_aggregates_v2_and_chdb(monkeypatch) -> None:
    svc_id = "svc-w2d"
    now = datetime.now(UTC).replace(microsecond=0)
    start = now - timedelta(hours=1)
    end = now + timedelta(minutes=1)

    monkeypatch.delenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", raising=False)
    mock_v1 = MagicMock(spec=["execute"])
    mock_v1.execute.return_value = []
    aggregate_query._query_fact_aggregates(
        mock_v1, service_id=svc_id, domain="request", dimensions=["client_ip", "status", "edge"], start=start, end=end
    )
    v1_sql = mock_v1.execute.call_args_list[0].args[0]
    assert "FROM request_facts " in v1_sql
    assert _has_row_pub_state(v1_sql)
    assert "custom_fields['status']" in v1_sql

    with _v2_chdb(svc_id) as (db, _db_name, ch_now):
        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
        client = _ChdbClient(db)
        totals, rows = aggregate_query._query_fact_aggregates(
            client,
            service_id=svc_id,
            domain="request",
            dimensions=["client_ip", "status", "edge"],
            start=ch_now - timedelta(hours=1),
            end=ch_now + timedelta(minutes=1),
        )
        sql = client.executed[0][0]
        assert "FROM request_facts_v2 " in sql
        assert not _has_row_pub_state(sql)
        assert "IPv6NumToString(client_ip)" in sql
        assert "`_cf_status`" in sql
        assert "`_cf_edge`" in sql
        by_dim: dict[str, set[str]] = {}
        for row in rows:
            by_dim.setdefault(row["dimension"], set()).add(row["value"])
        assert by_dim["client_ip"] == {"198.51.100.10", "2001:db8::1"}
        assert by_dim["status"] == {"500", "200"}
        assert by_dim["edge"] == {"true", "false"}
        assert {r["dimension"]: int(r["total_count"]) for r in totals} == {"client_ip": 2, "status": 2, "edge": 2}


def test_console_access_view_select_v2_isolation_masking_and_chdb(monkeypatch) -> None:
    svc_id = "svc-w2d"
    cols = [
        ("service_id", "LowCardinality(String)"),
        ("client_ip", "Nullable(IPv6)"),
        ("url", "String"),
        ("custom_fields", "Map(String, String)"),
        ("cmcd", "Map(String, String)"),
    ]
    promoted = (
        ("_cf_status", "status"),
        ("_cf_edge", "edge"),
        ("_cf_edge_sid", "edge_sid"),
        ("_cf_pop", "pop"),
    )

    monkeypatch.delenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", raising=False)
    v1_sql = console_access._view_select("db1", "request_facts", cols, svc_id, masked=False, promoted_cf_cols=promoted)
    assert "FROM `db1`.`request_facts` WHERE service_id = 'svc-w2d' AND publication_state = 'visible'" in v1_sql

    with _v2_chdb(svc_id) as (db, db_name, _now):
        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
        raw_sql = console_access._view_select(
            db_name, "request_facts", cols, svc_id, masked=False, promoted_cf_cols=promoted
        )
        masked_sql = console_access._view_select(
            db_name, "request_facts", cols, svc_id, masked=True, promoted_cf_cols=promoted
        )
        for sql in (raw_sql, masked_sql):
            assert f"FROM `{db_name}`.`request_facts_v2` WHERE service_id = '{svc_id}' AND batch_id IN" in sql
            assert not _has_row_pub_state(sql)
            assert "IPv6NumToString(client_ip)" in sql
            assert "multiIf(`_cf_edge` = 1, 'true', `_cf_edge` = 0, 'false', '')" in sql

        raw_rows = json.loads(str(db.query(raw_sql, "JSON")))["data"]
        assert len(raw_rows) == 2
        assert {r["client_ip"] for r in raw_rows} == {"198.51.100.10", "2001:db8::1"}
        by_url = {r["url"]: r for r in raw_rows}
        assert by_url["/assets/app.js"]["custom_fields"]["status"] == "500"
        assert by_url["/assets/app.js"]["custom_fields"]["edge"] == "true"
        assert by_url["/page.html"]["custom_fields"]["edge"] == "false"

        masked_rows = json.loads(str(db.query(masked_sql, "JSON")))["data"]
        assert len(masked_rows) == 2
        assert {r["client_ip"] for r in masked_rows} == {"[redacted]"}
        masked_by_url = {r["url"]: r for r in masked_rows}
        assert masked_by_url["/assets/app.js"]["custom_fields"]["edge_sid"] == "[redacted]"
        assert masked_by_url["/assets/app.js"]["custom_fields"]["status"] == "500"


def test_query_py_v2_routing_table_filters_admin_cf_and_isolation(monkeypatch) -> None:
    svc_id = "svc-w2d"
    now = datetime.now(UTC).replace(microsecond=0)
    start_iso = (now - timedelta(hours=1)).isoformat()
    end_iso = (now + timedelta(minutes=1)).isoformat()

    # _table_filters flag OFF vs ON
    v1_filter = hs_query._table_filters(svc_id, start_iso, end_iso, {"request_facts": "request"})
    assert v1_filter is not None and "publication_state = \\'visible\\'" in v1_filter and "key_ts_ms" in v1_filter
    v2_filter = hs_query._table_filters(svc_id, start_iso, end_iso, {"request_facts_v2": "request"})
    assert v2_filter is not None
    assert "publication_state = \\'visible\\'" not in v2_filter
    assert "key_ts_ms" not in v2_filter and "_cf_ts_ms" not in v2_filter
    assert f"service_id = \\'{svc_id}\\'" in v2_filter
    assert "batch_id IN (" in v2_filter
    # Mixed query still fences rum_vitals_facts with row-level publication_state
    mixed_filter = hs_query._table_filters(
        svc_id, start_iso, end_iso, {"request_facts_v2": "request", "rum_vitals_facts": "rum_vitals"}
    )
    assert mixed_filter is not None and "'rum_vitals_facts':" in mixed_filter
    rum_part = mixed_filter.split("'rum_vitals_facts':", 1)[1]
    assert "publication_state = \\'visible\\'" in rum_part

    # _ready_promoted_cf_keys excludes ts_ms and adds typed keys on v2 when String keys are ready
    fake_client = SimpleNamespace(_ready_materialized_cf_keys=lambda table=None: frozenset({"pop", "ts_ms"}))
    v2_ready = hs_query._ready_promoted_cf_keys(fake_client, table=REQUEST_FACTS_V2_TABLE)
    assert "ts_ms" not in v2_ready
    assert "pop" in v2_ready and "status" in v2_ready and "edge" in v2_ready

    # _rewrite_admin_promoted_cf_sql with empty ready_keys still wraps client_ip without EXCEPT ()
    ip_sql, ip_cte = hs_query._rewrite_admin_promoted_cf_sql(
        "SELECT client_ip FROM request_facts_v2", frozenset(), table=REQUEST_FACTS_V2_TABLE
    )
    assert "EXCEPT" not in ip_cte
    assert "IPv6NumToString(client_ip)" in ip_cte
    assert "__fla_req_facts" in ip_sql

    with _v2_chdb(svc_id) as (db, _db_name, ch_now):
        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
        client = _ChdbClient(db, ready_cf=frozenset({"pop", "ua", "method"}))
        svc = SimpleNamespace(service_id=svc_id, client=client)

        res_star = hs_query.query_endpoint(
            svc,
            QueryRequest(sql="SELECT * FROM logs LIMIT 10"),
            (ch_now - timedelta(hours=1)).isoformat(),
            (ch_now + timedelta(minutes=1)).isoformat(),
            mask_ips=False,
        )
        last_sql, last_settings = client.executed[-1]
        assert "FROM request_facts_v2" in last_sql
        assert "request_facts_v2" in last_settings["additional_table_filters"]
        assert "publication_state = \\'visible\\'" not in last_settings["additional_table_filters"]
        assert len(res_star["data"]) == 2

        res_cf = hs_query.query_endpoint(
            svc,
            QueryRequest(sql="SELECT client_ip, custom_fields['status'] AS st, timestamp FROM logs LIMIT 10"),
            (ch_now - timedelta(hours=1)).isoformat(),
            (ch_now + timedelta(minutes=1)).isoformat(),
            mask_ips=False,
        )
        cf_sql, _ = client.executed[-1]
        assert "ts_ms" not in cf_sql
        assert "IPv6NumToString(client_ip)" in cf_sql
        assert {r["client_ip"] for r in res_cf["data"]} == {"198.51.100.10", "2001:db8::1"}
        assert {r["st"] for r in res_cf["data"]} == {"500", "200"}

        # Analyst view isolation: raw request_facts_v2 cannot be queried directly
        with pytest.raises((PermissionError, ValueError)):
            hs_query.query_endpoint(
                svc,
                QueryRequest(sql="SELECT count() FROM request_facts_v2"),
                (ch_now - timedelta(hours=1)).isoformat(),
                (ch_now + timedelta(minutes=1)).isoformat(),
                mask_ips=True,
                tables={"request_facts": "fla_cv_deadbeef_m_request_facts"},
            )


def test_alerts_v2_gating_cache_keys_and_chdb(monkeypatch) -> None:
    svc_id = "svc-w2d"
    src = {"name": svc_id, "service_id": svc_id}
    alert = Alert(
        id="a1",
        service_id=svc_id,
        name="p95",
        metric="p95_latency",
        operator=">",
        threshold=1.0,
        window_min=15,
        evaluation_scope="edge",
        evaluation_type="absolute",
    )
    monkeypatch.delenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", raising=False)
    k_v1 = alerts_mod._alert_preview_cache_key(src, "logs", alert, 1, anchor_iso="2026-01-01T00:00:00Z")
    assert "custom_fields['status']" in alerts_mod._ch_metric_expr("5xx")
    assert "custom_fields['edge']" in alerts_mod._ch_scope_clause("edge")

    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
    k_v2 = alerts_mod._alert_preview_cache_key(src, "logs", alert, 1, anchor_iso="2026-01-01T00:00:00Z")
    assert k_v1 != k_v2
    assert "`_cf_status`" in alerts_mod._ch_metric_expr("5xx")
    assert "`_cf_elapsed`" in alerts_mod._ch_metric_expr("p95_latency")
    assert "`_cf_resp_bytes`" in alerts_mod._ch_metric_expr("throughput")
    assert "`_cf_ottfb`" in alerts_mod._ch_metric_expr("ttfb")
    assert "`_cf_req_bytes`" in alerts_mod._ch_metric_expr("req_size")
    assert "`_cf_edge` = 1" in alerts_mod._ch_scope_clause("edge")
    assert "`_cf_edge` = 0" in alerts_mod._ch_scope_clause("origin")

    with _v2_chdb(svc_id) as (db, _db_name, ch_now):
        client = _ChdbClient(db)
        monkeypatch.setattr(alerts_mod, "_resolve_ch_client", lambda sid: client)
        monkeypatch.setattr(alerts_mod, "_missing_fields_for_alert", lambda sid, metric, scope: [])
        monkeypatch.setattr(alerts_mod.svcconfig, "get_status", lambda sid: {"latest_log_at": ch_now.isoformat()})
        triggered, _msg, _ev, _err = alerts_mod._evaluate_alert(svc_id, src, alert.model_dump())
        assert triggered is True
        assert all("FROM request_facts_v2 " in sql and not _has_row_pub_state(sql) for sql, _ in client.executed)

        client.executed.clear()
        preview = alerts_mod._preview_alert_series(svc_id, src, "logs", alert, 1)
        assert len(preview["values"]) == 1
        assert all("FROM request_facts_v2 " in sql and not _has_row_pub_state(sql) for sql, _ in client.executed)


def test_scoring_analytics_and_admin_v2_and_chdb(monkeypatch, tmp_path: Path) -> None:
    svc_id = "svc-w2d"
    monkeypatch.delenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", raising=False)
    v1_src = scoring_analytics._scoring_source("tbl", ts_predicate="timestamp >= now() - INTERVAL 1 HOUR")
    assert "FROM request_facts " in v1_src
    assert _has_row_pub_state(v1_src)
    assert "FROM request_facts PREWHERE " in scoring_analytics._with_src_prewhere(
        v1_src, "custom_fields['edge_score'] != ''"
    )
    assert scoring_analytics._scoring_src_inner_where(v1_src) is not None

    with _v2_chdb(svc_id) as (db, _db_name, _now):
        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
        client = _ChdbClient(db)
        monkeypatch.setattr(scoring_analytics, "get_source_for_service", lambda sid: {"name": sid})
        monkeypatch.setattr(
            scoring_analytics,
            "query_logs",
            lambda sid, sql, params=(): client.execute(sql, {"service_id": sid, **(params or {})}),
        )
        v2_src = scoring_analytics._scoring_source("tbl", ts_predicate="timestamp >= now() - INTERVAL 1 HOUR")
        assert "FROM request_facts_v2 " in v2_src
        assert not _has_row_pub_state(v2_src)
        assert "IPv6NumToString(client_ip)" in v2_src
        assert "`_cf_edge_score`" in v2_src
        assert "FROM request_facts_v2 PREWHERE " in scoring_analytics._with_src_prewhere(
            v2_src, "isNotNull(`_cf_edge_score`)"
        )

        # Ensure high-scale registry resolves to our chDB client
        reg = hs_service.get_high_scale_service_registry()
        monkeypatch.setattr(reg, "resolve", lambda sid: SimpleNamespace(service_id=sid, client=client))

        ts_pred = "timestamp >= now() - INTERVAL 1 HOUR"
        top_rows = scoring_analytics._top_flagged_rows(svc_id, v2_src, ts_pred, 10)
        assert len(top_rows) == 1 and top_rows[0]["ip"] == "198.51.100.10"
        reason_sql = scoring_analytics._build_reason_sql(v2_src, ts_pred)
        assert "isNotNull(`_cf_edge_score`)" in reason_sql and "FROM request_facts_v2 PREWHERE " in reason_sql
        comp_rows = scoring_analytics._composite_aggregates_rows(svc_id, v2_src, ts_pred, "hour", True, True)
        assert comp_rows
        assert "FROM request_facts_v2" in client.executed[-1][0]
        assert not _has_row_pub_state(client.executed[-1][0])

        tp = scoring_analytics._threshold_preview_counts(svc_id, v2_src, ts_pred, 50, [("sid-1", "bad")])
        assert tp["flagged_bad"] == 1

        # scoring_admin retrain query executes on chDB
        import backend.config as svcconfig
        import backend.core.fos_client as fos_mod
        import backend.scoring as scoring_pkg

        monkeypatch.setattr(fos_mod, "get_source_for_service", lambda sid: {"name": sid})
        monkeypatch.setattr(svcconfig, "load_config", lambda sid: {})
        monkeypatch.setattr(svcconfig, "snapshot_config", lambda sid: None)
        monkeypatch.setattr(svcconfig, "mutate_config", lambda sid, fn: {})
        monkeypatch.setattr(scoring_admin, "_push_matrix_to_kv_if_configured", lambda *a, **kw: False)
        monkeypatch.setattr(scoring_admin, "_bust_analytics_cache", lambda sid: None)
        monkeypatch.setattr(scoring_admin, "_record_scoring_audit", lambda *a, **kw: None)
        monkeypatch.setattr(scoring_admin, "_label_counts", lambda sid: (0, 0, 0))
        monkeypatch.setattr(scoring_admin, "_tenant_matrix_path", lambda sid: tmp_path / "m.json")
        monkeypatch.setattr(scoring_pkg, "list_labels", lambda sid: [])
        client.executed.clear()
        scoring_admin.scoring_retrain(svc_id, since_days=1, version="vtest")
        assert client.executed, "expected scoring_retrain ClickHouse query"
        retrain_sql = client.executed[0][0]
        assert "FROM request_facts_v2" in retrain_sql
        assert not _has_row_pub_state(retrain_sql)
        assert "`_cf_status`" in retrain_sql
        assert "`_cf_ttfb`" in retrain_sql
        assert "`_cf_asn`" in retrain_sql
        assert "IPv6NumToString(client_ip)" in retrain_sql


def test_control_room_log_accounting_metadata_mcp_rdns_v2_and_chdb(monkeypatch) -> None:
    svc_id = "svc-w2d"
    # Module-level constants stay v1
    assert "FROM request_facts\n" in cr_repo.RECENT_HIGH_SCALE_ERRORS
    assert "publication_state = 'visible'" in cr_repo.RECENT_HIGH_SCALE_ERRORS
    assert "FROM request_facts\n" in cr_repo.HIGH_SCALE_CORRELATE_TOP_VALUES
    assert "FROM request_facts\n" in cr_repo.HIGH_SCALE_CORRELATE_CSV_TOP_VALUES

    with _v2_chdb(svc_id) as (db, _db_name, ch_now):
        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
        client = _ChdbClient(db)

        # control_room repo
        err_sql = cr_repo.recent_high_scale_errors_sql()
        assert "FROM request_facts_v2" in err_sql and not _has_row_pub_state(err_sql)
        assert "FROM request_facts_v2" in cr_repo.high_scale_correlate_top_values_sql()
        assert "FROM request_facts_v2" in cr_repo.high_scale_correlate_top_values_sql(csv=True)
        errs = cr_repo.recent_high_scale_error_events(client, svc_id)
        assert len(errs) == 1 and errs[0]["client_ip"] == "198.51.100.10" and errs[0]["status"] == 500

        # log_accounting
        import backend.core.clickhouse as ch_pkg

        monkeypatch.setattr(ch_pkg, "get_clickhouse_client", lambda: client)
        log_accounting._CLICKHOUSE_COUNTS_CACHE.clear()
        client.executed.clear()
        counts = log_accounting._clickhouse_row_counts_per_bucket(
            {"service_id": svc_id},
            ch_now - timedelta(hours=1),
            ch_now + timedelta(minutes=1),
            "hour",
        )
        assert sum(counts.values()) == 2
        assert any("FROM request_facts_v2 " in sql and not _has_row_pub_state(sql) for sql, _ in client.executed)

        # cron/jobs/metadata
        from backend.cron.jobs import metadata as cron_meta

        client.executed.clear()
        oldest = cron_meta.oldest_unenriched_timestamp({"service_id": svc_id})
        assert oldest is not None
        assert "FROM request_facts_v2 " in client.executed[0][0]
        assert not _has_row_pub_state(client.executed[0][0])

        # mcp/server
        from backend import config as svcconfig
        from backend.mcp import server as mcp_server

        monkeypatch.setattr(svcconfig, "load_config", lambda sid: {"service_id": sid, "name": sid})
        reg = hs_service.get_high_scale_service_registry()
        monkeypatch.setattr(reg, "resolve", lambda sid: SimpleNamespace(service_id=sid, client=client))
        client.executed.clear()
        items, cov, _lim = mcp_server._dispatch_tool(
            "fla_health_summary", svc_id, {"detail": "complete"}, mask_ips=False
        )
        assert cov == "complete" and items[0]["total_rows"] == 2
        assert "FROM request_facts_v2 " in client.executed[0][0]
        assert not _has_row_pub_state(client.executed[0][0])

        client.executed.clear()
        acct_items, _cov, _lim = mcp_server._dispatch_tool(
            "fla_log_accounting", svc_id, {"hours": 2, "detail": "complete"}, mask_ips=False
        )
        assert acct_items[0]["ch_total_rows"] == 2
        assert "FROM request_facts_v2 " in client.executed[0][0]
        assert not _has_row_pub_state(client.executed[0][0])

        # rdns
        monkeypatch.setattr(svcconfig, "list_configs", lambda: [{"service_id": svc_id}])
        import backend.core.fos_client as fos_mod

        fake_con = MagicMock()
        fake_con.execute.return_value.fetchall.return_value = []
        enqueued: list[str] = []
        monkeypatch.setattr(fos_mod, "get_source_for_service", lambda sid: {"service_id": sid, "name": sid})
        monkeypatch.setattr(rdns_mod, "_write_con", lambda: fake_con)
        monkeypatch.setattr(rdns_mod, "enqueue", lambda ips: enqueued.extend(ips))
        client.executed.clear()
        events = list(rdns_mod._discover_new_ips_gen(max_new=10, days=1))
        assert events
        assert not any("Error scanning" in str(e.get("message", "")) for e in events), events
        assert set(enqueued) == {"198.51.100.10", "2001:db8::1", "192.0.2.5"}
        rdns_sql = client.executed[0][0]
        assert "FROM request_facts_v2 " in rdns_sql
        assert "AS client_ip_str " in rdns_sql
        assert "isNotNull(client_ip)" in rdns_sql
        assert "IPv6NumToString(client_ip)" in rdns_sql


@pytest.mark.parametrize("enable_analyzer", [0, 1])
def test_rdns_discover_new_ips_v2_chdb_no_alias_shadow(monkeypatch, enable_analyzer: int) -> None:
    svc_id = "svc-w2d"
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")

    with _v2_chdb(svc_id) as (db, _db_name, ch_now):
        ts = (ch_now - timedelta(minutes=5)).strftime("%Y-%m-%d %H:%M:%S.123")
        db.query(
            "INSERT INTO request_facts_v2 "
            "(service_id, event_id, event_timestamp, ingest_timestamp, batch_id, country, client_ip, url) "
            f"VALUES ('{svc_id}', 'aaaaaaaa-aaaa-4aaa-8aaa-aaaaaaaaaaa5', toDateTime64('{ts}', 3, 'UTC'), "
            f"toDateTime64('{ts}', 3, 'UTC'), toUUID('{_B_VIS}'), 'US', NULL, '/null-ip')"
        )

        returned_rows: list[dict] = []

        class _AnalyzerChdbClient(_ChdbClient):
            def execute(self, sql: str, params: dict | None = None, *, settings: dict | None = None) -> list[dict]:
                merged_settings = dict(settings or {})
                self.executed.append((sql, merged_settings))
                bound = {k: _date_value(v) if isinstance(v, datetime) else str(v) for k, v in (params or {}).items()}
                run_sql = f"{sql}\nSETTINGS enable_analyzer = {enable_analyzer}"
                raw = str(self.db.query(run_sql, "JSON", params=bound)).strip()
                rows = json.loads(raw)["data"] if raw else []
                returned_rows.extend(rows)
                return rows

        client = _AnalyzerChdbClient(db)
        import backend.config as svcconfig
        import backend.core.clickhouse as ch_pkg
        import backend.core.fos_client as fos_mod

        fake_con = MagicMock()
        fake_con.execute.return_value.fetchall.return_value = []
        enqueued: list[str] = []

        monkeypatch.setattr(ch_pkg, "get_clickhouse_client", lambda: client)
        monkeypatch.setattr(svcconfig, "list_configs", lambda: [{"service_id": svc_id}])
        monkeypatch.setattr(fos_mod, "get_source_for_service", lambda sid: {"service_id": sid, "name": sid})
        monkeypatch.setattr(rdns_mod, "_write_con", lambda: fake_con)
        monkeypatch.setattr(rdns_mod, "enqueue", lambda ips: enqueued.extend(ips))

        events = list(rdns_mod._discover_new_ips_gen(max_new=10, days=1))
        assert not any("Error scanning" in str(e.get("message", "")) for e in events), events
        assert {"type": "count", "count": 3} in events
        assert len(client.executed) == 1
        rdns_sql = client.executed[0][0]
        assert "AS client_ip_str " in rdns_sql
        assert "isNotNull(client_ip)" in rdns_sql
        assert all(set(row.keys()) == {"client_ip_str"} for row in returned_rows)
        assert {row["client_ip_str"] for row in returned_rows} == {"198.51.100.10", "2001:db8::1", "192.0.2.5"}
        assert set(enqueued) == {"198.51.100.10", "2001:db8::1", "192.0.2.5"}


def test_request_facts_read_table_default_false(monkeypatch) -> None:
    monkeypatch.delenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", raising=False)
    assert request_facts_read_table() == REQUEST_FACTS_TABLE
    assert v2_typed_cf_string_expr("status") == "ifNull(toString(`_cf_status`), '')"
    assert REQUEST_FACTS_V2_CLIENT_IP_SQL.startswith("replaceRegexpOne(")
