from __future__ import annotations

import json
import sqlite3
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import pytest
from fastapi import FastAPI, HTTPException, Request, Response
from fastapi.testclient import TestClient

import backend.config as svcconfig
from backend.core import share_db
from backend.models.common.bootstrap_alerts import SavedViewRecord
from backend.routers import alerts as alerts_mod
from backend.routers import bootstrap as bootstrap_mod
from backend.routers import control_room as control_room_mod
from backend.routers import root_system as root_system_mod
from backend.routers.session_scoring import scoring_analytics as scoring_mod
from backend.utils import remote_access, tunnel
from backend.utils.auth import ANALYST_SESSION_COOKIE

pytestmark = pytest.mark.no_postgres


@pytest.fixture(autouse=True)
def _isolated_m1_state(tmp_path, monkeypatch):
    data_dir = tmp_path / "data"
    data_dir.mkdir(parents=True, exist_ok=True)
    monkeypatch.setenv("REMOTE_SHARE_DB_DIR", str(tmp_path / "system"))
    monkeypatch.setattr(svcconfig, "DATA_DIR", data_dir)
    monkeypatch.setattr(svcconfig, "load_config", lambda _sid: None)
    monkeypatch.setattr(svcconfig, "get_cdn_service_id_map", lambda: {})
    monkeypatch.delenv("ADMIN_GATEWAY_SECRET", raising=False)
    monkeypatch.delenv("ADMIN_GATEWAY_REQUIRED", raising=False)
    monkeypatch.delenv("METRICS_SCRAPE_CIDRS", raising=False)
    con = sqlite3.connect(str(tmp_path / "share_sec05_08.db"), check_same_thread=False)
    con.row_factory = sqlite3.Row
    con.execute("PRAGMA foreign_keys = ON")
    for ddl in share_db._SCHEMA:
        con.execute(ddl)
    con.commit()
    monkeypatch.setattr(share_db, "get_global_share_con", lambda: con)
    share_db.publish_tos_version("v1", "Test Terms of Service", con=con)
    tunnel.reset_for_tests()
    yield
    tunnel.reset_for_tests()
    con.close()


def _build_sec05_app() -> FastAPI:
    app = FastAPI()
    app.add_middleware(remote_access.RemoteAccessMiddleware)
    app.include_router(root_system_mod.router)
    app.include_router(bootstrap_mod.router)
    app.include_router(bootstrap_mod.debug_router)
    app.include_router(alerts_mod.views_router)
    return app


def test_metrics_blocks_proxied_and_analyst_requests_allows_pod_and_gateway(monkeypatch):
    app = _build_sec05_app()
    monkeypatch.setenv("ADMIN_GATEWAY_REQUIRED", "1")
    secret = "g" * 40
    monkeypatch.setenv("ADMIN_GATEWAY_SECRET", secret)

    with TestClient(app) as client:
        r_caddy = client.get("/metrics", headers={"X-Proxied-By-Caddy": "true", "Host": "testserver"})
        assert r_caddy.status_code == 403
        assert r_caddy.json()["error"] == "admin_only"

        r_pub = client.get("/metrics", headers={"X-FLA-Public-Gateway": "true", "Host": "testserver"})
        assert r_pub.status_code == 403

        r_xff = client.get("/metrics", headers={"X-Forwarded-For": "203.0.113.5", "Host": "testserver"})
        assert r_xff.status_code == 403

        r_gw = client.get("/metrics", headers={"X-Admin-Gateway-Token": secret, "Host": "admin.example.com"})
        assert r_gw.status_code == 200
        assert "text/plain" in r_gw.headers.get("content-type", "")

    with TestClient(app, client=("10.42.1.15", 51234), base_url="http://10.42.1.15:8000") as pod_client:
        r_pod = pod_client.get("/metrics")
        assert r_pod.status_code == 200

        r_cookie = pod_client.get("/metrics", headers={"Cookie": f"{ANALYST_SESSION_COOKIE}=tok-analyst-123456"})
        assert r_cookie.status_code == 403

        monkeypatch.setenv("METRICS_SCRAPE_CIDRS", "10.99.0.0/16")
        r_narrow_deny = pod_client.get("/metrics")
        assert r_narrow_deny.status_code == 403

    with TestClient(app, client=("10.99.2.10", 51234), base_url="http://10.99.2.10:8000") as prom_client:
        r_narrow_ok = prom_client.get("/metrics")
        assert r_narrow_ok.status_code == 200


def test_bootstrap_enforces_fingerprint_ip_whitelist_and_sharing_active(monkeypatch):
    mgr = tunnel.get_tunnel_manager()
    mgr.start_sharing(public_endpoint="https://share.example.com")
    inv = share_db.create_remote_invite(
        email="analyst@example.com",
        name="Analyst One",
        passcode="ocean-breeze-cabin-42",
        expires_at_utc=None,
        service_ids=["svc-a"],
        ip_whitelist="198.51.100.10/32",
        pii_policy={"mask_ips": True},
    )
    if tos := share_db.get_latest_tos():
        share_db.mark_tos_accepted(inv["id"], tos["version"])
    inv = share_db.get_remote_invite(inv["id"])
    assert inv is not None
    ua_headers = {"user-agent": "Mozilla/5.0 (Macintosh; Intel Mac OS X 10_15_7) Chrome/124.0.0.0"}
    sess = mgr.create_session(
        invite=inv,
        ip_address="198.51.100.10",
        user_agent=ua_headers["user-agent"],
        headers=ua_headers,
    )

    app = FastAPI()
    app.add_middleware(remote_access.RemoteAccessMiddleware)

    @app.get("/api/bootstrap")
    def fake_bootstrap(request: Request):
        s = getattr(request.state, "analyst_session", None)
        return {"authenticated": s is not None, "needs_login": s is None}

    with TestClient(app, client=("198.51.100.10", 40000), base_url="https://share.example.com") as ok_client:
        ok_client.cookies.set(ANALYST_SESSION_COOKIE, sess.session_id)
        r_ok = ok_client.get("/api/bootstrap", headers={"X-Proxied-By-Caddy": "true", **ua_headers})
        assert r_ok.status_code == 200
        assert r_ok.json()["authenticated"] is True

    with TestClient(app, client=("203.0.113.77", 40000), base_url="https://share.example.com") as bad_ip_client:
        bad_ip_client.cookies.set(ANALYST_SESSION_COOKIE, sess.session_id)
        r_ip = bad_ip_client.get("/api/bootstrap", headers={"X-Proxied-By-Caddy": "true", **ua_headers})
        assert r_ip.status_code == 403
        assert r_ip.json()["error"] == "ip_not_whitelisted"

    con = share_db.get_global_share_con()
    con.execute("UPDATE remote_invites SET ip_whitelist = ? WHERE id = ?", ("198.51.100.99/32", inv["id"]))
    con.commit()
    with TestClient(app, client=("198.51.100.10", 40000), base_url="https://share.example.com") as tightened_client:
        tightened_client.cookies.set(ANALYST_SESSION_COOKIE, sess.session_id)
        r_tight = tightened_client.get("/api/bootstrap", headers={"X-Proxied-By-Caddy": "true", **ua_headers})
        assert r_tight.status_code == 403
        assert r_tight.json()["error"] == "ip_not_whitelisted"

    con.execute("UPDATE remote_invites SET ip_whitelist = ? WHERE id = ?", ("198.51.100.10/32", inv["id"]))
    con.commit()
    with TestClient(app, client=("198.51.100.10", 40000), base_url="https://share.example.com") as bad_fp_client:
        bad_fp_client.cookies.set(ANALYST_SESSION_COOKIE, sess.session_id)
        r_fp = bad_fp_client.get(
            "/api/bootstrap",
            headers={
                "X-Proxied-By-Caddy": "true",
                "user-agent": "Mozilla/5.0 (Windows NT 10.0; Win64; x64; rv:125.0) Firefox/125.0",
            },
        )
        assert r_fp.status_code == 401
        assert r_fp.json()["error"] == "fingerprint_mismatch"
    assert mgr.validate_session(sess.session_id) is None


def test_bootstrap_projects_analyst_services_without_internal_secrets():
    raw_svc = {
        "service_id": "svc-a",
        "name": "Prod CDN",
        "is_active": True,
        "cmcd_enabled": True,
        "rum_enabled": True,
        "rum_log_period": 60,
        "fos_bucket": "secret-fos-bucket",
        "fos_region": "us-east",
        "cdn_url": "https://internal-origin.fastly.net",
        "cdn_service_id": "FASTLY123",
        "ngwaf_workspace_id": "ws-secret",
        "rum": {"cid_salt": "TOP_SECRET_SALT", "custom_condition": "req.url ~ '^/admin'"},
        "cron_stats": {"enabled": True},
        "status": {
            "schema": [{"name": "url", "type": "String"}, {"name": "cmcd_sid", "type": "String"}],
            "rum": {"internal_cursor": "secret"},
            "request": {"bucket_path": "s3://secret"},
        },
    }
    projected = bootstrap_mod._project_analyst_bootstrap_service(raw_svc)
    assert projected == {
        "service_id": "svc-a",
        "name": "Prod CDN",
        "is_active": True,
        "cmcd_enabled": True,
        "rum_enabled": True,
        "rum_log_period": 60,
        "status": {"schema": [{"name": "url", "type": "String"}, {"name": "cmcd_sid", "type": "String"}]},
    }
    for forbidden in (
        "fos_bucket",
        "fos_region",
        "cdn_url",
        "cdn_service_id",
        "ngwaf_workspace_id",
        "rum",
        "cron_stats",
    ):
        assert forbidden not in projected


def test_debug_router_blocks_remote_and_analyst_even_when_visibility_both():
    from backend.core.share_db import set_setting

    set_setting("query_debug_visibility", "both")
    app = FastAPI()
    app.include_router(bootstrap_mod.debug_router)

    with TestClient(app) as client:
        assert client.get("/api/debug/recent-postgres").status_code == 200

        r = client.get("/api/debug/recent-postgres", headers={"X-Proxied-By-Caddy": "true"})
        assert r.status_code == 403
        assert r.json()["detail"]["error"] == "admin_only"
        r_post = client.post("/api/debug/clear-postgres", headers={"X-Proxied-By-Caddy": "true"})
        assert r_post.status_code == 403
        assert r_post.json()["detail"]["error"] == "admin_only"


def test_control_room_live_endpoints_reject_historical_and_future_analyst_windows(monkeypatch):
    past_end = (datetime.now(UTC) - timedelta(hours=2)).isoformat().replace("+00:00", "Z")
    past_start = (datetime.now(UTC) - timedelta(hours=4)).isoformat().replace("+00:00", "Z")
    future_start = (datetime.now(UTC) + timedelta(hours=2)).isoformat().replace("+00:00", "Z")

    historical_sess = SimpleNamespace(
        service_ids=["svc-a"],
        query_window_hours=0,
        query_start_time=past_start,
        query_end_time=past_end,
        pii_policy={"mask_ips": True},
    )
    future_sess = SimpleNamespace(
        service_ids=["svc-a"],
        query_window_hours=0,
        query_start_time=future_start,
        query_end_time=None,
        pii_policy={"mask_ips": True},
    )
    rolling_sess = SimpleNamespace(
        service_ids=["svc-a"],
        query_window_hours=24,
        query_start_time=None,
        query_end_time=None,
        pii_policy={"mask_ips": True},
    )

    def _req(sess):
        return SimpleNamespace(
            state=SimpleNamespace(analyst_session=sess, is_remote=sess is not None),
            headers={},
            query_params={},
            path_params={"service_id": "svc-a"},
        )

    import asyncio

    with pytest.raises(HTTPException) as exc_seed:
        asyncio.run(
            control_room_mod.realtime_seed(
                request=_req(historical_sess), response=Response(), service_id="svc-a", _access="svc-a"
            )
        )
    assert exc_seed.value.status_code == 403
    assert exc_seed.value.detail["error"] == "time_window_expired"

    with pytest.raises(HTTPException) as exc_stream:
        import asyncio

        asyncio.run(
            control_room_mod.realtime_stream(request=_req(historical_sess), service_id="svc-a", _access="svc-a")
        )
    assert exc_stream.value.status_code == 403
    assert exc_stream.value.detail["error"] == "time_window_expired"

    with pytest.raises(HTTPException) as exc_err:
        import asyncio

        asyncio.run(
            control_room_mod.control_room_error_stream(
                request=_req(historical_sess), service_id="svc-a", _access="svc-a"
            )
        )
    assert exc_err.value.status_code == 403
    assert exc_err.value.detail["error"] == "time_window_expired"

    with pytest.raises(HTTPException) as exc_fut:
        control_room_mod._enforce_live_stream_window(_req(future_sess))
    assert exc_fut.value.status_code == 403
    assert exc_fut.value.detail["error"] == "time_window_future"

    control_room_mod._enforce_live_stream_window(_req(rolling_sess))
    control_room_mod._enforce_live_stream_window(_req(None))


def test_scoring_session_events_and_top_flagged_enforce_pii_policy(monkeypatch):
    masked_sess = SimpleNamespace(
        service_ids=["svc-a"],
        query_window_hours=24,
        query_start_time=None,
        query_end_time=None,
        pii_policy={"mask_ips": True},
    )
    unmasked_sess = SimpleNamespace(
        service_ids=["svc-a"],
        query_window_hours=24,
        query_start_time=None,
        query_end_time=None,
        pii_policy={"mask_ips": False},
    )

    def _req(sess):
        return SimpleNamespace(state=SimpleNamespace(analyst_session=sess), headers={}, query_params={})

    monkeypatch.setattr(scoring_mod, "_enforce_scoring_service_scope", lambda req, sid: None)
    monkeypatch.setattr(
        scoring_mod,
        "_fetch_session_events",
        lambda sid, sids, since_days=30, limit_per_sid=500, *, ts_predicate=None: {
            sids[0]: [{"ts": "2026-11-19T00:00:00Z", "ip": "203.0.113.9", "url": "/checkout", "status": 200}]
        },
    )

    with pytest.raises(HTTPException) as exc_masked:
        scoring_mod.scoring_session_events(
            request=_req(masked_sess), service_id="svc-a", sid="deadbeef1234", since_days=7
        )
    assert exc_masked.value.status_code == 403
    assert exc_masked.value.detail["error"] == "pii_policy_violation"

    res_unmasked = scoring_mod.scoring_session_events(
        request=_req(unmasked_sess), service_id="svc-a", sid="deadbeef1234", since_days=7
    )
    assert res_unmasked["event_count"] == 1

    scoring_mod._bust_analytics_cache("svc-a")
    monkeypatch.setattr(
        scoring_mod,
        "_prepare_scoring_query",
        lambda req, sid, hrs: ("request_facts", {"edge_score"}, "1=1", "disc"),
    )
    monkeypatch.setattr(
        scoring_mod,
        "_top_flagged_rows",
        lambda sid, src, pred, lim: [
            {"timestamp": "2026-11-19T00:00:00Z", "ip": "203.0.113.42", "edge_sid": "abcdef123456", "edge_score": 95}
        ],
    )
    flagged = scoring_mod.scoring_top_flagged(request=_req(masked_sess), service_id="svc-a", since_hours=24, limit=10)
    assert flagged["rows"][0]["ip"] != "203.0.113.42"
    assert flagged["rows"][0]["edge_sid"] == "[redacted]"


@pytest.mark.parametrize(
    "pii_key",
    sorted(share_db.SAVED_VIEW_PII_FILTER_KEYS),
)
def test_saved_views_hide_all_18_pii_filter_keys_when_mask_ips_true(pii_key):
    assert len(share_db.SAVED_VIEW_PII_FILTER_KEYS) == 18
    views = [
        SavedViewRecord(
            id="v-pii-list",
            service_id="svc-a",
            name="PII List View",
            filters_json=f'[{{"field": "{pii_key}", "op": "eq", "value": "secret"}}]',
        ),
        SavedViewRecord(
            id="v-pii-dict",
            service_id="svc-a",
            name="PII Dict View",
            filters_json=f'{{"filters": {{"{pii_key}": ["secret"]}}, "_view_extras": {{}}}}',
        ),
        SavedViewRecord(
            id="v-malformed",
            service_id="svc-a",
            name="Broken JSON",
            filters_json="{not-valid-json",
        ),
        SavedViewRecord(
            id="v-safe",
            service_id="svc-a",
            name="Safe Country View",
            filters_json='[{"field": "country", "op": "eq", "value": "US"}]',
        ),
    ]
    filtered = share_db.filter_saved_views_for_pii(views, {"mask_ips": True})
    assert [v.id for v in filtered] == ["v-safe"]

    unfiltered = share_db.filter_saved_views_for_pii(views, {"mask_ips": False})
    assert len(unfiltered) == 4


def test_views_router_filters_for_masked_analyst_and_blocks_analyst_mutations(monkeypatch):
    raw_views = [
        {
            "id": "v-ip",
            "service_id": "svc-a",
            "name": "Admin IP Trace",
            "filters_json": '[{"field": "client_ip", "value": "198.51.100.7"}]',
        },
        {
            "id": "v-ok",
            "service_id": "svc-a",
            "name": "5xx Status",
            "filters_json": '[{"field": "status", "value": "500"}]',
        },
    ]
    monkeypatch.setattr(alerts_mod.repo, "get_views", lambda sid: list(raw_views))

    analyst_req = SimpleNamespace(
        state=SimpleNamespace(
            analyst_session=SimpleNamespace(service_ids=["svc-a"], pii_policy={"mask_ips": True}),
            is_remote=True,
        ),
        headers={},
    )
    out = alerts_mod.list_views("svc-a", analyst_req, limit=100)
    assert [v["id"] for v in json.loads(out.body)] == ["v-ok"]

    admin_req = SimpleNamespace(state=SimpleNamespace(analyst_session=None, is_remote=False), headers={})
    out_admin = alerts_mod.list_views("svc-a", admin_req, limit=100)
    assert [v["id"] for v in json.loads(out_admin.body)] == ["v-ip", "v-ok"]

    assert "oip" not in remote_access._EXTRA_FORBIDDEN_FILTER_COLS
    assert "c_ip" in remote_access._EXTRA_FORBIDDEN_FILTER_COLS
    assert "edge_sid" in remote_access._PII_FORBIDDEN_FILTER_COLS


@pytest.mark.security_regression
def test_shared_pii_keys_and_saved_view_bypass_matrix() -> None:
    assert len(share_db.SHARED_PII_KEYS) == 18
    assert callable(share_db.saved_view_contains_pii)

    safe_dict_view = {"id": "safe-dict", "filters": {"pop": ["SJC"]}}
    safe_record = SavedViewRecord(
        id="safe-rec",
        service_id="svc-a",
        name="Safe Record",
        filters_json='[{"field": "status", "op": "eq", "value": "200"}]',
    )
    bypass_views = [
        {"id": "bad-malformed", "filters": "{not-valid-json"},
        {"id": "bypass-query-dict", "query": '[{"field": "c_ip", "op": "eq", "value": "1.2.3.4"}]'},
        SimpleNamespace(
            id="bypass-query-attr",
            filters_json="[]",
            query='{"filters": {"true-client-ip": ["1.2.3.4"]}}',
        ),
        {"id": "bypass-nested-query", "filters": {"query": '[{"field": "edge_sid", "value": "s1"}]'}},
        {"id": "bypass-no-op-value", "filters": [{"field": "client_ip", "eq": "198.51.100.4"}]},
        {"id": "bypass-multi-key", "filters": [{"field": "country", "column": "session_id", "value": "US"}]},
        {"id": "bypass-custom-fields", "filters": [{"field": "custom_fields['oip']", "value": "151.101.1.9"}]},
    ]
    kept = share_db.filter_saved_views_for_pii([safe_dict_view, safe_record, *bypass_views], {"mask_ips": True})
    kept_ids = [v["id"] if isinstance(v, dict) else v.id for v in kept]
    assert kept_ids == ["safe-dict", "safe-rec"]

    for bv in bypass_views:
        assert share_db.saved_view_contains_pii(bv) is True
    assert share_db.saved_view_contains_pii(safe_dict_view) is False

    masked = share_db.apply_pii_policy(
        {"oip": "151.101.1.51", "top_ips": ["203.0.113.9", "198.51.100.4"], "edge_sid": "sid-secret"},
        {"mask_ips": True},
    )
    assert masked["oip"] == "151.101.1.xxx"
    assert masked["top_ips"] == []
    assert masked["edge_sid"] == "[redacted]"


@pytest.mark.security_regression
def test_control_room_seed_sse_tick_expiry_and_error_scrubbing(monkeypatch: pytest.MonkeyPatch) -> None:
    import asyncio
    import json

    from backend.core.realtime import poller as rt_poller
    from backend.core.realtime import publisher as rt_publisher

    masked_sess = SimpleNamespace(
        service_ids=["svc-a"],
        query_window_hours=24,
        query_start_time=None,
        query_end_time=(datetime.now(UTC) + timedelta(minutes=10)).isoformat().replace("+00:00", "Z"),
        pii_policy={"mask_ips": True},
    )
    req = SimpleNamespace(
        state=SimpleNamespace(analyst_session=masked_sess, is_remote=True),
        headers={},
        query_params={},
        path_params={"service_id": "svc-a"},
        is_disconnected=lambda: asyncio.sleep(0, result=False),
    )

    raw_tick = {
        "timestamp": "2026-11-19T00:00:00Z",
        "top_ips": ["203.0.113.9"],
        "oip": "198.51.100.4",
        "edge_sid": "s-secret",
        "requests": 42,
    }
    monkeypatch.setattr(rt_publisher, "get_recent_ticks", lambda sid, n=60: [dict(raw_tick)] * 60)
    monkeypatch.setattr(rt_poller, "ensure_polling", lambda sid: None)

    seed_res = asyncio.run(
        control_room_mod.realtime_seed(request=req, response=Response(), service_id="svc-a", _access="svc-a")
    )
    assert seed_res.ticks[0]["top_ips"] == []
    assert seed_res.ticks[0]["oip"] == "198.51.100.xxx"
    assert seed_res.ticks[0]["edge_sid"] == "[redacted]"

    async def _fake_subscribe(_sid: str):
        yield dict(raw_tick)
        masked_sess.query_end_time = (datetime.now(UTC) - timedelta(seconds=5)).isoformat().replace("+00:00", "Z")
        yield {"timestamp": "2026-11-19T00:00:01Z", "top_ips": ["192.0.2.9"], "requests": 99}

    monkeypatch.setattr(rt_publisher, "subscribe", _fake_subscribe)

    async def _collect_sse() -> list[dict]:
        resp = await control_room_mod.realtime_stream(request=req, service_id="svc-a", _access="svc-a")
        collected: list[dict] = []
        async for item in resp.body_iterator:
            if isinstance(item, dict) and "data" not in item:
                continue
            text = (item.decode("utf-8") if isinstance(item, bytes) else str(item)).strip()
            if not text or text.startswith(":"):
                continue
            if text.startswith("data:"):
                text = text[5:].strip()
            collected.append(json.loads(text))
        return collected

    emitted = asyncio.run(_collect_sse())
    assert len(emitted) == 1
    assert emitted[0]["top_ips"] == []
    assert emitted[0]["oip"] == "198.51.100.xxx"
    assert emitted[0]["edge_sid"] == "[redacted]"

    events = [
        {
            "event_id": "ev-1",
            "oip": "151.101.1.44",
            "edge_sid": "sid-999",
            "url": "/cb?ip=198.51.100.44&v6=2001:db8::abcd",
            "ua": "Mozilla/5.0 Chrome/124.0.6367.91 Safari/537.36",
        }
    ]
    masked_events = control_room_mod._mask_error_events(events, req)
    assert masked_events[0]["oip"] == "151.101.1.xxx"
    assert masked_events[0]["edge_sid"] == "[redacted]"
    assert "198.51.100.44" not in masked_events[0]["url"]
    assert "198.51.100.xxx" in masked_events[0]["url"]
    assert "2001:db8::abcd" not in masked_events[0]["url"]
    assert masked_events[0]["ua"] == "Mozilla/5.0 Chrome/124.0.6367.91 Safari/537.36"


@pytest.mark.security_regression
def test_control_room_correlate_pii_window_and_bucket_merging(monkeypatch: pytest.MonkeyPatch) -> None:
    import asyncio

    from backend.models.common.provision import CorrelateRequest

    recent_start = (datetime.now(UTC) - timedelta(minutes=2)).isoformat().replace("+00:00", "Z")
    masked_sess = SimpleNamespace(
        service_ids=["svc-a"],
        query_window_hours=None,
        time_window_hours=1,
        query_start_time=recent_start,
        query_end_time=None,
        pii_policy={"mask_ips": True},
    )
    req = SimpleNamespace(
        state=SimpleNamespace(analyst_session=masked_sess, is_remote=True),
        headers={},
        query_params={},
        path_params={"service_id": "svc-a"},
    )

    captured_params: dict = {}

    def _fake_execute(_sql: str, params: dict):
        captured_params.update(params)
        return [
            {"value": "151.101.1.10", "aggregate_count": 3},
            {"value": "151.101.1.20", "aggregate_count": 5},
        ]

    fake_hs = SimpleNamespace(
        service_id="svc-a",
        client=SimpleNamespace(execute=_fake_execute),
        watermark_for=lambda _dom: SimpleNamespace(
            validate=lambda: None,
            coverage_end=datetime.now(UTC),
        ),
    )
    fake_reg = SimpleNamespace(resolve=lambda sid: fake_hs if sid == "svc-a" else None)

    for sess_dim in ("cookie_session", "edge_sid"):
        with pytest.raises(HTTPException) as exc_sid:
            asyncio.run(
                control_room_mod.control_room_correlate(
                    body=CorrelateRequest(dimension=sess_dim, window_minutes=30, limit=10),
                    service_id="svc-a",
                    request=req,
                    _access="svc-a",
                    registry=fake_reg,
                )
            )
        assert exc_sid.value.status_code == 403
        assert exc_sid.value.detail["error"] == "pii_policy_violation"

    corr = asyncio.run(
        control_room_mod.control_room_correlate(
            body=CorrelateRequest(dimension="oip", window_minutes=60, limit=10),
            service_id="svc-a",
            request=req,
            _access="svc-a",
            registry=fake_reg,
        )
    )
    assert corr["top"] == [{"value": "151.101.1.xxx", "count": 8}]
    assert captured_params["start"] >= datetime.now(UTC) - timedelta(minutes=3)

    url_hs = SimpleNamespace(
        service_id="svc-a",
        client=SimpleNamespace(
            execute=lambda _sql, _params: [
                {"value": "/proxy/203.0.113.5/status", "aggregate_count": 3},
                {"value": "/proxy/203.0.113.99/status", "aggregate_count": 2},
            ]
        ),
        watermark_for=lambda _dom: SimpleNamespace(
            validate=lambda: None,
            coverage_end=datetime.now(UTC),
        ),
    )
    corr_url = asyncio.run(
        control_room_mod.control_room_correlate(
            body=CorrelateRequest(dimension="url", window_minutes=60, limit=10),
            service_id="svc-a",
            request=req,
            _access="svc-a",
            registry=SimpleNamespace(resolve=lambda sid: url_hs if sid == "svc-a" else None),
        )
    )
    assert corr_url["top"] == [{"value": "/proxy/203.0.113.xxx/status", "count": 5}]

    mgr = tunnel.get_tunnel_manager()
    mgr.start_sharing(public_endpoint="https://share.example.com")
    monkeypatch.setattr(svcconfig, "load_config", lambda sid: {"service_id": sid} if sid == "svc-a" else None)
    inv = share_db.create_remote_invite(
        email="corr@example.com",
        name="Correlate Analyst",
        passcode="ocean-breeze-cabin-42",
        expires_at_utc=None,
        ip_whitelist=None,
        service_ids=["svc-a"],
        pii_policy={"mask_ips": True},
    )
    if tos := share_db.get_latest_tos():
        share_db.mark_tos_accepted(inv["id"], tos["version"])
    inv_row = share_db.get_remote_invite(inv["id"])
    assert inv_row is not None
    ua_str = "Mozilla/5.0 Chrome/125.0"
    http_sess = mgr.create_session(
        invite=inv_row, ip_address="198.51.100.20", user_agent=ua_str, headers={"user-agent": ua_str}
    )
    http_app = FastAPI()
    http_app.add_middleware(remote_access.RemoteAccessMiddleware)
    http_app.include_router(control_room_mod.router)
    req_hdrs = {
        "X-Proxied-By-Caddy": "true",
        "Origin": "https://share.example.com",
        "User-Agent": ua_str,
    }
    with TestClient(http_app, client=("198.51.100.20", 50000), base_url="https://share.example.com") as hc:
        hc.cookies.set(ANALYST_SESSION_COOKIE, http_sess.session_id)
        r_corr_gate = hc.post(
            "/api/services/svc-a/control-room/correlate",
            json={"dimension": "cookie_session", "window_minutes": 5, "limit": 5},
            headers=req_hdrs,
        )
        assert r_corr_gate.status_code == 403
        assert r_corr_gate.json()["error"] == "read_only"


def _provision_masked_http_analyst(
    monkeypatch: pytest.MonkeyPatch,
    *,
    email: str,
    client_ip: str = "198.51.100.20",
    ua_str: str = "Mozilla/5.0 Chrome/125.0",
) -> tuple[object, dict[str, str]]:
    from backend.core import fos_client

    mgr = tunnel.get_tunnel_manager()
    mgr.start_sharing(public_endpoint="https://share.example.com")
    monkeypatch.setattr(svcconfig, "load_config", lambda sid: {"service_id": sid} if sid == "svc-a" else None)
    monkeypatch.setattr(svcconfig, "get_active_service_id", lambda: "svc-a")
    monkeypatch.setattr(
        fos_client,
        "get_source_for_service",
        lambda sid: {"name": sid, "service_id": sid} if sid == "svc-a" else None,
    )
    inv = share_db.create_remote_invite(
        email=email,
        name="Masked Analyst",
        passcode="ocean-breeze-cabin-42",
        expires_at_utc=None,
        ip_whitelist=None,
        service_ids=["svc-a"],
        pii_policy={"mask_ips": True},
    )
    if tos := share_db.get_latest_tos():
        share_db.mark_tos_accepted(inv["id"], tos["version"])
    inv_row = share_db.get_remote_invite(inv["id"])
    assert inv_row is not None
    sess = mgr.create_session(invite=inv_row, ip_address=client_ip, user_agent=ua_str, headers={"user-agent": ua_str})
    headers = {
        "X-Proxied-By-Caddy": "true",
        "Origin": "https://share.example.com",
        "User-Agent": ua_str,
    }
    return sess, headers


@pytest.mark.security_regression
def test_high_scale_mask_client_ip_rows_redacts_custom_fields_client_id_and_url_ips() -> None:
    from backend.routers.admin import high_scale as high_scale_mod

    rows = [
        {
            "event_id": "evt-1",
            "client_ip": "203.0.113.55",
            "client_id": "cid-secret-42",
            "url": "/callback?client=198.51.100.44&v6=2001:db8:85a3::8a2e:370:7334",
            "ua": "Mozilla/5.0 (Macintosh) Chrome/131.0.0.0 Safari/537.36",
            "custom_fields": {
                "oip": "151.101.1.10",
                "cookie_session": "sess-secret-99",
                "x-forwarded-for": "198.51.100.1, 203.0.113.2",
                "note": "upstream peer 192.0.2.77",
            },
        }
    ]
    masked_ctx = SimpleNamespace(
        service_id="svc-a",
        analyst_session=SimpleNamespace(service_ids=["svc-a"], pii_policy={"mask_ips": True}),
    )
    returned = high_scale_mod._mask_client_ip_rows(rows, masked_ctx)
    assert returned is rows
    row = rows[0]
    assert row["client_ip"] == "203.0.113.xxx"
    assert row["client_id"] == "[redacted]"
    assert row["url"] == "/callback?client=198.51.100.xxx&v6=2001:db8:85a3::"
    assert row["ua"] == "Mozilla/5.0 (Macintosh) Chrome/131.0.0.0 Safari/537.36"
    assert row["custom_fields"]["oip"] == "151.101.1.xxx"
    assert row["custom_fields"]["cookie_session"] == "[redacted]"
    assert row["custom_fields"]["x-forwarded-for"] == "198.51.100.xxx, 203.0.113.xxx"
    assert row["custom_fields"]["note"] == "upstream peer 192.0.2.xxx"
    assert share_db.mask_ip_or_chain("198.51.100.xxx, 203.0.113.xxx") == "198.51.100.xxx, 203.0.113.xxx"
    assert share_db.mask_ip_or_chain("198.51.100.xxx, 2001:db8:abcd::") == "198.51.100.xxx, 2001:db8:abcd::"
    assert share_db.mask_ip_or_chain("203.0.113.7, 198.51.100.xxx") == "[redacted]"
    assert share_db.mask_ip_or_chain("Hello, world") == "[redacted]"
    assert share_db.mask_ip_or_chain("999.999.999.xxx, 203.0.113.2") == "[redacted]"


@pytest.mark.security_regression
def test_control_room_seed_stream_and_error_events_scrub_nested_embedded_ips(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import asyncio
    import json

    from backend.core.realtime import poller as rt_poller
    from backend.core.realtime import publisher as rt_publisher

    raw_tick = {
        "timestamp": "2026-11-19T00:00:00Z",
        "top_ips": ["203.0.113.9"],
        "msg": "tick msg 192.0.2.88",
        "recent_errors": [
            {
                "msg": "origin timeout talking to 203.0.113.55 on port 443",
                "ua": "Mozilla/5.0 (Macintosh) Chrome/131.0.0.0 Safari/537.36 client=198.51.100.77",
                "detail": "reset by peer 2001:db8:85a3::8a2e:370:7334",
                "client_ip": "203.0.113.55",
                "x-forwarded-for": "198.51.100.1, 203.0.113.2",
                "edge_sid": "sid-secret-1",
            }
        ],
    }
    monkeypatch.setattr(rt_publisher, "get_recent_ticks", lambda sid, n=60: [dict(raw_tick)] * 60)
    monkeypatch.setattr(rt_poller, "ensure_polling", lambda sid: None)

    sess, req_hdrs = _provision_masked_http_analyst(monkeypatch, email="rt-scrub@example.com")
    http_app = FastAPI()
    http_app.add_middleware(remote_access.RemoteAccessMiddleware)
    http_app.include_router(control_room_mod.router)

    with TestClient(http_app, client=("198.51.100.20", 50000), base_url="https://share.example.com") as hc:
        hc.cookies.set(ANALYST_SESSION_COOKIE, sess.session_id)
        r_seed = hc.get("/api/services/svc-a/realtime-seed", headers=req_hdrs)
        assert r_seed.status_code == 200, r_seed.text
        t0 = r_seed.json()["ticks"][0]
        assert t0["top_ips"] == []
        assert t0["msg"] == "tick msg 192.0.2.xxx"
        err0 = t0["recent_errors"][0]
        assert err0["msg"] == "origin timeout talking to 203.0.113.xxx on port 443"
        assert err0["ua"] == "Mozilla/5.0 (Macintosh) Chrome/131.0.0.0 Safari/537.36 client=198.51.100.xxx"
        assert err0["detail"] == "reset by peer 2001:db8:85a3::"
        assert err0["client_ip"] == "203.0.113.xxx"
        assert err0["x-forwarded-for"] == "198.51.100.xxx, 203.0.113.xxx"
        assert err0["edge_sid"] == "[redacted]"

    masked_req = SimpleNamespace(
        state=SimpleNamespace(
            analyst_session=SimpleNamespace(
                service_ids=["svc-a"],
                query_window_hours=24,
                query_start_time=None,
                query_end_time=None,
                pii_policy={"mask_ips": True},
            ),
            is_remote=True,
        ),
        headers={},
        query_params={},
        path_params={"service_id": "svc-a"},
        is_disconnected=lambda: asyncio.sleep(0, result=False),
    )

    async def _single_tick_sub(_sid: str):
        yield dict(raw_tick)

    monkeypatch.setattr(rt_publisher, "subscribe", _single_tick_sub)

    async def _read_sse() -> list[dict]:
        resp = await control_room_mod.realtime_stream(request=masked_req, service_id="svc-a", _access="svc-a")
        items: list[dict] = []
        async for chunk in resp.body_iterator:
            if isinstance(chunk, dict) and "data" not in chunk:
                continue
            txt = (chunk.decode("utf-8") if isinstance(chunk, bytes) else str(chunk)).strip()
            if txt.startswith("data:"):
                txt = txt[5:].strip()
            if txt and not txt.startswith(":"):
                items.append(json.loads(txt))
        return items

    sse_ticks = asyncio.run(_read_sse())
    assert len(sse_ticks) == 1
    assert sse_ticks[0]["msg"] == "tick msg 192.0.2.xxx"
    assert sse_ticks[0]["recent_errors"][0]["msg"] == "origin timeout talking to 203.0.113.xxx on port 443"
    assert "Chrome/131.0.0.0" in sse_ticks[0]["recent_errors"][0]["ua"]
    assert "198.51.100.77" not in sse_ticks[0]["recent_errors"][0]["ua"]
    assert "2001:db8:85a3::8a2e:370:7334" not in sse_ticks[0]["recent_errors"][0]["detail"]

    nested_events = [
        {
            "event_id": "ev-nested",
            "client_ip": "203.0.113.55",
            "edge_sid": "sid-nested",
            "ua": "Mozilla/5.0 Chrome/131.0.0.0 client=198.51.100.77",
            "nested_detail": {
                "inner_msg": "inner 192.0.2.77",
                "inner_tuple": ("peer 2001:db8:abcd::99",),
            },
        }
    ]
    masked_nested = control_room_mod._mask_error_events(nested_events, masked_req)
    assert masked_nested[0]["client_ip"] == "203.0.113.xxx"
    assert masked_nested[0]["edge_sid"] == "[redacted]"
    assert masked_nested[0]["ua"] == "Mozilla/5.0 Chrome/131.0.0.0 client=198.51.100.xxx"
    assert masked_nested[0]["nested_detail"]["inner_msg"] == "inner 192.0.2.xxx"
    assert masked_nested[0]["nested_detail"]["inner_tuple"] == ("peer 2001:db8:abcd::",)


@pytest.mark.security_regression
def test_saved_view_contains_pii_preserves_safe_bracket_scalars_and_blocks_normalized_pii_keys() -> None:
    safe_views = [
        {"id": "safe-bracket-clause", "filters_json": '[{"field": "ua", "op": "contains", "value": "[bot]"}]'},
        {"id": "safe-bracket-list", "filters": {"ua": ["[WARN] upstream timeout"]}},
        {"id": "safe-brace-clause", "filters_json": '[{"field": "ua", "op": "eq", "value": "{ok"}]'},
        {"id": "safe-json-array-str", "filters_json": '[{"field": "ua", "op": "eq", "value": "[\\"safe\\"]"}]'},
        {
            "id": "safe-norm-status",
            "filters": {"filter_status": ["200"], "xfilter_pop": ["SJC"], "status_2": ["503"], "response_1": ["ok"]},
        },
    ]
    blocked_views = [
        {"id": "norm-filter-prefix", "filters": {"filter_client_ip": ["203.0.113.7"]}},
        {"id": "norm-xfilter-prefix", "filters": {"xfilter_cookie_session": ["sess-1"]}},
        {
            "id": "multi-bucket-list",
            "filters": {
                "cookie_session": [
                    {"mode": "include", "values": ["sess-1"]},
                    {"mode": "exclude", "values": ["sess-2"]},
                ]
            },
        },
        {"id": "norm-punct-key", "filters": {"c!l!i!e!n!t!_!i!p": ["203.0.113.8"]}},
        {"id": "norm-cf-prefix", "filters_json": '[{"field": "custom_fields[\'_cf_cookie_session\']", "value": "s"}]'},
        {"id": "name-pattern-sibling", "filters": [{"name": "client_ip", "pattern": "203.0.113.*"}]},
        {"id": "name-match-sibling", "filters": [{"name": "oip", "match": "151.101.1.10"}]},
        {"id": "name-val-sibling", "filters": [{"name": "edge_sid", "val": "sid-1"}]},
        {
            "id": "embedded-json-pii",
            "filters_json": '[{"field": "ua", "op": "eq", "value": "{\\"client_ip\\": \\"198.51.100.1\\"}"}]',
        },
        {"id": "malformed-root", "filters_json": "{not-valid-json"},
    ]

    for sv in safe_views:
        assert share_db.saved_view_contains_pii(sv) is False, f"Falsely flagged safe view: {sv['id']}"
    for bv in blocked_views:
        assert share_db.saved_view_contains_pii(bv) is True, f"Missed PII view: {bv['id']}"

    kept = share_db.filter_saved_views_for_pii([*safe_views, *blocked_views], {"mask_ips": True})
    assert [v["id"] for v in kept] == [v["id"] for v in safe_views]


@pytest.mark.security_regression
def test_rum_waterfall_and_request_log_enforce_analyst_window_clamping(monkeypatch: pytest.MonkeyPatch) -> None:
    from backend.core.request_context import build_request_context
    from backend.routers.rum import analytics as rum_analytics_mod
    from tests.conftest import override_request_context

    win_start = datetime(2026, 12, 8, 10, 0, 0, tzinfo=UTC)
    win_end = datetime(2026, 12, 8, 11, 0, 0, tzinfo=UTC)
    tb = remote_access.TimeBounds(start=win_start, end=win_end)
    session = SimpleNamespace(
        service_ids=["svc-a"],
        role="analyst_masked",
        query_start_time=win_start.isoformat(),
        query_end_time=win_end.isoformat(),
        query_window_hours=None,
        pii_policy={"mask_ips": True},
    )
    executed: list[tuple[str, dict]] = []

    class _FakeChClient:
        def execute(self, sql: str, params: dict | None = None):
            executed.append((sql, dict(params or {})))
            if "rum_waterfall_req" in sql:
                return [
                    {
                        "timestamp": datetime(2026, 12, 8, 10, 2, 0, tzinfo=UTC),
                        "rid": "r1",
                        "trace_id": "t1",
                        "edge_sid": "e1",
                        "method": "GET",
                        "url": "/index.html",
                        "host": "example.com",
                        "status": 200,
                        "cache": "HIT",
                        "pop": "SJC",
                        "elapsed_ms": 12.0,
                        "ttfb_ms": 4.0,
                        "origin_ttfb_ms": None,
                        "origin_ttlb_ms": None,
                        "client_ip": "198.51.100.77",
                    }
                ]
            if "rum_request_log" in sql:
                return [
                    {
                        "timestamp": datetime(2026, 12, 8, 10, 30, 0, tzinfo=UTC),
                        "rid": "r1",
                        "method": "GET",
                        "url": "/index.html",
                        "host": "example.com",
                        "status": 200,
                        "cache": "HIT",
                        "pop": "SJC",
                        "country": "US",
                        "city": "San Jose",
                        "region": "CA",
                        "asn": 15169,
                        "elapsed_ms": 12.0,
                        "ttfb_ms": 4.0,
                        "resp_bytes": 512,
                        "client_ip": "198.51.100.77",
                        "ua": "Mozilla/5.0",
                        "proto": "HTTP/2",
                        "tls": "TLSv1.3",
                    }
                ]
            return []

    hs_svc = SimpleNamespace(service_id="svc-a", client=_FakeChClient())
    monkeypatch.setattr(
        "backend.high_scale.ingest_controller.get_high_scale_service_registry",
        lambda: SimpleNamespace(resolve=lambda _sid: hs_svc),
    )

    app = FastAPI()
    app.include_router(rum_analytics_mod.rum_analytics_router)
    source = {"service_id": "svc-a", "name": "svc-a"}
    app.dependency_overrides[build_request_context] = override_request_context(
        source=source, session=session, time_bounds=tb
    )

    with TestClient(app) as client:
        # Out-of-window timestamp must be rejected with 400 time_range_empty before any ClickHouse query.
        r_wf_oob = client.get("/svc-a/rum/waterfall", params={"rid": "r1", "timestamp": "2026-12-08T09:58:00Z"})
        assert r_wf_oob.status_code == 400
        assert r_wf_oob.json()["detail"]["time_range_empty"] is True
        assert executed == []

        r_rl_oob = client.get("/svc-a/rum/request-log", params={"req_id": "r1", "timestamp": "2026-12-08T09:00:00Z"})
        assert r_rl_oob.status_code == 400
        assert r_rl_oob.json()["detail"]["time_range_empty"] is True
        assert executed == []

        # Boundary-adjacent timestamp (10:02) must clamp +/-5m to [10:00, 10:07], never leaking into 09:57.
        r_wf_ok = client.get("/svc-a/rum/waterfall", params={"rid": "r1", "timestamp": "2026-12-08T10:02:00Z"})
        assert r_wf_ok.status_code == 200
        assert executed
        for _sql, p in executed:
            assert p["start"] == win_start
            assert p["end"] == datetime(2026, 12, 8, 10, 7, 0, tzinfo=UTC)
        assert r_wf_ok.json()["waterfall"]["spans"][0]["client_ip"] == "198.51.100.xxx"

        # Omitted timestamp in waterfall must scan only [win_start, win_end], not [now-24h, now].
        executed.clear()
        r_wf_omitted = client.get("/svc-a/rum/waterfall", params={"rid": "r1"})
        assert r_wf_omitted.status_code == 200
        for _sql, p in executed:
            assert p["start"] == win_start
            assert p["end"] == win_end

        # Boundary-adjacent request-log timestamp (10:30) must clamp +/-2h to [10:00, 11:00].
        executed.clear()
        r_rl_ok = client.get("/svc-a/rum/request-log", params={"req_id": "r1", "timestamp": "2026-12-08T10:30:00Z"})
        assert r_rl_ok.status_code == 200
        assert len(executed) == 1
        assert executed[0][1]["start"] == win_start
        assert executed[0][1]["end"] == win_end
        assert r_rl_ok.json()["request"]["client_ip"] == "[redacted]"

        # Masked analysts cannot pivot on session token edge_sid or trigger 500 on extreme timestamps.
        r_wf_sid = client.get("/svc-a/rum/waterfall", params={"edge_sid": "sess-secret"})
        assert r_wf_sid.status_code == 403
        r_wf_ext = client.get("/svc-a/rum/waterfall", params={"rid": "r1", "timestamp": "0001-01-01T00:00:00Z"})
        assert r_wf_ext.status_code == 400

        # Omitted timestamp in request-log must scan [win_start, win_end].
        executed.clear()
        r_rl_omitted = client.get("/svc-a/rum/request-log", params={"req_id": "r1"})
        assert r_rl_omitted.status_code == 200
        assert executed[0][1]["start"] == win_start
        assert executed[0][1]["end"] == win_end


@pytest.mark.security_regression
def test_dashboard_bubbleup_clamps_explicit_epoch_and_default_baseline_windows(monkeypatch) -> None:
    from datetime import UTC, datetime
    from types import SimpleNamespace

    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from backend.core.request_context import RequestContext, build_request_context
    from backend.routers import dashboard as dashboard_router
    from backend.utils.remote_access import TimeBounds

    win_start = datetime(2026, 12, 8, 10, 0, 0, tzinfo=UTC)
    win_end = datetime(2026, 12, 8, 12, 0, 0, tzinfo=UTC)
    tb = TimeBounds(start=win_start, end=win_end)
    session = SimpleNamespace(
        role="analyst_masked",
        pii_policy={"mask_ips": True},
        service_ids=["svc-a"],
        query_start_time=win_start.isoformat(),
        query_end_time=win_end.isoformat(),
        query_window_hours=None,
    )
    executed: list[tuple[str, dict]] = []

    class _FakeChClient:
        def execute(self, sql, params=None):
            executed.append((sql, dict(params or {})))
            return [{"sel_total": 0, "base_total": 0}]

    hs_svc = SimpleNamespace(service_id="svc-a", client=_FakeChClient())
    monkeypatch.setattr(
        "backend.high_scale.ingest_controller.get_high_scale_service_registry",
        lambda: SimpleNamespace(resolve=lambda _sid: hs_svc),
    )

    app = FastAPI()
    app.include_router(dashboard_router.router)
    source = {"service_id": "svc-a", "name": "svc-a"}

    def _override_ctx() -> RequestContext:
        return RequestContext(
            service_id="svc-a",
            source=source,
            telemetry=SimpleNamespace(),
            analyst_session=session,
            time_bounds=tb,
        )

    app.dependency_overrides[build_request_context] = _override_ctx

    with TestClient(app) as client:
        # (a) Explicit out-of-window ISO & epoch-int baseline -> 400 time_range_empty before any ClickHouse query.
        for bad_base in (
            {"baseline_start_time": "2026-12-08T08:00:00Z", "baseline_end_time": "2026-12-08T09:00:00Z"},
            {"baseline_start_time": 1_765_180_800, "baseline_end_time": 1_765_184_400},
        ):
            r_oob = client.post(
                "/api/dashboard/bubbleup",
                json={
                    "service_id": "svc-a",
                    "start_time": "2026-12-08T10:30:00Z",
                    "end_time": "2026-12-08T11:30:00Z",
                    **bad_base,
                },
            )
            assert r_oob.status_code == 400
            assert r_oob.json()["detail"]["time_range_empty"] is True
            assert executed == []

        # (b) Partial-overlap explicit baseline clamps base_start to win_start.
        r_partial = client.post(
            "/api/dashboard/bubbleup",
            json={
                "service_id": "svc-a",
                "start_time": "2026-12-08T11:00:00Z",
                "end_time": "2026-12-08T12:00:00Z",
                "baseline_start_time": "2026-12-08T09:30:00Z",
                "baseline_end_time": "2026-12-08T10:45:00Z",
            },
        )
        assert r_partial.status_code == 200
        assert len(executed) == 1
        assert executed[0][1]["base_start"] == win_start
        assert executed[0][1]["base_end"] == datetime(2026, 12, 8, 10, 45, 0, tzinfo=UTC)

        # (c) Omitted baseline with [10:30Z, 11:00Z] clamps default [10:00Z, 10:30Z].
        executed.clear()
        r_default_ok = client.post(
            "/api/dashboard/bubbleup",
            json={
                "service_id": "svc-a",
                "start_time": "2026-12-08T10:30:00Z",
                "end_time": "2026-12-08T11:00:00Z",
            },
        )
        assert r_default_ok.status_code == 200
        assert executed[0][1]["base_start"] == win_start
        assert executed[0][1]["base_end"] == datetime(2026, 12, 8, 10, 30, 0, tzinfo=UTC)

        # (d) Omitted baseline when sel_start == win_start ([10:00Z, 11:00Z]) -> 400 time_range_empty before ClickHouse.
        executed.clear()
        r_default_oob = client.post(
            "/api/dashboard/bubbleup",
            json={
                "service_id": "svc-a",
                "start_time": "2026-12-08T10:00:00Z",
                "end_time": "2026-12-08T11:00:00Z",
            },
        )
        assert r_default_oob.status_code == 400
        assert r_default_oob.json()["detail"]["time_range_empty"] is True
        assert executed == []


@pytest.mark.security_regression
def test_insights_patterns_clamps_baseline_rejects_nonfinite_and_scrubs_ipv6(monkeypatch) -> None:
    from datetime import UTC, datetime
    from types import SimpleNamespace

    from fastapi import FastAPI
    from fastapi.testclient import TestClient
    from pydantic import ValidationError

    from backend.core.request_context import RequestContext, build_request_context
    from backend.repositories.patterns import PatternsRequest
    from backend.routers import insights as insights_router
    from backend.utils.remote_access import TimeBounds

    win_start = datetime(2026, 12, 8, 10, 0, 0, tzinfo=UTC)
    win_end = datetime(2026, 12, 8, 12, 0, 0, tzinfo=UTC)
    tb = TimeBounds(start=win_start, end=win_end)
    session = SimpleNamespace(
        role="analyst_masked",
        pii_policy={"mask_ips": True},
        service_ids=["svc-a"],
        query_start_time=win_start.isoformat(),
        query_end_time=win_end.isoformat(),
        query_window_hours=None,
    )
    executed: list[tuple[str, dict]] = []

    class _FakeChClient:
        def execute(self, sql, params=None):
            executed.append((sql, dict(params or {})))
            if "count(" in sql.lower() and "groupArraySample" in sql:
                return [
                    {
                        "url": "/users/2001:db8::1/profile",
                        "sample_req_ids": ["rid-1"],
                        "sample_timestamps": [int(win_start.timestamp()) + 60],
                        "w_count": 10,
                        "b_count": 0,
                    }
                ]
            return []

    hs_svc = SimpleNamespace(service_id="svc-a", client=_FakeChClient())
    monkeypatch.setattr(
        "backend.high_scale.ingest_controller.get_high_scale_service_registry",
        lambda: SimpleNamespace(resolve=lambda _sid: hs_svc),
    )
    monkeypatch.setattr("backend.high_scale.insights.evaluator._use_materialized_cf", lambda _client: False)
    monkeypatch.setattr("backend.routers.insights.record_insights_request", lambda _sid: None)

    app = FastAPI()
    app.include_router(insights_router.router)

    def _override_ctx() -> RequestContext:
        return RequestContext(
            service_id="svc-a",
            source={"service_id": "svc-a", "name": "svc-a"},
            telemetry=SimpleNamespace(),
            analyst_session=session,
            time_bounds=tb,
        )

    app.dependency_overrides[build_request_context] = _override_ctx

    with TestClient(app) as client:
        with pytest.raises(ValidationError):
            PatternsRequest(service_id="svc-a", window_size_hrs=float("nan"), baseline_hours=1.0)
        for bad_hrs in (1e20, -1.0, "nan", "inf"):
            r_bad = client.post(
                "/api/insights/patterns",
                json={"service_id": "svc-a", "window_size_hrs": bad_hrs, "baseline_hours": 1.0},
            )
            assert r_bad.status_code == 422
            assert executed == []

        r_ok = client.post(
            "/api/insights/patterns",
            json={"service_id": "svc-a", "window_size_hrs": 1.0, "baseline_hours": 8760.0},
        )
        assert r_ok.status_code == 200, r_ok.text
        assert len(executed) >= 1
        params = executed[0][1]
        assert params["baseline_start"] >= win_start
        clusters = r_ok.json()["clusters"]
        assert clusters
        assert "2001:db8::1" not in clusters[0]["sample_urls"][0]


@pytest.mark.security_regression
def test_rum_analytics_scrubs_ips_and_isolates_subminute_analyst_cache(monkeypatch) -> None:
    from datetime import UTC, datetime
    from types import SimpleNamespace

    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from backend.core.request_context import RequestContext, build_request_context
    from backend.routers.rum import analytics as rum_analytics_mod
    from backend.utils.remote_access import TimeBounds

    rum_analytics_mod._analytics_cache.clear()
    ch_calls: list[tuple[str, str]] = []
    unmasked_sample = {
        "no_data": False,
        "beacon_count": 2,
        "worst_pages": [
            {
                "path": "/checkout?ip=198.51.100.9&v6=2001:db8:1:2::9",
                "views": 2,
                "avg_load_time": 120.0,
                "lcp_p75": 1.5,
                "cls_p75": 0.02,
                "error_rate": 0.0,
            }
        ],
        "errors": [
            {
                "message": "Timeout to 203.0.113.7",
                "file": "/js/2001:db8::42/app.js",
                "line": 1,
                "col": 1,
                "count": 1,
            }
        ],
        "slowest_urls": [
            {
                "url": "https://cdn.example/x?client=192.0.2.5",
                "requests": 2,
                "avg": 100.0,
                "p50": 95.0,
                "p95": 110.0,
                "p99": 115.0,
            }
        ],
    }

    def _fake_hs_rum_analytics(_svc, s_time, e_time, _filters):
        ch_calls.append((s_time, e_time))
        return {
            **unmasked_sample,
            "worst_pages": [dict(x) for x in unmasked_sample["worst_pages"]],
            "errors": [dict(x) for x in unmasked_sample["errors"]],
            "slowest_urls": [dict(x) for x in unmasked_sample["slowest_urls"]],
        }

    hs_svc = SimpleNamespace(client=object(), watermark="wm1")
    monkeypatch.setattr("backend.high_scale.rum.rum_analytics", _fake_hs_rum_analytics)
    monkeypatch.setattr("backend.high_scale.rum.parse_rum_filters", lambda _f: {})
    monkeypatch.setattr(
        "backend.high_scale.ingest_controller.get_high_scale_service_registry",
        lambda: SimpleNamespace(resolve=lambda _sid: hs_svc),
    )

    state = {"ctx": None}
    app = FastAPI()
    app.include_router(rum_analytics_mod.rum_analytics_router)
    app.dependency_overrides[build_request_context] = lambda: state["ctx"]

    with TestClient(app) as client:
        # 1. Admin populates minute-bucketed cache covering 10:00:00..10:01:59
        state["ctx"] = RequestContext(
            service_id="svc-rum",
            source={"service_id": "svc-rum", "name": "svc-rum"},
            telemetry=SimpleNamespace(),
            analyst_session=None,
            time_bounds=TimeBounds(
                start=datetime(2026, 12, 8, 10, 0, 0, tzinfo=UTC),
                end=datetime(2026, 12, 8, 10, 1, 59, tzinfo=UTC),
            ),
        )
        r_admin = client.get(
            "/svc-rum/rum/analytics",
            params={"start_time": "2026-12-08T10:00:00Z", "end_time": "2026-12-08T10:01:59Z"},
        )
        assert r_admin.status_code == 200
        assert "198.51.100.9" in r_admin.text

        # 2. Sub-minute masked analyst must NOT hit admin cache and must receive scrubbed text
        state["ctx"] = RequestContext(
            service_id="svc-rum",
            source={"service_id": "svc-rum", "name": "svc-rum"},
            telemetry=SimpleNamespace(),
            analyst_session=SimpleNamespace(
                role="analyst_masked",
                pii_policy=None,
                service_ids=["svc-rum"],
                query_start_time="2026-12-08T10:00:30Z",
                query_end_time="2026-12-08T10:01:15Z",
                query_window_hours=None,
            ),
            time_bounds=TimeBounds(
                start=datetime(2026, 12, 8, 10, 0, 30, tzinfo=UTC),
                end=datetime(2026, 12, 8, 10, 1, 15, tzinfo=UTC),
            ),
        )
        r_analyst = client.get(
            "/svc-rum/rum/analytics",
            params={"start_time": "2026-12-08T10:00:00Z", "end_time": "2026-12-08T10:01:59Z"},
        )
        assert r_analyst.status_code == 200
        assert len(ch_calls) == 2
        assert "198.51.100.9" not in r_analyst.text
        assert "2001:db8:1:2::9" not in r_analyst.text
        assert "2001:db8::42" not in r_analyst.text
        assert "203.0.113.7" not in r_analyst.text
        assert "192.0.2.5" not in r_analyst.text
        assert "198.51.100.xxx" in r_analyst.text
        assert "2001:db8:1::" in r_analyst.text

        # 3. Cached unmasked entry stays intact on unmasked repeat read
        state["ctx"] = RequestContext(
            service_id="svc-rum",
            source={"service_id": "svc-rum", "name": "svc-rum"},
            telemetry=SimpleNamespace(),
            analyst_session=None,
            time_bounds=TimeBounds(
                start=datetime(2026, 12, 8, 10, 0, 0, tzinfo=UTC),
                end=datetime(2026, 12, 8, 10, 1, 59, tzinfo=UTC),
            ),
        )
        r_admin_again = client.get(
            "/svc-rum/rum/analytics",
            params={"start_time": "2026-12-08T10:00:00Z", "end_time": "2026-12-08T10:01:59Z"},
        )
        assert r_admin_again.status_code == 200
        assert "198.51.100.9" in r_admin_again.text
        assert len(ch_calls) == 2


def test_rum_analytics_cache_hit_reports_cached_and_ignores_watermark_changes(monkeypatch) -> None:
    from datetime import UTC, datetime
    from types import SimpleNamespace

    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from backend.core.request_context import RequestContext, build_request_context
    from backend.routers.rum import analytics as rum_analytics_mod
    from backend.utils.remote_access import TimeBounds

    monkeypatch.setenv("DEBUG_RESPONSES", "1")
    rum_analytics_mod._analytics_cache.clear()
    ch_calls: list[int] = []
    shared_client = object()
    state = {"svc": SimpleNamespace(client=shared_client, watermark="wm-1"), "memo_hit": False}

    def _fake_hs_rum_analytics(_svc, _s_time, _e_time, _filters):
        ch_calls.append(1)
        memo_hit = state["memo_hit"]
        return {
            "no_data": False,
            "beacon_count": 3,
            "is_cached": memo_hit,
            "_response_cache": {"state": "hit" if memo_hit else "miss", "ttl_seconds": 30.0, "prewarmer": False},
        }

    monkeypatch.setattr("backend.high_scale.rum.rum_analytics", _fake_hs_rum_analytics)
    monkeypatch.setattr("backend.high_scale.rum.parse_rum_filters", lambda _f: {})
    monkeypatch.setattr(
        "backend.high_scale.ingest_controller.get_high_scale_service_registry",
        lambda: SimpleNamespace(resolve=lambda _sid: state["svc"]),
    )

    ctx = RequestContext(
        service_id="svc-rum-cache",
        source={"service_id": "svc-rum-cache", "name": "svc-rum-cache"},
        telemetry=SimpleNamespace(),
        analyst_session=None,
        time_bounds=TimeBounds(
            start=datetime(2026, 12, 8, 10, 0, 0, tzinfo=UTC),
            end=datetime(2026, 12, 8, 10, 5, 0, tzinfo=UTC),
        ),
    )
    app = FastAPI()
    app.include_router(rum_analytics_mod.rum_analytics_router)
    app.dependency_overrides[build_request_context] = lambda: ctx

    params = {"start_time": "2026-12-08T10:00:00Z", "end_time": "2026-12-08T10:05:00Z"}
    with TestClient(app) as client:
        r_miss = client.get("/svc-rum-cache/rum/analytics", params=params)
        assert r_miss.status_code == 200
        body_miss = r_miss.json()
        assert body_miss["_is_cached"] is False
        assert body_miss["is_cached"] is False
        assert body_miss["_response_cache"]["state"] == "miss"
        assert len(ch_calls) == 1

        # Fresh wrapper with updated watermark sharing the same client must still hit router cache.
        state["svc"] = SimpleNamespace(client=shared_client, watermark="wm-2")
        r_hit = client.get("/svc-rum-cache/rum/analytics", params=params)
        assert r_hit.status_code == 200
        body_hit = r_hit.json()
        assert body_hit["_is_cached"] is True
        assert body_hit["is_cached"] is True
        assert body_hit["_response_cache"] == {"state": "hit", "ttl_seconds": 60.0, "prewarmer": False}
        assert len(ch_calls) == 1

        # Clearing router cache while underlying _rum_memo hits must still surface _is_cached=True.
        rum_analytics_mod._analytics_cache.clear()
        state["memo_hit"] = True
        r_memo_hit = client.get("/svc-rum-cache/rum/analytics", params=params)
        assert r_memo_hit.status_code == 200
        body_memo_hit = r_memo_hit.json()
        assert body_memo_hit["_is_cached"] is True
        assert body_memo_hit["is_cached"] is True
        assert body_memo_hit["_response_cache"]["state"] == "hit"
        assert len(ch_calls) == 2
