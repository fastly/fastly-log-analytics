"""Unit and route tests for High-Scale browser HTTP caching (ETag, 304, Cache-Control, Clear-Site-Data)."""

from __future__ import annotations

from unittest.mock import AsyncMock, patch

from backend import config as svcconfig
from backend.core import share_db
from backend.routers import bootstrap
from backend.utils import tunnel
from backend.utils.http_cache import (
    BOOTSTRAP_CACHE_CONTROL,
    CATALOG_FALLBACK_CACHE_CONTROL,
    CATALOG_FALLBACK_SURROGATE_CONTROL,
    CATALOG_IMMUTABLE_CACHE_CONTROL,
    CATALOG_IMMUTABLE_SURROGATE_CONTROL,
    EXTENTS_CACHE_CONTROL,
    EXTENTS_SURROGATE_CONTROL,
    METADATA_CACHE_CONTROL,
    METADATA_SURROGATE_CONTROL,
    NO_STORE_CACHE_CONTROL,
    NO_STORE_SURROGATE_CONTROL,
    PRESETS_CACHE_CONTROL,
    PRESETS_SURROGATE_CONTROL,
    REALTIME_SEED_CACHE_CONTROL,
    REALTIME_SEED_SURROGATE_CONTROL,
    SYNC_STATUS_CACHE_CONTROL,
    SYNC_STATUS_SURROGATE_CONTROL,
    catalog_cache_control,
    compute_etag,
    if_none_match_matches,
)
from tests.conftest import MOCK_SERVICE_ID


def _seed_service(monkeypatch, tmp_path, extra: dict | None = None, sid: str = MOCK_SERVICE_ID) -> None:
    monkeypatch.setattr(svcconfig, "CONFIGS_DIR", tmp_path)
    svcconfig.save_config(sid, {"service_id": sid, **(extra or {})})


def test_compute_etag_is_strong_canonical_sha256():
    e1 = compute_etag({"b": 1, "a": [2, 3]})
    e2 = compute_etag({"a": [2, 3], "b": 1})
    e3 = compute_etag({"a": [2, 4], "b": 1})
    assert e1 == e2
    assert e1 != e3
    assert e1.startswith('"') and e1.endswith('"')
    assert len(e1) == 66


def test_if_none_match_handles_exact_weak_list_wildcard_and_mismatch():
    tag = '"abc123"'
    assert if_none_match_matches('"abc123"', tag) is True
    assert if_none_match_matches('W/"abc123"', tag) is True
    assert if_none_match_matches('"other", W/"abc123", "third"', tag) is True
    assert if_none_match_matches('"a,b", "abc123"', tag) is True
    assert if_none_match_matches("*", tag) is True
    assert if_none_match_matches('"different"', tag) is False
    assert if_none_match_matches('W/"different"', tag) is False
    assert if_none_match_matches(None, tag) is False
    assert if_none_match_matches("", tag) is False


def test_catalog_cache_control_matches_build_sha_only(monkeypatch):
    monkeypatch.delenv("FLA_BUILD_SHA", raising=False)
    monkeypatch.delenv("BUILD_SHA", raising=False)
    monkeypatch.delenv("GIT_SHA", raising=False)
    assert catalog_cache_control("deadbeef") == CATALOG_FALLBACK_CACHE_CONTROL
    assert catalog_cache_control(None) == CATALOG_FALLBACK_CACHE_CONTROL

    monkeypatch.setenv("FLA_BUILD_SHA", "deadbeef1234")
    assert catalog_cache_control("deadbeef1234") == CATALOG_IMMUTABLE_CACHE_CONTROL
    assert catalog_cache_control("other") == CATALOG_FALLBACK_CACHE_CONTROL
    assert catalog_cache_control(None) == CATALOG_FALLBACK_CACHE_CONTROL


def _vary_tokens(resp) -> set[str]:
    return {part.strip().lower() for part in resp.headers.get("vary", "").split(",") if part.strip()}


def test_log_fields_catalog_static_immutable_vs_fallback_and_fresh(client, monkeypatch):
    from backend.core.request_context import get_service_id
    from backend.main import app

    monkeypatch.setenv("FLA_BUILD_SHA", "sha-abc")
    prev = app.dependency_overrides.get(get_service_id)
    app.dependency_overrides[get_service_id] = lambda: None
    try:
        r_imm = client.get("/api/log-fields/catalog?v=sha-abc")
        assert r_imm.status_code == 200
        assert r_imm.headers["cache-control"] == CATALOG_IMMUTABLE_CACHE_CONTROL
        assert r_imm.headers["surrogate-control"] == CATALOG_IMMUTABLE_SURROGATE_CONTROL
        assert r_imm.headers["surrogate-key"] == "fla-html"
        assert {"x-fastly-service-id", "x-service-id"} <= _vary_tokens(r_imm)
        etag = r_imm.headers["etag"]
        assert etag.startswith('"') and etag.endswith('"')

        r_304 = client.get("/api/log-fields/catalog?v=sha-abc", headers={"If-None-Match": f"W/{etag}"})
        assert r_304.status_code == 304
        assert r_304.content == b""
        assert r_304.headers["etag"] == etag
        assert r_304.headers["cache-control"] == CATALOG_IMMUTABLE_CACHE_CONTROL
        assert r_304.headers["surrogate-control"] == CATALOG_IMMUTABLE_SURROGATE_CONTROL
        assert r_304.headers["surrogate-key"] == "fla-html"
        assert {"x-fastly-service-id", "x-service-id"} <= _vary_tokens(r_304)

        r_fallback = client.get("/api/log-fields/catalog?v=wrong-sha")
        assert r_fallback.status_code == 200
        assert r_fallback.headers["cache-control"] == CATALOG_FALLBACK_CACHE_CONTROL
        assert r_fallback.headers["surrogate-control"] == CATALOG_FALLBACK_SURROGATE_CONTROL
        assert r_fallback.headers["surrogate-key"] == "fla-html"

        r_fresh = client.get("/api/log-fields/catalog?v=sha-abc&fresh=true", headers={"If-None-Match": etag})
        assert r_fresh.status_code == 200
        assert r_fresh.headers["cache-control"] == NO_STORE_CACHE_CONTROL
        assert r_fresh.headers["surrogate-control"] == NO_STORE_SURROGATE_CONTROL
        assert "etag" not in r_fresh.headers
    finally:
        if prev is not None:
            app.dependency_overrides[get_service_id] = prev
        else:
            app.dependency_overrides.pop(get_service_id, None)


def test_log_fields_catalog_service_scoped_is_never_immutable(client, tmp_path, monkeypatch):
    monkeypatch.setenv("FLA_BUILD_SHA", "sha-abc")
    _seed_service(monkeypatch, tmp_path, {"log_fields": {"groups": ["A"], "custom_fields": []}})

    r1 = client.get(f"/api/log-fields/catalog?v=sha-abc&service_id={MOCK_SERVICE_ID}")
    assert r1.status_code == 200
    assert r1.headers["cache-control"] == METADATA_CACHE_CONTROL
    assert r1.headers["surrogate-control"] == METADATA_SURROGATE_CONTROL
    assert r1.headers["surrogate-key"] == f"fla-config-{MOCK_SERVICE_ID}"
    assert "immutable" not in r1.headers["cache-control"]
    etag1 = r1.headers["etag"]

    r304 = client.get(
        f"/api/log-fields/catalog?v=sha-abc&service_id={MOCK_SERVICE_ID}",
        headers={"If-None-Match": etag1},
    )
    assert r304.status_code == 304

    svcconfig.save_config(
        MOCK_SERVICE_ID,
        {
            "service_id": MOCK_SERVICE_ID,
            "log_fields": {
                "groups": ["A"],
                "custom_fields": [
                    {
                        "name": "cf_env",
                        "label": "Env",
                        "vcl_log_expression": "req.http.X-Env",
                        "collection_stage": "edge",
                        "sql_type": "VARCHAR",
                        "value_type": "string",
                        "bytes_estimate": 8,
                        "enabled": True,
                    }
                ],
            },
        },
    )
    r2 = client.get(f"/api/log-fields/catalog?v=sha-abc&service_id={MOCK_SERVICE_ID}")
    assert r2.status_code == 200
    assert r2.headers["etag"] != etag1


def test_rum_versions_etag_304_never_immutable(client, tmp_path, monkeypatch):
    monkeypatch.setenv("FLA_BUILD_SHA", "sha-rum")
    _seed_service(monkeypatch, tmp_path, {"rum": {"faro_version": "2.17.0"}})

    with patch(
        "backend.routers.rum.provisioning.get_faro_versions_cached",
        new=AsyncMock(return_value=["2.18.0", "2.17.0"]),
    ):
        r1 = client.get(f"/api/services/{MOCK_SERVICE_ID}/rum/versions?v=sha-rum")
        assert r1.status_code == 200
        assert r1.headers["cache-control"] == CATALOG_FALLBACK_CACHE_CONTROL
        assert r1.headers["surrogate-control"] == CATALOG_FALLBACK_SURROGATE_CONTROL
        assert r1.headers["surrogate-key"] == f"fla-rum-versions-{MOCK_SERVICE_ID}"
        assert "immutable" not in r1.headers["cache-control"]
        etag = r1.headers["etag"]

        r304 = client.get(
            f"/api/services/{MOCK_SERVICE_ID}/rum/versions?v=sha-rum",
            headers={"If-None-Match": etag},
        )
        assert r304.status_code == 304
        assert r304.headers["etag"] == etag

        r_fresh = client.get(
            f"/api/services/{MOCK_SERVICE_ID}/rum/versions?v=sha-rum&fresh=true",
            headers={"If-None-Match": etag},
        )
        assert r_fresh.status_code == 200
        assert r_fresh.headers["cache-control"] == NO_STORE_CACHE_CONTROL


def test_bootstrap_etag_304_and_admin_analyst_isolation(client, tmp_path, monkeypatch):
    bootstrap._bootstrap_cache.clear()
    _seed_service(monkeypatch, tmp_path, {"ngwaf_workspace_id": "ws-secret"})
    monkeypatch.setenv("REMOTE_SHARE_DB_DIR", str(tmp_path / "system"))
    tunnel.reset_for_tests()

    try:
        r_admin = client.get("/api/bootstrap", headers={"x-fastly-service-id": MOCK_SERVICE_ID})
        assert r_admin.status_code == 200
        assert r_admin.headers["cache-control"] == BOOTSTRAP_CACHE_CONTROL
        assert {"x-fastly-service-id", "x-service-id"} <= _vary_tokens(r_admin)
        admin_etag = r_admin.headers["etag"]

        r_admin_304 = client.get(
            "/api/bootstrap",
            headers={"x-fastly-service-id": MOCK_SERVICE_ID, "If-None-Match": admin_etag},
        )
        assert r_admin_304.status_code == 304
        assert r_admin_304.headers["etag"] == admin_etag
        assert r_admin_304.headers["cache-control"] == BOOTSTRAP_CACHE_CONTROL

        r_admin_fresh = client.get(
            "/api/bootstrap?fresh=true",
            headers={"x-fastly-service-id": MOCK_SERVICE_ID, "If-None-Match": admin_etag},
        )
        assert r_admin_fresh.status_code == 200
        assert r_admin_fresh.headers["cache-control"] == NO_STORE_CACHE_CONTROL

        invite = share_db.create_remote_invite(
            name="Cache Analyst",
            email="cache-analyst@example.com",
            passcode="ocean-breeze-cabin-42",
            expires_at_utc=None,
            ip_whitelist=None,
            service_ids=[MOCK_SERVICE_ID],
            pii_policy={"mask_ips": True},
        )
        tos = share_db.get_latest_tos()
        if tos:
            share_db.mark_tos_accepted(invite["id"], tos["version"])
        tunnel.get_tunnel_manager().start_sharing(public_endpoint="https://testserver")
        login = client.post(
            "/api/share/login",
            json={"email": invite["email"], "passcode": "ocean-breeze-cabin-42"},
            headers={"X-Remote-Analyst": "1", "Host": "testserver", "Origin": "https://testserver"},
        )
        assert login.status_code == 200, login.text
        analyst_cookie = login.cookies.get("analyst_session_id")
        analyst_headers = {
            "X-Remote-Analyst": "1",
            "Host": "testserver",
            "x-fastly-service-id": MOCK_SERVICE_ID,
            "Cookie": f"analyst_session_id={analyst_cookie}",
        }

        # Admin ETag must never match analyst response (isolation check).
        r_analyst = client.get("/api/bootstrap", headers={**analyst_headers, "If-None-Match": admin_etag})
        assert r_analyst.status_code == 200
        assert r_analyst.json()["settings"]["is_remote_analyst"] is True
        assert r_analyst.headers["cache-control"] == BOOTSTRAP_CACHE_CONTROL
        analyst_etag = r_analyst.headers["etag"]
        assert analyst_etag != admin_etag

        # Uncached second analyst call still matches despite volatile telemetry.
        r_analyst_304 = client.get("/api/bootstrap", headers={**analyst_headers, "If-None-Match": analyst_etag})
        assert r_analyst_304.status_code == 304
        assert r_analyst_304.headers["etag"] == analyst_etag

        # Logout emits Clear-Site-Data: "cache".
        r_logout = client.post("/api/share/logout", headers={**analyst_headers, "Origin": "https://testserver"})
        assert r_logout.status_code == 200
        assert r_logout.headers.get("clear-site-data") == '"cache"'
    finally:
        share_db.close_all_connections()
        tunnel.reset_for_tests()
        bootstrap._bootstrap_cache.clear()


def test_metadata_routes_etag_304_and_fresh(client, tmp_path, monkeypatch):
    _seed_service(monkeypatch, tmp_path)

    with patch(
        "backend.services.service_manager.get_enriched_services",
        return_value=[{"service_id": MOCK_SERVICE_ID, "name": "Test Service"}],
    ):
        r_svc = client.get("/api/services", headers={"x-fastly-service-id": MOCK_SERVICE_ID})
        assert r_svc.status_code == 200
        assert r_svc.headers["cache-control"] == METADATA_CACHE_CONTROL
        assert r_svc.headers["surrogate-control"] == METADATA_SURROGATE_CONTROL
        assert r_svc.headers["surrogate-key"] == f"fla-config-{MOCK_SERVICE_ID}"
        svc_etag = r_svc.headers["etag"]
        assert (
            client.get(
                "/api/services",
                headers={"x-fastly-service-id": MOCK_SERVICE_ID, "If-None-Match": svc_etag},
            ).status_code
            == 304
        )
        assert (
            client.get(
                "/api/services?fresh=true",
                headers={"x-fastly-service-id": MOCK_SERVICE_ID, "If-None-Match": svc_etag},
            ).headers["cache-control"]
            == NO_STORE_CACHE_CONTROL
        )

    with patch("backend.repositories.assets.get_views", return_value=[]):
        r_views = client.get(f"/api/views/{MOCK_SERVICE_ID}")
        assert r_views.status_code == 200
        assert r_views.headers["cache-control"] == METADATA_CACHE_CONTROL
        assert r_views.headers["surrogate-control"] == METADATA_SURROGATE_CONTROL
        assert r_views.headers["surrogate-key"] == f"fla-views-{MOCK_SERVICE_ID}"
        views_etag = r_views.headers["etag"]
        assert client.get(f"/api/views/{MOCK_SERVICE_ID}", headers={"If-None-Match": views_etag}).status_code == 304
        assert (
            client.get(f"/api/views/{MOCK_SERVICE_ID}?fresh=true", headers={"If-None-Match": views_etag}).headers[
                "cache-control"
            ]
            == NO_STORE_CACHE_CONTROL
        )

    with (
        patch("backend.core.fos_client.get_source_for_service", return_value={"name": MOCK_SERVICE_ID}),
        patch(
            "backend.routers.admin.sync_status._resolve_compute_sync_status_cached",
            return_value=lambda _sid: {
                "earliest_log_at": "2026-12-01T00:00:00Z",
                "latest_log_at": "2026-12-01T01:00:00Z",
            },
        ),
    ):
        r_ext = client.get("/api/log-extents", headers={"x-fastly-service-id": MOCK_SERVICE_ID})
        assert r_ext.status_code == 200
        assert r_ext.headers["cache-control"] == EXTENTS_CACHE_CONTROL
        assert r_ext.headers["surrogate-control"] == EXTENTS_SURROGATE_CONTROL
        assert r_ext.headers["surrogate-key"] == f"fla-status-{MOCK_SERVICE_ID}"
        ext_etag = r_ext.headers["etag"]
        assert (
            client.get(
                "/api/log-extents",
                headers={"x-fastly-service-id": MOCK_SERVICE_ID, "If-None-Match": ext_etag},
            ).status_code
            == 304
        )
        r_ext_fresh = client.get(
            "/api/log-extents?fresh=true",
            headers={"x-fastly-service-id": MOCK_SERVICE_ID, "If-None-Match": ext_etag},
        )
        assert r_ext_fresh.status_code == 200
        assert r_ext_fresh.headers["cache-control"] == NO_STORE_CACHE_CONTROL


def test_realtime_seed_cache_control_and_fresh(client, monkeypatch):
    with (
        patch("backend.core.realtime.publisher.get_recent_ticks", return_value=[]),
        patch("backend.routers.control_room._fetch_seed_ticks", return_value=[]),
        patch("backend.core.realtime.poller.ensure_polling"),
    ):
        r1 = client.get(f"/api/services/{MOCK_SERVICE_ID}/realtime-seed")
        assert r1.status_code == 200
        assert r1.headers["cache-control"] == REALTIME_SEED_CACHE_CONTROL

        r_fresh = client.get(f"/api/services/{MOCK_SERVICE_ID}/realtime-seed?fresh=true")
        assert r_fresh.status_code == 200
        assert r_fresh.headers["cache-control"] == NO_STORE_CACHE_CONTROL


def test_pop_locations_surrogate_headers_etag_304_and_fresh(client):
    fake_pops = [{"code": "SJC", "name": "San Jose", "lat": 37.3, "lon": -121.9}]
    with patch("backend.utils.pop_utils.get_pop_locations", return_value=fake_pops):
        r1 = client.get("/api/admin/pop-locations")
        assert r1.status_code == 200
        assert r1.headers["cache-control"] == CATALOG_FALLBACK_CACHE_CONTROL
        assert r1.headers["surrogate-control"] == CATALOG_FALLBACK_SURROGATE_CONTROL
        assert r1.headers["surrogate-key"] == "fla-pop-locations"
        etag = r1.headers["etag"]

        r304 = client.get("/api/admin/pop-locations", headers={"If-None-Match": etag})
        assert r304.status_code == 304
        assert r304.headers["etag"] == etag
        assert r304.headers["surrogate-control"] == CATALOG_FALLBACK_SURROGATE_CONTROL
        assert r304.headers["surrogate-key"] == "fla-pop-locations"

        r_fresh = client.get("/api/admin/pop-locations?fresh=true", headers={"If-None-Match": etag})
        assert r_fresh.status_code == 200
        assert r_fresh.headers["cache-control"] == NO_STORE_CACHE_CONTROL
        assert r_fresh.headers["surrogate-control"] == NO_STORE_SURROGATE_CONTROL
        assert "etag" not in r_fresh.headers


def test_presets_surrogate_headers_etag_304_and_unconfigured_bypass(client):
    fake_presets = [{"name": "Top 5xx", "description": "Errors", "sql": "SELECT 1"}]
    with (
        patch("backend.core.request_context.svcconfig.get_active_service_id", return_value=None),
        patch("backend.routers.query.get_source_for_service", return_value=None),
    ):
        r_no_svc = client.get("/api/presets")
        assert r_no_svc.status_code == 200 and r_no_svc.json() == []
        assert r_no_svc.headers["cache-control"] == NO_STORE_CACHE_CONTROL
        assert r_no_svc.headers["surrogate-control"] == NO_STORE_SURROGATE_CONTROL

    with (
        patch("backend.routers.query.get_cached_presets", return_value=fake_presets),
        patch(
            "backend.routers.query.get_source_for_service",
            return_value={"name": "test_service", "service_id": MOCK_SERVICE_ID},
        ),
    ):
        r1 = client.get("/api/presets", headers={"x-fastly-service-id": MOCK_SERVICE_ID})
        assert r1.status_code == 200
        assert r1.headers["cache-control"] == PRESETS_CACHE_CONTROL
        assert r1.headers["surrogate-control"] == PRESETS_SURROGATE_CONTROL
        assert r1.headers["surrogate-key"] == f"fla-presets-{MOCK_SERVICE_ID}"
        assert {"x-fastly-service-id", "x-service-id"} <= _vary_tokens(r1)
        etag = r1.headers["etag"]

        r304 = client.get(
            "/api/presets",
            headers={"x-fastly-service-id": MOCK_SERVICE_ID, "If-None-Match": etag},
        )
        assert r304.status_code == 304
        assert r304.headers["etag"] == etag
        assert r304.headers["surrogate-key"] == f"fla-presets-{MOCK_SERVICE_ID}"

        r_fresh = client.get(
            "/api/presets?fresh=true",
            headers={"x-fastly-service-id": MOCK_SERVICE_ID, "If-None-Match": etag},
        )
        assert r_fresh.status_code == 200
        assert r_fresh.headers["cache-control"] == NO_STORE_CACHE_CONTROL
        assert r_fresh.headers["surrogate-control"] == NO_STORE_SURROGATE_CONTROL


def test_sync_status_surrogate_headers_and_force_skip_fos_bypass(client):
    fake_src = {"name": "test_service", "service_id": MOCK_SERVICE_ID, "bucket": "b"}
    cached_metrics = {"configured": True, "local_rows": 10, "latest_log_at": "2026-12-01T01:00:00Z"}
    with (
        patch("backend.core.fos_client.get_source_for_service", return_value=fake_src),
        patch("backend.routers.admin.sync_status.compute_sync_status_cached", return_value=cached_metrics),
    ):
        r_ok = client.get("/api/sync-status", headers={"x-fastly-service-id": MOCK_SERVICE_ID})
        assert r_ok.status_code == 200
        assert r_ok.headers["cache-control"] == SYNC_STATUS_CACHE_CONTROL
        assert r_ok.headers["surrogate-control"] == SYNC_STATUS_SURROGATE_CONTROL
        assert r_ok.headers["surrogate-key"] == f"fla-status-{MOCK_SERVICE_ID}"
        assert {"x-fastly-service-id", "x-service-id"} <= _vary_tokens(r_ok)

        for qs in ("force=true", "skip_fos=true", "fresh=true"):
            r_bypass = client.get(f"/api/sync-status?{qs}", headers={"x-fastly-service-id": MOCK_SERVICE_ID})
            assert r_bypass.status_code == 200
            assert r_bypass.headers["cache-control"] == NO_STORE_CACHE_CONTROL
            assert r_bypass.headers["surrogate-control"] == NO_STORE_SURROGATE_CONTROL
            assert "surrogate-key" not in r_bypass.headers


def test_cron_runs_surrogate_headers_and_fresh(client):
    from backend.core.request_context import get_source
    from backend.main import app

    fake_src = {"name": MOCK_SERVICE_ID, "service_id": MOCK_SERVICE_ID}
    prev = app.dependency_overrides.get(get_source)
    app.dependency_overrides[get_source] = lambda: fake_src
    try:
        with patch("backend.routers.services.views.get_cron_logs", return_value=(0, [])):
            r1 = client.get("/api/cron-runs", headers={"x-fastly-service-id": MOCK_SERVICE_ID})
            assert r1.status_code == 200
            assert r1.headers["cache-control"] == REALTIME_SEED_CACHE_CONTROL
            assert r1.headers["surrogate-control"] == REALTIME_SEED_SURROGATE_CONTROL
            assert r1.headers["surrogate-key"] == f"fla-status-{MOCK_SERVICE_ID}"
            assert {"x-fastly-service-id", "x-service-id"} <= _vary_tokens(r1)

            r_fresh = client.get("/api/cron-runs?fresh=true", headers={"x-fastly-service-id": MOCK_SERVICE_ID})
            assert r_fresh.status_code == 200
            assert r_fresh.headers["cache-control"] == NO_STORE_CACHE_CONTROL
            assert r_fresh.headers["surrogate-control"] == NO_STORE_SURROGATE_CONTROL
    finally:
        if prev is not None:
            app.dependency_overrides[get_source] = prev
        else:
            app.dependency_overrides.pop(get_source, None)
