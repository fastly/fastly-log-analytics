from __future__ import annotations

import json
from functools import partial
from unittest.mock import patch

import pytest
from fastapi import HTTPException, Request
from fastapi.testclient import TestClient

from backend import config
from backend.main import app
from tests._helpers.sources import make_source

_make_source = partial(make_source, "svc-admin-test", kind="cloud")


import io
import os
import urllib.error
import zipfile
from contextlib import ExitStack, contextmanager
from io import BytesIO
from unittest.mock import MagicMock

from backend import config as svcconfig
from backend.core.faro_versions import DEFAULT_FARO_VERSION
from backend.provision import fos_setup
from backend.provision.fos_setup import object_storage_enabled, product_enabled
from backend.routers.provision import _check_domain_available
from backend.utils.router_utils import require_json_content_type as _require_json_content_type
from tests._helpers.wire import parse_sse_events as _parse_sse_events

_FAKE_CFG = {
    "service_id": "svc123",
    "name": "Test Service",
    "access_level": "read_write",
    "fos_bucket": "bucket",
    "fos_region": "us-east-1",
    "fos_endpoint": "us-east-1.object.fastlystorage.app",
}
_VALID_TOKEN = "test-admin-token"


def _client() -> TestClient:
    return TestClient(app)


def _seed_cfg(sid: str, **overrides) -> dict:
    cfg = {
        "service_id": sid,
        "logging_service_id": sid,
        "name": f"Test Svc {sid}",
        "fos_bucket": f"test-bucket-{sid}",
        "fos_region": "us-east-1",
        "fos_access_key_id": "AKIA",
        "fos_secret_access_key": "SECRET",
        "fastly_api_key": "server-stored-key-MUST-NOT-BE-USED",
        "cdn_secret": "x",
        "provisioning": {
            "fos_key_id": "fk_1",
            "endpoint_name": "EP",
            "cdn_service_id": "cdn_svc_1",
            "cdn_url": "https://cdn.example/",
        },
        **overrides,
    }
    svcconfig.save_config(sid, cfg)
    return cfg


def _fake_perform_teardown(state, token, opts=None):
    yield {"type": "status", "message": "removing logging endpoint (mock)"}
    yield {"type": "status", "message": "removing FOS bucket (mock)"}
    yield {"type": "done", "message": "teardown complete (mock)"}


def _auth_fastly_ok(
    service_id: str = "svc-1",
    customer_id: str = "cust-T",
    *,
    scope="global",
    services=None,
    service_customer_id: str | None = None,
):
    svcs = [] if services is None else services
    svc_cid = service_customer_id or customer_id
    return lambda method, path, *, token, **kw: (
        {"id": "tok", "user_id": "u", "scope": scope, "services": svcs, "customer_id": customer_id}
        if path == "/tokens/self"
        else {"id": path.rsplit("/", 1)[-1] if "/service/" in path else service_id, "customer_id": svc_cid}
    )


@contextmanager
def _teardown_patches(sid: str = "svc-1", *, teardown_fn=_fake_perform_teardown, fastly_fn=None):
    with (
        patch("backend.provision.perform_teardown", side_effect=teardown_fn),
        patch("backend.provision._sync_crontab"),
        patch("backend.cron.scheduler.get_scheduler"),
        patch("backend.core.log_fields.fastly", side_effect=fastly_fn or _auth_fastly_ok(sid)),
    ):
        yield


def _destructive_payload(sid: str, **overrides) -> dict:
    return {
        "service_id": sid,
        "remove_logging": True,
        "remove_cdn": True,
        "remove_bucket": True,
        "remove_cache": False,
        **overrides,
    }


def test_teardown_no_service_id_returns_404(isolated_configs_dir):
    with TestClient(app) as client:
        r = client.post("/api/provision/teardown", json={"service_id": "nope-not-a-real-svc"})
    assert r.status_code == 404


def test_teardown_emits_done_and_removes_config(isolated_configs_dir, tmp_path, monkeypatch):
    sid = "svc-teardown-1"
    _seed_cfg(sid, fos_bucket="td-test-bucket", fastly_api_key="fastly-test-token")
    assert svcconfig.load_config(sid) is not None, "precondition: config seeded"

    with _teardown_patches(sid), TestClient(app) as client:
        r = client.post(
            "/api/provision/teardown",
            json=_destructive_payload(sid, token="test-tok", remove_cron=False),
        )

    assert r.status_code == 200
    events = _parse_sse_events(r.text)
    assert events, f"expected SSE events, got: {r.text[:300]!r}"
    assert "done" in [e.get("type") for e in events]
    assert svcconfig.load_config(sid) is None, "config should have been removed"


def test_teardown_remove_cache_clears_service_metadata(isolated_configs_dir):
    sid = "svc-teardown-meta"
    _seed_cfg(sid, fos_bucket="td-meta-bucket", fastly_api_key="fastly-test-token")
    meta_calls: list[str] = []

    with (
        _teardown_patches(sid),
        patch("backend.core.metadata.teardown", side_effect=lambda s: meta_calls.append(s)),
        TestClient(app) as client,
    ):
        r = client.post(
            "/api/provision/teardown",
            json=_destructive_payload(
                sid,
                token="test-tok",
                remove_logging=False,
                remove_cdn=False,
                remove_bucket=False,
                remove_cache=True,
                remove_cron=False,
            ),
        )

    assert r.status_code == 200
    assert meta_calls == [sid], f"metadata.teardown({sid!r}) must be called on remove_cache; got {meta_calls}"


def test_teardown_skips_perform_teardown_when_no_logging_service(isolated_configs_dir):
    sid = "svc-teardown-min"
    svcconfig.save_config(sid, {"service_id": sid, "name": "minimal"})

    with _teardown_patches(sid), TestClient(app) as client:
        r = client.post(
            "/api/provision/teardown",
            json={"service_id": sid, "token": "test-tok", "remove_cache": False},
        )
    assert r.status_code == 200
    assert svcconfig.load_config(sid) is None


def test_execute_delegates_to_provision_with_query_args(isolated_configs_dir):
    sid = "svc-create-1"
    captured: dict = {}

    def fake_provision(cfg, _resume_from_state=False):
        captured["cfg"] = cfg
        yield {"type": "status", "message": "starting"}
        yield {"type": "done", "message": "provision complete"}

    with (
        patch("backend.provision.provision", side_effect=fake_provision),
        patch("backend.utils.pop_utils.fetch_pop_locations"),
        patch("backend.config.fetch_service_name", return_value="My Service"),
        patch("backend.provision._sync_crontab"),
        patch("backend.cron.scheduler.get_scheduler"),
        TestClient(app) as client,
    ):
        r = client.post(
            "/api/provision/execute",
            json={
                "token": "test-token",
                "service_id": sid,
                "fos_bucket_name": "fla-000000000000000000000001",
                "fos_region": "us-east-1",
                "endpoint_name": "Test Logger",
                "edge_only": True,
                "log_period": "60",
                "enable_cron_sync": True,
            },
        )

    assert r.status_code == 200, r.text[:500]
    cfg = captured.get("cfg")
    assert cfg is not None, "provision() was never called"
    assert cfg["logging_service_id"] == sid
    assert cfg["fos_bucket_name"] == "fla-000000000000000000000001"
    assert cfg["endpoint_name"] == "Test Logger"
    assert cfg["fos_region"] == "us-east-1"
    assert "done" in [e.get("type") for e in _parse_sse_events(r.text)]


def test_execute_does_not_block_on_a_discarded_pop_fetch(isolated_configs_dir):
    """Without a service id ``fetch_pop_locations`` calls Fastly and throws the result away."""
    fastly_paths: list[str] = []

    def fake_provision(cfg, _resume_from_state=False):
        yield {"type": "done", "message": "provision complete"}

    def fake_fastly(method, path, *_a, **_kw):
        fastly_paths.append(path)
        return []

    with (
        patch("backend.provision.provision", side_effect=fake_provision),
        patch("backend.core.fastly.client.fastly", side_effect=fake_fastly),
        patch("backend.config.fetch_service_name", return_value="My Service"),
        patch("backend.provision._sync_crontab"),
        patch("backend.cron.scheduler.get_scheduler"),
        TestClient(app) as client,
    ):
        r = client.post(
            "/api/provision/execute",
            json={
                "token": "test-token",
                "service_id": "svc-no-pop-fetch",
                "fos_bucket_name": "fla-000000000000000000000001",
                "fos_region": "us-east-1",
                "endpoint_name": "Test Logger",
                "edge_only": True,
                "log_period": "60",
            },
        )

    assert r.status_code == 200, r.text[:500]
    assert "/datacenters" not in fastly_paths


def test_execute_propagates_orchestrator_error_event(isolated_configs_dir):
    def fake_provision(cfg, _resume_from_state=False):
        yield {"type": "status", "message": "starting"}
        yield {"type": "error", "message": "Fastly API: 503 Service Unavailable"}

    with (
        patch("backend.provision.provision", side_effect=fake_provision),
        patch("backend.utils.pop_utils.fetch_pop_locations"),
        patch("backend.config.fetch_service_name", return_value="x"),
        TestClient(app) as client,
    ):
        r = client.post(
            "/api/provision/execute",
            json={
                "token": "tok",
                "service_id": "svc-create-err",
                "fos_bucket_name": "fla-000000000000000000000002",
            },
        )

    events = _parse_sse_events(r.text)
    err = next((e for e in events if e.get("type") == "error"), None)
    assert err is not None and "503" in err["message"]


@pytest.mark.security_regression
def test_destructive_teardown_without_token_rejected_401(isolated_configs_dir):
    sid = "svc-auth-1"
    _seed_cfg(sid)
    with TestClient(app) as client:
        r = client.post("/api/provision/teardown", json=_destructive_payload(sid))
    assert r.status_code == 401
    assert r.json()["detail"]["error"] == "token_required"


@pytest.mark.security_regression
def test_destructive_teardown_with_read_only_scope_rejected(isolated_configs_dir):
    sid = "svc-auth-2"
    _seed_cfg(sid)

    def _fake_fastly(method, path, *, token, **kw):
        assert path == "/tokens/self"
        return {"id": "tok_ro", "user_id": "u", "scope": "global:read", "services": []}

    with patch("backend.core.log_fields.fastly", side_effect=_fake_fastly), TestClient(app) as client:
        r = client.post("/api/provision/teardown", json=_destructive_payload(sid, token="ro-token"))
    assert r.status_code == 401
    assert r.json()["detail"]["error"] == "insufficient_scope"


@pytest.mark.security_regression
def test_destructive_teardown_with_purge_scope_rejected(isolated_configs_dir):
    sid = "svc-auth-3"
    _seed_cfg(sid)
    fastly_fn = _auth_fastly_ok(sid, scope="purge_select purge_all")
    with patch("backend.core.log_fields.fastly", side_effect=fastly_fn), TestClient(app) as client:
        r = client.post("/api/provision/teardown", json=_destructive_payload(sid, token="purge-token"))
    assert r.status_code == 401
    assert r.json()["detail"]["error"] == "insufficient_scope"


@pytest.mark.security_regression
def test_destructive_teardown_token_bound_to_wrong_service_rejected(isolated_configs_dir):
    sid = "svc-auth-4"
    _seed_cfg(sid)
    fastly_fn = _auth_fastly_ok(sid, services=["different-svc"])
    with patch("backend.core.log_fields.fastly", side_effect=fastly_fn), TestClient(app) as client:
        r = client.post("/api/provision/teardown", json=_destructive_payload(sid, token="bound-token"))
    assert r.status_code == 401
    assert r.json()["detail"]["error"] == "service_not_authorized"


@pytest.mark.security_regression
def test_destructive_teardown_with_global_token_proceeds(isolated_configs_dir):
    sid = "svc-auth-5"
    _seed_cfg(sid)
    with _teardown_patches(sid, fastly_fn=_auth_fastly_ok(sid, "cust-A")), TestClient(app) as client:
        r = client.post("/api/provision/teardown", json=_destructive_payload(sid, token="valid-global-token"))
    assert r.status_code == 200, r.text[:500]


@pytest.mark.security_regression
def test_destructive_teardown_service_in_bound_list_proceeds(isolated_configs_dir):
    sid = "svc-auth-6"
    _seed_cfg(sid)
    fastly_fn = _auth_fastly_ok(sid, "cust-B", services=[sid, "other-svc"])
    with _teardown_patches(sid, fastly_fn=fastly_fn), TestClient(app) as client:
        r = client.post("/api/provision/teardown", json=_destructive_payload(sid, token="bound-valid"))
    assert r.status_code == 200


@pytest.mark.security_regression
def test_cache_only_teardown_requires_auth_gate(isolated_configs_dir):
    sid = "svc-auth-7"
    _seed_cfg(sid)
    payload = _destructive_payload(
        sid, remove_logging=False, remove_cdn=False, remove_bucket=False, remove_cache=True, remove_cron=False
    )
    with TestClient(app) as client:
        r = client.post("/api/provision/teardown", json=payload)
    assert r.status_code == 401
    assert "token_required" in r.json()["detail"]["error"]


@pytest.mark.security_regression
def test_destructive_teardown_fastly_unreachable_rejects(isolated_configs_dir):
    sid = "svc-auth-8"
    _seed_cfg(sid)
    with (
        patch("backend.core.log_fields.fastly", side_effect=RuntimeError("Network error on GET /tokens/self")),
        TestClient(app) as client,
    ):
        r = client.post("/api/provision/teardown", json=_destructive_payload(sid, token="any"))
    assert r.status_code == 401
    assert r.json()["detail"]["error"] == "token_validation_failed"


@pytest.mark.security_regression
def test_destructive_teardown_scope_as_list_accepted(isolated_configs_dir):
    sid = "svc-auth-9"
    _seed_cfg(sid)
    fastly_fn = _auth_fastly_ok(sid, "cust-L", scope=["global", "purge_all"])
    with _teardown_patches(sid, fastly_fn=fastly_fn), TestClient(app) as client:
        r = client.post("/api/provision/teardown", json=_destructive_payload(sid, token="list-scope"))
    assert r.status_code == 200


@pytest.mark.security_regression
def test_destructive_teardown_tenant_mismatch_rejected(isolated_configs_dir):
    sid = "svc-auth-tenant-mismatch"
    _seed_cfg(sid)
    fastly_fn = _auth_fastly_ok(sid, "cust-ATTACKER", service_customer_id="cust-VICTIM")
    with patch("backend.core.log_fields.fastly", side_effect=fastly_fn), TestClient(app) as client:
        r = client.post("/api/provision/teardown", json=_destructive_payload(sid, token="cross-tenant-token"))
    assert r.status_code == 401
    assert r.json()["detail"]["error"] == "tenant_mismatch"


@pytest.mark.security_regression
def test_destructive_teardown_get_method_rejected(isolated_configs_dir):
    sid = "svc-csrf-rejected"
    _seed_cfg(sid)
    with TestClient(app) as client:
        r = client.get(
            "/api/provision/teardown",
            params={"service_id": sid, "token": "anything", "remove_logging": "true"},
        )
    assert r.status_code in (404, 405), f"GET must be rejected; got {r.status_code}: {r.text[:300]}"


@pytest.mark.security_regression
def test_destructive_teardown_text_plain_content_type_rejected(isolated_configs_dir):
    sid = "svc-csrf-text-plain"
    _seed_cfg(sid)
    with TestClient(app) as client:
        r = client.post(
            "/api/provision/teardown",
            content='{"service_id":"' + sid + '","remove_logging":true}',
            headers={"Content-Type": "text/plain"},
        )
    assert r.status_code == 415


def test_teardown_is_idempotent_second_call_is_404(isolated_configs_dir):
    sid = "svc-idem-1"
    _seed_cfg(sid)

    with _teardown_patches(sid, fastly_fn=_auth_fastly_ok(sid, "cust-IDEM")), TestClient(app) as client:
        r1 = client.post(
            "/api/provision/teardown",
            json=_destructive_payload(sid, token=_VALID_TOKEN, remove_cron=False),
        )
        assert r1.status_code == 200
        assert any(e.get("type") == "done" for e in _parse_sse_events(r1.text))
        assert svcconfig.load_config(sid) is None

        r2 = client.post(
            "/api/provision/teardown",
            json={"service_id": sid, "token": _VALID_TOKEN, "remove_cache": False},
        )

    assert r2.status_code == 404
    assert "detail" in r2.json()


def test_teardown_unknown_service_id_never_provisioned_is_404(isolated_configs_dir):
    with TestClient(app) as client:
        r = client.post("/api/provision/teardown", json={"service_id": "never-existed-svc", "remove_cache": False})
    assert r.status_code == 404


def test_teardown_preserves_cache_when_remove_cache_false(isolated_configs_dir, tmp_path):
    from backend.core import fos_client as _db

    sid = "svc-idem-keep-cache"
    cfg = _seed_cfg(sid)

    svc_cache_dir = _db._cache_dir({"bucket": cfg["fos_bucket"], "prefix": ""})
    os.makedirs(svc_cache_dir, exist_ok=True)
    sentinel = os.path.join(svc_cache_dir, "cached-file.txt")
    with open(sentinel, "w") as f:
        f.write("placeholder-cache-bytes")
    assert os.path.exists(sentinel)

    with _teardown_patches(sid, fastly_fn=_auth_fastly_ok(sid, "cust-IDEM")), TestClient(app) as client:
        r = client.post(
            "/api/provision/teardown",
            json={"service_id": sid, "token": _VALID_TOKEN, "remove_cache": False, "remove_cron": False},
        )

    assert r.status_code == 200
    assert svcconfig.load_config(sid) is None
    assert os.path.exists(sentinel)


def test_teardown_exception_in_perform_teardown_keeps_config_for_retry(isolated_configs_dir):
    sid = "svc-idem-partial-fail"
    _seed_cfg(sid)

    def _boom_teardown(state, token, opts=None):
        yield {"type": "status", "message": "removing logging endpoint (mock)"}
        raise RuntimeError("Fastly API: 503 Service Unavailable (mock)")

    with (
        _teardown_patches(sid, teardown_fn=_boom_teardown, fastly_fn=_auth_fastly_ok(sid, "cust-IDEM")),
        TestClient(app) as client,
    ):
        r = client.post(
            "/api/provision/teardown",
            json={"service_id": sid, "token": _VALID_TOKEN, "remove_cache": False},
        )

    assert r.status_code == 200
    events = _parse_sse_events(r.text)
    assert [e.get("type") for e in events][-1] == "error"
    assert "done" not in [e.get("type") for e in events]
    assert "config was kept" in events[-1]["message"] and "503" in events[-1]["message"]
    assert svcconfig.load_config(sid) is not None


def test_teardown_cdn_403_reports_incomplete_keeps_config_and_retry_completes(isolated_configs_dir):
    sid = "svc-cdn-403"
    _seed_cfg(sid)
    cdn_calls: list[str] = []

    def _cdn_delete(service_id, name, token, status_cb=None):
        cdn_calls.append(service_id)
        if len(cdn_calls) == 1:
            raise RuntimeError(f"HTTP 403 DELETE /service/{service_id}\n    forbidden")

    with (
        patch("backend.provision._sync_crontab"),
        patch("backend.cron.scheduler.get_scheduler"),
        patch("backend.core.log_fields.fastly", side_effect=_auth_fastly_ok(sid)),
        patch("backend.provision.orchestrator.remove_logging_endpoint"),
        patch("backend.provision.orchestrator.delete_fos_bucket"),
        patch(
            "backend.provision.orchestrator.ensure_fos_access_key",
            return_value={"id": "TMP", "access_key": "TMP", "secret_key": "S"},
        ),
        patch("backend.provision.orchestrator.delete_fos_access_key"),
        patch("backend.provision.fos_setup.fastly", return_value={"data": []}),
        patch("backend.provision.orchestrator.delete_cdn_service", side_effect=_cdn_delete),
        patch("backend.core.fos_client.reload_default_source"),
        TestClient(app) as client,
    ):
        r1 = client.post("/api/provision/teardown", json=_destructive_payload(sid, token=_VALID_TOKEN))
        events1 = _parse_sse_events(r1.text)
        assert r1.status_code == 200
        assert "done" not in [e.get("type") for e in events1]
        err = events1[-1]
        assert err["type"] == "error"
        assert "Teardown incomplete" in err["message"] and "CDN service deletion" in err["message"]
        assert "config was kept" in err["message"]
        assert svcconfig.load_config(sid) is not None, "config must survive a failed teardown so it can be retried"

        r2 = client.post("/api/provision/teardown", json=_destructive_payload(sid, token=_VALID_TOKEN))
        events2 = _parse_sse_events(r2.text)

    assert r2.status_code == 200
    assert events2[-1]["type"] == "done", events2[-3:]
    assert cdn_calls == ["cdn_svc_1", "cdn_svc_1"]
    assert svcconfig.load_config(sid) is None


def _fake_ensure_fos_access_key(
    description, state, token, *, permission="read-write-objects", buckets=None, status_cb=None
):
    if status_cb:
        status_cb(f"⏳ Creating {permission} access key (mock)…")
    suffix = "temp" if "temp-admin" in description else "perm"
    return {"id": f"AKIA_TEST_{suffix}", "access_key": f"AKIA_TEST_{suffix}", "secret_key": f"SECRET_TEST_{suffix}"}


def _fake_ensure_fos_bucket(
    bucket,
    region,
    access_key,
    secret_key,
    *,
    service_id=None,
    status_cb=None,
    on_created=None,
    system_generated=False,
    on_name_selected=None,
    max_attempts=None,
):
    if status_cb:
        status_cb(f"🪣 Bucket {bucket} in {region} (mock)…")
    if on_name_selected:
        on_name_selected(bucket)
    if on_created:
        on_created()
    return True


def _fake_ensure_cdn_service(cfg, fos_access_key, fos_secret_key, token, status_cb=None, on_created=None):
    if status_cb:
        status_cb("🌐 CDN service (mock)…")
    if on_created:
        on_created("cdn-svc-mock-123")
    return {"id": "cdn-svc-mock-123", "name": cfg.get("cdn_service_name") or "Mock CDN Service", "version": 1}


def _fake_ensure_logging_via_reconciler(state, token, status_cb=None):
    if status_cb:
        status_cb("📡 Logging endpoint (mock)…")
    return 42


def _fake_delete_fos_access_key(key_id, token, status_cb=None):
    if status_cb:
        status_cb(f"🧹 Deleted {key_id} (mock)…")


@contextmanager
def _wizard_env(tmp_path, monkeypatch, *, service_name="Wizard E2E Service", extra_patches=()):
    monkeypatch.setattr(svcconfig, "DATA_DIR", tmp_path / "data")
    (tmp_path / "data").mkdir(exist_ok=True)
    base_patches = [
        patch("backend.provision.orchestrator.logging_endpoint_role_error", return_value=None),
        patch("backend.provision.orchestrator.ensure_fos_access_key", side_effect=_fake_ensure_fos_access_key),
        patch(
            "backend.provision.orchestrator.ensure_fos_bucket",
            side_effect=_fake_ensure_fos_bucket,
            autospec=True,
        ),
        patch("backend.provision.orchestrator.ensure_cdn_service", side_effect=_fake_ensure_cdn_service),
        patch(
            "backend.provision.orchestrator.ensure_logging_via_reconciler",
            side_effect=_fake_ensure_logging_via_reconciler,
        ),
        patch("backend.provision.orchestrator.delete_fos_access_key", side_effect=_fake_delete_fos_access_key),
        patch("backend.utils.pop_utils.fetch_pop_locations", return_value=True),
        patch("backend.config.fetch_service_name", return_value=service_name),
        patch("backend.provision._sync_crontab"),
        patch("backend.cron.scheduler.get_scheduler"),
    ]
    with ExitStack() as stack:
        for p in [*base_patches, *extra_patches]:
            stack.enter_context(p)
        yield


def _wizard_payload(sid: str, bucket: str, **overrides) -> dict:
    return {
        "token": "fake-fastly-token",
        "service_id": sid,
        "service_name": "Wizard E2E Service",
        "endpoint_name": "Wizard E2E Logger",
        "fos_region": "us-east-1",
        "fos_bucket_name": bucket,
        "fos_prefix": "logs/",
        "sample_rate": "100",
        "edge_only": True,
        "log_period": "60",
        "enable_cron_sync": True,
        "delete_after": True,
        "log_retention_days": 30,
        **overrides,
    }


def test_wizard_execute_runs_orchestrator_and_bootstrap_sees_service(isolated_configs_dir, tmp_path, monkeypatch):
    sid = "svc-wizard-e2e-1"
    bucket = "fla-000000000000000000000003"
    with _wizard_env(tmp_path, monkeypatch), TestClient(app) as client:
        r = client.post("/api/provision/execute", json=_wizard_payload(sid, bucket))

    assert r.status_code == 200, r.text[:500]
    events = _parse_sse_events(r.text)
    types = [e.get("type") for e in events]
    assert "done" in types and "error" not in types

    status_msgs = " | ".join(e.get("message", "") for e in events if e.get("type") == "status")
    for n in range(1, 9):
        assert f"Step {n}/8" in status_msgs

    written = svcconfig.load_config(sid)
    assert written is not None
    assert written["service_id"] == sid
    assert written["fos_bucket"] == bucket
    assert written["fos_region"] == "us-east-1"
    assert written["fos_access_key_id"] == "AKIA_TEST_perm"
    assert written["fos_secret_access_key"] == "SECRET_TEST_perm"
    assert written["fastly_api_key"] == "fake-fastly-token"
    assert written["cdn_service_id"] == "cdn-svc-mock-123"
    assert isinstance(written["provisioning"]["endpoint_name"], str) and written["provisioning"]["endpoint_name"]
    assert isinstance(written["cdn_secret"], str) and written["cdn_secret"]

    with TestClient(app) as client:
        boot = client.get("/api/bootstrap")
    assert boot.status_code == 200
    assert sid in [s.get("service_id") for s in boot.json()["services"]]


def test_wizard_execute_e2e_storage_init_success(isolated_configs_dir, tmp_path, monkeypatch, s3_mock):
    """R-15: positive-path variant exercising real `init_storage_table` against moto S3."""
    sid = "svc-wizard-storage-success"
    monkeypatch.setattr(svcconfig, "CACHE_DATA_DIR", tmp_path / "data" / "cache")
    extras = []

    with (
        _wizard_env(tmp_path, monkeypatch, service_name="Wizard Storage Success", extra_patches=extras),
        TestClient(app) as client,
    ):
        r = client.post(
            "/api/provision/execute",
            json=_wizard_payload(
                sid,
                "fla-000000000000000000000004",
                service_name="Wizard Storage Success",
                endpoint_name="Wizard Storage Logger",
            ),
        )

    assert r.status_code == 200, r.text[:500]
    events = _parse_sse_events(r.text)
    types = [e.get("type") for e in events]
    assert "done" in types and "error" not in types

    status_msgs = " | ".join(e.get("message", "") for e in events if e.get("type") == "status")
    for n in range(1, 9):
        assert f"Step {n}/8" in status_msgs
    assert svcconfig.load_config(sid) is not None

    with TestClient(app) as client:
        boot = client.get("/api/bootstrap")
    assert boot.status_code == 200
    assert sid in [s.get("service_id") for s in boot.json()["services"]]


def test_wizard_execute_rolls_back_on_helper_failure(isolated_configs_dir, tmp_path, monkeypatch):
    sid = "svc-wizard-e2e-fail"

    def _boom_cdn(cfg, fos_access_key, fos_secret_key, token, status_cb=None):
        raise RuntimeError("Fastly API: 500 Internal Server Error (mock)")

    extras = [
        patch("backend.provision.orchestrator.ensure_cdn_service", side_effect=_boom_cdn),
        patch("backend.provision.orchestrator.remove_logging_endpoint"),
        patch("backend.provision.orchestrator.delete_cdn_service"),
        patch("backend.provision.orchestrator.delete_fos_bucket"),
        patch("backend.core.fastly.client.fastly", return_value={"data": []}),
    ]
    with (
        _wizard_env(tmp_path, monkeypatch, service_name="Wizard E2E Service Fail", extra_patches=extras),
        TestClient(app) as client,
    ):
        r = client.post(
            "/api/provision/execute",
            json=_wizard_payload(
                sid,
                "fla-000000000000000000000005",
                service_name="Wizard E2E Service Fail",
                endpoint_name="Wizard E2E Logger Fail",
            ),
        )

    assert r.status_code == 200, r.text[:500]
    events = _parse_sse_events(r.text)
    assert "error" in [e.get("type") for e in events]

    status_msgs = " | ".join(e.get("message", "") for e in events if e.get("type") == "status")
    assert "Step 3/8" in status_msgs and "Step 8/8" not in status_msgs
    assert svcconfig.load_config(sid) is None


def test_wizard_execute_rollback_actually_invokes_resource_deletion(isolated_configs_dir, tmp_path, monkeypatch):
    sid = "svc-wizard-teardown-trace"
    teardown_calls: list[tuple[str, dict]] = []

    def _track(name):
        def _capture(*args, **kwargs):
            teardown_calls.append((name, {"args": args, "kwargs": kwargs}))
            return None

        return _capture

    def _boom_logging_endpoint(state, token, status_cb=None):
        raise RuntimeError("Fastly API: 502 Bad Gateway on logging endpoint (mock)")

    extras = [
        patch("backend.provision.orchestrator.ensure_logging_via_reconciler", side_effect=_boom_logging_endpoint),
        patch("backend.provision.orchestrator.delete_fos_access_key", side_effect=_track("delete_fos_access_key")),
        patch("backend.provision.orchestrator.delete_fos_bucket", side_effect=_track("delete_fos_bucket")),
        patch("backend.provision.orchestrator.delete_cdn_service", side_effect=_track("delete_cdn_service")),
        patch("backend.provision.orchestrator.remove_logging_endpoint", side_effect=_track("remove_logging_endpoint")),
        patch("backend.core.fastly.client.fastly", return_value={"data": []}),
    ]
    with (
        _wizard_env(tmp_path, monkeypatch, service_name="Wizard Teardown Trace", extra_patches=extras),
        TestClient(app) as client,
    ):
        r = client.post(
            "/api/provision/execute",
            json=_wizard_payload(
                sid,
                "fla-000000000000000000000006",
                service_name="Wizard Teardown Trace",
                endpoint_name="Wizard Teardown Logger",
                cdn_service_name="Wizard Teardown CDN",
            ),
        )

    assert r.status_code == 200, r.text[:500]
    events = _parse_sse_events(r.text)
    assert "error" in [e.get("type") for e in events]
    status_msgs = " | ".join(e.get("message", "") for e in events if e.get("type") == "status")
    assert "Step 6/8" in status_msgs

    called_names = [name for name, _ in teardown_calls]
    for expected in ("delete_cdn_service", "delete_fos_bucket", "delete_fos_access_key"):
        assert expected in called_names, f"expected {expected} in {called_names}"
    assert "remove_logging_endpoint" not in called_names
    assert svcconfig.load_config(sid) is None


def test_set_ngwaf_workspace_saves_body_and_ignores_query_param():
    saved: dict = {}
    cfg_with_key = dict(_FAKE_CFG, fastly_api_key="test-stored-key")

    def fake_mutate(sid, fn, **kwargs):
        cfg = dict(cfg_with_key)
        fn(cfg)
        saved.update(cfg)
        return cfg

    with (
        patch("backend.config.load_config", return_value=cfg_with_key),
        patch("backend.config.mutate_config", side_effect=fake_mutate),
        patch("backend.provision._sync_crontab"),
        patch("backend.core.log_fields.validate_destructive_token") as mock_validate,
    ):
        resp = _client().patch(
            "/api/provision/services/svc123/ngwaf-workspace",
            headers={"Authorization": "Bearer test-stored-key"},
            json={"ngwaf_workspace_id": "workspace-abc"},
        )
        assert resp.status_code == 200
        mock_validate.assert_called_once_with("test-stored-key", service_id="svc123")
        assert resp.json()["ngwaf_workspace_id"] == "workspace-abc"
        assert saved.get("ngwaf_workspace_id") == "workspace-abc"

        saved.clear()
        resp2 = _client().patch(
            "/api/provision/services/svc123/ngwaf-workspace?workspace_id=workspace-abc",
            headers={"Authorization": "Bearer test-stored-key"},
            json={},
        )
        assert resp2.status_code == 200
        assert saved.get("ngwaf_workspace_id") is None


@pytest.mark.parametrize(
    ("query", "cfg_key", "fastly_effect", "expected_error"),
    [
        ("", None, None, "token_required"),
        ("?token=attacker-supplied-wrong-token", "legit-stored-key", RuntimeError("HTTP 401"), None),
        (
            "?token=stored-read-only-token",
            "stored-read-only-token",
            {"id": "tok-id", "scope": "global:read", "services": [], "customer_id": "cust-T"},
            "insufficient_scope",
        ),
    ],
)
def test_set_ngwaf_workspace_auth_rejections(query, cfg_key, fastly_effect, expected_error):
    cfg = dict(_FAKE_CFG, **({"fastly_api_key": cfg_key} if cfg_key else {}))
    fastly_kw = (
        {"side_effect": fastly_effect} if isinstance(fastly_effect, Exception) else {"return_value": fastly_effect}
    )
    with (
        patch("backend.config.load_config", return_value=cfg),
        patch("backend.config.save_config"),
        patch("backend.provision._sync_crontab"),
        patch("backend.core.log_fields.fastly", **fastly_kw),
    ):
        headers = {"Authorization": f"Bearer {query.removeprefix('?token=')}"} if query else None
        resp = _client().patch(
            "/api/provision/services/svc123/ngwaf-workspace",
            headers=headers,
            json={"ngwaf_workspace_id": "workspace-abc"},
        )
    assert resp.status_code == 401
    if expected_error:
        assert resp.json()["detail"]["error"] == expected_error


def test_ngwaf_workspaces_listing_variants():
    cfg_ro = dict(_FAKE_CFG, fastly_api_key="stored-read-only-token")
    ro_data = {"id": "tok-id", "scope": "global:read", "services": [], "customer_id": "cust-T"}
    with (
        patch("backend.config.load_config", return_value=cfg_ro),
        patch("backend.core.log_fields.fastly", return_value=ro_data),
    ):
        r_ro = _client().get(
            "/api/provision/ngwaf-workspaces",
            params={"service_id": "svc123"},
            headers={"Authorization": "Bearer stored-read-only-token"},
        )
        assert r_ro.status_code == 401
        assert r_ro.json()["detail"]["error"] == "insufficient_scope"

    with patch("backend.config.get_fastly_api_key", return_value=""):
        r_no_tok = _client().get("/api/provision/ngwaf-workspaces", params={"service_id": "svc"})
        assert r_no_tok.status_code == 401
        assert r_no_tok.json()["detail"]["error"] == "token_required"

    import httpx

    def _mock_client(body: bytes, status_code: int = 200) -> MagicMock:
        client = MagicMock()
        client.request.return_value = httpx.Response(
            status_code,
            content=body,
            request=httpx.Request("GET", "https://api.fastly.com/ngwaf/v1/workspaces"),
        )
        return client

    with (
        patch("backend.config.get_fastly_api_key", return_value="tok"),
        patch(
            "backend.core.fastly.client._get_http_client",
            return_value=_mock_client(b'{"data": [{"id": "ws-1", "name": "Prod"}, {"id": "ws-2", "name": "Staging"}]}'),
        ),
        patch("backend.core.log_fields.validate_destructive_token") as mock_val,
    ):
        r_data = _client().get(
            "/api/provision/ngwaf-workspaces",
            params={"service_id": "svc"},
            headers={"Authorization": "Bearer tok"},
        )
        assert r_data.status_code == 200
        assert r_data.json()["workspaces"][0] == {"id": "ws-1", "name": "Prod"}
        mock_val.assert_called_once_with("tok", service_id="svc")

        r_hdr = _client().get(
            "/api/provision/ngwaf-workspaces",
            params={"service_id": "svc"},
            headers={"Authorization": "Bearer tok"},
        )
        assert r_hdr.status_code == 200
        assert r_hdr.json()["workspaces"][0] == {"id": "ws-1", "name": "Prod"}

    with (
        patch("backend.config.get_fastly_api_key", return_value="tok"),
        patch(
            "backend.core.fastly.client._get_http_client",
            return_value=_mock_client(b'{"workspaces": [{"id": "ws-old", "attributes": {"name": "OldShape"}}]}'),
        ),
        patch("backend.core.log_fields.validate_destructive_token"),
    ):
        r_old = _client().get(
            "/api/provision/ngwaf-workspaces",
            params={"service_id": "svc"},
            headers={"Authorization": "Bearer tok"},
        )
        assert r_old.json()["workspaces"][0]["name"] == "OldShape"

    with (
        patch("backend.config.get_fastly_api_key", return_value="tok"),
        patch("backend.core.fastly.client._get_http_client", return_value=_mock_client(b'{"data": []}')),
        patch("backend.provision.fastly", return_value={"id": "tok-id", "name": "automation"}),
        patch("backend.core.log_fields.validate_destructive_token"),
    ):
        r_empty = _client().get(
            "/api/provision/ngwaf-workspaces",
            params={"service_id": "svc"},
            headers={"Authorization": "Bearer tok"},
        )
        assert r_empty.json()["workspaces"] == []
        assert "automation" in r_empty.json()["error_hint"].lower()

    with (
        patch("backend.config.get_fastly_api_key", return_value="bad-tok"),
        patch(
            "backend.core.fastly.client._get_http_client",
            return_value=_mock_client(b"unauthorized", status_code=401),
        ),
        patch("backend.core.log_fields.validate_destructive_token"),
    ):
        r_401 = _client().get(
            "/api/provision/ngwaf-workspaces",
            params={"service_id": "svc"},
            headers={"Authorization": "Bearer bad-tok"},
        )
        assert r_401.status_code == 400
        assert r_401.json()["detail"]["error"] == "ngwaf_token_invalid"


def test_provision_list_services_flows(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "CONFIGS_DIR", tmp_path)
    config.save_config("svc-existing", {"service_id": "svc-existing"})

    fake_services = [
        {"id": "svc-existing", "name": "Already Done", "type": "vcl"},
        {"id": "svc-new", "name": "Fresh", "type": "vcl"},
        {"id": "svc-wasm", "name": "Compute", "type": "wasm"},
    ]
    with (
        patch("backend.core.fastly.client.fastly", return_value=fake_services),
        patch("backend.provision.fos_setup.object_storage_enabled", return_value=True),
    ):
        resp = _client().get("/api/provision/services", headers={"Authorization": "Bearer tok"})
        assert resp.status_code == 200
        assert {s["id"]: s["provisioned"] for s in resp.json()} == {"svc-existing": True, "svc-new": False}

    assert _client().get("/api/provision/services").status_code == 401

    with (
        patch("backend.core.fastly.client.fastly", return_value=fake_services[:1]),
        patch("backend.provision.fos_setup.object_storage_enabled", return_value=False),
        patch("backend.config.list_service_ids", return_value=[]),
    ):
        r_no_os = _client().get("/api/provision/services", headers={"Authorization": "Bearer tok"})
        assert r_no_os.status_code == 400
        assert r_no_os.json()["detail"]["error"] == "object_storage_not_enabled"

    probe_called: list[bool] = []
    with (
        patch("backend.core.fastly.client.fastly", side_effect=RuntimeError("HTTP 401 GET /service")),
        patch(
            "backend.provision.fos_setup.object_storage_enabled",
            side_effect=lambda *a, **k: probe_called.append(True) or False,
        ),
    ):
        r_bad = _client().get("/api/provision/services", headers={"Authorization": "Bearer bad"})
        assert r_bad.status_code == 400
        assert r_bad.json()["detail"]["error"] == "list_services_failed"
        assert probe_called == []


def test_provision_validate_flows():
    for bad_body in (
        {"service_id": "svc"},
        {"token": "tok"},
        {"token": "", "service_id": "svc"},
        {"token": "tok", "service_id": ""},
    ):
        assert _client().post("/api/provision/validate", json=bad_body).status_code == 400

    with patch(
        "backend.core.fastly.client.fastly",
        side_effect=lambda m, p, **kw: (
            {"id": "tok-1", "name": "Test Token", "user_id": "u1"}
            if "/tokens/self" in p
            else {"name": "My Production CDN"}
        ),
    ):
        resp = _client().post("/api/provision/validate", json={"token": "tok", "service_id": "svc.with/specials!"})
        assert resp.status_code == 200
        body = resp.json()
        assert body["service_name"] == "My Production CDN"
        assert not any(ch in body["defaults"]["fos_bucket_name"] for ch in ("/", ".", "!"))
        assert body["token_info"]["type"] == "user"

    with patch(
        "backend.core.fastly.client.fastly",
        side_effect=lambda m, p, **kw: {"id": "tok-bot", "name": "Bot Token"} if "/tokens/self" in p else {"name": "X"},
    ):
        resp_bot = _client().post("/api/provision/validate", json={"token": "tok", "service_id": "svc1"})
        assert resp_bot.json()["token_info"]["type"] == "automation"

    def _fail_tok(m, p, *a, **kw):
        if p == "/tokens/self":
            raise RuntimeError("token endpoint down")
        return {"name": "My Service"}

    with patch("backend.core.fastly.client.fastly", side_effect=_fail_tok):
        resp_swallow = _client().post("/api/provision/validate", json={"token": "tok", "service_id": "svc-abc"})
        assert resp_swallow.status_code == 200
        assert resp_swallow.json()["token_info"] == {}


@pytest.mark.parametrize(
    ("query", "mock_ret", "expected_avail", "expected_call_arg"),
    [
        ("prefix=-bad", None, False, None),
        ("prefix=foo_bar", None, False, None),
        ("prefix=valid-prefix-1", (True, None), True, "valid-prefix-1.global.ssl.fastly.net"),
        ("prefix=my.custom.domain.com&is_custom=true", (True, None), True, "my.custom.domain.com"),
        (
            "prefix=my.custom.domain.com&is_custom=true",
            (False, "Domain already registered or in use"),
            False,
            "my.custom.domain.com",
        ),
    ],
)
def test_check_domain_routes(query, mock_ret, expected_avail, expected_call_arg):
    assert _client().get("/api/provision/check-domain?prefix=").status_code in (400, 422)
    with patch("backend.routers.provision._check_domain_available", return_value=mock_ret) as mock_check:
        resp = _client().get(f"/api/provision/check-domain?{query}")
    assert resp.status_code == 200
    assert resp.json()["available"] is expected_avail
    if expected_call_arg:
        mock_check.assert_called_once_with(expected_call_arg)


def test_check_domain_available_helper_branches():
    import socket

    public_dns = [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("151.101.1.57", 443))]
    fake_resp = MagicMock()
    fake_resp.__enter__ = lambda s: s
    fake_resp.__exit__ = MagicMock(return_value=False)
    with (
        patch("backend.routers.provision.socket.getaddrinfo", return_value=public_dns),
        patch("urllib.request.OpenerDirector.open", return_value=fake_resp),
        patch("backend.utils.telemetry.tracked_call"),
    ):
        ok, reason = _check_domain_available("test.global.ssl.fastly.net")
        assert ok is False and "in use" in (reason or "").lower()

    def _http_404(body: bytes):
        return urllib.error.HTTPError(url="https://x", code=404, msg="not found", hdrs={}, fp=BytesIO(body))  # type: ignore[arg-type]

    with (
        patch("backend.routers.provision.socket.getaddrinfo", return_value=public_dns),
        patch(
            "urllib.request.OpenerDirector.open",
            side_effect=_http_404(b"... Please check that this domain has been added to a service. ..."),
        ),
        patch("backend.utils.telemetry.tracked_call"),
    ):
        assert _check_domain_available("test.global.ssl.fastly.net") == (True, None)

    with (
        patch("backend.routers.provision.socket.getaddrinfo", return_value=public_dns),
        patch("urllib.request.OpenerDirector.open", side_effect=_http_404(b"some other body")),
        patch("backend.utils.telemetry.tracked_call"),
    ):
        ok_o, reason_o = _check_domain_available("test.global.ssl.fastly.net")
        assert ok_o is False and "already registered" in (reason_o or "")

    with (
        patch("backend.routers.provision.socket.getaddrinfo", side_effect=socket.gaierror("nxdomain")),
        patch("backend.utils.telemetry.tracked_call"),
    ):
        ok_dns, reason_dns = _check_domain_available("test.global.ssl.fastly.net")
        assert ok_dns is True and "DNS/Connection" in (reason_dns or "")
        assert "nxdomain" not in (reason_dns or "")

    with (
        patch("backend.routers.provision.socket.getaddrinfo", return_value=public_dns),
        patch("urllib.request.OpenerDirector.open", side_effect=urllib.error.URLError("tls handshake failed")),
        patch("backend.utils.telemetry.tracked_call"),
    ):
        ok_conn, reason_conn = _check_domain_available("test.global.ssl.fastly.net")
        assert ok_conn is True and "DNS/Connection" in (reason_conn or "")
        assert "tls handshake failed" not in (reason_conn or "")

    with (
        patch("backend.routers.provision.socket.getaddrinfo", return_value=public_dns),
        patch("urllib.request.OpenerDirector.open", side_effect=RuntimeError("unexpected internal detail")),
        patch("backend.utils.telemetry.tracked_call"),
    ):
        ok_ex, reason_ex = _check_domain_available("foo.example")
        assert ok_ex is False and "unexpected internal detail" not in (reason_ex or "")


def test_terraform_preview_and_export_and_service_endpoints(isolated_configs_dir):
    fake_files = {"main.tf": 'resource "fastly_service_vcl" "x" {}\n', "instructions": "# Setup steps\n"}
    with patch("backend.utils.terraform_gen.generate_terraform", return_value=fake_files):
        prev = _client().post(
            "/api/provision/terraform/preview",
            json={
                "service_id": "svc-1",
                "fos_bucket": "fla-000000000000000000000001",
                "cdn_service_name": "CDN",
                "cdn_url": "https://x.global.ssl.fastly.net",
                "fos_region": "us-east-1",
            },
        )
        assert prev.status_code == 200 and "main.tf" in prev.json()

        exp = _client().post("/api/provision/terraform/export", json={"service_id": "svc"})
        assert exp.status_code == 200
        assert exp.headers["content-type"] == "application/zip"
        assert "fastly-log-analysis-terraform.zip" in exp.headers["content-disposition"]
        names = zipfile.ZipFile(io.BytesIO(exp.content)).namelist()
        assert "README.md" in names and "main.tf" in names and "instructions" not in names

    _seed_cfg("svc-tf-1", fos_bucket="fla-000000000000000000000009", storage_mode="terraform")
    with TestClient(app) as client:
        svc_prev = client.get("/api/services/svc-tf-1/terraform/preview")
        assert svc_prev.status_code == 200
        prev_files = svc_prev.json()
        assert "logging_service.tf.json" in prev_files
        assert "fos.tf.json" not in prev_files and "cdn_proxy.tf.json" not in prev_files

        svc_exp = client.get("/api/services/svc-tf-1/terraform/export")
        assert svc_exp.status_code == 200
        assert svc_exp.headers["content-type"] == "application/zip"
        assert "fastly-log-analysis-svc-tf-1-terraform.zip" in svc_exp.headers["content-disposition"]
        zip_names = zipfile.ZipFile(io.BytesIO(svc_exp.content)).namelist()
        assert {"README.md", "logging_service.tf.json", "versions.tf.json", "log_format.vcl"} <= set(zip_names)
        assert (
            "fos.tf.json" not in zip_names and "cdn_proxy.tf.json" not in zip_names and "instructions" not in zip_names
        )


def test_provision_execute_rejects_non_opaque_bucket_on_new_service_and_supports_terraform_mode(
    isolated_configs_dir, tmp_path, monkeypatch
):
    sid_bad = "svc-non-opaque"
    with (
        patch("backend.utils.pop_utils.fetch_pop_locations"),
        patch("backend.config.fetch_service_name", return_value="S"),
    ):
        bad_res = _client().post(
            "/api/provision/execute",
            json={"token": "tok", "service_id": sid_bad, "fos_bucket_name": "valid-bucket"},
        )
    assert bad_res.status_code == 400
    assert bad_res.json()["detail"]["error"] == "invalid_bucket"

    sid_tf = "svc-tf-exec"
    bucket_tf = "fla-000000000000000000000007"
    with (
        _wizard_env(tmp_path, monkeypatch, service_name="TF Service"),
        patch("backend.provision.orchestrator.ensure_logging_via_reconciler") as mock_rec,
        TestClient(app) as client,
    ):
        r = client.post(
            "/api/provision/execute",
            json=_wizard_payload(sid_tf, bucket_tf, terraform_managed=True),
        )
        assert r.status_code == 200
        events = _parse_sse_events(r.text)
        done = next(e for e in events if e.get("type") == "done")
        assert done["terraform_managed"] is True
        assert done["fos_bucket_name"] == bucket_tf
        mock_rec.assert_not_called()

        cfg = svcconfig.load_config(sid_tf)
        assert cfg is not None and cfg["storage_mode"] == "terraform" and cfg["terraform_managed"] is True

        rec_res = client.post("/api/provision/reconcile", json={"service_id": sid_tf, "token": "tok"})
        assert rec_res.status_code == 200
        rec_events = _parse_sse_events(rec_res.text)
        assert any("managed by Terraform" in e.get("message", "") for e in rec_events if e.get("type") == "status")
        assert any(e.get("type") == "done" and e.get("success") is True for e in rec_events)

        with patch("backend.provision.update_logging_endpoint") as mock_upd:
            vcl_res = client.post(
                f"/api/services/{sid_tf}/logging-settings/update",
                params={"period": 120, "sample_rate": 50},
            )
        assert vcl_res.status_code == 200
        mock_upd.assert_not_called()
        vcl_events = _parse_sse_events(vcl_res.text)
        assert any(e.get("type") == "done" and e.get("terraform_managed") is True for e in vcl_events)
        assert (svcconfig.load_config(sid_tf) or {})["log_period"] == 120

        # Nested provisioning.storage_mode == "terraform" must also skip direct VCL edits.
        svcconfig.mutate_config(
            sid_tf,
            lambda c: (
                c.pop("storage_mode", None),
                c.setdefault("provisioning", {}).__setitem__("storage_mode", "terraform"),
            ),
        )
        with patch("backend.provision.update_logging_endpoint") as mock_upd:
            nested_res = client.post(
                f"/api/services/{sid_tf}/logging-settings/update",
                params={"period": 180, "sample_rate": 25},
            )
        assert nested_res.status_code == 200
        mock_upd.assert_not_called()
        nested_events = _parse_sse_events(nested_res.text)
        assert any(e.get("type") == "done" and e.get("terraform_managed") is True for e in nested_events)
        assert (svcconfig.load_config(sid_tf) or {})["log_period"] == 180
        svcconfig.mutate_config(sid_tf, lambda c: c.__setitem__("storage_mode", "terraform"))

        with (
            patch("backend.core.log_fields.fastly", side_effect=_auth_fastly_ok(sid_tf)),
            patch("backend.provision.orchestrator.remove_logging_endpoint") as mock_rm_ep,
            patch("backend.provision.orchestrator.delete_cdn_service"),
            patch("backend.provision.orchestrator.delete_fos_bucket"),
            patch("backend.provision.orchestrator.delete_fos_access_key"),
        ):
            td_res = client.post(
                "/api/provision/teardown",
                json=_destructive_payload(sid_tf, token="tok", remove_cron=False),
            )
        assert td_res.status_code == 200
        mock_rm_ep.assert_not_called()
        assert any(
            "Terraform-managed service" in e.get("message", "")
            for e in _parse_sse_events(td_res.text)
            if e.get("type") == "status"
        )


@pytest.mark.parametrize(
    ("payload_extra", "parse_period_effect", "domain_avail", "expected_err_sub"),
    [
        ({"fos_bucket_name": "invalid_underscore_name"}, 60, (True, None), "invalid_bucket"),
        ({"fos_bucket_name": "bad--bucket"}, 60, (True, None), "invalid_bucket"),
        ({"fos_bucket_name": "-leading-hyphen"}, 60, (True, None), "invalid_bucket"),
        ({"fos_bucket_name": "valid-bucket"}, 60, (True, None), "invalid_bucket"),
        (
            {"fos_bucket_name": "fla-000000000000000000000001", "fos_prefix": "x'; DROP TABLE--"},
            60,
            (True, None),
            "prefix",
        ),
        (
            {"fos_bucket_name": "fla-000000000000000000000001", "log_period": "fortnight"},
            ValueError("unknown: fortnight"),
            (True, None),
            "invalid_log_period",
        ),
        (
            {"fos_bucket_name": "fla-000000000000000000000001", "cdn_url": "https://taken.global.ssl.fastly.net"},
            60,
            (False, "Domain already registered or in use"),
            "unavailable",
        ),
    ],
)
def test_provision_execute_validation_rejections(payload_extra, parse_period_effect, domain_avail, expected_err_sub):
    pp_kw = (
        {"side_effect": parse_period_effect}
        if isinstance(parse_period_effect, Exception)
        else {"return_value": parse_period_effect}
    )
    with (
        patch("backend.utils.pop_utils.fetch_pop_locations"),
        patch("backend.config.fetch_service_name", return_value="x"),
        patch("backend.provision.parse_period", **pp_kw),
        patch("backend.routers.provision._check_domain_available", return_value=domain_avail),
    ):
        r = _client().post(
            "/api/provision/execute",
            json={"token": "tok", "service_id": "svc-1", **payload_extra},
        )
    assert r.status_code == 400
    assert expected_err_sub in r.json()["detail"]["error"].lower()


def test_provision_execute_dns_fallback_and_faro_version_threading():
    captured: dict = {}

    def fake_provision(cfg, _resume_from_state=False):
        captured["cfg"] = cfg
        yield {"type": "done", "message": "ok"}

    with (
        patch("backend.utils.pop_utils.fetch_pop_locations"),
        patch("backend.config.fetch_service_name", return_value="x"),
        patch("backend.provision.parse_period", return_value=60),
        patch(
            "backend.routers.provision._check_domain_available",
            return_value=(False, "DNS resolution failed transiently"),
        ),
        patch("backend.provision.provision", side_effect=fake_provision),
        patch("backend.provision._sync_crontab"),
        patch("backend.core.fos_client.reload_default_source"),
        patch("backend.core.metadata.record_audit"),
    ):
        base_req = {
            "token": "tok",
            "service_id": "svc-1",
            "fos_bucket_name": "fla-000000000000000000000001",
            "rum_enabled": True,
        }
        r1 = _client().post(
            "/api/provision/execute",
            json={**base_req, "cdn_url": "https://x.global.ssl.fastly.net", "faro_version": "1.2.3"},
        )
        assert r1.status_code == 200
        assert captured["cfg"]["rum"]["faro_version"] == "1.2.3"

        r2 = _client().post("/api/provision/execute", json=base_req)
        assert r2.status_code == 200
        assert captured["cfg"]["rum"]["faro_version"] == DEFAULT_FARO_VERSION


def test_teardown_endpoint_flows():
    with patch("backend.config.load_config", return_value=None):
        resp_404 = _client().post("/api/provision/teardown", json={})
        assert resp_404.status_code == 404
        assert "No service config" in resp_404.json()["detail"]["error"]

    fake_cfg = {
        "service_id": "svc",
        "fastly_api_key": "key",
        "fos_bucket": "test-bucket",
        "fos_region": "us-east-1",
        "name": "Test Svc",
        "provisioning": {},
    }
    sync_calls: list[bool] = []
    fake_scheduler = MagicMock()
    with (
        patch("backend.config.load_config", return_value=fake_cfg),
        patch("backend.config.snapshot_config", return_value=json.dumps(fake_cfg)),
        patch("backend.config.delete_config", return_value=True),
        patch("backend.provision._sync_crontab", side_effect=lambda: sync_calls.append(True)),
        patch("backend.cron.scheduler.get_scheduler", return_value=fake_scheduler),
        patch(
            "backend.provision.perform_teardown",
            return_value=iter([{"type": "status", "message": "removed s3 bucket"}]),
        ),
        patch("backend.core.fos_client.reload_default_source"),
        patch("backend.core.log_fields.fastly", side_effect=_auth_fastly_ok("svc", "cust-X")),
    ):
        resp = _client().post(
            "/api/provision/teardown",
            json={"service_id": "svc", "token": "test-tok", "remove_cache": False, "remove_cron": True},
        )
        assert resp.status_code == 200
        assert "removed s3 bucket" in resp.text and '"type": "done"' in resp.text and "Cron jobs updated" in resp.text
        assert sync_calls == [True]
        fake_scheduler.reload.assert_called_once()

    def _boom(state, token, opts=None):
        raise RuntimeError("Fastly API rate-limited")
        yield

    with (
        patch("backend.config.load_config", return_value=fake_cfg),
        patch("backend.config.snapshot_config", return_value=json.dumps(fake_cfg)),
        patch("backend.config.delete_config", return_value=True),
        patch("backend.provision._sync_crontab"),
        patch("backend.cron.scheduler.get_scheduler", return_value=MagicMock()),
        patch("backend.provision.perform_teardown", side_effect=_boom),
        patch("backend.core.fos_client.reload_default_source"),
        patch("backend.core.log_fields.fastly", side_effect=_auth_fastly_ok("svc", "cust-X")),
    ):
        resp_err = _client().post(
            "/api/provision/teardown",
            json={"service_id": "svc", "token": "test-tok", "remove_cache": False, "remove_cron": False},
        )
        assert resp_err.status_code == 200
        assert '"type": "error"' in resp_err.text and "Fastly API rate-limited" in resp_err.text


def test_product_and_object_storage_helpers():
    with patch("backend.provision.fos_setup.fastly", return_value={"product": {"id": "object_storage"}}):
        assert object_storage_enabled("tok") is True
    with patch(
        "backend.provision.fos_setup.fastly",
        side_effect=RuntimeError("HTTP 404 GET /enabled-products/v1/object_storage"),
    ):
        assert object_storage_enabled("tok") is False
    for err_msg in ("HTTP 503 GET x", "Network error on GET x"):
        with patch("backend.provision.fos_setup.fastly", side_effect=RuntimeError(err_msg)):
            assert object_storage_enabled("tok") is True

    with patch("backend.provision.fos_setup.fastly", return_value={"product": {"id": "kv_store"}}) as m:
        assert product_enabled("tok", "kv_store") is True
        assert m.call_args.args[:2] == ("GET", "/enabled-products/v1/kv_store")
    with patch("backend.provision.fos_setup.fastly", side_effect=RuntimeError("HTTP 404 not found")):
        assert product_enabled("tok", "kv_store") is False
    with patch("backend.provision.fos_setup.fastly", side_effect=RuntimeError("HTTP 502 bad gateway")):
        assert product_enabled("tok", "kv_store") is True

    with patch("backend.provision.fos_setup.product_enabled", return_value=True) as m_del:
        assert fos_setup.object_storage_enabled("tok") is True
        assert m_del.call_args.args == ("tok", "object_storage")


@pytest.mark.parametrize("status", [401, 403])
def test_product_enabled_reports_token_permission_errors_instead_of_not_enabled(status):
    with (
        patch(
            "backend.provision.fos_setup.fastly",
            side_effect=RuntimeError(f"HTTP {status} GET /enabled-products/v1/object_storage\n    denied"),
        ),
        pytest.raises(fos_setup.FastlyTokenPermissionError, match=f"HTTP {status}"),
    ):
        product_enabled("tok", "object_storage")


@pytest.mark.parametrize("err", ["HTTP 400 GET /enabled-products/v1/kv_store", "HTTP 422 GET x"])
def test_product_enabled_treats_only_404_as_not_enabled(err):
    with patch("backend.provision.fos_setup.fastly", side_effect=RuntimeError(err)):
        assert product_enabled("tok", "kv_store") is True


def test_product_enabled_false_when_fastly_reports_enabled_false():
    with patch("backend.provision.fos_setup.fastly", return_value={"enabled": False}):
        assert product_enabled("tok", "kv_store") is False


def test_list_services_reports_token_permission_error_not_object_storage_disabled():
    with (
        patch("backend.core.fastly.client.fastly", return_value=[{"id": "s", "name": "n", "type": "vcl"}]),
        patch(
            "backend.provision.fos_setup.fastly",
            side_effect=RuntimeError("HTTP 403 GET /enabled-products/v1/object_storage"),
        ),
    ):
        r = _client().get("/api/provision/services", headers={"Authorization": "Bearer tok"})
    assert r.status_code == 400
    detail = r.json()["detail"]
    assert detail["error"] == "token_permission_insufficient"
    assert "Object Storage" in detail["message"] and "403" in detail["message"]
    assert "isn't enabled" not in detail["message"]


def test_reconcile_route_and_json_content_type():
    post_op = app.openapi()["paths"]["/api/provision/reconcile"]["post"]
    assert [p["name"] for p in post_op.get("parameters", []) if p.get("in") == "query"] == []
    assert "requestBody" in post_op

    with patch("backend.provision.declarative.reconciler.reconcile_vcl_state") as mock_reconcile:
        resp = _client().post("/api/provision/reconcile", json={})
        assert resp.status_code == 400
        mock_reconcile.assert_not_called()

    for ct in (b"application/json", b"application/json; charset=utf-8"):
        req = Request({"type": "http", "method": "POST", "path": "/", "headers": [(b"content-type", ct)]}, lambda: None)
        _require_json_content_type(req)

    for bad_hdrs in ([(b"content-type", b"text/plain")], []):
        req = Request({"type": "http", "method": "POST", "path": "/", "headers": bad_hdrs}, lambda: None)
        with pytest.raises(HTTPException) as exc:
            _require_json_content_type(req)
        assert exc.value.status_code == 415


@pytest.mark.security_regression
@pytest.mark.no_postgres
@pytest.mark.parametrize(
    "bad_domain",
    [
        "127.0.0.1",
        "169.254.169.254",
        "10.0.0.1",
        "[::1]",
        "[::ffff:127.0.0.1]",
        "localhost",
        "metadata",
        "metadata.google.internal",
        "svc.cluster.local",
        "printer.local",
        "app.localhost",
        "db.svc",
        "host.corp",
        "nas.lan",
        "https://127.0.0.1:8443/admin",
        "user@example.com",
    ],
)
def test_check_domain_rejects_ip_literals_and_internal_suffixes(bad_domain: str):
    with patch("backend.routers.provision.socket.getaddrinfo") as mock_dns:
        available, reason = _check_domain_available(bad_domain)
    assert available is False
    assert reason is not None and "DNS" not in reason
    mock_dns.assert_not_called()


@pytest.mark.security_regression
@pytest.mark.no_postgres
@pytest.mark.parametrize(
    "records",
    [
        [(2, 1, 6, "", ("127.0.0.1", 443))],
        [(2, 1, 6, "", ("10.0.0.5", 443))],
        [(2, 1, 6, "", ("169.254.169.254", 443))],
        [(10, 1, 6, "", ("::1", 443, 0, 0))],
        [(10, 1, 6, "", ("::ffff:127.0.0.1", 443, 0, 0))],
        [(2, 1, 6, "", ("93.184.216.34", 443)), (2, 1, 6, "", ("10.0.0.1", 443))],
    ],
)
def test_check_domain_blocks_private_and_mapped_dns_answers(records: list[tuple]):
    with (
        patch("backend.routers.provision.socket.getaddrinfo", return_value=records),
        patch("backend.routers.provision.socket.create_connection") as mock_conn,
        patch("backend.utils.telemetry.tracked_call"),
    ):
        available, reason = _check_domain_available("rebind.example.com")
    assert available is False
    assert reason == "Domain resolves to a non-public IP address"
    assert "DNS" not in reason
    mock_conn.assert_not_called()


@pytest.mark.security_regression
@pytest.mark.no_postgres
def test_check_domain_pins_resolved_ip_and_disables_redirects():
    import socket
    import urllib.request

    from backend.routers.provision import _NoRedirectHandler, _PinnedHTTPSConnection

    fake_raw_sock = MagicMock()
    fake_tls_sock = MagicMock()
    fake_ctx = MagicMock()
    fake_ctx.wrap_socket.return_value = fake_tls_sock

    conn = _PinnedHTTPSConnection(
        "custom.example.com",
        pinned_ip="151.101.1.57",
        server_hostname="custom.example.com",
        timeout=5,
        context=fake_ctx,
    )
    with patch("backend.routers.provision.socket.create_connection", return_value=fake_raw_sock) as mock_create_conn:
        conn.connect()
    mock_create_conn.assert_called_once_with(("151.101.1.57", 443), 5)
    fake_ctx.wrap_socket.assert_called_once_with(fake_raw_sock, server_hostname="custom.example.com")
    assert conn.sock is fake_tls_sock

    no_redir = _NoRedirectHandler()
    dummy_req = urllib.request.Request("https://custom.example.com/")
    for code in (301, 302, 303, 307, 308):
        handler_fn = getattr(no_redir, f"http_error_{code}")
        with pytest.raises(urllib.error.HTTPError) as exc_info:
            handler_fn(
                dummy_req,
                BytesIO(b""),
                code,
                "Redirect",
                {"Location": "http://169.254.169.254/latest/meta-data/"},
            )
        assert exc_info.value.code == code

        public_dns = [(socket.AF_INET, socket.SOCK_STREAM, 6, "", ("151.101.1.57", 443))]
        redir_err = urllib.error.HTTPError(
            url="https://custom.example.com/",
            code=code,
            msg="Moved",
            hdrs={"Location": "http://169.254.169.254/latest/meta-data/"},  # type: ignore[arg-type]
            fp=BytesIO(b""),
        )
        with (
            patch("backend.routers.provision.socket.getaddrinfo", return_value=public_dns),
            patch("urllib.request.OpenerDirector.open", side_effect=redir_err),
            patch("backend.utils.telemetry.tracked_call"),
        ):
            available, reason = _check_domain_available("custom.example.com")
        assert available is False
        assert reason == "Domain already registered or in use"


@pytest.mark.security_regression
@pytest.mark.no_postgres
def test_routers_require_admin_blocks_analyst_sessions():
    from types import SimpleNamespace

    from fastapi import FastAPI

    from backend.routers.provision import router as prov_router
    from backend.routers.services.custom_fields import router as cf_router
    from backend.routers.services.vcl import router as vcl_router

    session_holder: dict[str, object] = {"session": SimpleNamespace(session_id="s1", service_ids=["svc1"])}
    sub_app = FastAPI()

    @sub_app.middleware("http")
    async def _attach_session(request: Request, call_next):
        request.state.analyst_session = session_holder["session"]
        return await call_next(request)

    sub_app.include_router(prov_router)
    sub_app.include_router(vcl_router, prefix="/api")
    sub_app.include_router(cf_router, prefix="/api")
    tc = TestClient(sub_app)

    blocked_calls = [
        ("GET", "/api/provision/check-domain?prefix=foo", None),
        ("POST", "/api/provision/reconcile", {"service_id": "svc1", "token": "tok"}),
        ("GET", "/api/services/svc1/logging-settings", None),
        ("POST", "/api/services/svc1/logging-settings/update?custom_condition=req.status%20%3D%3D%20200", None),
        ("GET", "/api/services/svc1/custom-fields", None),
        (
            "POST",
            "/api/services/svc1/custom-fields",
            {
                "name": "cf_test",
                "label": "CF Test",
                "vcl_log_expression": "req.http.X-Test",
                "sql_type": "VARCHAR",
                "value_type": "string",
            },
        ),
    ]
    for method, path, payload in blocked_calls:
        res = tc.request(method, path, json=payload) if payload is not None else tc.request(method, path)
        assert res.status_code == 403, f"expected 403 for {method} {path}, got {res.status_code}"
        assert res.json()["detail"]["error"] == "admin_only"

    session_holder["session"] = None
    with patch("backend.routers.provision._check_domain_available", return_value=(True, None)):
        admin_res = tc.get("/api/provision/check-domain?prefix=foo")
    assert admin_res.status_code == 200
    assert admin_res.json()["available"] is True


@pytest.mark.security_regression
def test_provision_and_vcl_routers_reject_malicious_vcl_inputs(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "CONFIGS_DIR", tmp_path / "cfgs")
    (tmp_path / "cfgs").mkdir(parents=True, exist_ok=True)
    svcconfig.save_config("svc1", _seed_cfg("svc1"))

    bad_cond = 'table.lookup(fos_credentials, "secret_key") != ""'
    unbalanced_cond = "true) || (true"
    bad_cf_list = [
        {
            "name": "cf_leak",
            "label": "Leak",
            "vcl_log_expression": "req.http.X-Edge-Scorer-Auth",
            "sql_type": "VARCHAR",
            "value_type": "string",
        }
    ]
    bad_lf_json = json.dumps({"groups": ["core"], "custom_fields": bad_cf_list})

    with (
        patch("backend.utils.pop_utils.fetch_pop_locations"),
        patch("backend.config.fetch_service_name", return_value="svc"),
        patch("backend.provision.parse_period", return_value=60),
        patch("backend.provision.provision") as mock_prov,
    ):
        for extra in (
            {"custom_condition": bad_cond},
            {"custom_condition": unbalanced_cond},
            {"rum_enabled": False, "rum_custom_condition": bad_cond},
            {"log_fields": bad_lf_json},
            {"log_fields": "{not-valid-json"},
        ):
            res = _client().post(
                "/api/provision/execute",
                json={"token": "tok", "service_id": "svc1", "fos_bucket_name": "fla-000000000000000000000001", **extra},
            )
            assert res.status_code == 400, f"expected 400 for execute extra={extra}, got {res.status_code}"
        mock_prov.assert_not_called()

    with patch("backend.utils.terraform_gen.generate_terraform") as mock_tf:
        for tf_path in ("/api/provision/terraform/preview", "/api/provision/terraform/export"):
            for tf_extra in (
                {"custom_condition": bad_cond},
                {"rum_custom_condition": unbalanced_cond},
                {"log_fields": bad_lf_json},
                {"log_fields": "{not-json"},
            ):
                res = _client().post(tf_path, json={"service_id": "svc1", **tf_extra})
                assert res.status_code == 400, f"expected 400 for {tf_path} extra={tf_extra}, got {res.status_code}"
        mock_tf.assert_not_called()

    with patch("backend.provision.fastly_api.update_logging_endpoint") as mock_upd_ep:
        res_upd = _client().post(
            "/api/services/svc1/logging-settings/update",
            params={"custom_condition": bad_cond},
            headers={"Authorization": "Bearer tok"},
        )
        assert res_upd.status_code == 400
        mock_upd_ep.assert_not_called()

    for bad_cf in bad_cf_list:
        res_cf = _client().post("/api/services/svc1/custom-fields", json=bad_cf)
        assert res_cf.status_code in (400, 422)

    valid_rum_lf = json.dumps(
        {
            "groups": ["core"],
            "custom_fields": [
                {
                    "name": "rum_cid",
                    "label": "RUM Session ID",
                    "vcl_log_expression": "req.http.x-fos-edge-data:rum_cid",
                    "collection_stage": "beacon",
                    "sql_type": "VARCHAR",
                    "value_type": "string",
                    "bytes_estimate": 36,
                    "enabled": True,
                }
            ],
        }
    )
    with patch("backend.utils.terraform_gen.generate_terraform", return_value={"main.tf": "# ok"}):
        res_tf_ok = _client().post(
            "/api/provision/terraform/preview",
            json={"service_id": "svc1", "log_fields": valid_rum_lf},
        )
        assert res_tf_ok.status_code == 200

    res_cf = _client().post(
        "/api/services/svc1/custom-fields",
        json=bad_cf_list[0],
    )
    assert res_cf.status_code == 422


@pytest.mark.security_regression
def test_execute_normalizes_trailing_slash_cdn_url_and_rejects_malformed_cdn_url(isolated_configs_dir):
    captured: dict = {}

    def _fake_provision(cfg, _resume_from_state=False):
        captured["cfg"] = cfg
        yield {"type": "done", "message": "ok"}

    with (
        patch("backend.routers.provision._check_domain_available", return_value=(True, None)) as mock_dom,
        patch("backend.provision.provision", side_effect=_fake_provision),
        patch("backend.utils.pop_utils.fetch_pop_locations"),
        patch("backend.config.fetch_service_name", return_value="My Svc"),
        patch("backend.provision._sync_crontab"),
        patch("backend.cron.scheduler.get_scheduler"),
        TestClient(app) as client,
    ):
        res_ok = client.post(
            "/api/provision/execute",
            json={
                "token": "tok-test",
                "service_id": "svc-cdn-norm",
                "fos_bucket_name": "fla-000000000000000000000001",
                "cdn_url": "https://my-cdn.global.ssl.fastly.net/",
            },
        )
        assert res_ok.status_code == 200, res_ok.text
        mock_dom.assert_called_once_with("my-cdn.global.ssl.fastly.net", timeout=5)
        assert captured["cfg"]["cdn_url"] == "https://my-cdn.freetls.fastly.net"

        mock_dom.reset_mock()
        captured.clear()
        res_space_ok = client.post(
            "/api/provision/execute",
            json={
                "token": "tok-test",
                "service_id": "svc-cdn-norm",
                "fos_bucket_name": "fla-000000000000000000000001",
                "cdn_url": " https://my-cdn.global.ssl.fastly.net/ ",
            },
        )
        assert res_space_ok.status_code == 200, res_space_ok.text
        mock_dom.assert_called_once_with("my-cdn.global.ssl.fastly.net", timeout=5)
        assert captured["cfg"]["cdn_url"] == "https://my-cdn.freetls.fastly.net"

        mock_dom.reset_mock()
        captured.clear()
        res_freetls_ok = client.post(
            "/api/provision/execute",
            json={
                "token": "tok-test",
                "service_id": "svc-cdn-norm",
                "fos_bucket_name": "fla-000000000000000000000001",
                "cdn_url": "https://my-cdn.freetls.fastly.net/",
            },
        )
        assert res_freetls_ok.status_code == 200, res_freetls_ok.text
        mock_dom.assert_called_once_with("my-cdn.global.ssl.fastly.net", timeout=5)
        assert captured["cfg"]["cdn_url"] == "https://my-cdn.freetls.fastly.net"

        mock_dom.reset_mock()
        captured.clear()
        for bad_cdn_url in (
            "http://my-cdn.global.ssl.fastly.net",
            "https://my-cdn.global.ssl.fastly.net:8443",
            "https://my-cdn.global.ssl.fastly.net:abc",
            "https://my-cdn.global.ssl.fastly.net:99999",
            "https://cdn.example.com:",
            "https://cdn.example.com.:",
            "https://[::1",
            "https://[2001:db8::1",
            "https://[::1]",
            "https://127.0.0.1",
            "https://cdn .example.com",
            "https://cdn\x07.example.com",
            "\nhttps://my-cdn.global.ssl.fastly.net",
            "https://my-cdn.global.ssl.fastly.net\r\n",
            "\thttps://my-cdn.global.ssl.fastly.net\t",
            "\u00a0https://my-cdn.global.ssl.fastly.net",
            "https://my-cdn.global.ssl.fastly.net\u00a0",
            "\x85https://my-cdn.global.ssl.fastly.net",
            "https://my-cdn.global.ssl.fastly.net\x85",
            "\u2000https://my-cdn.global.ssl.fastly.net",
            "https://my-cdn.global.ssl.fastly.net\u2000",
            "\u3000https://my-cdn.global.ssl.fastly.net",
            "https://my-cdn.global.ssl.fastly.net\u3000",
            "\u2028https://my-cdn.global.ssl.fastly.net",
            "https://my-cdn.global.ssl.fastly.net\u2028",
            "\u2029https://my-cdn.global.ssl.fastly.net",
            "https://my-cdn.global.ssl.fastly.net\u2029",
            "   ",
            "https://my-cdn.global.ssl.fastly.net/extra",
            "https://user@my-cdn.global.ssl.fastly.net",
            "https://@my-cdn.global.ssl.fastly.net",
            "https://my-cdn.global.ssl.fastly.net?a=1",
            "https://my-cdn.global.ssl.fastly.net?",
            "https://my-cdn.global.ssl.fastly.net#frag",
            "https://my-cdn.global.ssl.fastly.net#",
        ):
            res_bad = client.post(
                "/api/provision/execute",
                json={
                    "token": "tok-test",
                    "service_id": "svc-cdn-norm",
                    "fos_bucket_name": "fla-000000000000000000000001",
                    "cdn_url": bad_cdn_url,
                },
            )
            assert res_bad.status_code == 400, f"Expected 400 for {bad_cdn_url!r}, got {res_bad.status_code}"
            assert res_bad.json()["detail"]["error"] == "invalid_cdn_url"
        mock_dom.assert_not_called()
        assert "cfg" not in captured


@pytest.mark.security_regression
def test_provision_routers_reject_exclude_url_regex_and_cdn_shield_breakouts(tmp_path, monkeypatch):
    monkeypatch.setattr(config, "CONFIGS_DIR", tmp_path / "cfgs")
    (tmp_path / "cfgs").mkdir(parents=True, exist_ok=True)
    svcconfig.save_config("svc1", _seed_cfg("svc1"))

    breakout_regex = r'") { set req.http.X-Exfil = table.lookup(fos_credentials, "secret_key"); } if (req.url !~ "'
    breakout_shield = (
        'iad_va_us, F_fos_origin); set req.http.X_Exfil = table.lookup(fos_credentials, "secret_key"); '
        "set req.backend = fastly.try_select_shield(ssl_shield_iad_va_us"
    )

    bad_payloads = (
        {
            "scoring": {
                "enabled": True,
                "domain": "scorer.edgecompute.app",
                "exclude_url_regex": breakout_regex,
            }
        },
        {
            "scoring_enabled": True,
            "scoring_domain": "scorer.edgecompute.app",
            "scoring_exclude_url_regex": breakout_regex,
        },
        {
            "scoring": {
                "enabled": True,
                "domain": "scorer.edgecompute.app",
                "request_secret": 'sec" || true || "',
            }
        },
        {
            "scoring": {
                "enabled": True,
                "domain": "scorer.edgecompute.app/evil",
            }
        },
        {"rum_enabled": True, "cdn_shield": breakout_shield},
        {"fos_region": "us-east-1; error 999"},
        {"rum": {"enabled": True, "faro_version": '2.13.0"; error 999; //'}},
    )

    for tf_path in ("/api/provision/terraform/preview", "/api/provision/terraform/export"):
        for extra in bad_payloads:
            r_tf = _client().post(tf_path, json={"service_id": "svc1", "fos_bucket_name": "my-bucket", **extra})
            assert r_tf.status_code == 400, f"Expected 400 on {tf_path} for {extra}, got {r_tf.status_code}"

    with (
        patch("backend.utils.pop_utils.fetch_pop_locations"),
        patch("backend.config.fetch_service_name", return_value="svc"),
        patch("backend.provision.parse_period", return_value=60),
        patch("backend.provision.provision") as mock_prov,
    ):
        for exec_extra in (
            {"cdn_shield": breakout_shield},
            {"fos_region": "us-east-1; error 999"},
            {"rum_enabled": True, "faro_version": '2.13.0"; error 999; //'},
            {"fos_bucket_name": "non-opaque-bucket"},
        ):
            r_exec = _client().post(
                "/api/provision/execute",
                json={
                    "token": "tok",
                    "service_id": "svc-new-vcl",
                    "fos_bucket_name": "fla-000000000000000000000001",
                    **exec_extra,
                },
            )
            assert r_exec.status_code == 400, f"Expected 400 on /execute for {exec_extra}, got {r_exec.status_code}"
        mock_prov.assert_not_called()

    with patch("backend.provision.declarative.reconciler.reconcile_vcl_state") as mock_rec:
        r_bad_sid = _client().post("/api/provision/reconcile", json={"service_id": 'svc"1', "token": "tok"})
        assert r_bad_sid.status_code == 400
        svcconfig.save_config(
            "svc_tainted",
            {
                **_seed_cfg("svc_tainted"),
                "scoring": {"enabled": True, "domain": "scorer.edgecompute.app", "exclude_url_regex": breakout_regex},
            },
        )
        r_tainted = _client().post("/api/provision/reconcile", json={"service_id": "svc_tainted", "token": "tok"})
        assert r_tainted.status_code == 400
        mock_rec.assert_not_called()

    r_valid_tf = _client().post(
        "/api/provision/terraform/preview",
        json={
            "service_id": "svc1",
            "fos_bucket_name": "my-bucket",
            "rum_enabled": True,
            "cdn_shield": "iad-va-us",
            "scoring": {
                "enabled": True,
                "domain": "scorer.edgecompute.app",
                "request_secret": "secret-hex-0123456789",  # gitleaks:allow
                "exclude_url_regex": r"^/(?:health|metrics|static/)",
            },
        },
    )
    assert r_valid_tf.status_code == 200, r_valid_tf.text


@pytest.mark.security_regression
def test_ingest_and_terraform_type_confusion_and_alias_hardening(tmp_path, monkeypatch):
    cfg_dir = tmp_path / "cfgs"
    cfg_dir.mkdir(parents=True, exist_ok=True)
    monkeypatch.setattr(config, "CONFIGS_DIR", cfg_dir)
    tc = TestClient(app, raise_server_exceptions=False)

    for ep in ("/api/provision/terraform/preview", "/api/provision/terraform/export"):
        r_null = tc.post(
            ep,
            json={
                "service_id": "svc1",
                "fos_bucket_name": "my-bucket",
                "rum": {"enabled": True, "custom_condition": None},
            },
        )
        assert r_null.status_code == 200, (
            f"Expected 200 on {ep} for rum.custom_condition=None, got {r_null.status_code}"
        )

    for bad_tf in (
        {"service_id": "svc1", "provisioning": ["bad"]},
        {"service_id": "svc1", "rum": ["bad"]},
        {"service_id": "svc1", "cmcd": ["bad"]},
        {"service_id": "svc1", "fos_proxy": ["bad"]},
        {"service_id": "svc1", "cmcd": {"enabled": True, "version": []}},
        {"service_id": "svc1", "cmcd": {"enabled": True, "version": True}},
        {"service_id": "svc1", "scoring": {"enabled": True, "domain": "a.example.com", "enforce_status_code": []}},
        {"service_id": "svc1", "scoring": {"enabled": True, "domain": "a.example.com", "enforce_status_code": True}},
        {"service_id": "svc1", "provisioning": {"sample_rate": []}},
        {"service_id": "svc1", "provisioning": {"sample_rate": True}},
        {"service_id": "svc1", "provisioning": {"cdn_shield": "iad); error 999;"}},
        {"service_id": "svc1", "fos_proxy": {"shield": "iad); error 999;"}},
        {
            "service_id": "svc1",
            "rum_enabled": True,
            "rum_custom_condition": "",
            "rum": {"custom_condition": 'req.http.Host != "x") { error 999; } if (true'},
        },
    ):
        for ep in ("/api/provision/terraform/preview", "/api/provision/terraform/export"):
            resp = tc.post(ep, json=bad_tf)
            assert resp.status_code in (400, 422), f"Expected 400/422 on {ep} for {bad_tf}, got {resp.status_code}"

    with (
        patch("backend.utils.pop_utils.fetch_pop_locations", return_value={}),
        patch("backend.config.fetch_service_name", return_value="W6 Svc"),
        patch("backend.provision._sync_crontab"),
        patch("backend.cron.scheduler.get_scheduler"),
        patch("backend.provision.provision", side_effect=lambda c: iter([{"type": "done", "message": "ok"}])),
        patch("backend.core.fos_client.reload_default_source"),
        patch("backend.core.metadata.record_audit"),
    ):
        with patch("backend.routers.provision._check_domain_available", return_value=(True, None)):
            r_ok = tc.post(
                "/api/provision/execute",
                json={
                    "token": "tok",
                    "service_id": "svc_min",
                    "fos_bucket_name": "fla-000000000000000000000001",
                    "terraform_managed": True,
                },
            )
            assert r_ok.status_code == 200, r_ok.text

        base = {
            "token": "tok",
            "service_id": "svc_bad",
            "fos_bucket_name": "fla-000000000000000000000001",
            "fos_region": "us-east-1",
            "log_period": "1 minute",
            "log_retention_days": 30,
        }
        for bad_exec in (
            {**base, "rum_enabled": True, "rum_custom_condition": 'req.url != "x") { error 999; } if (req.url != "y"'},
            {**base, "cdn_url": "http://169.254.169.254/latest/meta-data/"},
            {**base, "cdn_url": "https://127.0.0.1:8443"},
            {**base, "cdn_url": "https://metadata.google.internal"},
            {**base, "cdn_url": "https://cdn.example.com\u2028"},
            {**base, "fos_bucket_name": "valid-bucket-123"},
            {**base, "fos_bucket_name": "bad_underscore_bucket"},
            {**base, "fos_prefix": "../bad;prefix"},
            {**base, "log_fields": '{"groups": ["NOT_A_VALID_GROUP"]}'},
            {**base, "log_fields": "[]"},
        ):
            r_b = tc.post("/api/provision/execute", json=bad_exec)
            assert r_b.status_code in (400, 422), f"Expected 400/422 on /execute for {bad_exec}, got {r_b.status_code}"
        assert svcconfig.load_config("svc_bad") is None


@pytest.mark.security_regression
def test_all_seven_routes_null_description_empty_sid_and_log_fields_schema(tmp_path, monkeypatch):
    from backend.provision.declarative.models import ReconciliationResult

    cfg_dir = tmp_path / "cfgs_w7"
    cfg_dir.mkdir(parents=True, exist_ok=True)
    monkeypatch.setattr(config, "CONFIGS_DIR", cfg_dir)
    tc = TestClient(app, raise_server_exceptions=False)

    valid_cf_null_desc = {
        "name": "my_cf",
        "label": "My CF",
        "description": None,
        "vcl_log_expression": "req.http.X-My-Hdr",
        "sql_type": "VARCHAR",
        "value_type": "string",
        "bytes_estimate": 24,
    }

    for ep in ("/api/provision/terraform/preview", "/api/provision/terraform/export"):
        r_tf = tc.post(
            ep,
            json={
                "service_id": "svc1",
                "fos_bucket_name": "my-bucket",
                "log_fields": {"custom_fields": [valid_cf_null_desc]},
            },
        )
        assert r_tf.status_code == 200, (
            f"Expected 200 on {ep} for description=None, got {r_tf.status_code}: {r_tf.text}"
        )
        for sid_body in ({"logging_service_id": ""}, {"service_id": "svc1", "logging_service_id": ""}):
            r_sid = tc.post(ep, json=sid_body)
            assert r_sid.status_code == 200, f"Expected 200 on {ep} for {sid_body}, got {r_sid.status_code}"

    with (
        patch("backend.core.vcl_generator.validate_destructive_token", return_value={}),
        patch("backend.utils.pop_utils.fetch_pop_locations", return_value={}),
        patch("backend.provision._sync_crontab"),
        patch("backend.cron.scheduler.get_scheduler"),
        patch("backend.core.fos_client.get_source_for_service", return_value=None),
        patch("backend.core.metadata.base.export_admin_state"),
        patch("backend.config.fetch_service_name", return_value="W7 Svc"),
        patch("backend.provision.provision", side_effect=lambda _c: iter([{"type": "done", "message": "ok"}])),
        patch(
            "backend.provision.declarative.reconciler.reconcile_vcl_state",
            return_value=ReconciliationResult("svc_w7", 2, ["updated"], 10),
        ),
    ):
        r_exec = tc.post(
            "/api/provision/execute",
            json={
                "token": "tok",
                "service_id": "svc_w7",
                "fos_bucket_name": "fla-000000000000000000000001",
                "log_fields": json.dumps({"groups": ["A"], "custom_fields": [valid_cf_null_desc]}),
            },
        )
        assert r_exec.status_code == 200, f"Expected 200 on /execute, got {r_exec.status_code}: {r_exec.text}"

        config.save_config(
            "svc_w7",
            {
                "service_id": "svc_w7",
                "fos_bucket": "fla-000000000000000000000001",
                "fos_region": "us-east-1",
                "log_fields": {"groups": ["A"], "custom_fields": [valid_cf_null_desc]},
            },
        )

        r_rec = tc.post("/api/provision/reconcile", json={"service_id": "svc_w7", "token": "tok"})
        assert r_rec.status_code == 200, f"Expected 200 on /reconcile, got {r_rec.status_code}: {r_rec.text}"
        assert '"type": "done"' in r_rec.text and '"success": true' in r_rec.text

        r_list = tc.get("/api/services/svc_w7/custom-fields")
        assert r_list.status_code == 200, f"Expected 200 on GET /custom-fields, got {r_list.status_code}: {r_list.text}"

        r_imp_ok = tc.post(
            "/api/services/svc_w7/custom-fields/import",
            json={"custom_fields": [valid_cf_null_desc]},
        )
        assert r_imp_ok.status_code == 200, (
            f"Expected 200 on /custom-fields/import, got {r_imp_ok.status_code}: {r_imp_ok.text}"
        )

        for bad_cf in (
            {**valid_cf_null_desc, "label": 123},
            {**valid_cf_null_desc, "label": ["bad"]},
            {**valid_cf_null_desc, "description": 123},
            {**valid_cf_null_desc, "vcl_log_expression": [1, 2]},
            {**valid_cf_null_desc, "sql_type": ["VARCHAR"]},
            {**valid_cf_null_desc, "value_type": ["string"]},
            {**valid_cf_null_desc, "bytes_estimate": True},
            {**valid_cf_null_desc, "bytes_estimate": 1.5},
            {"name": "my_cf", "sql_type": ["VARCHAR"]},
            {"name": "my_cf", "vcl_log_expression": [1, 2]},
            {"name": "my_cf", "vcl_log_expression": True},
            {"name": "my_cf", "vcl_log_expression": 123},
            {"name": "service_id", "vcl_log_expression": 123},
        ):
            r_tf_bad = tc.post(
                "/api/provision/terraform/preview",
                json={"service_id": "svc1", "fos_bucket_name": "my-bucket", "log_fields": {"custom_fields": [bad_cf]}},
            )
            assert r_tf_bad.status_code in (400, 422), f"Expected 400/422 on /terraform/preview for {bad_cf}"
            r_imp_bad = tc.post(
                "/api/services/svc_w7/custom-fields/import",
                json={"custom_fields": [bad_cf]},
            )
            assert r_imp_bad.status_code in (400, 422), f"Expected 400/422 on /custom-fields/import for {bad_cf}"

        for bad_lf_shape in (
            {"groups": 123},
            {"groups": [123]},
            {"groups": ["NOT_A_VALID_GROUP"]},
            {"groups": ["A"], "field_overrides": "not-a-dict"},
            {"groups": ["A"], "field_overrides": {"ua": "yes"}},
            {"groups": ["A"], "field_overrides": {"ua": 1}},
            {"groups": ["A"], "field_limits": "not-a-dict"},
            {"groups": ["A"], "field_limits": {"ua": "1000); error 999; //"}},
            {"groups": ["A"], "field_limits": {"ua": True}},
            {"groups": ["A"], "field_limits": {"ua": 0}},
        ):
            r_exec_lf = tc.post(
                "/api/provision/execute",
                json={
                    "token": "tok",
                    "service_id": "svc_bad_lf",
                    "fos_bucket_name": "fla-000000000000000000000001",
                    "log_fields": json.dumps(bad_lf_shape),
                },
            )
            assert r_exec_lf.status_code in (400, 422), f"Expected 400/422 on /execute for {bad_lf_shape}"
            r_tf_lf = tc.post(
                "/api/provision/terraform/preview",
                json={"service_id": "svc1", "fos_bucket_name": "my-bucket", "log_fields": bad_lf_shape},
            )
            assert r_tf_lf.status_code in (400, 422), f"Expected 400/422 on /terraform/preview for {bad_lf_shape}"


def test_provision_defaults_edge_only_false_in_validate_and_execute(isolated_configs_dir):
    with (
        patch(
            "backend.core.fastly.client.fastly",
            side_effect=lambda method, path, *, token, **kw: (
                {"id": "tok-1", "name": "tok", "user_id": "u-1"}
                if path == "/tokens/self"
                else {"id": "svc-def", "name": "Default Svc"}
            ),
        ),
        TestClient(app) as client,
    ):
        val_resp = client.post("/api/provision/validate", json={"token": "tok", "service_id": "svc-def"})
    assert val_resp.status_code == 200, val_resp.text
    assert val_resp.json()["defaults"]["edge_only"] is False

    captured: dict = {}

    def fake_provision(cfg, _resume_from_state=False):
        captured["cfg"] = cfg
        yield {"type": "done", "message": "ok"}

    with (
        patch("backend.provision.provision", side_effect=fake_provision),
        patch("backend.utils.pop_utils.fetch_pop_locations"),
        patch("backend.config.fetch_service_name", return_value="Default Svc"),
        patch("backend.provision._sync_crontab"),
        patch("backend.cron.scheduler.get_scheduler"),
        TestClient(app) as client,
    ):
        exec_resp = client.post(
            "/api/provision/execute",
            json={
                "token": "tok",
                "service_id": "svc-def",
                "fos_bucket_name": "fla-000000000000000000000001",
                "fos_region": "us-east-1",
            },
        )
    assert exec_resp.status_code == 200
    assert captured["cfg"]["edge_only"] is False


@pytest.mark.no_postgres
def test_provision_validate_and_execute_request_default_edge_only_false_unit():
    from backend.models.common.provision import ProvisionExecuteRequest, ProvisionValidateRequest
    from backend.routers.provision import provision_validate

    req = ProvisionExecuteRequest(
        token="tok",
        service_id="svc-def",
        fos_bucket_name="fla-000000000000000000000001",
    )
    assert req.edge_only is False

    with patch(
        "backend.core.fastly.client.fastly",
        side_effect=lambda method, path, *, token, **kw: (
            {"id": "tok-1", "name": "tok", "user_id": "u-1"}
            if path == "/tokens/self"
            else {"id": "svc-def", "name": "Default Svc"}
        ),
    ):
        resp = provision_validate(ProvisionValidateRequest(token="tok", service_id="svc-def"))
    assert resp["defaults"]["edge_only"] is False
