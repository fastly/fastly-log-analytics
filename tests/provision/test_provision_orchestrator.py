from __future__ import annotations

import contextlib
import hashlib
import json
import os
import subprocess
import time
from pathlib import Path
from types import SimpleNamespace
from unittest.mock import MagicMock, patch

import httpx
import pytest
import vcr


def _read_svc_cfg(service_id: str) -> dict:
    cfg = svcconfig._read_config_fresh(service_id)
    assert cfg is not None
    return cfg


from backend import config as svcconfig
from backend.core.fastly.client import fastly as real_fastly
from backend.core.log_fields import resolve_enabled_fields
from backend.core.metadata.usage_log import CronLeaseHeldError
from backend.core.rum_ingest import DEFAULT_FARO_VERSION
from backend.provision import orchestrator, rum_assets
from backend.provision.declarative.reconciler import FeatureState, generate_consolidated_snippet
from backend.provision.orchestrator import _reject_unsafe_fos_component
from backend.provision.session_scoring_orchestrator import _SCORING_FIELD_NAMES

CASSETTE_DIR = os.path.join(os.path.dirname(__file__), "..", "cassettes")

_my_vcr = vcr.VCR(
    cassette_library_dir=CASSETTE_DIR,
    record_mode="none",
    filter_headers=[("Fastly-Key", "REDACTED"), ("Authorization", "REDACTED")],
    match_on=["method", "scheme", "host", "port", "path", "query"],
)


def _ns(**kwargs) -> SimpleNamespace:
    base = dict(preset=None, enable_group=None, disable_group=None, enable_field=None, disable_field=None)
    base.update(kwargs)
    return SimpleNamespace(**base)


def _make_state(**overrides) -> dict:
    base = {
        "logging_service_id": "svc-test",
        "service_name": "Test Service",
        "fos_region": "us-east-1",
        "fos_bucket_name": "test-bucket",
        "fos_access_key_id": "AKIA",
        "fos_secret_access_key": "secret",
        "cdn_url": "https://test.example",
        "cdn_secret": "cdn-secret",
        "cdn_service_id": "cdn-1",
        "admin_token": "tok",
        "log_period": 60,
        "sample_rate": 100,
        "edge_only": True,
        "log_fields": {"groups": ["A"]},
    }
    base.update(overrides)
    return base


def _write_cfg(tmp_path: Path, state: dict, *, existing_cfg: object = ...):
    sid = state.get("logging_service_id") or state.get("service_id") or "svc-test"
    svcconfig.delete_config(sid)
    if existing_cfg is not ... and isinstance(existing_cfg, dict):
        svcconfig.save_config(sid, existing_cfg)
    orchestrator.write_service_config(state)
    return svcconfig.load_config(sid) or {}


def _provision_cfg(**overrides) -> dict:
    base = {
        "admin_token": "tok",
        "logging_service_id": "svc-prov-test",
        "service_name": "Test Service",
        "fos_region": "us-east-1",
        "fos_bucket_name": "test-bucket",
        "fos_prefix": "",
        "endpoint_name": "Test Endpoint",
        "sample_rate": 100,
        "edge_only": True,
        "log_period": 60,
        "cdn_service_name": "Test CDN",
        "cdn_url": "https://test.example",
        "cdn_secret": "secret",
        "log_fields": {"groups": ["A"]},
    }
    base.update(overrides)
    return base


def _provision_cfg_provision_fastly_failures(**overrides) -> dict:
    return _provision_cfg(
        admin_token="test-token-not-real",
        logging_service_id="SU3xxxxxxxxxxxxxx0000",
        **overrides,
    )


def _fos_key(suffix: str = "X") -> dict:
    return {"access_key": f"AK_{suffix}", "secret_key": f"SK_{suffix}", "id": f"ID_{suffix}"}


def _consume(gen):
    events = []
    try:
        for e in gen:
            events.append(e)
    except Exception as exc:
        return events, exc
    return events, None


@contextlib.contextmanager
def _mocked_provision_steps(
    *,
    bucket_side_effect=None,
    logging_return=42,
    logging_side_effect=None,
    write_side_effect=...,
    upload_faro_side_effect=...,
    source_return=None,
    teardown_side_effect=None,
):
    reconcile_kw = (
        {"side_effect": logging_side_effect} if logging_side_effect is not None else {"return_value": logging_return}
    )
    with contextlib.ExitStack() as stack:
        stack.enter_context(patch("backend.provision.orchestrator.validate_log_format", return_value=[]))
        stack.enter_context(patch("backend.provision.orchestrator.logging_endpoint_role_error", return_value=None))
        stack.enter_context(
            patch("backend.provision.orchestrator.ensure_fos_access_key", side_effect=[_fos_key("T"), _fos_key("P")])
        )
        stack.enter_context(patch("backend.provision.orchestrator.ensure_fos_bucket", side_effect=bucket_side_effect))
        stack.enter_context(patch("backend.provision.orchestrator.delete_fos_access_key"))
        stack.enter_context(
            patch("backend.provision.orchestrator.ensure_cdn_service", return_value={"id": "cdn-svc-id"})
        )
        stack.enter_context(patch("backend.provision.orchestrator.ensure_logging_via_reconciler", **reconcile_kw))
        if write_side_effect is not ...:
            stack.enter_context(
                patch("backend.provision.orchestrator.write_service_config", side_effect=write_side_effect)
            )
        mock_upload = None
        if upload_faro_side_effect is not ...:
            mock_upload = stack.enter_context(
                patch("backend.provision.orchestrator._upload_faro_bundle_sync", side_effect=upload_faro_side_effect)
            )
        if teardown_side_effect is not None:
            stack.enter_context(
                patch("backend.provision.orchestrator.perform_teardown", side_effect=teardown_side_effect)
            )
        stack.enter_context(patch("backend.core.fos_client.get_source_for_service", return_value=source_return))
        yield {"upload": mock_upload}


def _teardown_state(**overrides) -> dict:
    base = {
        "logging_service_id": "svc-td-test",
        "fos_bucket_name": "test-bucket",
        "fos_region": "us-east-1",
        "endpoint_name": "Test Endpoint",
        "cdn_service_id": "cdn-svc-id",
        "cdn_service_name": "CDN Name",
    }
    base.update(overrides)
    return base


@contextlib.contextmanager
def _mock_teardown_env(
    *, remove_logging_se=None, delete_bucket_se=None, delete_cdn_se=None, fastly_se=None, scoring_se=None
):
    fastly_kw = {"side_effect": fastly_se} if fastly_se else {"return_value": {"data": []}}
    scoring_kw = {"side_effect": scoring_se} if scoring_se else {"return_value": []}
    with (
        patch("backend.provision.orchestrator.remove_logging_endpoint", side_effect=remove_logging_se) as m_log,
        patch("backend.provision.orchestrator.delete_fos_bucket", side_effect=delete_bucket_se) as m_bkt,
        patch("backend.provision.orchestrator.delete_cdn_service", side_effect=delete_cdn_se) as m_cdn,
        patch("backend.provision.orchestrator.ensure_fos_access_key", return_value=_fos_key("T")),
        patch("backend.provision.orchestrator.delete_fos_access_key") as m_key,
        patch("backend.provision.fos_setup.fastly", **fastly_kw) as m_fastly,
        patch("backend.provision.session_scoring_orchestrator.teardown_scoring_resources", **scoring_kw) as m_score,
    ):
        yield {
            "remove_logging": m_log,
            "delete_bucket": m_bkt,
            "delete_cdn": m_cdn,
            "delete_key": m_key,
            "fastly": m_fastly,
            "scoring": m_score,
        }


def test_build_log_fields_config_variants():
    cfg = orchestrator._build_log_fields_config(_ns())
    assert cfg["preset"] == "standard" and cfg["schema_version"] == 2
    assert isinstance(cfg["groups"], list) and cfg["groups"] == sorted(cfg["groups"])

    cfg_dup = orchestrator._build_log_fields_config(_ns(preset="standard", enable_group=["L", "L"]))
    assert cfg_dup["groups"].count("L") <= 1

    cfg_dis = orchestrator._build_log_fields_config(_ns(preset="standard", disable_group=["A"]))
    assert "A" not in cfg_dis["groups"]

    cfg_ovr = orchestrator._build_log_fields_config(_ns(enable_field=["fld.a", "fld.b"], disable_field=["fld.b"]))
    assert cfg_ovr["field_overrides"]["fld.a"] is True and cfg_ovr["field_overrides"]["fld.b"] is False

    sec_cfg = orchestrator._build_log_fields_config(_ns(preset="security"))
    assert sec_cfg["field_overrides"].get("tls_ciphers_sha") is True
    assert "cookie_session" not in resolve_enabled_fields(sec_cfg)

    optin_cfg = orchestrator._build_log_fields_config(_ns(preset="security", enable_field=["cookie_session"]))
    assert optin_cfg["field_overrides"].get("cookie_session") is True
    assert "cookie_session" not in resolve_enabled_fields(optin_cfg)


def test_write_service_config_options_and_defaults(tmp_path):
    assert _write_cfg(tmp_path, _make_state(log_period=10))["provisioning"]["cron_sync"]["interval_seconds"] == 10
    assert _write_cfg(tmp_path, _make_state(log_period=120))["provisioning"]["cron_sync"]["interval_seconds"] == 120
    assert _write_cfg(tmp_path, _make_state(log_period=2))["provisioning"]["cron_sync"]["interval_seconds"] == 5

    state = _make_state()
    state.pop("log_period", None)
    state["provisioning"] = {"log_period": 120}
    assert _write_cfg(tmp_path, state)["log_period"] == 120

    cfg_local = _write_cfg(tmp_path, _make_state(storage_mode="local"))
    assert cfg_local["storage_mode"] == "local" and "access_level" not in cfg_local

    state_noname = _make_state()
    state_noname.pop("service_name", None)
    state_noname.pop("name", None)
    assert _write_cfg(tmp_path, state_noname)["name"] == "svc-test"

    cfg_cron = _write_cfg(tmp_path, _make_state(enable_cron_sync=False, delete_after=False))
    assert cfg_cron["provisioning"]["cron_sync"]["enabled"] is False
    assert cfg_cron["provisioning"]["cron_sync"]["delete_after"] is False

    cfg_ret = _write_cfg(tmp_path, _make_state(log_retention_days=90))
    assert cfg_ret["log_retention_days"] == 90
    assert cfg_ret["provisioning"]["cron_sync"]["log_retention_days"] == 90

    assert _write_cfg(tmp_path, _make_state(rate_limiting=False))["provisioning"]["rate_limiting"] is False
    assert _write_cfg(tmp_path, _make_state())["provisioning"]["rate_limiting"] is True
    assert (
        _write_cfg(tmp_path, _make_state(provisioning={"rate_limiting": False}))["provisioning"]["rate_limiting"]
        is False
    )


def test_run_with_events_and_state_persistence():
    def fake_func(status_cb=None):
        status_cb("step one")
        status_cb("step two")
        return "ok"

    assert list(orchestrator.run_with_events(fake_func)) == [
        {"type": "status", "message": "step one"},
        {"type": "status", "message": "step two"},
    ]

    def fail_func(status_cb=None):
        status_cb("about to fail")
        raise RuntimeError("boom")

    with pytest.raises(RuntimeError, match="boom"):
        list(orchestrator.run_with_events(fail_func))

    captured = {}

    def driver():
        captured["v"] = yield from orchestrator.run_with_events(lambda status_cb=None: "got-it")

    for _ in driver():
        pass
    assert captured["v"] == "got-it"

    assert orchestrator.load_state() == {}
    orchestrator.save_state({"k": "v", "n": 42})
    assert os.path.exists(orchestrator._state_file_path())
    assert orchestrator.load_state() == {"k": "v", "n": 42}

    Path(orchestrator._state_file_path()).write_text("{not valid json")
    assert orchestrator.load_state() == {}

    with patch("builtins.open", side_effect=OSError("read-only fs")):
        orchestrator.save_state({"k": "v"})


@pytest.mark.no_postgres
def test_resume_state_is_persisted_without_credentials(tmp_path, monkeypatch):
    monkeypatch.setattr(orchestrator, "_state_file_path", lambda: str(tmp_path / "setup-state.json"))
    orchestrator.save_state(
        {
            "logging_service_id": "svc",
            "admin_token": "fastly-token",
            "fos_access_key": "access",
            "fos_secret_key": "secret",
            "nested": {"request_secret": "request", "keep": 1},
            "fos_password": "pw",
            "cdn_credentials": {"user": "u"},
            "Authorization": "Bearer t",
            "privateKey": "pk",
            "hmac_key": "h",
            "session_cookie": "c",
            "step": 4,
        }
    )

    persisted = json.loads((tmp_path / "setup-state.json").read_text())
    assert persisted == {"logging_service_id": "svc", "nested": {"keep": 1}, "step": 4}
    assert orchestrator.load_state() == persisted


@pytest.mark.no_postgres
def test_vcl_lock_heartbeats_while_held(tmp_path, monkeypatch):
    from backend.core.metadata import pg_pool
    from backend.provision.declarative.fastly_ops import acquire_vcl_lock

    monkeypatch.chdir(tmp_path)
    monkeypatch.setenv("FASTLY_VCL_LOCK_STALE_SECONDS", "0.05")
    monkeypatch.setattr(pg_pool, "is_postgres", lambda: False)

    with acquire_vcl_lock("svc", timeout_sec=1) as lock:
        first_mtime = lock.lock_path.stat().st_mtime
        time.sleep(0.08)
        assert lock.lock_path.stat().st_mtime > first_mtime


def test_cleanup_local_data_variants(tmp_path, monkeypatch):
    svcconfig.save_config("svc", {"service_id": "svc"})
    with patch("backend.provision.orchestrator._sync_crontab"):
        orchestrator.cleanup_local_data("svc", remove_data=False)
    assert svcconfig.load_config("svc") is None

    with (
        patch("backend.config.delete_config", return_value=False),
        patch("backend.core.metadata.teardown", side_effect=RuntimeError("locked")),
        patch("backend.provision.orchestrator._sync_crontab"),
    ):
        orchestrator.cleanup_local_data("svc", remove_data=True)

    monkeypatch.chdir(tmp_path)
    cache_dir = tmp_path / "cache" / "test-bucket"
    cache_dir.mkdir(parents=True)
    (cache_dir / "stale.parquet").write_text("data")
    with (
        patch("backend.config.delete_config", return_value=False),
        patch("backend.core.metadata.teardown"),
        patch("backend.provision.orchestrator._sync_crontab"),
    ):
        orchestrator.cleanup_local_data("svc", bucket="test-bucket", remove_data=True)
    assert not cache_dir.exists()


def test_sync_crontab_tolerates_missing_scheduler_and_busy_lease():
    with patch("backend.core.hooks.reload_scheduler", side_effect=ImportError("no scheduler")):
        orchestrator._sync_crontab()

    with patch("backend.core.hooks.reload_scheduler", side_effect=CronLeaseHeldError("scheduler busy")):
        orchestrator._sync_crontab()


def test_runtime_hooks_noop_when_unset_and_dispatch_when_registered():
    from backend.core import hooks, lifespan

    prev_reloader = hooks._scheduler_reloader
    prev_post = hooks._post_provision_hook
    try:
        hooks.register_scheduler_reloader(None)
        hooks.register_post_provision_hook(None)
        hooks.reload_scheduler()
        hooks.run_post_provision_hook("svc", {}, {})

        calls: list[tuple] = []
        hooks.register_scheduler_reloader(lambda: calls.append(("reload",)))
        hooks.register_post_provision_hook(lambda sid, src, st: calls.append(("post", sid, src["bucket"])))
        hooks.reload_scheduler()
        hooks.run_post_provision_hook("svc-1", {"bucket": "bkt"}, {"delete_after": False})
        assert calls == [("reload",), ("post", "svc-1", "bkt")]

        fake_ch = object()
        fake_registry = MagicMock()
        fake_admin = MagicMock()
        fake_cm = MagicMock()
        fake_cm.__enter__.return_value = fake_admin
        fake_cm.__exit__.return_value = False
        with (
            patch("backend.core.lifespan.clickhouse_client.get_clickhouse_client", return_value=fake_ch),
            patch("backend.high_scale.archive.clickhouse_batch.install_clickhouse_schema") as mock_schema,
            patch("backend.high_scale.ingest_controller.get_high_scale_service_registry", return_value=fake_registry),
            patch("backend.core.lifespan.console_access.provisioning_client", return_value=fake_cm),
            patch("backend.core.lifespan.console_access.provision_configured_services") as mock_console,
        ):
            lifespan._post_provision_high_scale("svc-1", {"bucket": "bkt", "prefix": "pfx"}, {"delete_after": False})
        mock_schema.assert_called_once_with(fake_ch)
        fake_registry.register.assert_called_once()
        reg = fake_registry.register.call_args.args[0]
        assert reg.service_id == "svc-1"
        assert reg.source_bucket == "bkt"
        assert reg.source_prefix == "pfx"
        assert reg.delete_raw_after_commit is False
        mock_console.assert_called_once_with(fake_admin, ("svc-1",))
    finally:
        hooks.register_scheduler_reloader(prev_reloader)
        hooks.register_post_provision_hook(prev_post)


def test_provision_preflight_and_happy_path(tmp_path, monkeypatch):
    with (
        patch("backend.provision.orchestrator.validate_log_format", return_value=["LOG_FORMAT_TOO_LONG"]),
        patch("backend.provision.orchestrator.ensure_fos_access_key") as mock_create_key,
    ):
        events, exc = _consume(orchestrator.provision(_provision_cfg()))
    assert exc is None and events[-1]["type"] == "error" and "Log format" in events[-1]["message"]
    mock_create_key.assert_not_called()

    with (
        patch("backend.provision.orchestrator.validate_log_format", return_value=[]),
        patch(
            "backend.provision.orchestrator.logging_endpoint_role_error",
            return_value="Token role 'user' can't add the logging endpoint",
        ),
        patch("backend.provision.orchestrator.ensure_fos_access_key") as mock_create_key,
    ):
        events, exc = _consume(orchestrator.provision(_provision_cfg()))
    assert exc is None and events[-1]["type"] == "error" and "Token role 'user'" in events[-1]["message"]
    mock_create_key.assert_not_called()

    monkeypatch.chdir(tmp_path)
    with _mocked_provision_steps(write_side_effect=None) as env:
        events, exc = _consume(orchestrator.provision(_provision_cfg()))
    assert exc is None
    progress_events = [e for e in events if e["type"] == "progress"]
    assert len(progress_events) == 9 and progress_events[0]["current"] == 0 and progress_events[-1]["current"] == 8
    assert events[-1]["type"] == "done" and "complete" in events[-1]["message"].lower()

    with _mocked_provision_steps(write_side_effect=None, upload_faro_side_effect=None) as env:
        events, exc = _consume(orchestrator.provision(_provision_cfg()))
    assert exc is None
    env["upload"].assert_not_called()


def test_provision_faro_upload_ordering_and_default_version(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    call_order: list[str] = []

    def fake_upload(service_id, version, token, *, status_cb=None):
        call_order.append(f"upload:{service_id}:{version}")
        return {"version": version}

    def fake_reconcile(state, token, status_cb=None):
        call_order.append("reconcile")
        return 42

    with _mocked_provision_steps(
        write_side_effect=None, upload_faro_side_effect=fake_upload, logging_side_effect=fake_reconcile
    ):
        events, exc = _consume(
            orchestrator.provision(_provision_cfg(rum_enabled=True, rum={"enabled": True, "faro_version": "1.2.3"}))
        )
    assert exc is None and events[-1]["type"] == "done"
    assert call_order == ["upload:svc-prov-test:1.2.3", "reconcile"]

    uploaded_versions: list[str] = []
    with _mocked_provision_steps(
        write_side_effect=None,
        upload_faro_side_effect=lambda sid, ver, tok, **kw: (uploaded_versions.append(ver), {"version": ver})[1],
    ):
        events, exc = _consume(orchestrator.provision(_provision_cfg(rum_enabled=True, rum={"enabled": True})))
    assert exc is None and uploaded_versions == [DEFAULT_FARO_VERSION]


def test_provision_satisfies_faro_route_and_object_invariant_end_to_end(tmp_path, monkeypatch):
    config_dir = tmp_path / "configs"
    config_dir.mkdir(exist_ok=True)
    monkeypatch.setattr(svcconfig, "CONFIGS_DIR", config_dir)

    chosen_version = "2.8.5"
    sample_bundle = (
        b"!function(e){var GrafanaFaroWebSdk={initializeFaro:function(){}};e.Faro=GrafanaFaroWebSdk}(window);"
    )

    async def fake_fetch(version: str) -> bytes:
        return sample_bundle

    monkeypatch.setattr(rum_assets, "fetch_faro_bundle", fake_fetch)

    uploaded: dict[str, bytes] = {}
    real_client = httpx.Client

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "PUT" and request.url.path.endswith(f"faro-web-sdk-v{chosen_version}.iife.js"):
            uploaded["bundle"] = request.content
            return httpx.Response(200)
        raise AssertionError(f"unexpected FOS call: {request.method} {request.url}")

    monkeypatch.setattr(
        httpx, "Client", lambda *a, **kw: real_client(*a, **{**kw, "transport": httpx.MockTransport(handler)})
    )

    with _mocked_provision_steps():
        events, exc = _consume(
            orchestrator.provision(
                _provision_cfg(rum_enabled=True, rum={"enabled": True, "faro_version": chosen_version})
            )
        )

    assert exc is None and events[-1]["type"] == "done" and uploaded["bundle"] == sample_bundle
    written_cfg = svcconfig.load_config("svc-prov-test") or {}
    assert written_cfg["rum"]["faro_version"] == chosen_version
    assert '"/js/faro-sdk.js"' in generate_consolidated_snippet(FeatureState.from_config(written_cfg), "vcl_recv")


def test_provision_faro_upload_failure_and_hash_persistence(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    config_dir = tmp_path / "configs"
    config_dir.mkdir(exist_ok=True)
    monkeypatch.setattr(svcconfig, "CONFIGS_DIR", config_dir)

    teardown_called: list[bool] = []

    def fake_teardown(state, token, opts=None):
        teardown_called.append(True)
        yield {"type": "status", "message": "rollback step"}

    with _mocked_provision_steps(
        upload_faro_side_effect=RuntimeError("unpkg.com: connection refused"),
        teardown_side_effect=fake_teardown,
    ):
        events, exc = _consume(
            orchestrator.provision(_provision_cfg(rum_enabled=True, rum={"enabled": True, "faro_version": "1.2.3"}))
        )

    assert exc is None and teardown_called == [] and events[-1]["type"] == "done"
    assert any("Faro Web SDK upload failed" in e["message"] for e in events if e["type"] == "status")
    assert (svcconfig.load_config("svc-prov-test") or {})["rum"]["faro_version"] == "1.2.3"

    def fake_upload(service_id, version, token, *, status_cb=None):
        cfg = svcconfig.load_config(service_id) or {}
        cfg["rum"] = {
            **(cfg.get("rum") or {}),
            "faro_version": version,
            "faro_content_hash": "sha256-fake-content-hash",
            "faro_fos_etag_md5": "fake-etag-md5",
        }
        svcconfig.save_config(service_id, cfg)
        return {"version": version}

    with _mocked_provision_steps(upload_faro_side_effect=fake_upload):
        events, exc = _consume(
            orchestrator.provision(_provision_cfg(rum_enabled=True, rum={"enabled": True, "faro_version": "1.2.3"}))
        )
    assert exc is None and events[-1]["type"] == "done"
    written_cfg = svcconfig.load_config("svc-prov-test") or {}
    assert (
        written_cfg["rum"]["faro_version"],
        written_cfg["rum"]["faro_content_hash"],
        written_cfg["rum"]["faro_fos_etag_md5"],
    ) == ("1.2.3", "sha256-fake-content-hash", "fake-etag-md5")


def test_provision_rollback_resume_and_storage_warnings(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    teardown_called = []

    def fake_teardown(state, token, opts=None):
        teardown_called.append(opts)
        yield {"type": "status", "message": "rollback step"}

    with (
        _mocked_provision_steps(
            bucket_side_effect=RuntimeError("BucketAlreadyExists"), teardown_side_effect=fake_teardown
        ),
        patch("backend.config.snapshot_config", return_value=None),
        patch("backend.config.delete_config", return_value=False),
    ):
        events, exc = _consume(orchestrator.provision(_provision_cfg()))
    assert isinstance(exc, RuntimeError) and "BucketAlreadyExists" in str(exc)
    assert teardown_called == [
        {
            "remove_logging": False,
            "remove_rum": False,
            "remove_cdn": False,
            "remove_bucket": False,
            "remove_scoring": False,
            "remove_fos_tokens": False,
            "fos_key_ids": ["ID_T"],
        }
    ]
    assert any("BucketAlreadyExists" in e["message"] for e in events if e["type"] == "error")

    orchestrator.save_state(
        {"temp_admin_key_id": "PREV_ID", "temp_admin_access_key": "PREV_AK", "temp_admin_secret_key": "PREV_SK"}
    )
    captured_state = {}
    with (
        patch("backend.provision.orchestrator.validate_log_format", return_value=[]),
        patch("backend.provision.orchestrator.logging_endpoint_role_error", return_value=None),
        patch(
            "backend.provision.orchestrator.ensure_fos_access_key",
            side_effect=lambda desc, state, token, **kw: (
                captured_state.update(state=dict(state)),
                _fos_key("NEW"),
            )[1],
        ),
        patch("backend.provision.orchestrator.ensure_fos_bucket", side_effect=RuntimeError("abort early")),
        patch("backend.provision.orchestrator.perform_teardown", return_value=iter([])),
        patch("backend.config.snapshot_config", return_value=None),
        patch("backend.config.delete_config", return_value=False),
    ):
        _consume(orchestrator.provision(_provision_cfg(), _resume_from_state=True))
    assert captured_state["state"]["temp_admin_key_id"] == "PREV_ID"

    with _mocked_provision_steps(write_side_effect=None, source_return=None):
        events, exc = _consume(orchestrator.provision(_provision_cfg()))
    assert exc is None and events[-1]["type"] == "done"

    with (
        _mocked_provision_steps(
            write_side_effect=None,
            source_return={"name": "svc", "service_id": "sid", "logging_service_id": "lsid", "bucket": "b"},
        ),
        patch("backend.core.hooks.run_post_provision_hook") as mock_hook,
        patch("backend.core.metadata.record_audit") as mock_audit,
    ):
        events, exc = _consume(orchestrator.provision(_provision_cfg()))
    assert exc is None and events[-1]["type"] == "done"
    mock_hook.assert_called_once()
    assert mock_hook.call_args.args[0] == "svc-prov-test"
    mock_audit.assert_called_once()


def test_perform_teardown_variants(caplog):
    with _mock_teardown_env() as env:
        events, exc = _consume(orchestrator.perform_teardown(_teardown_state(), "tok"))
    assert exc is None and not env["scoring"].called
    assert env["remove_logging"].called and env["delete_bucket"].called and env["delete_cdn"].called
    assert len([e for e in events if e["type"] == "progress"]) == 5

    with _mock_teardown_env() as env:
        events, exc = _consume(orchestrator.perform_teardown(_teardown_state(cdn_service_id="svc-td-test"), "tok"))
    assert exc is None and not env["delete_cdn"].called and "refusing to delete CDN service" in caplog.text

    scoring_block = {
        "enabled": True,
        "scoring_service_id": "SCORESVC",
        "scoring_keys_store_id": "KEYS",
        "scoring_config_store_id": "CFG",
        "scoring_matrix_store_id": "MTX",
    }
    state = _teardown_state(scoring=scoring_block)
    with _mock_teardown_env() as env:
        events, exc = _consume(orchestrator.perform_teardown(state, "tok"))
    assert exc is None
    env["scoring"].assert_called_once()
    assert env["scoring"].call_args.args[:3] == (state["logging_service_id"], scoring_block, "tok")

    with _mock_teardown_env() as env:
        events, exc = _consume(
            orchestrator.perform_teardown(
                state,
                "tok",
                opts={"remove_logging": True, "remove_cdn": True, "remove_bucket": True, "remove_scoring": False},
            )
        )
    assert exc is None and not env["scoring"].called

    with _mock_teardown_env(scoring_se=RuntimeError("scoring upstream 503")) as env:
        events, exc = _consume(orchestrator.perform_teardown(state, "tok"))
    assert exc is None and env["delete_cdn"].called
    aborted = [e for e in events if e["type"] == "status" and "aborted" in e["message"].lower()]
    assert aborted and "left in place" in aborted[0]["message"].lower()

    with _mock_teardown_env() as env:
        events, exc = _consume(
            orchestrator.perform_teardown(
                _teardown_state(), "tok", opts={"remove_logging": False, "remove_cdn": True, "remove_bucket": True}
            )
        )
    assert exc is None and not env["remove_logging"].called

    fastly_paths = []
    with _mock_teardown_env(fastly_se=lambda *a, **_kw: (fastly_paths.append(a[1]), {"data": []})[1]) as env:
        events, exc = _consume(
            orchestrator.perform_teardown(
                _teardown_state(), "tok", opts={"remove_logging": True, "remove_cdn": True, "remove_bucket": False}
            )
        )
    assert exc is None and not env["delete_bucket"].called and not any("access-keys" in p for p in fastly_paths)

    with _mock_teardown_env(remove_logging_se=RuntimeError("upstream 502")) as env:
        events, exc = _consume(orchestrator.perform_teardown(_teardown_state(), "tok"))
    assert exc is None and not env["delete_bucket"].called and env["delete_cdn"].called
    assert any("Warning" in e.get("message", "") for e in events)


def _drain_with_result(gen):
    events = []
    while True:
        try:
            events.append(next(gen))
        except StopIteration as stop:
            return events, stop.value


def test_perform_teardown_returns_no_failures_when_every_step_succeeds():
    with _mock_teardown_env():
        events, failures = _drain_with_result(orchestrator.perform_teardown(_teardown_state(), "tok"))
    assert failures == []
    assert not any(e.get("message", "").startswith("Warning:") for e in events)


def test_perform_teardown_reports_each_failed_step_instead_of_swallowing_it():
    scoring_block = {"enabled": True, "scoring_service_id": "SCORESVC"}
    with _mock_teardown_env(
        scoring_se=RuntimeError("scoring upstream 503"),
        remove_logging_se=RuntimeError("HTTP 502 PUT /service/svc-td-test/version/3/activate"),
        delete_bucket_se=RuntimeError("Could not delete FOS bucket: AccessDenied"),
        delete_cdn_se=RuntimeError("HTTP 403 DELETE /service/cdn-svc-id"),
        fastly_se=RuntimeError("HTTP 403 GET /resources/object-storage/access-keys"),
    ):
        events, failures = _drain_with_result(
            orchestrator.perform_teardown(
                _teardown_state(scoring=scoring_block),
                "tok",
                opts={
                    "remove_logging": True,
                    "remove_cdn": True,
                    "remove_bucket": True,
                    "remove_scoring": True,
                    "remove_fos_tokens": True,
                },
            )
        )
    assert failures == [
        "session scoring",
        "logging endpoint removal",
        "FOS access key deletion (skipped)",
        "FOS bucket deletion (skipped)",
        "CDN service deletion",
    ]
    warnings = [e["message"] for e in events if e["type"] == "status" and e["message"].startswith("Warning:")]
    for label in ("logging endpoint removal", "FOS access key deletion", "FOS bucket deletion", "CDN service"):
        assert any(label in w for w in warnings), (label, warnings)
    assert any("HTTP 403 DELETE /service/cdn-svc-id" in w for w in warnings)


@pytest.mark.parametrize(
    ("opts", "skipped"),
    [
        (
            {"remove_logging": True, "remove_bucket": True, "remove_fos_tokens": True},
            ["FOS access key deletion (skipped)", "FOS bucket deletion (skipped)"],
        ),
        (
            {"remove_logging": True, "remove_cloud_files": True, "fos_key_ids": ["K1"]},
            ["FOS access key deletion (skipped)", "cloud files deletion (skipped)"],
        ),
    ],
)
def test_perform_teardown_keeps_fos_storage_when_logging_endpoint_removal_fails(opts, skipped):
    with (
        _mock_teardown_env(remove_logging_se=RuntimeError("HTTP 502 PUT /service/svc/version/3/activate")) as env,
        patch("backend.provision.orchestrator.delete_fos_prefix") as delete_prefix,
        patch("backend.provision.orchestrator.ensure_fos_access_key") as ensure_key,
    ):
        events, failures = _drain_with_result(orchestrator.perform_teardown(_teardown_state(), "tok", opts=opts))
    assert failures == ["logging endpoint removal", *skipped]
    assert not env["delete_bucket"].called and not delete_prefix.called
    assert not env["delete_key"].called and not ensure_key.called
    assert not any("access-keys" in call.args[1] for call in env["fastly"].call_args_list)
    rerun = [e["message"] for e in events if e["type"] == "status" and "Re-run teardown" in e["message"]]
    assert len(rerun) == 2


def test_perform_teardown_reports_left_over_scoring_stores_and_created_key_failures():
    with (
        _mock_teardown_env() as env,
        patch(
            "backend.provision.orchestrator.delete_fos_access_key",
            side_effect=RuntimeError("HTTP 403 DELETE /resources/object-storage/access-keys/K1"),
        ),
    ):
        env["scoring"].return_value = [("scoring_keys", "STORE1")]
        _, failures = _drain_with_result(
            orchestrator.perform_teardown(
                _teardown_state(scoring={"enabled": True, "scoring_service_id": "S"}),
                "tok",
                opts={"remove_scoring": True, "remove_bucket": False, "fos_key_ids": ["K1"]},
            )
        )
    assert failures == ["scoring scoring_keys store STORE1", "FOS access key K1"]


def test_perform_teardown_reports_cloud_files_failure():
    with (
        _mock_teardown_env(),
        patch("backend.provision.orchestrator.delete_fos_prefix", side_effect=RuntimeError("AccessDenied")),
    ):
        _, failures = _drain_with_result(
            orchestrator.perform_teardown(
                _teardown_state(), "tok", opts={"remove_bucket": False, "remove_cloud_files": True}
            )
        )
    assert failures == ["cloud files deletion"]


def test_perform_teardown_retry_after_cdn_403_completes_against_already_deleted_resources():
    """A 403 on CDN delete is reported; a retry treats already-deleted resources (404) as done."""
    from backend.provision import fastly_api

    deleted: set[str] = set()
    cdn_attempts = 0

    def fake_fastly(method, path, body=None, *, token, expect_empty=False, **_kw):
        nonlocal cdn_attempts
        if path == "/service/cdn-svc-id/version":
            if "cdn" in deleted:
                raise RuntimeError("HTTP 404 GET /service/cdn-svc-id/version")
            return [{"number": 1, "active": True}]
        if method == "DELETE" and path == "/service/cdn-svc-id":
            cdn_attempts += 1
            if cdn_attempts == 1:
                raise RuntimeError("HTTP 403 DELETE /service/cdn-svc-id")
            deleted.add("cdn")
            return {}
        return {}

    with (
        patch("backend.provision.orchestrator.remove_logging_endpoint"),
        patch("backend.provision.orchestrator.delete_fos_bucket"),
        patch("backend.provision.orchestrator.ensure_fos_access_key", return_value=_fos_key("T")),
        patch("backend.provision.orchestrator.delete_fos_access_key"),
        patch("backend.provision.fos_setup.fastly", return_value={"data": []}),
        patch.object(fastly_api, "fastly", side_effect=fake_fastly),
    ):
        _, first = _drain_with_result(orchestrator.perform_teardown(_teardown_state(), "tok"))
        _, second = _drain_with_result(orchestrator.perform_teardown(_teardown_state(), "tok"))
        _, third = _drain_with_result(orchestrator.perform_teardown(_teardown_state(), "tok"))
    assert first == ["CDN service deletion"]
    assert second == [] and "cdn" in deleted
    assert third == [], "re-running after success must treat the 404 as already deleted"


def test_delete_fos_tokens_for_service_raises_when_keys_cannot_be_listed_or_deleted():
    from backend.provision import fos_setup

    with (
        patch.object(
            fos_setup, "fastly", side_effect=RuntimeError("HTTP 403 GET /resources/object-storage/access-keys")
        ),
        pytest.raises(RuntimeError, match="HTTP 403"),
    ):
        fos_setup.delete_fos_tokens_for_service("svc-x", "tok")

    def fake(method, path, *_a, **_kw):
        if method == "GET":
            return {"data": [{"access_key": "K1", "description": "fos-log-analysis-svc-x"}]}
        raise RuntimeError(f"HTTP 403 {method} {path}")

    with patch.object(fos_setup, "fastly", side_effect=fake), pytest.raises(RuntimeError, match="K1"):
        fos_setup.delete_fos_tokens_for_service("svc-x", "tok")

    def gone(method, path, *_a, **_kw):
        if method == "GET":
            return {"data": [{"access_key": "K1", "description": "fos-log-analysis-svc-x"}]}
        raise RuntimeError(f"HTTP 404 {method} {path}")

    with patch.object(fos_setup, "fastly", side_effect=gone):
        fos_setup.delete_fos_tokens_for_service("svc-x", "tok")


def test_provision_rollback_names_resources_left_when_cleanup_is_incomplete(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)

    def incomplete_teardown(state, token, opts=None):
        yield {"type": "status", "message": "rollback step"}
        return ["FOS access key ID_T"]

    with (
        _mocked_provision_steps(
            bucket_side_effect=RuntimeError("BucketAlreadyExists"), teardown_side_effect=incomplete_teardown
        ),
        patch("backend.config.snapshot_config", return_value=None),
        patch("backend.config.delete_config", return_value=False),
    ):
        events, exc = _consume(orchestrator.provision(_provision_cfg()))
    assert isinstance(exc, RuntimeError)
    assert "rollback incomplete" in str(exc) and "FOS access key ID_T" in str(exc)
    errors = [e["message"] for e in events if e["type"] == "error"]
    assert errors and "rollback incomplete" in errors[-1] and "FOS access key ID_T" in errors[-1]


def test_write_service_config_preserves_scoring_and_ngwaf(tmp_path, monkeypatch):
    existing_cfg = {
        "service_id": "svc-test",
        "scoring": {
            "enabled": True,
            "domain": "example.com",
            "scoring_service_id": "scorer-svc",
            "enabled_at": "2026-06-02T13:59:02+00:00",
        },
        "ngwaf_workspace_id": "ngwaf-abc",
        "log_fields": {
            "groups": ["A"],
            "custom_fields": [
                {"name": "edge_score", "sql_type": "INTEGER", "enabled": True},
                {"name": "my_field", "sql_type": "VARCHAR", "enabled": True},
            ],
        },
    }
    svcconfig.save_config("svc-test", existing_cfg)
    orchestrator.write_service_config(_make_state())

    cfg = svcconfig.load_config("svc-test") or {}
    assert cfg.get("scoring", {}).get("enabled") is True and cfg["scoring"]["scoring_service_id"] == "scorer-svc"
    assert cfg.get("ngwaf_workspace_id") == "ngwaf-abc"
    custom_names = {cf["name"] for cf in cfg["log_fields"]["custom_fields"]}
    assert "my_field" in custom_names and not (_SCORING_FIELD_NAMES & custom_names)
    all_field_names = {f["name"] for f in FeatureState.from_config(cfg).log_fields.custom_fields}
    assert _SCORING_FIELD_NAMES <= all_field_names

    cfg_none = _write_cfg(tmp_path, _make_state(), existing_cfg=None)
    assert "scoring" not in cfg_none and "ngwaf_workspace_id" not in cfg_none

    monkeypatch.setattr(svcconfig, "CONFIGS_DIR", tmp_path)
    for svc_id, ws_id, extra in [
        ("svc-ngwaf-preserve", "ws_preserved_xyz", {}),
        ("svc-ngwaf-routing", "ws_existing", {"ngwaf_workspace_id": "ws_in_state_should_be_ignored"}),
    ]:
        svcconfig.save_config(
            svc_id,
            {
                "service_id": svc_id,
                "ngwaf_workspace_id": ws_id,
                "status": {},
                "log_fields": {"schema_version": 2, "groups": ["A"], "custom_fields": []},
            },
        )
        orchestrator.write_service_config(
            _make_state(
                service_id=svc_id,
                service_name=svc_id,
                fos_bucket_name="b",
                fos_prefix="logs",
                fos_access_key_id="AK",
                fos_secret_access_key="SK",
                fos_endpoint="us-east-1.object.fastlystorage.app",
                cdn_service_id="CDN",
                cdn_url="https://b.global.ssl.fastly.net",
                logging_service_id="SU",
                endpoint_name="fastly_log_analysis",
                edge_only=False,
                log_fields={"schema_version": 2, "groups": ["A"], "custom_fields": []},
                **extra,
            )
        )
        assert svcconfig.load_config(svc_id).get("ngwaf_workspace_id") == ws_id


def test_perform_teardown_filters_fastly_keys_by_managed_description_prefix():
    fake_keys = {
        "data": [
            {"access_key": "MANAGED1", "description": "fos-log-analysis-svc-td-test"},
            {"access_key": "TEMPADMIN", "description": "fos-log-analysis-temp-admin-svc-td-test"},
            {"access_key": "TEMPTEAR", "description": "temp-teardown-svc-td-test"},
            {"access_key": "UNMANAGED", "description": "customer-other-thing"},
        ]
    }
    deleted_keys = []

    def fake_delete_fos_tokens(service_id, token, status_cb=None):
        patterns = [
            f"fos-log-analysis-{service_id}",
            f"fos-log-analysis-temp-admin-{service_id}",
            f"temp-teardown-{service_id}",
        ]
        for key in fake_keys["data"]:
            if any(key.get("description", "").startswith(p) for p in patterns):
                deleted_keys.append(key["access_key"])

    with (
        _mock_teardown_env(),
        patch("backend.provision.fos_setup.delete_fos_tokens_for_service", side_effect=fake_delete_fos_tokens),
    ):
        _consume(orchestrator.perform_teardown(_teardown_state(), "tok"))
    assert set(deleted_keys) == {"MANAGED1", "TEMPADMIN", "TEMPTEAR"}


def test_fos_path_safety_and_reconciler_edge_cases(tmp_path, monkeypatch):
    for bad in ("../etc", "a/b", "a\\b", "..", "a\x00b"):
        with pytest.raises(ValueError, match="illegal path token"):
            _reject_unsafe_fos_component("fos_bucket", bad, allow_slash=False)
    _reject_unsafe_fos_component("fos_bucket", "my-fos-bucket", allow_slash=False)
    _reject_unsafe_fos_component("fos_bucket", "", allow_slash=False)
    _reject_unsafe_fos_component("fos_prefix", "raw/logs/2026/", allow_slash=True)
    for bad in ("../up", "a\\b", "..", "a\x00"):
        with pytest.raises(ValueError, match="illegal path token"):
            _reject_unsafe_fos_component("fos_prefix", bad, allow_slash=True)

    with pytest.raises(ValueError, match="ingest state missing"):
        orchestrator.write_service_config({})

    cfg = _write_cfg(tmp_path, _make_state(rum_enabled=True), existing_cfg=None)
    assert cfg.get("rum_enabled") is True and cfg["rum"].get("enabled") is True and cfg["rum"].get("enabled_at")

    with pytest.raises(ValueError, match="state missing logging_service_id"):
        next(orchestrator.ensure_logging_via_reconciler({}, "tok"))

    with (
        patch("backend.core.fastly.client.get_active_version", return_value=1),
        patch(
            "backend.provision.declarative.reconciler.FeatureState.from_config", side_effect=KeyError("missing_field")
        ),
    ):
        with pytest.raises(RuntimeError, match="Invalid feature state configuration"):
            next(orchestrator.ensure_logging_via_reconciler({"logging_service_id": "svc-test"}, "tok"))

    with (
        patch("backend.core.fastly.client.get_active_version", return_value=1),
        patch("backend.provision.declarative.reconciler.FeatureState.from_config", return_value=None),
        patch("backend.provision.orchestrator.reconcile_vcl_state", side_effect=RuntimeError("VCL validation failed")),
    ):
        with pytest.raises(RuntimeError, match="VCL reconciliation failed"):
            next(orchestrator.ensure_logging_via_reconciler({"logging_service_id": "svc-test"}, "tok"))

    with (
        patch("backend.provision.declarative.reconciler.FeatureState.from_config", return_value=None),
        patch(
            "backend.provision.orchestrator.reconcile_vcl_state",
            return_value=type("Result", (), {"activated_version": None})(),
        ),
        patch("backend.core.fastly.client.get_active_version", return_value=None),
    ):
        with pytest.raises(RuntimeError, match="has no active version"):
            next(orchestrator.ensure_logging_via_reconciler({"logging_service_id": "svc-test"}, "tok"))

    with (
        patch("backend.provision.declarative.reconciler.FeatureState.from_config", return_value=None),
        patch(
            "backend.provision.orchestrator.reconcile_vcl_state",
            return_value=type("Result", (), {"activated_version": None})(),
        ),
        patch("backend.core.fastly.client.get_active_version", return_value=42),
    ):
        assert orchestrator.ensure_logging_via_reconciler({"logging_service_id": "svc-test"}, "tok") == 42

    monkeypatch.chdir(tmp_path)
    svcconfig.save_config("svc", {"service_id": "svc"})
    cache_dir, external_dir = tmp_path / "cache", tmp_path / "external"
    cache_dir.mkdir()
    external_dir.mkdir()
    symlink = cache_dir / "bucket_symlink"
    symlink.symlink_to(external_dir)
    with patch("backend.provision.orchestrator._sync_crontab"):
        orchestrator.cleanup_local_data("svc", bucket="../../../tmp", remove_data=True)
        orchestrator.cleanup_local_data("svc", bucket="a/b", remove_data=True)
        orchestrator.cleanup_local_data("svc", bucket="bucket_symlink", remove_data=True)
    assert svcconfig.load_config("svc") is None and symlink.exists()


@pytest.mark.parametrize(
    ("cassette", "path", "expected"),
    [
        (
            "fastly_429_then_success.yaml",
            "/service/SU3xxxxxxxxxxxxxx0000",
            [{"id": "SU3xxxxxxxxxxxxxx0000", "name": "Test CDN", "active_version": {"number": 42}}],
        ),
        (
            "fastly_503_then_success.yaml",
            "/account",
            [{"id": "acct-1", "name": "Test Account"}],
        ),
    ],
)
def test_provision_survives_fastly_transient_errors_with_retry(tmp_path, monkeypatch, cassette, path, expected):
    monkeypatch.chdir(tmp_path)
    real_call_results = []
    with (
        patch("tenacity.nap.time.sleep"),
        _my_vcr.use_cassette(cassette),
        _mocked_provision_steps(
            bucket_side_effect=lambda *a, **kw: real_call_results.append(
                real_fastly("GET", path, token="test-token-not-real")
            ),
            write_side_effect=None,
        ),
    ):
        events, exc = _consume(orchestrator.provision(_provision_cfg_provision_fastly_failures()))
    assert exc is None and events[-1]["type"] == "done" and real_call_results == expected


def test_provision_partial_failure_at_step_7_and_early_config_persist(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    teardown_calls = []

    def fake_teardown(state, token, opts=None):
        teardown_calls.append({"state": dict(state), "token": token, "opts": opts})
        yield {"type": "status", "message": "rollback step"}

    call_count = 0

    def raising_write(state):
        nonlocal call_count
        call_count += 1
        if call_count > 2:
            raise RuntimeError("config write failed mid-flow")

    with (
        _mocked_provision_steps(
            logging_side_effect=lambda state, _token, **_kwargs: (state.__setitem__("previous_logging_version", 5), 99)[
                1
            ],
            write_side_effect=raising_write,
            teardown_side_effect=fake_teardown,
        ),
        patch("backend.config.snapshot_config", return_value=None),
        patch("backend.config.delete_config", return_value=False),
        patch("backend.core.fastly.client.fastly", return_value={}),
    ):
        events, exc = _consume(orchestrator.provision(_provision_cfg_provision_fastly_failures()))

    assert isinstance(exc, RuntimeError) and "config write failed mid-flow" in str(exc) and len(teardown_calls) == 1
    ts = teardown_calls[0]["state"]
    assert (ts["activated_logging_version"], ts["logging_service_id"], ts["cdn_service_id"], ts["fos_key_id"]) == (
        99,
        "SU3xxxxxxxxxxxxxx0000",
        "cdn-svc-id",
        "ID_P",
    )
    assert any("config write failed mid-flow" in e["message"] for e in events if e["type"] == "error")

    write_mock = MagicMock()
    calls_before_cdn = None
    with _mocked_provision_steps(write_side_effect=write_mock):
        gen = orchestrator.provision(_provision_cfg_provision_fastly_failures())
        try:
            for e in gen:
                if "Step 6/8" in e.get("message", ""):
                    calls_before_cdn = write_mock.call_count
                    break
        finally:
            gen.close()
    assert calls_before_cdn is not None and calls_before_cdn >= 1


def test_provision_failure_after_activation_restores_vcl_and_config_before_cleanup(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    service_id = "SU3xxxxxxxxxxxxxx0000"
    original = {"service_id": service_id, "rum_enabled": True, "marker": "preexisting"}
    svcconfig.save_config(service_id, dict(original))
    original_saved = _read_svc_cfg(service_id)
    calls: list[str] = []
    writes = 0

    def activate_side_effect(state, _token, **_kwargs):
        state["previous_logging_version"] = 5
        return 99

    def write_and_fail(_state):
        nonlocal writes
        writes += 1
        if writes >= 3:
            raise RuntimeError("finalize failed")
        svcconfig.save_config(service_id, {"service_id": service_id, "marker": "new"})

    def fastly_call(method, path, **_kwargs):
        calls.append(f"{method} {path}")
        return {}

    def fake_teardown(state, _token, opts=None):
        calls.append("teardown")
        assert _read_svc_cfg(service_id)["marker"] == original_saved["marker"]
        yield {"type": "status", "message": "cleanup"}

    with (
        _mocked_provision_steps(
            logging_side_effect=activate_side_effect,
            write_side_effect=write_and_fail,
            teardown_side_effect=fake_teardown,
        ),
        patch("backend.core.fastly.client.fastly", side_effect=fastly_call),
    ):
        _, exc = _consume(orchestrator.provision(_provision_cfg_provision_fastly_failures()))

    assert isinstance(exc, RuntimeError) and "finalize failed" in str(exc)
    assert calls == [f"PUT /service/{service_id}/version/5/activate", "teardown"]
    assert _read_svc_cfg(service_id)["marker"] == original_saved["marker"]


def test_provision_reconciler_failure_after_activation_still_restores_vcl(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    service_id = "SU3xxxxxxxxxxxxxx0000"
    original = {"service_id": service_id, "marker": "preexisting"}
    svcconfig.save_config(service_id, dict(original))
    original_saved = _read_svc_cfg(service_id)
    calls: list[str] = []

    def activate_then_fail(state, _token, **_kwargs):
        state["previous_logging_version"] = 5
        raise RuntimeError("reconciler finalization failed")

    def fastly_call(method, path, **_kwargs):
        calls.append(f"{method} {path}")
        return {}

    def fake_teardown(state, _token, opts=None):
        calls.append("teardown")
        assert _read_svc_cfg(service_id)["marker"] == original_saved["marker"]
        yield {"type": "status", "message": "cleanup"}

    with (
        _mocked_provision_steps(
            logging_side_effect=activate_then_fail,
            teardown_side_effect=fake_teardown,
        ),
        patch("backend.core.fastly.client.fastly", side_effect=fastly_call),
    ):
        _, exc = _consume(orchestrator.provision(_provision_cfg_provision_fastly_failures()))

    assert isinstance(exc, RuntimeError) and "reconciler finalization failed" in str(exc)
    assert calls == [f"PUT /service/{service_id}/version/5/activate", "teardown"]
    assert _read_svc_cfg(service_id)["marker"] == original_saved["marker"]


def test_provision_keeps_created_resources_when_active_vcl_rollback_fails(tmp_path, monkeypatch):
    monkeypatch.chdir(tmp_path)
    service_id = "SU3xxxxxxxxxxxxxx0000"
    svcconfig.save_config(service_id, {"service_id": service_id, "marker": "preexisting"})
    teardown = MagicMock(return_value=iter([]))
    writes = 0

    def activate_side_effect(state, _token, **_kwargs):
        state["previous_logging_version"] = 5
        return 99

    def fail_finalize(_state):
        nonlocal writes
        writes += 1
        if writes >= 3:
            raise RuntimeError("finalize failed")

    with (
        _mocked_provision_steps(
            logging_side_effect=activate_side_effect,
            write_side_effect=fail_finalize,
            teardown_side_effect=teardown,
        ),
        patch("backend.core.fastly.client.fastly", side_effect=RuntimeError("activation denied")),
    ):
        _, exc = _consume(orchestrator.provision(_provision_cfg_provision_fastly_failures()))

    assert isinstance(exc, RuntimeError) and "created resources retained" in str(exc)
    teardown.assert_not_called()


from datetime import UTC, datetime

from backend.core.fastly.client import RUM_ASSET_FETCH_NAME, generate_rum_asset_fetch_vcl
from backend.provision import cmcd_fields as orch
from backend.provision.cli import (
    ANALYTICS_LOG_LAYOUT,
    VclBuilder,
    analytics_log_path,
    draft_version,
    minute_list_prefix,
    rollback_to_version,
    rum_log_path,
    rum_minute_list_prefix,
)
from backend.provision.cmcd_fields import _CMCD_FIELD_NAMES, reconcile_cmcd_custom_fields
from backend.provision.fastly_api import delete_remote_frontend, deploy_remote_frontend


def test_vcl_builder_and_cmcd_fields_and_log_paths():
    assert VclBuilder.join_lines(["a", "b", "c"]) == "a\nb\nc"
    sections = ["a", "", "  ", "b"]
    assert VclBuilder.join_sections(sections) == "\n\n".join(s for s in sections if s.strip())

    cfg = {"log_fields": {"custom_fields": reconcile_cmcd_custom_fields([{"name": "mine"}], enabled=True)}}
    names = {c["name"] for c in cfg["log_fields"]["custom_fields"]}
    assert _CMCD_FIELD_NAMES <= names and "mine" in names
    orch._remove_cmcd_custom_fields(cfg)
    names = {c["name"] for c in cfg["log_fields"]["custom_fields"]}
    assert not (_CMCD_FIELD_NAMES & names) and "mine" in names

    for empty_cfg in ({}, {"log_fields": {}}, {"log_fields": {"custom_fields": []}}):
        orch._remove_cmcd_custom_fields(empty_cfg)

    assert analytics_log_path() == "raw/request/year=%Y/month=%m/day=%d/hour=%H/minute=%M/"
    assert rum_log_path() == "raw/rum/year=%Y/month=%m/day=%d/hour=%H/minute=%M/"
    dt = datetime(2026, 8, 27, 16, 53, tzinfo=UTC)
    assert minute_list_prefix(dt) == "raw/request/year=2026/month=08/day=27/hour=16/minute=53/"
    assert rum_minute_list_prefix(dt) == "raw/rum/year=2026/month=08/day=27/hour=16/minute=53/"
    assert ANALYTICS_LOG_LAYOUT == "raw/request/year=%Y/month=%m/day=%d/hour=%H/minute=%M/"


def test_producers_use_canonical_layout_and_rum_asset_routing():
    from backend.provision.declarative.vcl_builder import desired_logging_endpoints

    both = FeatureState(
        service_id="svc_test",
        log_period=60,
        sample_rate=100,
        edge_only=False,
        custom_condition="",
        fos_prefix="",
        fos_endpoint="fos.example.com",
        logging_enabled=True,
        rum_enabled=True,
    )
    assert [e.path for e in desired_logging_endpoints(both)] == [analytics_log_path(), rum_log_path()]

    for faro_ver in (None, "2.9.0"):
        state = FeatureState(
            service_id="svc_test",
            log_period=60,
            sample_rate=100,
            edge_only=False,
            custom_condition="",
            fos_prefix="",
            fos_endpoint="fos.example.com",
            logging_enabled=False,
            rum_enabled=True,
            faro_version=faro_ver,
        )
        shipped_recv = generate_consolidated_snippet(state, "vcl_recv")
        shared_copy = generate_rum_asset_fetch_vcl("iad-va-us", faro_version=faro_ver)[RUM_ASSET_FETCH_NAME]
        assert shared_copy in shipped_recv


SID = "svc"


class _Fastly:
    def __init__(self, *, validate_ok=True, rollback_raises=False):
        self.calls: list[tuple[str, str]] = []
        self.validate_ok = validate_ok
        self.rollback_raises = rollback_raises

    def __call__(self, method, path, body=None, **kwargs):
        self.calls.append((method, path))
        if path.endswith("/clone"):
            return {"number": 9}
        if path.endswith("/validate"):
            return {"status": "ok"} if self.validate_ok else {"status": "error", "errors": ["bad"]}
        if self.rollback_raises and path == f"/service/{SID}/version/5/activate":
            raise RuntimeError("rollback failed")
        return {}


def test_draft_version_lifecycle_and_options(caplog):
    import logging

    fake = _Fastly()
    msgs: list[str] = []
    with draft_version(SID, "t", base_version=5, call=fake, comment="c", status_cb=msgs.append) as new_ver:
        assert new_ver == 9
        fake.calls.append(("BODY", "mutate"))
    assert fake.calls == [
        ("PUT", f"/service/{SID}/version/5/clone"),
        ("PUT", f"/service/{SID}/version/9"),
        ("BODY", "mutate"),
        ("GET", f"/service/{SID}/version/9/validate"),
        ("PUT", f"/service/{SID}/version/9/activate"),
    ]
    assert msgs == ["Validating draft version 9...", "Activating version 9..."]

    fake_nocomment = _Fastly()
    with draft_version(SID, "t", base_version=5, call=fake_nocomment):
        pass
    assert ("PUT", f"/service/{SID}/version/9") not in fake_nocomment.calls

    fake_before = _Fastly()
    with draft_version(SID, "t", base_version=5, call=fake_before, comment="c", comment_before_activate=True):
        fake_before.calls.append(("BODY", "mutate"))
    assert fake_before.calls == [
        ("PUT", f"/service/{SID}/version/5/clone"),
        ("BODY", "mutate"),
        ("GET", f"/service/{SID}/version/9/validate"),
        ("PUT", f"/service/{SID}/version/9"),
        ("PUT", f"/service/{SID}/version/9/activate"),
    ]

    fake_noval = _Fastly(validate_ok=False)
    with draft_version(SID, "t", base_version=5, call=fake_noval, validate=False):
        pass
    assert not any(p.endswith("/validate") for _, p in fake_noval.calls)
    assert fake_noval.calls[-1] == ("PUT", f"/service/{SID}/version/9/activate")

    for expect_empty, expected_kw in [(True, {"token": "t", "expect_empty": True}), (False, {"token": "t"})]:
        seen: list[tuple[str, dict]] = []
        with draft_version(
            SID,
            "t",
            base_version=5,
            call=lambda m, p, body=None, **kw: (
                seen.append((p, kw)),
                {"number": 9} if p.endswith("/clone") else {"status": "ok"},
            )[1],
            expect_empty_activate=expect_empty,
        ):
            pass
        assert [kw for p, kw in seen if p.endswith("/version/9/activate")] == [expected_kw]

    custom_msgs: list[str] = []
    with draft_version(
        SID,
        "t",
        base_version=5,
        call=_Fastly(),
        status_cb=custom_msgs.append,
        validate_msg="V{ver}",
        activate_msg="A{ver}",
    ):
        pass
    assert custom_msgs == ["V9", "A9"]

    fake_fail = _Fastly()
    seen_at: list[int] = []
    with pytest.raises(ValueError, match="mutation boom"):
        with draft_version(
            SID, "t", base_version=5, call=fake_fail, on_failure=lambda exc: seen_at.append(len(fake_fail.calls))
        ):
            raise ValueError("mutation boom")
    assert seen_at == [1] and fake_fail.calls[-1] == ("PUT", f"/service/{SID}/version/5/activate")
    assert not any(p.endswith("/validate") for _, p in fake_fail.calls)

    for rb, expect_rb in [(True, True), (False, False)]:
        fake_vfail = _Fastly(validate_ok=False)
        with pytest.raises(RuntimeError, match="Validation failed"):
            with draft_version(SID, "t", base_version=5, call=fake_vfail, rollback=rb):
                pass
        assert ("PUT", f"/service/{SID}/version/9/activate") not in fake_vfail.calls
        assert (("PUT", f"/service/{SID}/version/5/activate") in fake_vfail.calls) is expect_rb

    with caplog.at_level(logging.WARNING, logger="backend.provision"):
        with pytest.raises(ValueError, match="original"):
            with draft_version(SID, "t", base_version=5, call=_Fastly(rollback_raises=True)):
                raise ValueError("original")
        assert any("rollback activation of version 5 failed" in r.getMessage() for r in caplog.records)
        caplog.clear()
        rollback_to_version(SID, "t", 5, call=_Fastly(rollback_raises=True))
        assert any("rollback activation of version 5 failed" in r.getMessage() for r in caplog.records)


def test_deploy_and_delete_remote_frontend_flows():
    service_name, domain_name, origin_host = "test-service", "test-domain.global.ssl.fastly.net", "1.2.3.4"
    responses = [
        {"id": "service123", "name": service_name},
        {"number": 1, "service_id": "service123"},
        {"name": domain_name},
        {"name": "gce_vm_origin"},
        {"id": "snippet1"},
        {"id": "snippet2"},
        {"id": "snippet3"},
        {"id": "snippet4"},
        {"number": 1, "active": True},
    ]
    calls: list[tuple] = []
    with patch(
        "backend.provision.fastly_api.fastly",
        side_effect=lambda m, p, body=None, *, token, **kw: (calls.append((m, p, body)), responses.pop(0))[1],
    ):
        res = deploy_remote_frontend(
            service_name=service_name,
            domain_name=domain_name,
            origin_host=origin_host,
            origin_port=80,
            use_ssl=False,
            token="fake-token",
        )
    assert res == {
        "service_id": "service123",
        "version": 1,
        "domain_name": "test-domain.freetls.fastly.net",
        "origin_host": origin_host,
    }
    assert any(
        m == "POST" and p == "/service/service123/version/1/domain" and b == {"name": domain_name} for m, p, b in calls
    )
    assert len(calls) == 9 and calls[0] == ("POST", "/service", {"name": service_name, "type": "vcl"})

    resp_ssl = [
        {"id": "service123"},
        {"number": 1},
        {"name": domain_name},
        {"name": "gce_vm_origin"},
        {"id": "snippet1"},
        {"id": "snippet2"},
        {"id": "snippet3"},
        {"id": "snippet4"},
        {"active": True},
    ]
    calls_ssl: list[tuple] = []
    with patch(
        "backend.provision.fastly_api.fastly",
        side_effect=lambda m, p, body=None, *, token, **kw: (calls_ssl.append((m, p, body)), resp_ssl.pop(0))[1],
    ):
        deploy_remote_frontend(
            service_name=service_name,
            domain_name=domain_name,
            origin_host=origin_host,
            origin_port=443,
            use_ssl=True,
            token="fake-token",
            override_host="my-override.example.com",
        )
    backend_payload = next(c[2] for c in calls_ssl if c[1] == "/service/service123/version/1/backend")
    assert backend_payload["ssl_check_cert"] is True
    assert (
        backend_payload["override_host"]
        == backend_payload["ssl_sni_hostname"]
        == backend_payload["ssl_cert_hostname"]
        == "my-override.example.com"
    )

    with patch("backend.provision.fastly_api.fastly", return_value={"not_id": "service123"}):
        with pytest.raises(RuntimeError, match="Failed to retrieve service ID"):
            deploy_remote_frontend(service_name, domain_name, origin_host, 80, False, "fake-token")
    resp_nover = [{"id": "service123"}, {"service_id": "service123"}]
    with patch("backend.provision.fastly_api.fastly", side_effect=lambda *a, **k: resp_nover.pop(0)):
        with pytest.raises(RuntimeError, match="Failed to retrieve version number"):
            deploy_remote_frontend(service_name, domain_name, origin_host, 80, False, "fake-token")

    for vers, expected_calls in [
        (
            [{"number": 2, "active": True}, {"number": 1, "active": False}],
            [("GET", "/service/r1/version"), ("PUT", "/service/r1/version/2/deactivate"), ("DELETE", "/service/r1")],
        ),
        ([{"number": 1, "active": False}], [("GET", "/service/r1/version"), ("DELETE", "/service/r1")]),
    ]:
        del_resp = [vers, {}, {"status": "ok"}] if len(expected_calls) == 3 else [vers, {"status": "ok"}]
        del_calls: list[tuple] = []
        with patch(
            "backend.provision.fastly_api.fastly",
            side_effect=lambda m, p, body=None, **kw: (del_calls.append((m, p)), del_resp.pop(0))[1],
        ):
            delete_remote_frontend(remote_service_id="r1", token="fake-token")
        assert del_calls == expected_calls

    with patch(
        "backend.provision.fastly_api.fastly",
        side_effect=RuntimeError("Fastly API error during Get Versions: HTTP 404 GET /service/x/version"),
    ):
        delete_remote_frontend(remote_service_id="r1", token="fake-token")

    with patch(
        "backend.provision.fastly_api.fastly",
        side_effect=[[], RuntimeError("HTTP 500 DELETE /service/r1\n    boom")],
    ):
        with pytest.raises(RuntimeError, match="500"):
            delete_remote_frontend(remote_service_id="r1", token="fake-token")


@pytest.mark.parametrize(
    "step_fail,client_err,expected_step",
    [
        (0, "HTTP 400 POST /service\n    Name already taken", "Create Service"),
        (1, "HTTP 400 POST /service/service123/version\n    Failed to create version", "Verify Draft Version"),
        (2, "HTTP 422 POST /service/service123/version/1/domain\n    Invalid domain name", "Attach Domain"),
        (3, "HTTP 400 POST /service/service123/version/1/backend\n    Invalid backend config", "Attach Backend Origin"),
        (
            4,
            "HTTP 400 POST /service/service123/version/1/snippet\n    Invalid snippet",
            "Attach Security Snippet",
        ),
        (
            5,
            "HTTP 400 POST /service/service123/version/1/snippet\n    Invalid snippet",
            "Attach Performance Snippet",
        ),
        (
            6,
            "HTTP 400 POST /service/service123/version/1/snippet\n    Invalid snippet",
            "Attach Freetls Redirect Recv Snippet",
        ),
        (
            7,
            "HTTP 400 POST /service/service123/version/1/snippet\n    Invalid snippet",
            "Attach Freetls Redirect Error Snippet",
        ),
        (8, "HTTP 500 PUT /service/service123/version/1/activate\n    Could not activate", "Activate Version"),
    ],
)
def test_deploy_remote_frontend_failures(step_fail, client_err, expected_step):
    ok_responses = [{"id": "service123"}, {"number": 1}, {}, {}, {}, {}, {}, {}, {"active": True}]
    state = {"i": 0}

    def fake_fastly(method, path, body=None, *, token, **kwargs):
        idx = state["i"]
        state["i"] += 1
        if idx == step_fail:
            raise RuntimeError(client_err)
        return ok_responses[idx]

    with patch("backend.provision.fastly_api.fastly", side_effect=fake_fastly):
        with pytest.raises(RuntimeError) as exc_info:
            deploy_remote_frontend("test-service", "test-domain.global.ssl.fastly.net", "1.2.3.4", 80, False, "tok")
    assert f"Fastly API error during {expected_step}:" in str(exc_info.value) and client_err in str(exc_info.value)


import copy
import logging
import re
from unittest.mock import AsyncMock

from backend.cron.jobs import rum_sync as rum_sync_mod
from backend.provision.rum_assets import (
    cleanup_old_faro_versions,
    detect_faro_version_change,
    download_and_upload_faro,
    faro_bundle_intact,
    faro_tracker_ready,
    generate_rum_tracker_js,
    upload_rum_tracker_js,
)
from backend.provision.rum_orchestrator import (
    disable_rum,
    enable_rum,
    rum_vcl_fingerprint,
    upgrade_faro_version,
)
from tests._helpers.config_fakes import (
    config_lock_held as _lock_held,
)
from tests._helpers.config_fakes import (
    mutate_via_save,
)
from tests._helpers.config_fakes import (
    read_persisted_config as _persisted,
)

FAKE_CFG = {
    "service_id": "svc_test",
    "fos_access_key_id": "AKIAFAKEEXAMPLE",
    "fos_secret_access_key": "fakeSecretKeyExample",
    "fos_bucket": "fake-test-bucket",
    "fos_region": "us-east-1",
}
_FOS_CFG = {
    "fos_bucket": "my-bucket",
    "fos_region": "us-east-1",
    "fos_access_key_id": "test_access_key",
    "fos_secret_access_key": "test_secret_key",
}
SAMPLE_BUNDLE = b"!function(e){var GrafanaFaroWebSdk={initializeFaro:function(){}};e.Faro=GrafanaFaroWebSdk}(window);"
OTHER_BUNDLE = b"!function(e){/* a different, re-released build */}(window);"
_REAL_CLIENT = httpx.Client


@pytest.fixture
def mock_fos(monkeypatch):
    from backend.core.fastly.client import close_http_client

    close_http_client()

    def install(handler):
        close_http_client()
        monkeypatch.setattr(
            httpx, "Client", lambda *a, **kw: _REAL_CLIENT(*a, **{**kw, "transport": httpx.MockTransport(handler)})
        )

    yield install
    close_http_client()


@pytest.fixture
def mock_fetch_bundle(monkeypatch):
    def install(bundle: bytes = SAMPLE_BUNDLE, *, raise_if_called: bool = False):
        async def fake_fetch(version: str) -> bytes:
            if raise_if_called:
                raise AssertionError(f"fetch_faro_bundle must not be called for {version!r}")
            return bundle

        monkeypatch.setattr(rum_assets, "fetch_faro_bundle", fake_fetch)

    return install


def _config_pair(monkeypatch, cfg: dict):
    saved: dict = {}
    monkeypatch.setattr(rum_assets.svcconfig, "load_config", lambda service_id: dict(cfg))
    monkeypatch.setattr(
        rum_assets.svcconfig,
        "mutate_config",
        mutate_via_save(lambda sid, new_cfg: saved.update(service_id=sid, cfg=new_cfg)),
    )
    return saved


def _seed(cfg: dict) -> None:
    svcconfig.save_config(cfg["service_id"], dict(cfg))


def _disk(service_id: str = "srv_test") -> dict:
    cfg = svcconfig._read_config_fresh(service_id)
    assert cfg is not None
    return cfg


async def test_download_and_upload_faro_flows(monkeypatch, mock_fos, mock_fetch_bundle):
    cfg = {**FAKE_CFG, "rum": {"sampling_rate": 0.5, "faro_version": "2.8.0", "faro_content_hash": "stale"}}
    saved = _config_pair(monkeypatch, cfg)
    mock_fetch_bundle(SAMPLE_BUNDLE)
    seen: dict = {}
    mock_fos(lambda req: (seen.update(method=req.method, url=str(req.url), body=req.content), httpx.Response(200))[1])

    result = await download_and_upload_faro("svc_test", "2.9.0", "tok")
    expected_hash = hashlib.sha256(SAMPLE_BUNDLE).hexdigest()
    expected_md5 = hashlib.md5(SAMPLE_BUNDLE, usedforsecurity=False).hexdigest()
    assert (result["version"], result["path"], result["bytes_uploaded"], result["content_hash"]) == (
        "2.9.0",
        "rum/faro-web-sdk-v2.9.0.iife.js",
        len(SAMPLE_BUNDLE),
        expected_hash,
    )
    assert result["fos_key"] == "s3://fake-test-bucket/rum/faro-web-sdk-v2.9.0.iife.js"
    assert seen["method"] == "PUT" and seen["body"] == SAMPLE_BUNDLE
    assert saved["cfg"]["rum"] == {
        "sampling_rate": 0.5,
        "faro_version": "2.9.0",
        "faro_content_hash": expected_hash,
        "faro_fos_etag_md5": expected_md5,
    }

    resurrected: list = []
    monkeypatch.setattr(rum_assets.svcconfig, "load_config", lambda sid: dict(FAKE_CFG))
    monkeypatch.setattr(rum_assets.svcconfig, "mutate_config", lambda *a, **k: None)
    monkeypatch.setattr(rum_assets.svcconfig, "save_config", lambda *a, **k: resurrected.append(a))
    await download_and_upload_faro("svc_test", "2.9.0", "tok")
    assert resurrected == []

    saved_fail = _config_pair(monkeypatch, FAKE_CFG)
    mock_fos(lambda req: httpx.Response(500, content=b"upstream error"))
    with pytest.raises(RuntimeError):
        await download_and_upload_faro("svc_test", "2.9.0", "tok")
    assert saved_fail == {}


@pytest.mark.parametrize(
    ("concurrent_version", "expected_updated", "expected_stored_version"),
    [("3.0.0", False, "3.0.0"), ("2.9.0", True, "2.9.0")],
)
async def test_download_and_upload_faro_compare_and_set(
    monkeypatch, mock_fos, mock_fetch_bundle, concurrent_version, expected_updated, expected_stored_version
):
    store = {"svc_test": {**FAKE_CFG, "rum": {"faro_version": "2.9.0", "faro_content_hash": "old-hash"}}}
    monkeypatch.setattr(rum_assets.svcconfig, "load_config", lambda sid: copy.deepcopy(store.get(sid)))
    monkeypatch.setattr(
        rum_assets.svcconfig,
        "mutate_config",
        mutate_via_save(lambda sid, new_cfg: store.__setitem__(sid, copy.deepcopy(new_cfg))),
    )
    mock_fetch_bundle(SAMPLE_BUNDLE)
    mock_fos(lambda req: httpx.Response(200))
    store["svc_test"]["rum"]["faro_version"] = concurrent_version
    result = await download_and_upload_faro("svc_test", "2.9.0", "tok", expected_current_version="2.9.0")
    assert (
        result["config_updated"] is expected_updated
        and store["svc_test"]["rum"]["faro_version"] == expected_stored_version
    )


@pytest.mark.parametrize(
    ("rum_block", "bundle_bytes", "raise_if_called", "expected"),
    [
        (None, SAMPLE_BUNDLE, True, True),
        (
            {"faro_version": "2.8.0", "faro_content_hash": hashlib.sha256(SAMPLE_BUNDLE).hexdigest()},
            SAMPLE_BUNDLE,
            True,
            True,
        ),
        ({"faro_version": "2.9.0", "faro_content_hash": None}, SAMPLE_BUNDLE, True, True),
        (
            {"faro_version": "2.9.0", "faro_content_hash": hashlib.sha256(SAMPLE_BUNDLE).hexdigest()},
            OTHER_BUNDLE,
            False,
            True,
        ),
        (
            {"faro_version": "2.9.0", "faro_content_hash": hashlib.sha256(SAMPLE_BUNDLE).hexdigest()},
            SAMPLE_BUNDLE,
            False,
            False,
        ),
    ],
)
async def test_detect_faro_version_change(
    monkeypatch, mock_fetch_bundle, rum_block, bundle_bytes, raise_if_called, expected
):
    cfg = {**FAKE_CFG, **({"rum": rum_block} if rum_block is not None else {})}
    _config_pair(monkeypatch, cfg)
    mock_fetch_bundle(bundle_bytes, raise_if_called=raise_if_called)
    assert await detect_faro_version_change("svc_test", "2.9.0") is expected


_LIST_RESPONSE_TEMPLATE = """<?xml version="1.0" encoding="UTF-8"?>
<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><Name>fake-test-bucket</Name>
  <Contents><Key>rum/faro-web-sdk-v2.8.0.iife.js</Key></Contents>
  <Contents><Key>rum/faro-web-sdk-v2.9.0.iife.js</Key></Contents>
  <Contents><Key>rum/faro-web-sdk-v2.10.0.iife.js</Key></Contents>
</ListBucketResult>"""


@pytest.mark.parametrize(
    ("keep_current", "expected_deleted"),
    [
        (True, ["rum/faro-web-sdk-v2.8.0.iife.js", "rum/faro-web-sdk-v2.9.0.iife.js"]),
        (
            False,
            ["rum/faro-web-sdk-v2.10.0.iife.js", "rum/faro-web-sdk-v2.8.0.iife.js", "rum/faro-web-sdk-v2.9.0.iife.js"],
        ),
    ],
)
async def test_cleanup_old_faro_versions(monkeypatch, mock_fos, keep_current, expected_deleted):
    _config_pair(monkeypatch, {**FAKE_CFG, "rum": {"faro_version": "2.10.0", "faro_content_hash": "irrelevant"}})
    deleted_keys: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        if request.method == "GET":
            assert "list-type=2" in str(request.url)
            return httpx.Response(200, content=_LIST_RESPONSE_TEMPLATE.encode())
        assert request.method == "DELETE"
        deleted_keys.append(request.url.path.split("/", 2)[-1])
        return httpx.Response(204)

    mock_fos(handler)
    await cleanup_old_faro_versions("svc_test", keep_current=keep_current)
    assert sorted(deleted_keys) == expected_deleted


async def test_cleanup_old_faro_versions_swallows_error(monkeypatch, mock_fos):
    _config_pair(monkeypatch, {**FAKE_CFG, "rum": {"faro_version": "2.10.0"}})
    mock_fos(lambda req: (_ for _ in ()).throw(httpx.ConnectError("FOS unreachable", request=req)))
    assert await cleanup_old_faro_versions("svc_test") is None


def test_generate_rum_tracker_js_invariants():
    js = generate_rum_tracker_js("svc_test")
    assert "Faro.ErrorsInstrumentation" in js and "if (Faro.ErrorInstrumentation)" not in js
    assert "new Faro.ErrorInstrumentation()" not in js and "no error instrumentation export found" in js
    assert "script.src = '/js/faro-sdk.js';" in js and not re.search(r"https?://", js)
    assert "var SERVICE_ID" not in js and "svc_test" not in js and "service_id=" not in js


def test_generate_rum_tracker_js_matches_cloud_generator(monkeypatch) -> None:
    """Both editions ship one tracker: the Cloud generator is pinned to this same fixture."""
    monkeypatch.setattr(svcconfig, "load_config", lambda _sid: {})
    fixture = Path(__file__).resolve().parents[2] / "compute/cloud/tests/rum_tracker_parity.js"
    assert generate_rum_tracker_js("svc1") == fixture.read_text(encoding="utf-8")


_RUM_TRACKER_HARNESS = r"""
const fs = require('node:fs');
const vm = require('node:vm');
const fetchCalls = [];
const beaconCalls = [];
const timers = [];
const winListeners = {};
const docListeners = {};
const perfObservers = {};
let config;
function PerformanceObserver(callback) { this.callback = callback; }
PerformanceObserver.prototype.observe = function(options) {
  (perfObservers[options.type] = perfObservers[options.type] || []).push(this.callback);
};
function perf(type, entries) {
  (perfObservers[type] || []).forEach(callback => callback({ getEntries: () => entries }));
}
function runTimers() { timers.splice(0).forEach(fn => fn()); }
const document = {
  cookie: 'rum_cid=fixture-client',
  visibilityState: 'visible',
  addEventListener: (evt, fn) => { docListeners[evt] = fn; },
};
const window = {
  location: { pathname: '/dashboard', href: 'https://shop.example/dashboard' },
  addEventListener: (evt, fn) => { winListeners[evt] = fn; },
  fetch: (url, options) => { fetchCalls.push({ url, options }); return Promise.resolve({}); },
  Faro: {
    WebVitalsInstrumentation: class {},
    ErrorsInstrumentation: class {},
    initializeFaro: value => { config = value; },
  },
};
const sandbox = {
  window, document, console, Response, URL, PerformanceObserver,
  Math: Object.assign(Object.create(Math), { random: () => RESOURCE_DRAW }),
  setTimeout: fn => { timers.push(fn); return timers.length; },
  clearTimeout: () => { timers.length = 0; },
  navigator: { sendBeacon(url, data) { beaconCalls.push({ url, data }); return true; } },
};
vm.runInNewContext(fs.readFileSync(0, 'utf8'), sandbox);
"""


def _run_rum_tracker(js: str, scenario: str, *, resource_draw: float = 0.99) -> dict:
    program = f"const RESOURCE_DRAW = {resource_draw};\n{_RUM_TRACKER_HARNESS}\n{scenario}\n"
    program += "process.stdout.write(JSON.stringify({ batching: config.batching, fetchCalls, beaconCalls }));"
    result = subprocess.run(["node", "-e", program], input=js, capture_output=True, text=True, check=True, timeout=10)
    return json.loads(result.stdout)


def test_generated_rum_tracker_batches_a_pageview_into_one_compact_beacon(monkeypatch) -> None:
    monkeypatch.setattr(svcconfig, "load_config", lambda _sid: {})
    out = _run_rum_tracker(
        generate_rum_tracker_js("svc_test"),
        r"""
config.beforeSend({
  type: 'measurement',
  payload: { type: 'web-vitals', values: { LCP: 1200, CLS: 0.1 }, context: { rating: 'good' } },
});
config.beforeSend({
  type: 'exception',
  payload: { value: 'ReferenceError: boom', stacktrace: { frames: [{ filename: 'app.js', lineno: 12, colno: 4 }] } },
});
// Faro's own transport is swallowed: only the batched beacon goes out.
window.fetch('/rum-beacon?service_id=svc_test', { method: 'POST' });
if (fetchCalls.length !== 0) throw new Error('sent before the debounce');
runTimers();
""",
    )
    assert out["batching"] == {"enabled": True, "sendTimeout": 10, "itemLimit": 1}
    assert out["beaconCalls"] == []
    assert len(out["fetchCalls"]) == 1
    call = out["fetchCalls"][0]
    assert call["options"] == {"method": "POST", "body": "", "keepalive": True}
    assert call["url"] == (
        "/rum-beacon?cid=fixture-client&p=%2Fdashboard&sr=1&esr=1"
        "&m=LCP:1200:good,CLS:0.1:good&e=ReferenceError%3A%20boom|app.js|12|4"
    )


@pytest.mark.parametrize("lifecycle_event", ["visibilitychange", "pagehide"])
def test_generated_rum_flushes_single_beacon_on_unload(monkeypatch, lifecycle_event: str) -> None:
    monkeypatch.setattr(svcconfig, "load_config", lambda _sid: {})
    trigger = (
        "document.visibilityState = 'hidden'; docListeners.visibilitychange();"
        if lifecycle_event == "visibilitychange"
        else "winListeners.pagehide();"
    )
    out = _run_rum_tracker(
        generate_rum_tracker_js("svc_test"),
        "config.beforeSend({ type: 'measurement', payload: { type: 'web-vitals', values: { LCP: 1500, CLS: 0.04 } } });\n"
        + trigger
        + "\nrunTimers();",
    )
    assert out["fetchCalls"] == []
    assert [call["url"].split("&m=")[1] for call in out["beaconCalls"]] == ["LCP:1500:,CLS:0.04:"]


def test_generated_rum_tracker_reports_client_ttlb_only_for_requests_that_reached_the_edge(monkeypatch) -> None:
    monkeypatch.setattr(svcconfig, "load_config", lambda _sid: {"rum": {"resource_sample_rate": 0.5}})
    scenario = r"""
const entry = (name, rid, timing) => Object.assign(
  { name, serverTiming: rid ? [{ name: 'rid', description: rid }] : [] }, timing);
perf('resource', [
  entry('https://cdn.shop.example/video/seg1.ts', 'rid00002', { requestStart: 200, responseEnd: 2200, transferSize: 900000 }),
  entry('https://shop.example/app.js', 'ridstale', { requestStart: 10, responseEnd: 11, transferSize: 0 }),
  entry('https://other.example/pixel.gif', null, { requestStart: 10, responseEnd: 40, transferSize: 300 }),
  entry('https://shop.example/rum-beacon?service_id=svc_test', 'ridbeacn', { requestStart: 10, responseEnd: 40, transferSize: 300 }),
]);
runTimers();
"""
    js = generate_rum_tracker_js("svc_test")
    sampled = _run_rum_tracker(js, scenario, resource_draw=0.2)
    # Browser-cache hits (zero transfer size), files without this service's request ID and the
    # beacon itself never reached the edge as a loggable request, so they are not reported.
    assert [call["url"].split("&p=%2Fdashboard")[1] for call in sampled["fetchCalls"]] == [
        "&sr=1&esr=1&rsr=0.5&r=rid00002:%2Fvideo%2Fseg1.ts:2000"
    ]
    unsampled = _run_rum_tracker(js, scenario, resource_draw=0.9)
    assert unsampled["fetchCalls"] == [] and unsampled["beaconCalls"] == []


@pytest.mark.no_postgres
def test_generated_rum_tracker_passes_navigation_rid_when_resources_unsampled(monkeypatch) -> None:
    monkeypatch.setattr(svcconfig, "load_config", lambda _sid: {"rum": {"resource_sample_rate": 0.0}})
    scenario = r"""
perf('navigation', [
  { name: 'https://shop.example/dashboard', serverTiming: [{ name: 'rid', description: 'navrid00' }],
    requestStart: 5, responseEnd: 180, transferSize: 1000, startTime: 0, loadEventEnd: 1200 },
]);
config.beforeSend({
  type: 'measurement',
  payload: { type: 'web-vitals', values: { LCP: 1200 }, context: { rating: 'good' } },
});
runTimers();
"""
    out = _run_rum_tracker(generate_rum_tracker_js("svc_test"), scenario, resource_draw=0.99)
    assert len(out["fetchCalls"]) == 1
    assert out["fetchCalls"][0]["url"].startswith("/rum-beacon?req=navrid00&")


def test_faro_tracker_readiness_and_upload_gates(monkeypatch, mock_fos, caplog):
    etag_md5 = hashlib.md5(SAMPLE_BUNDLE, usedforsecurity=False).hexdigest()
    ready, reason = faro_tracker_ready({**FAKE_CFG, "rum": {"enabled": True}})
    assert ready is False and "no Faro version pinned" in reason

    mock_fos(lambda req: httpx.Response(404))
    ready, reason = faro_tracker_ready({**FAKE_CFG, "rum": {"faro_version": "2.9.0", "faro_fos_etag_md5": "deadbeef"}})
    assert ready is False and "not present/intact in FOS" in reason

    cfg_ready = {**FAKE_CFG, "rum": {"faro_version": "2.9.0", "faro_fos_etag_md5": etag_md5}}
    mock_fos(lambda req: httpx.Response(200, headers={"ETag": f'"{etag_md5}"'}))
    assert faro_tracker_ready(cfg_ready) == (True, "") and faro_bundle_intact(cfg_ready, "2.9.0") is True

    mock_fos(lambda req: (_ for _ in ()).throw(httpx.ConnectError("connection failed")))
    with caplog.at_level(logging.WARNING):
        assert faro_bundle_intact(cfg_ready, "2.9.0") is False
    rec = next(r for r in caplog.records if "integrity HEAD check failed" in r.getMessage())
    assert rec.exc_info is None and "ConnectError" in rec.getMessage()

    monkeypatch.setattr(rum_assets.svcconfig, "mutate_config", lambda *a, **k: {})
    monkeypatch.setattr(rum_assets.svcconfig, "load_config", lambda sid: {**FAKE_CFG, "rum": {"enabled": True}})
    mock_fos(lambda req: (_ for _ in ()).throw(AssertionError(f"unexpected {req.method}")))
    res_unpinned = upload_rum_tracker_js("svc_test", "tok")
    assert res_unpinned["skipped"] is True and res_unpinned["bytes_uploaded"] == 0

    monkeypatch.setattr(rum_assets.svcconfig, "load_config", lambda sid: dict(cfg_ready))
    mock_fos(lambda req: httpx.Response(404) if req.method == "HEAD" else (_ for _ in ()).throw(AssertionError()))
    assert upload_rum_tracker_js("svc_test", "tok")["skipped"] is True

    put_bodies: dict[str, bytes] = {}

    def _ready_handler(req: httpx.Request) -> httpx.Response:
        if req.method == "HEAD" and "faro-web-sdk-v" in req.url.path:
            return httpx.Response(200, headers={"ETag": f'"{etag_md5}"'})
        if req.method == "HEAD" and req.url.path.endswith("rum-tracker.js"):
            return httpx.Response(404)
        if req.method == "PUT" and req.url.path.endswith("rum-tracker.js"):
            put_bodies["tracker"] = req.content
            return httpx.Response(200)
        raise AssertionError(f"unexpected {req.method} {req.url}")

    mock_fos(_ready_handler)
    res_pub = upload_rum_tracker_js("svc_test", "tok")
    assert (
        "skipped" not in res_pub
        and res_pub["bytes_uploaded"] > 0
        and "/js/faro-sdk.js" in put_bodies["tracker"].decode()
    )


@pytest.fixture
def temp_config_dir(tmp_path, monkeypatch):
    config_dir = Path(tmp_path) / "configs"
    config_dir.mkdir(parents=True, exist_ok=True)
    monkeypatch.setattr(svcconfig, "CONFIGS_DIR", config_dir)
    return config_dir


def test_faro_self_hosting_end_to_end_flows(monkeypatch, temp_config_dir, mock_fos, mock_fetch_bundle):
    service_id = "test_service_id"
    svcconfig.save_config(
        service_id,
        {
            "service_id": service_id,
            "service_name": "Test Service",
            "rum_enabled": False,
            "last_activated_version": 1,
            **_FOS_CFG,
        },
    )
    chosen_version = "2.8.5"
    mock_fetch_bundle(SAMPLE_BUNDLE)
    uploads: dict[str, bytes] = {}
    etag = hashlib.md5(SAMPLE_BUNDLE, usedforsecurity=False).hexdigest()

    def _handler(req: httpx.Request) -> httpx.Response:
        path = req.url.path
        if req.method == "PUT" and "faro-web-sdk-v" in path:
            uploads["bundle"] = req.content
            return httpx.Response(200)
        if req.method == "HEAD" and "faro-web-sdk-v" in path:
            return httpx.Response(200, headers={"ETag": f'"{etag}"'})
        if req.method == "HEAD" and path.endswith("rum-tracker.js"):
            return httpx.Response(404)
        if req.method == "PUT" and path.endswith("rum-tracker.js"):
            uploads["tracker"] = req.content
            return httpx.Response(200)
        raise AssertionError(f"unexpected {req.method} {req.url}")

    mock_fos(_handler)
    status_messages: list[str] = []
    with patch(
        "backend.provision.rum_orchestrator.reconcile_vcl_state",
        return_value=MagicMock(activated_version=2, draft_version=None, changes_applied={}),
    ) as mock_reconcile:
        result = enable_rum(service_id, "test_token", status_cb=status_messages.append, faro_version=chosen_version)

    cfg = _read_svc_cfg(service_id)
    assert cfg["rum_enabled"] is True and "rum_enabled_at" in cfg and cfg["rum"]["faro_version"] == chosen_version
    assert uploads["bundle"] == SAMPLE_BUNDLE
    tracker_js = uploads["tracker"].decode()
    assert "/js/faro-sdk.js" in tracker_js and not re.search(r"https?://", tracker_js)
    assert mock_reconcile.call_count == 1 and result["activated"] is True
    assert all(
        any(sub in m for m in status_messages)
        for sub in ("Using FOS bucket", "Uploading RUM tracker JS", "Reconciling VCL state")
    )

    mock_fetch_bundle(OTHER_BUNDLE)
    with (
        patch(
            "backend.provision.rum_orchestrator.reconcile_vcl_state",
            return_value=MagicMock(activated_version=3, draft_version=None, changes_applied={}),
        ),
        patch("backend.provision.rum_orchestrator._purge_faro_surrogate_key"),
        patch("backend.provision.rum_orchestrator.cleanup_old_faro_versions", new_callable=AsyncMock) as mock_clean,
    ):
        up_res = upgrade_faro_version(service_id, "2.9.0", "test_token")
    assert up_res["previous_version"] == chosen_version and up_res["version"] == "2.9.0"
    assert _read_svc_cfg(service_id)["rum"]["faro_version"] == "2.9.0"
    mock_clean.assert_called_once_with(service_id, keep_current=True)

    with (
        patch("backend.provision.rum_assets.delete_rum_tracker_js") as mock_del,
        patch(
            "backend.provision.rum_orchestrator.reconcile_vcl_state",
            return_value=MagicMock(activated_version=6, changes_applied={}),
        ),
    ):
        dis_res = disable_rum(service_id, "test_token")
    assert dis_res["deactivated"] is True and dis_res["logging_service_active_version"] == 6
    assert _read_svc_cfg(service_id)["rum_enabled"] is False
    mock_del.assert_called_once()


def test_reconcile_cron_self_heals_unpinned_service_without_thrashing(
    monkeypatch, temp_config_dir, mock_fos, mock_fetch_bundle
):
    service_id = "self_heal_service"
    svcconfig.save_config(
        service_id,
        {
            "service_id": service_id,
            "service_name": "Self Heal Service",
            "rum_enabled": True,
            "log_period": 60,
            "fastly_api_key": "test_token",
            "last_activated_version": 2,
            "rum": {},
            **_FOS_CFG,
        },
    )
    mock_fetch_bundle(SAMPLE_BUNDLE)
    expected_etag = hashlib.md5(SAMPLE_BUNDLE, usedforsecurity=False).hexdigest()
    counts = {"put": 0, "head": 0}

    def _handler(req: httpx.Request) -> httpx.Response:
        if req.method == "PUT" and f"faro-web-sdk-v{DEFAULT_FARO_VERSION}.iife.js" in req.url.path:
            counts["put"] += 1
            return httpx.Response(200)
        if req.method == "HEAD" and f"faro-web-sdk-v{DEFAULT_FARO_VERSION}.iife.js" in req.url.path:
            counts["head"] += 1
            return httpx.Response(200, headers={"ETag": f'"{expected_etag}"'})
        raise AssertionError(f"unexpected {req.method} {req.url}")

    mock_fos(_handler)
    monkeypatch.setattr(rum_sync_mod.time, "time", lambda: 1_800_000_000.0)
    reconcile_calls: list[tuple] = []
    purge_calls: list[tuple] = []
    monkeypatch.setattr(
        "backend.provision.declarative.reconciler.reconcile_vcl_state",
        lambda sid, tok, *a, **kw: (
            reconcile_calls.append((sid, tok)),
            MagicMock(activated_version=3, draft_version=None),
        )[1],
    )
    monkeypatch.setattr(
        "backend.core.fastly.client.fastly",
        lambda method, path, *, token, expect_empty=False, **kw: purge_calls.append((method, path, token)),
    )

    rum_sync_mod._reconcile_faro_bundle(service_id, None)
    cfg = _read_svc_cfg(service_id)
    assert cfg["rum"]["faro_version"] == DEFAULT_FARO_VERSION and counts == {"put": 1, "head": 1}
    assert reconcile_calls == [(service_id, "test_token")]
    assert purge_calls == [("POST", f"/service/{service_id}/purge/rum-faro-sdk", "test_token")]
    assert '"/js/faro-sdk.js"' in generate_consolidated_snippet(FeatureState.from_config(cfg), "vcl_recv")

    rum_sync_mod._reconcile_faro_bundle(service_id, None)
    assert counts["put"] == 1 and reconcile_calls == [(service_id, "test_token")]


def test_enable_and_disable_rum_wire_claim_and_release_feature_fields(mock_fos, mock_fetch_bundle):
    service_id = "svc_rum_fields"
    svcconfig.save_config(
        service_id,
        {
            "service_id": service_id,
            "rum_enabled": False,
            "last_activated_version": 1,
            "log_fields": {"groups": ["A"], "field_overrides": {}},
            **_FOS_CFG,
        },
    )
    mock_fetch_bundle(SAMPLE_BUNDLE)
    mock_fos(lambda req: httpx.Response(200, headers={"ETag": '"etag"'}))

    with patch(
        "backend.provision.rum_orchestrator.reconcile_vcl_state",
        return_value=MagicMock(activated_version=2, draft_version=None, changes_applied={}),
    ):
        enable_rum(service_id, "tok", faro_version="2.8.5")

    enabled_cfg = _read_svc_cfg(service_id)
    assert enabled_cfg["log_fields"]["field_overrides"].get("rid") is True
    assert "rid" in enabled_cfg.get("feature_enabled_fields", {}).get("rum", [])
    assert "rid" in enabled_cfg.get("active_log_field_ids", [])

    with (
        patch("backend.provision.rum_assets.delete_rum_tracker_js"),
        patch(
            "backend.provision.rum_orchestrator.reconcile_vcl_state",
            return_value=MagicMock(activated_version=3, draft_version=None, changes_applied={}),
        ),
    ):
        disable_rum(service_id, "tok")

    disabled_cfg = _read_svc_cfg(service_id)
    assert "rid" not in disabled_cfg["log_fields"]["field_overrides"]
    assert "rid" not in disabled_cfg.get("feature_enabled_fields", {}).get("rum", [])
    assert "rid" not in disabled_cfg.get("active_log_field_ids", [])


def test_enable_and_disable_rum_preserve_pre_enabled_rid_and_rollback_on_failure(mock_fos, mock_fetch_bundle):
    service_id = "svc_rum_pre_rid"
    svcconfig.save_config(
        service_id,
        {
            "service_id": service_id,
            "rum_enabled": False,
            "last_activated_version": 1,
            "log_fields": {"groups": ["A"], "field_overrides": {"rid": True}},
            **_FOS_CFG,
        },
    )
    mock_fetch_bundle(SAMPLE_BUNDLE)
    mock_fos(lambda req: httpx.Response(200, headers={"ETag": '"etag"'}))

    with patch("backend.provision.rum_orchestrator.reconcile_vcl_state", side_effect=RuntimeError("boom")):
        with pytest.raises(RuntimeError, match="boom"):
            enable_rum(service_id, "tok", faro_version="2.8.5")
    rolled_back = _read_svc_cfg(service_id)
    assert rolled_back["rum_enabled"] is False
    assert rolled_back.get("feature_enabled_fields", {}).get("rum", []) == []

    with patch(
        "backend.provision.rum_orchestrator.reconcile_vcl_state",
        return_value=MagicMock(activated_version=2, draft_version=None, changes_applied={}),
    ):
        enable_rum(service_id, "tok", faro_version="2.8.5")
    with (
        patch("backend.provision.rum_assets.delete_rum_tracker_js"),
        patch(
            "backend.provision.rum_orchestrator.reconcile_vcl_state",
            return_value=MagicMock(activated_version=3, draft_version=None, changes_applied={}),
        ),
    ):
        disable_rum(service_id, "tok")
    after_disable = _read_svc_cfg(service_id)
    assert after_disable["log_fields"]["field_overrides"].get("rid") is True
    assert "rid" in after_disable.get("active_log_field_ids", [])


def test_enable_and_disable_rum_early_return_and_missing_config():
    with (
        patch(
            "backend.config.load_config",
            return_value={"service_id": "srv_test", "rum_enabled": True, "last_activated_version": 5},
        ),
        patch("backend.provision.rum_orchestrator.reconcile_vcl_state") as mock_rec,
    ):
        res = enable_rum("srv_test", "tok")
        assert res["activated"] is False and res["logging_service_active_version"] == 5 and not mock_rec.called

    with (
        patch(
            "backend.config.load_config",
            return_value={"service_id": "srv_test", "rum_enabled": False, "last_activated_version": 5},
        ),
        patch("backend.provision.rum_orchestrator.reconcile_vcl_state") as mock_rec,
    ):
        res_dis = disable_rum("srv_test", "tok")
        assert (
            res_dis["deactivated"] is False and res_dis["logging_service_active_version"] == 5 and not mock_rec.called
        )

    with patch("backend.config.load_config", return_value=None), pytest.raises(RuntimeError, match="No config found"):
        enable_rum("srv_nonexistent", "tok")


@pytest.mark.parametrize("missing", ["fos_bucket", "fos_region", "fos_access_key_id", "fos_secret_access_key"])
def test_enable_rum_missing_single_fos_setting_raises_before_any_save(missing):
    cfg = {
        "service_id": "srv_test",
        "rum_enabled": False,
        "rum": {"faro_version": "1.0.0"},
        "last_activated_version": 1,
        **_FOS_CFG,
    }
    del cfg[missing]
    with (
        patch("backend.config.load_config", return_value=cfg),
        patch("backend.config.save_config") as mock_save,
        patch("backend.provision.rum_orchestrator.download_and_upload_faro", new_callable=AsyncMock) as mock_faro,
        pytest.raises(RuntimeError, match="missing FOS configuration"),
    ):
        enable_rum("srv_test", "test_token")
    assert (
        not mock_save.called
        and not mock_faro.called
        and cfg["rum_enabled"] is False
        and cfg["rum"] == {"faro_version": "1.0.0"}
    )


def test_enable_rum_ordering_and_non_blocking_tracker_upload():
    service_id = "srv_test"
    _seed({"service_id": service_id, "rum_enabled": False, "last_activated_version": 1, **_FOS_CFG})
    call_order: list[str] = []

    async def _upload_faro(*_a, **_kw):
        call_order.append("upload_faro")
        return {"version": "2.9.0", "bytes_uploaded": 5000}

    def _reconcile(*_a, **_kw):
        assert _disk(service_id)["rum"]["faro_version"] == "2.9.0"
        call_order.append("reconcile")
        return MagicMock(activated_version=2, draft_version=None)

    def _upload_js(*_a, **_kw):
        call_order.append("upload_js")
        raise RuntimeError("FOS unreachable after activation")

    with (
        patch("backend.provision.rum_orchestrator.download_and_upload_faro", side_effect=_upload_faro),
        patch("backend.provision.rum_orchestrator.reconcile_vcl_state", side_effect=_reconcile),
        patch("backend.provision.rum_orchestrator.upload_rum_tracker_js", side_effect=_upload_js),
    ):
        result = enable_rum(service_id, "test_token", faro_version="2.9.0")
    assert call_order == ["upload_faro", "reconcile", "upload_js"]
    assert result["activated"] is True and _disk(service_id)["rum_enabled"] is True


def test_enable_and_disable_rum_activate_false_and_preserves_live_state():
    service_id = "srv_test"
    _seed({"service_id": service_id, "rum_enabled": False, "last_activated_version": 1, **_FOS_CFG})
    with (
        patch("backend.provision.rum_orchestrator.download_and_upload_faro", new_callable=AsyncMock),
        patch("backend.provision.rum_orchestrator.upload_rum_tracker_js") as mock_upload_js,
        patch(
            "backend.provision.rum_orchestrator.reconcile_vcl_state",
            return_value=MagicMock(activated_version=None, draft_version=3),
        ) as mock_rec,
    ):
        res_en = enable_rum(service_id, "test_token", activate=False)
        mock_rec.assert_called_once_with(service_id, "test_token", dry_run=False, status_cb=None, activate=False)
        assert (
            not mock_upload_js.called and res_en["activated"] is False and res_en["logging_service_active_version"] == 3
        )

    _seed({"service_id": service_id, "rum_enabled": True, "last_activated_version": 5, **_FOS_CFG})
    with (
        patch("backend.provision.rum_assets.delete_rum_tracker_js") as delete_js,
        patch("backend.provision.fos_setup.delete_fos_prefix") as delete_prefix,
        patch("backend.provision.fos_setup.delete_fos_bucket") as delete_bucket,
        patch(
            "backend.provision.rum_orchestrator.reconcile_vcl_state",
            return_value=MagicMock(activated_version=None, draft_version=6),
        ) as mock_rec_dis,
    ):
        res_dis = disable_rum(
            service_id,
            "test_token",
            activate=False,
            remove_cloud_files=True,
            remove_bucket=True,
        )
        mock_rec_dis.assert_called_once_with(service_id, "test_token", dry_run=False, status_cb=None, activate=False)
        assert (
            res_dis["deactivated"] is False
            and res_dis["logging_service_active_version"] == 6
            and _disk(service_id)["rum_enabled"] is True
        )
        delete_js.assert_not_called()
        delete_prefix.assert_not_called()
        delete_bucket.assert_not_called()


def test_upgrade_faro_version_orchestration():
    with patch("backend.config.load_config") as mock_load:
        with pytest.raises(ValueError, match="faro_version must be a plain"):
            enable_rum("srv_test", "tok", faro_version="not-a-version")
        with pytest.raises(ValueError, match="faro_version must be a plain"):
            upgrade_faro_version("srv_test", "not-a-version", "tok")
        mock_load.assert_not_called()

    with (
        patch("backend.config.load_config", return_value={"service_id": "srv_test", "rum_enabled": False}),
        pytest.raises(RuntimeError, match="RUM is not enabled"),
    ):
        upgrade_faro_version("srv_test", "2.0.0", "tok")

    base_cfg = {
        "service_id": "srv_test",
        "rum_enabled": True,
        "cdn_service_id": "cdn_test_service",
        "rum": {"faro_version": "1.0.0", "faro_content_hash": "abc123"},
        "last_activated_version": 5,
        **_FOS_CFG,
    }
    call_order: list[str] = []
    svcconfig.save_config("srv_test", dict(base_cfg))
    with (
        patch(
            "backend.provision.rum_orchestrator.download_and_upload_faro",
            side_effect=AsyncMock(side_effect=lambda *a, **k: (call_order.append("upload"), {"version": "2.0.0"})[1]),
        ),
        patch(
            "backend.provision.rum_orchestrator.reconcile_vcl_state",
            side_effect=lambda *a, **k: (
                call_order.append("reconcile"),
                MagicMock(activated_version=7, draft_version=None),
            )[1],
        ),
        patch("backend.provision.rum_orchestrator._purge_faro_surrogate_key", side_effect=RuntimeError("purge down")),
        patch(
            "backend.provision.rum_orchestrator.cleanup_old_faro_versions",
            side_effect=AsyncMock(side_effect=lambda *a, **k: call_order.append("cleanup")),
        ),
        patch("backend.provision.rum_orchestrator.upload_rum_tracker_js") as mock_tracker,
    ):
        res = upgrade_faro_version("srv_test", "2.0.0", "tok")
    assert call_order == ["upload", "reconcile", "cleanup"] and not mock_tracker.called
    assert res["previous_version"] == "1.0.0" and res["version"] == "2.0.0" and res["activated"] is True

    svcconfig.save_config("srv_test", dict(base_cfg))
    with (
        patch("backend.provision.rum_orchestrator.download_and_upload_faro", new_callable=AsyncMock),
        patch(
            "backend.provision.rum_orchestrator.reconcile_vcl_state",
            return_value=MagicMock(activated_version=None, draft_version=8),
        ),
        patch("backend.provision.rum_orchestrator._purge_faro_surrogate_key") as mock_purge,
        patch("backend.provision.rum_orchestrator.cleanup_old_faro_versions", new_callable=AsyncMock) as mock_clean,
    ):
        res_draft = upgrade_faro_version("srv_test", "2.0.0", "tok", activate=False)
    assert (
        not mock_clean.called
        and mock_purge.call_count == 1
        and "rum_vcl_sha" not in (svcconfig.load_config("srv_test") or {})
    )
    assert res_draft["activated"] is False and res_draft["logging_service_active_version"] == 8


def test_rum_vcl_fingerprint_invariants(monkeypatch):
    def _cfg(**overrides):
        return {
            "service_id": "srv_test",
            "fos_region": "us-east-1",
            "cdn_shield": "",
            "rum": {"faro_version": "2.9.0"},
            **overrides,
        }

    assert rum_vcl_fingerprint("srv_test", _cfg(rum={"faro_version": "2.9.0"})) != rum_vcl_fingerprint(
        "srv_test", _cfg(rum={"faro_version": "3.0.0"})
    )
    assert rum_vcl_fingerprint("srv_test", _cfg(rum={})) != rum_vcl_fingerprint(
        "srv_test", _cfg(rum={"faro_version": "2.9.0"})
    )
    c = _cfg()
    assert rum_vcl_fingerprint("srv_test", c) == rum_vcl_fingerprint("srv_test", c)
    assert rum_vcl_fingerprint("srv_test", _cfg(fos_region="us-east-1")) != rum_vcl_fingerprint(
        "srv_test", _cfg(fos_region="uk-east-1")
    )
    disk_cfg = _cfg(rum={"faro_version": "1.2.3"})
    monkeypatch.setattr("backend.config.load_config", lambda sid: disk_cfg)
    assert rum_vcl_fingerprint("srv_test") == rum_vcl_fingerprint("srv_test", disk_cfg)


SID_rum_orchestrator = "logsvc1"
OLD_VERSION = "1.0.0"
NEW_VERSION = "1.2.3"
_FOS = {"fos_bucket": "bkt", "fos_region": "us-east-1", "fos_access_key_id": "AK", "fos_secret_access_key": "SK"}


def _concurrent_writer(**top_level):
    assert not _lock_held(), "config lock held across a Fastly/FOS call"
    svcconfig.mutate_config(
        SID_rum_orchestrator,
        lambda c: (c.update(top_level), c.setdefault("rum", {}).__setitem__("concurrent_rum_key", "kept")),
    )


@pytest.fixture
def disabled_cfg():
    svcconfig.save_config(
        SID_rum_orchestrator, {"service_id": SID_rum_orchestrator, "keep_me": 1, "rum_enabled": False, **_FOS}
    )
    return svcconfig.load_config(SID_rum_orchestrator)


@pytest.fixture
def enabled_cfg():
    svcconfig.save_config(
        SID_rum_orchestrator,
        {
            "service_id": SID_rum_orchestrator,
            "keep_me": 1,
            "rum_enabled": True,
            "rum_vcl_sha": "stale",
            "rum": {"faro_version": OLD_VERSION, "faro_content_hash": "oldhash", "faro_fos_etag_md5": "oldmd5"},
            **_FOS,
        },
    )
    return svcconfig.load_config(SID_rum_orchestrator)


@pytest.fixture
def stubs():
    mod = "backend.provision.rum_orchestrator"
    with (
        patch(f"{mod}.download_and_upload_faro", new_callable=AsyncMock) as upload,
        patch(f"{mod}.reconcile_vcl_state") as reconcile,
        patch(f"{mod}.upload_rum_tracker_js") as tracker,
        patch(f"{mod}.cleanup_old_faro_versions", new_callable=AsyncMock),
        patch(f"{mod}._purge_faro_surrogate_key"),
        patch("backend.provision.rum_assets.delete_rum_tracker_js") as delete_js,
    ):
        reconcile.return_value = MagicMock(activated_version=7, draft_version=None)
        yield MagicMock(upload=upload, reconcile=reconcile, tracker=tracker, delete_js=delete_js)


def test_enable_and_disable_persist_owned_keys_without_holding_lock(disabled_cfg, stubs):
    salt = disabled_cfg["rum"]["cid_salt"]
    held: list[bool] = []

    def assert_upload_precedes_enable() -> None:
        assert _persisted()["rum_enabled"] is False

    stubs.upload.side_effect = AsyncMock(
        side_effect=lambda *_a, **_kw: (
            assert_upload_precedes_enable(),
            held.append(_lock_held()),
        )
    )
    stubs.reconcile.side_effect = lambda *_a, **_kw: (
        held.append(_lock_held()),
        MagicMock(activated_version=7, draft_version=None),
    )[1]

    out = enable_rum(SID_rum_orchestrator, "tok", faro_version=NEW_VERSION)
    assert held == [False, False]
    saved = _persisted()
    assert saved["rum_enabled"] is True and saved["rum_enabled_at"] == out["enabled_at"]
    assert saved["rum"]["faro_version"] == NEW_VERSION and saved["rum"]["cid_salt"] == salt
    assert saved["rum_vcl_sha"] == rum_vcl_fingerprint(SID_rum_orchestrator, saved) and saved["keep_me"] == 1

    held.clear()
    stubs.delete_js.side_effect = lambda *_a, **_kw: held.append(_lock_held())
    stubs.reconcile.side_effect = lambda *_a, **_kw: (held.append(_lock_held()), MagicMock(activated_version=2))[1]
    disable_rum(SID_rum_orchestrator, "tok")
    assert held == [False, False]
    saved_dis = _persisted()
    assert saved_dis["rum_enabled"] is False and "rum_vcl_sha" not in saved_dis and saved_dis["keep_me"] == 1


@pytest.mark.parametrize("fail_stage", ["upload", "reconcile"])
def test_enable_rollback_keeps_concurrent_writes_and_restores_pin(disabled_cfg, stubs, fail_stage):
    salt = disabled_cfg["rum"]["cid_salt"]
    if fail_stage == "upload":
        stubs.upload.side_effect = AsyncMock(
            side_effect=lambda *_a, **_kw: (
                _concurrent_writer(concurrent_key="kept"),
                (_ for _ in ()).throw(RuntimeError("upload failed")),
            )
        )
    else:
        stubs.reconcile.side_effect = lambda *_a, **_kw: (
            _concurrent_writer(concurrent_key="kept"),
            (_ for _ in ()).throw(RuntimeError("reconcile failed")),
        )

    with pytest.raises(RuntimeError):
        enable_rum(SID_rum_orchestrator, "tok", faro_version=NEW_VERSION)

    saved = _persisted()
    assert saved["rum_enabled"] is False and "rum_vcl_sha" not in saved and "faro_version" not in saved["rum"]
    assert (
        saved["concurrent_key"] == "kept"
        and saved["rum"]["concurrent_rum_key"] == "kept"
        and saved["rum"]["cid_salt"] == salt
    )

    svcconfig.save_config(
        SID_rum_orchestrator,
        {"service_id": SID_rum_orchestrator, "rum_enabled": False, "rum": {"faro_version": OLD_VERSION}, **_FOS},
    )
    stubs.upload.side_effect = None
    stubs.reconcile.side_effect = RuntimeError("nope")
    with pytest.raises(RuntimeError):
        enable_rum(SID_rum_orchestrator, "tok", faro_version=NEW_VERSION)
    assert _persisted()["rum"]["faro_version"] == OLD_VERSION


def test_upgrade_and_disable_concurrent_write_preservation(enabled_cfg, stubs):
    stubs.upload.side_effect = AsyncMock(
        side_effect=lambda *_a, **_kw: svcconfig.mutate_config(
            SID_rum_orchestrator,
            lambda c: c["rum"].update(
                faro_version=NEW_VERSION, faro_content_hash="newhash", faro_fos_etag_md5="newmd5"
            ),
        )
    )
    stubs.reconcile.side_effect = lambda *_a, **_kw: (
        _concurrent_writer(concurrent_key="kept"),
        (_ for _ in ()).throw(RuntimeError("reconcile failed")),
    )
    with pytest.raises(RuntimeError, match="reconcile failed"):
        upgrade_faro_version(SID_rum_orchestrator, NEW_VERSION, "tok")

    saved = _persisted()
    assert (saved["rum"]["faro_version"], saved["rum"]["faro_content_hash"], saved["rum"]["faro_fos_etag_md5"]) == (
        OLD_VERSION,
        "oldhash",
        "oldmd5",
    )
    assert saved["rum"]["concurrent_rum_key"] == "kept" and saved["concurrent_key"] == "kept"

    stubs.reconcile.side_effect = lambda *_a, **_kw: (
        _concurrent_writer(concurrent_key="kept2"),
        MagicMock(activated_version=9, draft_version=None),
    )[1]
    upgrade_faro_version(SID_rum_orchestrator, NEW_VERSION, "tok")
    saved_ok = _persisted()
    assert (
        saved_ok["rum_vcl_sha"] == rum_vcl_fingerprint(SID_rum_orchestrator, saved_ok)
        and saved_ok["rum_vcl_sha"] != "stale"
        and saved_ok["concurrent_key"] == "kept2"
    )

    stubs.reconcile.side_effect = lambda *_a, **_kw: (
        _concurrent_writer(concurrent_key="kept"),
        (_ for _ in ()).throw(RuntimeError("reconcile failed")),
    )
    with pytest.raises(RuntimeError, match="reconcile failed"):
        disable_rum(SID_rum_orchestrator, "tok")
    saved_dis = _persisted()
    assert (
        saved_dis["rum_enabled"] is True
        and saved_dis["rum_vcl_sha"] == rum_vcl_fingerprint(SID_rum_orchestrator, saved_dis)
        and saved_dis["concurrent_key"] == "kept"
    )


@pytest.mark.no_postgres
def test_write_only_dictionary_parity():
    from backend.provision.declarative.vcl_builder import desired_dictionaries

    root = Path(__file__).resolve().parents[2]
    rum_state = FeatureState(
        service_id="svc_dict",
        log_period=60,
        sample_rate=100,
        edge_only=True,
        custom_condition="",
        fos_prefix="",
        fos_endpoint="us-east-1.object.fastlystorage.app",
        fos_access_key_id="AK",
        fos_secret_access_key="SK",
        fos_bucket="bkt",
        logging_enabled=True,
        rum_enabled=True,
    )
    py_dicts = desired_dictionaries(rum_state)
    assert [(d.name, d.write_only) for d in py_dicts] == [("fos_credentials", True)]

    orchestrate_src = (root / "backend" / "provision" / "declarative" / "orchestrate.py").read_text()
    assert re.search(r'ServiceDictionary\(\s*name="fos_credentials",\s*write_only=True', orchestrate_src)
    assert re.search(r'ServiceDictionary\(\s*name="cdn_auth",\s*write_only=True', orchestrate_src)

    reconcile_rs = (root / "compute" / "cloud" / "src" / "admin" / "reconcile.rs").read_text()
    assert '"name": "fos_credentials",' in reconcile_rs
    assert '"write_only": true,' in reconcile_rs
    assert '"write_only":boolean(&value["write_only"],true)' in reconcile_rs


@pytest.mark.security_regression
@pytest.mark.no_postgres
def test_rum_tracker_js_escapes_script_and_string_breakout(monkeypatch) -> None:
    monkeypatch.setattr(svcconfig, "load_config", lambda _sid: {})
    injected_sid = "svc'; globalThis.pwned = 1; //</script><script>alert(1)</script>&x=1"
    injected_beacon = "/rum-beacon'); globalThis.pwned = 2; //</script><script>alert(1)</script>"
    js = generate_rum_tracker_js(injected_sid, beacon_endpoint=injected_beacon)
    assert "</script>" not in js.lower()
    assert "var SERVICE_ID" not in js
    assert injected_sid not in js
    assert "globalThis.pwned = 2;" in js  # inside JSON string literal only, never executed!

    program = r"""
const fs = require('node:fs');
const vm = require('node:vm');
let calls = [];
const timers = [];
let config;
const window = {
  location: { pathname: '/home' },
  addEventListener: function() {},
  fetch: async (url, options) => { calls.push({ url, options }); },
  Faro: {
    ErrorsInstrumentation: class {},
    initializeFaro: value => { config = value; },
  },
};
const sandbox = {
  pwned: 0,
  alert: () => { throw new Error('XSS executed'); },
  window,
  console,
  Response,
  setTimeout: fn => { timers.push(fn); return timers.length; },
  clearTimeout: () => { timers.length = 0; },
  encodeURIComponent,
  document: { cookie: 'rum_cid=c1', addEventListener: function() {} },
  navigator: {},
};
vm.runInNewContext(fs.readFileSync(0, 'utf8'), sandbox);
config.beforeSend({
  type: 'measurement',
  payload: { type: 'web-vitals', values: { LCP: 100 } },
});
timers.splice(0).forEach(fn => fn());
process.stdout.write(JSON.stringify({ pwned: sandbox.pwned, calls }));
"""
    result = subprocess.run(
        ["node", "-e", program],
        input=js,
        capture_output=True,
        text=True,
        check=True,
        timeout=10,
    )
    out = json.loads(result.stdout)
    assert out["pwned"] == 0
    assert len(out["calls"]) == 1
    from urllib.parse import parse_qs, urlparse

    qparams = parse_qs(urlparse(out["calls"][0]["url"]).query, keep_blank_values=True)
    assert "service_id" not in qparams
    assert qparams["cid"] == ["c1"]


@pytest.mark.security_regression
@pytest.mark.no_postgres
def test_rum_tracker_js_blocks_capture_flag_injection_none_and_format_leak(monkeypatch) -> None:
    monkeypatch.setattr(
        svcconfig,
        "load_config",
        lambda _sid: {
            "rum": {
                "capture_vitals": "false; globalThis.pwned = 1; //",
                "capture_errors": "</script><script>alert(1)</script>",
                "capture_performance": None,
                "capture_events": "off",
            }
        },
    )
    sid_with_ls_ps = "svc_ls\u2028ps\u2029x"
    beacon_fmt_trap = "/rum/{service_id.__class__.__name__}/{unmatched}/{service_id}"
    js = generate_rum_tracker_js(sid_with_ls_ps, beacon_endpoint=beacon_fmt_trap)

    assert "</script>" not in js.lower()
    assert "globalThis.pwned" not in js
    assert "str" not in js.split("BEACON_ENDPOINT = ", 1)[1].splitlines()[0]
    assert "\u2028" not in js.splitlines()[0] and "\u2029" not in js.splitlines()[0]
    assert "var CAPTURE_VITALS = true;" in js
    assert "var CAPTURE_ERRORS = true;" in js
    assert "var CAPTURE_PERFORMANCE = true;" in js
    assert "var CAPTURE_EVENTS = false;" in js

    program = r"""
const fs = require('node:fs');
const vm = require('node:vm');
let config;
const window = {
  location: { pathname: '/home' },
  addEventListener: function() {},
  fetch: async () => {},
  Faro: {
    ErrorsInstrumentation: class {},
    initializeFaro: value => { config = value; },
  },
};
const sandbox = {
  pwned: 0,
  alert: () => { throw new Error('XSS executed'); },
  window,
  console,
  Response,
  setTimeout,
  encodeURIComponent,
  document: { cookie: '', addEventListener: function() {} },
  navigator: {},
};
vm.runInNewContext(fs.readFileSync(0, 'utf8'), sandbox);
process.stdout.write(JSON.stringify({ pwned: sandbox.pwned, url: config.url }));
"""
    result = subprocess.run(
        ["node", "-e", program],
        input=js,
        capture_output=True,
        text=True,
        check=True,
        timeout=10,
    )
    out = json.loads(result.stdout)
    assert out["pwned"] == 0
    assert "{service_id.__class__.__name__}/{unmatched}/" in out["url"]


def test_terraform_mode_enable_upgrade_and_disable_rum_manage_fos_assets_and_skip_vcl(
    temp_config_dir, mock_fos, mock_fetch_bundle
):
    service_id = "svc_tf_rum"
    svcconfig.save_config(
        service_id,
        {
            "service_id": service_id,
            "service_name": "TF RUM Service",
            "storage_mode": "terraform",
            "rum_enabled": False,
            "last_activated_version": 4,
            "log_fields": {"groups": ["A"], "field_overrides": {}},
            **_FOS_CFG,
        },
    )
    mock_fetch_bundle(SAMPLE_BUNDLE)
    uploads: dict[str, bytes] = {}

    def _handler(req: httpx.Request) -> httpx.Response:
        if req.method == "PUT":
            uploads[req.url.path] = req.content
            return httpx.Response(200)
        if req.method == "HEAD":
            if req.url.path in uploads:
                etag = hashlib.md5(uploads[req.url.path]).hexdigest()
                return httpx.Response(200, headers={"ETag": f'"{etag}"'})
            return httpx.Response(404)
        raise AssertionError(f"unexpected {req.method} {req.url}")

    mock_fos(_handler)
    with (
        patch("backend.provision.rum_orchestrator.reconcile_vcl_state") as mock_rec,
        patch("backend.provision.rum_orchestrator._purge_faro_surrogate_key") as mock_purge,
    ):
        en_res = enable_rum(service_id, "tok", faro_version="2.8.5")
    assert en_res["activated"] is True
    assert en_res["logging_service_active_version"] == 4
    mock_rec.assert_not_called()
    mock_purge.assert_not_called()
    assert any("faro-web-sdk-v2.8.5" in p for p in uploads)
    assert any("rum-tracker.js" in p for p in uploads)
    assert _read_svc_cfg(service_id)["rum_enabled"] is True

    mock_fetch_bundle(OTHER_BUNDLE)
    with (
        patch("backend.provision.rum_orchestrator.reconcile_vcl_state") as mock_rec_up,
        patch("backend.provision.rum_orchestrator._purge_faro_surrogate_key") as mock_purge_up,
    ):
        up_res = upgrade_faro_version(service_id, "2.9.0", "tok")
    assert up_res["version"] == "2.9.0" and up_res["activated"] is True
    mock_rec_up.assert_not_called()
    mock_purge_up.assert_not_called()
    assert _read_svc_cfg(service_id)["rum"]["faro_version"] == "2.9.0"

    with (
        patch("backend.provision.rum_orchestrator.reconcile_vcl_state") as mock_rec_dis,
        patch("backend.provision.rum_assets.delete_rum_tracker_js") as mock_del_js,
    ):
        dis_res = disable_rum(service_id, "tok")
    assert dis_res["deactivated"] is True
    mock_rec_dis.assert_not_called()
    mock_del_js.assert_not_called()
    assert _read_svc_cfg(service_id)["rum_enabled"] is False
