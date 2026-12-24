import json
import os
import runpy
import socket
import subprocess
import sys
from contextlib import nullcontext
from pathlib import Path
from types import SimpleNamespace

import httpx
import pytest

from backend import config as svcconfig
from backend.models.common.provision import ProvisionExecuteRequest
from backend.models.common.services import LoggingSettingsUpdateBody
from backend.provision import cli, fastly_api, orchestrator
from backend.provision.declarative import reconciler
from backend.provision.declarative.models import FeatureState
from backend.provision.declarative.vcl_builder import generate_log_format
from backend.routers import provision as provision_router
from backend.routers.provision import provision_execute
from backend.routers.services import vcl as vcl_router
from backend.routers.services.vcl import _normalize_log_fields_payload

pytestmark = pytest.mark.no_postgres


class ForbiddenBoundary(BaseException):
    pass


@pytest.fixture(autouse=True)
def forbid_network(monkeypatch):
    import backend.core.fastly.client
    import backend.core.metadata.pg_pool
    import backend.provision
    import backend.utils.pop_utils

    def blocked(*_args, **_kwargs):
        raise ForbiddenBoundary("unexpected I/O or mutation boundary")

    for name in ("connect", "connect_ex", "send", "sendall", "sendto", "sendmsg", "bind", "listen"):
        monkeypatch.setattr(socket.socket, name, blocked)
    for name in ("create_connection", "getaddrinfo", "gethostbyname", "gethostbyname_ex"):
        monkeypatch.setattr(socket, name, blocked)
    monkeypatch.setattr(subprocess, "Popen", blocked)
    for name in ("system", "fork", "forkpty", "posix_spawn", "posix_spawnp", "execv", "execve", "execvp", "execvpe"):
        if hasattr(os, name):
            monkeypatch.setattr(os, name, blocked)
    monkeypatch.setattr(httpx.Client, "send", blocked)
    monkeypatch.setattr(httpx.AsyncClient, "send", blocked)
    monkeypatch.setattr(backend.core.fastly.client, "fastly", blocked)
    monkeypatch.setattr(backend.utils.pop_utils, "fetch_pop_locations", blocked)
    monkeypatch.setattr(backend.core.metadata.pg_pool, "get_pg_thread_connection", blocked)
    monkeypatch.setattr(backend.core.metadata.pg_pool, "get_pg_readonly_connection", blocked)
    for name in (
        "load_config",
        "config_lock",
        "snapshot_config",
        "restore_config_snapshot",
        "delete_config",
        "save_config",
        "mutate_config",
        "record_deployed_config",
    ):
        monkeypatch.setattr(svcconfig, name, blocked)
    for name in (
        "logging_endpoint_role_error",
        "ensure_fos_access_key",
        "ensure_fos_bucket",
        "delete_fos_access_key",
        "ensure_cdn_service",
        "_upload_faro_bundle_sync",
        "ensure_logging_via_reconciler",
        "run_with_events",
        "save_state",
        "perform_teardown",
    ):
        monkeypatch.setattr(orchestrator, name, blocked)
    monkeypatch.setattr(cli, "run_with_events", blocked)
    monkeypatch.setattr(fastly_api, "account_has_rate_limiting", blocked)
    monkeypatch.setattr(fastly_api.shutil, "which", lambda _: None)
    monkeypatch.setattr(vcl_router, "load_service_config", blocked)
    monkeypatch.setattr(vcl_router, "mutate_service_config", blocked)
    monkeypatch.setattr(vcl_router, "stored_fastly_token", blocked)
    monkeypatch.setattr(vcl_router, "_record_audit_best_effort", blocked)
    monkeypatch.setattr(backend.provision, "_sync_crontab", blocked)
    for name in (
        "acquire_vcl_lock",
        "_fetch_active_version",
        "_fetch_snippets",
        "_fetch_logging_endpoints",
        "_fetch_backends",
        "_fetch_dictionaries",
        "_fetch_domains",
        "_clone_active_version",
        "_apply_diff",
        "_validate_draft",
        "_activate_draft",
        "_upload_rum_tracker_best_effort",
        "_purge_rum_surrogate_key",
        "_update_local_config",
        "_record_reconcile_audit",
    ):
        monkeypatch.setattr(reconciler, name, blocked)
    return blocked


@pytest.fixture
def block_provision_mutations(monkeypatch):
    import backend.core.fastly.client

    effects = []

    def blocked_role(*_):
        effects.append("role")
        return "unexpected effect"

    def blocked(*_args, **_kwargs):
        raise ForbiddenBoundary("provisioning mutation is forbidden")

    monkeypatch.setattr(orchestrator, "logging_endpoint_role_error", blocked_role)
    monkeypatch.setattr(backend.core.fastly.client, "fastly", blocked)
    monkeypatch.setattr(orchestrator, "ensure_fos_access_key", blocked)
    monkeypatch.setattr(orchestrator, "ensure_fos_bucket", blocked)
    monkeypatch.setattr(orchestrator, "delete_fos_access_key", blocked)
    monkeypatch.setattr(orchestrator, "ensure_cdn_service", blocked)
    monkeypatch.setattr(orchestrator, "_upload_faro_bundle_sync", blocked)
    monkeypatch.setattr(orchestrator, "ensure_logging_via_reconciler", blocked)
    monkeypatch.setattr(orchestrator, "run_with_events", blocked)
    monkeypatch.setattr(orchestrator, "write_service_config", blocked)
    monkeypatch.setattr(orchestrator, "save_state", blocked)
    monkeypatch.setattr(orchestrator, "perform_teardown", blocked)
    monkeypatch.setattr(svcconfig, "restore_config_snapshot", blocked)
    monkeypatch.setattr(svcconfig, "delete_config", blocked)
    monkeypatch.setattr(svcconfig, "save_config", blocked)
    monkeypatch.setattr(svcconfig, "mutate_config", blocked)
    monkeypatch.setattr(svcconfig, "record_deployed_config", blocked)
    monkeypatch.setattr(os, "remove", blocked)
    return effects


@pytest.mark.parametrize(
    ("rules", "fragment"),
    [
        ({"private": "scrub"}, 'querystring.filter(req.url, "private")'),
        ({"account": "hmac"}, 'account=)[^&]+", "\\1REDACTED"'),
        (
            {"private": "scrub", "account": "scrub"},
            'querystring.filter(req.url, "private" + querystring.filtersep() + "account")',
        ),
    ],
)
def test_provisioned_query_rules_reach_reconciled_format(monkeypatch, rules, fragment):
    import backend.provision
    import backend.utils.pop_utils

    stored = {}
    captured = {}
    monkeypatch.setattr(backend.utils.pop_utils, "fetch_pop_locations", lambda _: None)
    monkeypatch.setattr(svcconfig, "load_config", lambda _: stored.get("config"))
    monkeypatch.setattr(svcconfig, "config_lock", lambda _: nullcontext())
    monkeypatch.setattr(svcconfig, "mutate_config", lambda *_: None)
    monkeypatch.setattr(svcconfig, "save_config", lambda _, cfg: stored.update(config=cfg))

    def fake_provision(cfg):
        captured["provision"] = cfg
        yield {"type": "status", "message": "captured"}

    monkeypatch.setattr(backend.provision, "provision", fake_provision)
    monkeypatch.setattr(provision_router, "sse_response", lambda stream: stream)
    request = ProvisionExecuteRequest(
        token="fake",
        service_id="srv_test",
        service_name="test",
        log_fields=json.dumps({"groups": ["A"], "pii_query_params": rules}),
    )
    list(provision_execute(request))
    cfg = captured["provision"]
    assert cfg["log_fields"]["pii_query_params"] == rules

    real_validator = fastly_api._validate_log_format_regex

    def capture_preflight(raw):
        captured["preflight_format"] = raw
        return real_validator(raw)

    monkeypatch.setattr(fastly_api.shutil, "which", lambda _: None)
    monkeypatch.setattr(fastly_api, "_validate_log_format_regex", capture_preflight)
    assert fastly_api.validate_log_format(cfg["log_fields"]) == []
    assert fragment in captured["preflight_format"]
    orchestrator.write_service_config(cfg)
    assert stored["config"]["log_fields"]["pii_query_params"] == rules

    monkeypatch.setattr(reconciler, "acquire_vcl_lock", lambda _: nullcontext())
    for name in ("_fetch_snippets", "_fetch_logging_endpoints", "_fetch_backends", "_fetch_dictionaries"):
        monkeypatch.setattr(reconciler, name, lambda *_: [])
    monkeypatch.setattr(reconciler, "_clone_active_version", lambda *_: 2)
    monkeypatch.setattr(reconciler, "_validate_draft", lambda *_: "")

    def blocked_effect(*_args, **_kwargs):
        raise ForbiddenBoundary("unexpected reconciliation effect")

    for name in (
        "_activate_draft",
        "_upload_rum_tracker_best_effort",
        "_purge_rum_surrogate_key",
        "_update_local_config",
        "_fetch_active_version",
    ):
        monkeypatch.setattr(reconciler, name, blocked_effect)

    def capture_diff(*_, desired_endpoints, **kwargs):
        captured["applied_format"] = desired_endpoints[0].format_string

    monkeypatch.setattr(reconciler, "_apply_diff", capture_diff)
    reconciler.reconcile_vcl_state("srv_test", "fake", activate=False)
    assert captured["applied_format"] == captured["preflight_format"]


@pytest.mark.parametrize("new_rules", [{"new": "scrub"}, {}])
def test_logging_settings_preserves_latest_query_rules_at_mutation(monkeypatch, new_rules):
    old_rules = {"old": "scrub"}
    body = LoggingSettingsUpdateBody.model_validate({"log_fields": {"groups": ["A"]}})
    update = _normalize_log_fields_payload(body.log_fields, {"log_fields": {"pii_query_params": old_rules}})
    update["format_hash"] = fastly_api.lf.format_hash(update)
    stored = {"log_fields": {"groups": ["A"], "pii_query_params": new_rules}}
    monkeypatch.setattr(svcconfig, "load_config", lambda _: stored)
    monkeypatch.setattr(fastly_api, "account_has_rate_limiting", lambda *_: None)

    def fake_run(_function, _service_id, _token, mutate, **_kwargs):
        mutate(stored)
        yield from ()
        return SimpleNamespace(error=None, activated_version=2, changes_applied={})

    monkeypatch.setattr(cli, "run_with_events", fake_run)
    list(fastly_api.update_logging_endpoint({"logging_service_id": "srv_test", "log_fields": update}, "fake"))
    assert stored["log_fields"]["pii_query_params"] == new_rules
    assert stored["log_fields"]["format_hash"] == fastly_api.lf.format_hash(stored["log_fields"])


@pytest.mark.parametrize("new_rules", [{"new": "scrub"}, {}])
def test_terraform_settings_preserves_latest_query_rules_at_mutation(monkeypatch, new_rules):
    import backend.provision

    old_cfg = {"storage_mode": "terraform", "log_fields": {"groups": ["A"], "pii_query_params": {"old": "scrub"}}}
    stored = {"log_fields": {"groups": ["A"], "pii_query_params": new_rules}}
    monkeypatch.setattr(vcl_router, "require_service_in_scope", lambda *_: None)
    monkeypatch.setattr(vcl_router, "load_service_config", lambda _: old_cfg)
    monkeypatch.setattr(vcl_router, "mutate_service_config", lambda _, mutate: mutate(stored))
    monkeypatch.setattr(vcl_router, "_record_audit_best_effort", lambda *_: None)
    monkeypatch.setattr(backend.provision, "_sync_crontab", lambda: None)
    monkeypatch.setattr(vcl_router, "sse_response", lambda stream: stream)
    body = LoggingSettingsUpdateBody.model_validate({"log_fields": {"groups": ["A"]}})
    response = vcl_router.api_service_update_logging_settings(
        None,
        "srv_test",
        period=None,
        sample_rate=None,
        ipw_sampling=None,
        prefix=None,
        edge_only=None,
        custom_condition=None,
        update_format=False,
        cmcd_enabled=None,
        cmcd_mode=None,
        cmcd_version=None,
        body=body,
    )
    list(response)
    assert stored["log_fields"]["pii_query_params"] == new_rules
    assert stored["log_fields"]["format_hash"] == fastly_api.lf.format_hash(stored["log_fields"])


def test_explicit_empty_groups_survive_wire_generation_but_omission_uses_standard():
    cfg = {"service_id": "srv_test", "log_period": 60}
    minimal = FeatureState.from_config({**cfg, "log_fields": {"groups": [], "field_overrides": {"rid": True}}})
    wire = generate_log_format(minimal)
    assert '"rid":' in wire and '"url":' not in wire
    assert '"url":' in generate_log_format(FeatureState.from_config(cfg))
    preset = FeatureState.from_config({**cfg, "log_fields": {"preset": "security"}})
    assert '"tls_ciphers_sha":' in generate_log_format(preset)
    assert '"tls_ciphers_sha":' in generate_log_format(FeatureState.from_config(preset.to_dict()))


def test_logging_settings_preserve_preset_and_override_when_groups_omitted():
    body = LoggingSettingsUpdateBody.model_validate(
        {"log_fields": {"preset": "security", "field_overrides": {"rid": True}}}
    )
    update = _normalize_log_fields_payload(body.log_fields, {})
    assert {"rid", "tls_ciphers_sha", "url"} <= fastly_api.lf.resolve_enabled_fields(update)


@pytest.mark.parametrize("terraform", [False, True])
def test_logging_settings_reconcile_new_flags_before_hashing(monkeypatch, terraform):
    import backend.provision

    stored = {
        "storage_mode": "terraform" if terraform else "managed",
        "scoring_enabled": True,
        "rum": {"enabled": True},
        "log_fields": {"groups": ["A"], "field_overrides": {"rid": True}},
        "feature_enabled_fields": {"rum": ["rid"]},
    }
    update = {"groups": [], "field_overrides": {}}
    if terraform:
        monkeypatch.setattr(vcl_router, "require_service_in_scope", lambda *_: None)
        monkeypatch.setattr(vcl_router, "load_service_config", lambda _: stored)
        monkeypatch.setattr(vcl_router, "mutate_service_config", lambda _, mutate: mutate(stored))
        monkeypatch.setattr(vcl_router, "_record_audit_best_effort", lambda *_: None)
        monkeypatch.setattr(backend.provision, "_sync_crontab", lambda: None)
        monkeypatch.setattr(vcl_router, "sse_response", lambda stream: stream)
        body = LoggingSettingsUpdateBody.model_validate({"log_fields": update})
        list(
            vcl_router.api_service_update_logging_settings(
                None,
                "srv_test",
                period=None,
                sample_rate=None,
                ipw_sampling=None,
                prefix=None,
                edge_only=None,
                custom_condition=None,
                update_format=False,
                cmcd_enabled=True,
                cmcd_mode="headers",
                cmcd_version=2,
                body=body,
            )
        )
    else:
        monkeypatch.setattr(svcconfig, "load_config", lambda _: stored)
        monkeypatch.setattr(fastly_api, "account_has_rate_limiting", lambda *_: None)

        def fake_run(_function, _service_id, _token, mutate, **_kwargs):
            mutate(stored)
            yield from ()
            return SimpleNamespace(error=None, activated_version=2, changes_applied={})

        monkeypatch.setattr(cli, "run_with_events", fake_run)
        list(
            fastly_api.update_logging_endpoint(
                {"logging_service_id": "srv_test", "log_fields": update, "cmcd_enabled": True}, "fake"
            )
        )
    fields = stored["log_fields"]
    assert {"edge_score", "cmcd_sid"} <= {f["name"] for f in fields["custom_fields"]}
    assert "rid" in fastly_api.lf.resolve_enabled_fields(fields)
    assert fields["format_hash"] == fastly_api.lf.format_hash(fields)


def test_query_rules_survive_feature_state_round_trip():
    cfg = {
        "service_id": "srv_test",
        "log_period": 60,
        "log_fields": {"groups": ["A"], "pii_query_params": {"private": "scrub"}},
    }
    state = FeatureState.from_config(cfg)
    restored = FeatureState.from_config(state.to_dict())
    assert generate_log_format(restored) == generate_log_format(state)
    assert 'querystring.filter(req.url, "private")' in generate_log_format(restored)


def test_unsafe_stored_query_name_fails_closed():
    cfg = {
        "service_id": "srv_test",
        "log_period": 60,
        "log_fields": {"groups": ["A"], "pii_query_params": {'bad"name': "scrub"}},
    }
    with pytest.raises(ValueError, match="Unsafe query param name"):
        generate_log_format(FeatureState.from_config(cfg))


@pytest.mark.parametrize(
    "rules",
    [{"private": "scrubb"}, {"private": None}, {"private": 1}, {"private": []}, [], "scrub", False, None],
)
def test_unsafe_rules_fail_preflight_and_reconciliation(monkeypatch, rules):
    monkeypatch.setattr(fastly_api.shutil, "which", lambda _: None)
    log_fields = {"groups": ["A"], "pii_query_params": rules}
    assert fastly_api.validate_log_format(log_fields)
    with pytest.raises(ValueError, match="pii_query_params"):
        generate_log_format(
            FeatureState.from_config({"service_id": "srv_test", "log_period": 60, "log_fields": log_fields})
        )


@pytest.mark.parametrize(
    ("incoming", "expected"),
    [
        ({"groups": ["A", "B"]}, {"private": "scrub"}),
        ({"groups": ["A", "B"], "pii_query_params": {}}, {}),
    ],
)
def test_reprovision_preserves_existing_query_rules(monkeypatch, incoming, expected):
    stored = {"log_fields": {"groups": ["A"], "pii_query_params": {"private": "scrub"}}}
    monkeypatch.setattr(svcconfig, "config_lock", lambda _: nullcontext())

    def mutate(_, callback):
        callback(stored)
        return stored

    monkeypatch.setattr(svcconfig, "mutate_config", mutate)
    orchestrator.write_service_config({"logging_service_id": "srv_test", "log_fields": incoming})
    assert stored["log_fields"]["pii_query_params"] == expected


def test_cli_dry_run_preserves_existing_query_rules(monkeypatch, capsys):
    cfg = {"log_fields": {"groups": ["A"], "pii_query_params": {"private": "scrub"}}}
    monkeypatch.setattr(cli, "_resolve_cli_service_and_token", lambda *_args, **_kwargs: ("srv_test", cfg, None))
    args = SimpleNamespace(
        preset="standard", enable_group=None, disable_group=None, enable_field=None, disable_field=None, dry_run=True
    )
    cli.handle_update_logs(args)
    assert 'querystring.filter(req.url, "private")' in capsys.readouterr().out


def test_direct_logging_update_preserves_existing_query_rules(monkeypatch):
    stored = {"log_fields": {"groups": ["A"], "pii_query_params": {"private": "scrub"}}}
    monkeypatch.setattr(svcconfig, "load_config", lambda _: stored)
    monkeypatch.setattr(fastly_api, "account_has_rate_limiting", lambda *_: None)

    def fake_run(_function, _service_id, _token, update, **_kwargs):
        update(stored)
        yield from ()
        return SimpleNamespace(error=None, activated_version=2, changes_applied={})

    monkeypatch.setattr(cli, "run_with_events", fake_run)
    list(
        fastly_api.update_logging_endpoint({"logging_service_id": "srv_test", "log_fields": {"groups": ["A"]}}, "fake")
    )
    assert stored["log_fields"]["pii_query_params"] == {"private": "scrub"}


@pytest.mark.parametrize("incoming", [None, {}, {"groups": ["A"]}])
def test_reprovision_preflight_checks_inherited_rules_before_effects(monkeypatch, block_provision_mutations, incoming):
    stored = {"log_fields": {"pii_query_params": {"private": "scrubb"}}}
    monkeypatch.setattr(svcconfig, "load_config", lambda _: {"log_fields": {"pii_query_params": {}}})
    monkeypatch.setattr(svcconfig, "snapshot_config", lambda _: json.dumps(stored))
    monkeypatch.setattr(fastly_api.shutil, "which", lambda _: None)
    events = list(
        orchestrator.provision({"admin_token": "fake", "logging_service_id": "srv_test", "log_fields": incoming})
    )
    assert any(event.get("type") == "status" and "pii_query_params" in event.get("message", "") for event in events)
    assert events[-1]["type"] == "error"
    assert block_provision_mutations == []


def test_reprovision_preflight_validates_effective_inherited_rules(monkeypatch, block_provision_mutations):
    rules = {"private": "scrub"}
    stored = {"log_fields": {"groups": ["A"], "pii_query_params": rules}}
    monkeypatch.setattr(svcconfig, "load_config", lambda _: stored)
    monkeypatch.setattr(svcconfig, "snapshot_config", lambda _: json.dumps(stored))
    validated = []

    def stop_after_validation(log_fields):
        validated.append(dict(log_fields))
        return ["stop after inspecting effective preflight config"]

    monkeypatch.setattr(orchestrator, "validate_log_format", stop_after_validation)
    events = list(
        orchestrator.provision(
            {"admin_token": "fake", "logging_service_id": "srv_test", "log_fields": {"groups": ["A", "B"]}}
        )
    )
    assert validated[0]["pii_query_params"] == rules
    assert validated[0]["groups"] == ["A", "B"]
    assert events[-1]["type"] == "error"
    assert block_provision_mutations == []


def test_blocked_effect_cannot_be_swallowed_as_provisioning_rollback(monkeypatch, forbid_network):
    monkeypatch.setattr(svcconfig, "snapshot_config", lambda _: None)
    monkeypatch.setattr(svcconfig, "load_config", lambda _: None)
    monkeypatch.setattr(orchestrator, "validate_log_format", lambda _: [])
    with pytest.raises(ForbiddenBoundary, match="unexpected I/O"):
        list(orchestrator.provision({"admin_token": "fake", "logging_service_id": "srv_test"}))


@pytest.mark.parametrize("rules", [{}, {"replacement": "scrub"}])
def test_direct_logging_update_keeps_intentional_rule_replacement(monkeypatch, rules):
    stored = {"log_fields": {"groups": ["A"], "pii_query_params": {"private": "scrub"}}}
    monkeypatch.setattr(svcconfig, "load_config", lambda _: stored)
    monkeypatch.setattr(fastly_api, "account_has_rate_limiting", lambda *_: None)

    def fake_run(_function, _service_id, _token, update, **_kwargs):
        update(stored)
        yield from ()
        return SimpleNamespace(error=None, activated_version=2, changes_applied={})

    monkeypatch.setattr(cli, "run_with_events", fake_run)
    list(
        fastly_api.update_logging_endpoint(
            {"logging_service_id": "srv_test", "log_fields": {"groups": ["A"], "pii_query_params": rules}}, "fake"
        )
    )
    assert stored["log_fields"]["pii_query_params"] == rules


def test_invalid_rules_fail_even_when_url_logging_is_disabled():
    log_fields = {
        "groups": ["A"],
        "field_overrides": {"url": False},
        "pii_query_params": {"private": "scrubb"},
    }
    assert fastly_api.validate_log_format(log_fields)
    with pytest.raises(ValueError, match="pii_query_params"):
        generate_log_format(
            FeatureState.from_config({"service_id": "srv_test", "log_period": 60, "log_fields": log_fields})
        )


def test_reprovision_explicit_clear_overrides_invalid_snapshot(monkeypatch, block_provision_mutations):
    stored = {"log_fields": {"groups": ["A"], "pii_query_params": {"private": "scrubb"}}}
    monkeypatch.setattr(svcconfig, "snapshot_config", lambda _: json.dumps(stored))
    monkeypatch.setattr(svcconfig, "load_config", lambda _: stored)
    events = list(
        orchestrator.provision(
            {
                "admin_token": "fake",
                "logging_service_id": "srv_test",
                "log_fields": {"groups": ["A"], "pii_query_params": {}},
            }
        )
    )
    assert any(event.get("message") == "✅ Pre-flight: Log format OK." for event in events)
    assert block_provision_mutations == ["role"]
    assert events[-1]["type"] == "error"


@pytest.mark.parametrize("new_rules", [{"new": "scrub"}, {}])
@pytest.mark.parametrize("preset", ["standard", None])
def test_cli_live_update_preserves_concurrent_query_rule_change(monkeypatch, new_rules, preset):
    snapshot = {"service_id": "srv_test", "log_fields": {"groups": ["A"], "pii_query_params": {"old": "scrub"}}}
    stored = {"service_id": "srv_test", "log_fields": {"groups": ["A"], "pii_query_params": new_rules}}
    monkeypatch.setattr(cli, "_resolve_cli_service_and_token", lambda *_args, **_kwargs: ("srv_test", snapshot, ""))
    monkeypatch.setattr(svcconfig, "load_config", lambda _: stored)

    def fake_run(_function, _service_id, _token, update, **_kwargs):
        update(stored)
        yield from ()
        return SimpleNamespace(error=None, activated_version=2, changes_applied={})

    monkeypatch.setattr(cli, "run_with_events", fake_run)
    monkeypatch.setattr(fastly_api, "account_has_rate_limiting", lambda *_: None)
    args = SimpleNamespace(
        preset=preset,
        enable_group=None,
        disable_group=None,
        enable_field=None,
        disable_field=None,
        dry_run=False,
        token="fake",
        endpoint_name=None,
        sample_rate=None,
        edge_only=None,
        period=None,
    )
    cli.handle_update_logs(args)
    assert stored["log_fields"]["pii_query_params"] == new_rules
    assert stored["log_fields"]["format_hash"] == fastly_api.lf.format_hash(stored["log_fields"])
    assert stored["log_fields"]["format_updated_at"]


def test_catalog_sync_extracts_pii_generator_dependencies(monkeypatch):
    root = Path(__file__).resolve().parents[3]
    script = runpy.run_path(str(root / "compute/cloud/tools/generator_fixtures.py"))
    sync = script["sync_catalog_and_templates"]
    definitions = script["definitions"]
    monkeypatch.setitem(sys.modules, "backend.core.log_fields", sys.modules["backend.core.log_fields"])

    class ExtractionVerified(BaseException):
        pass

    def inspect_extraction(path, names, namespace):
        assert path == root / "backend/core/vcl_generator.py"
        definitions(path, names, namespace)
        generate = namespace["generate_log_format"]
        raw = generate({"groups": ["A"], "pii_query_params": {"private": "scrub", "account": "scrub"}})
        assert 'querystring.filter(req.url, "private" + querystring.filtersep() + "account")' in raw
        with pytest.raises(ValueError, match="pii_query_params"):
            generate({"groups": ["A"], "pii_query_params": {"private": "scrubb"}})
        raise ExtractionVerified

    monkeypatch.setitem(sync.__globals__, "definitions", inspect_extraction)
    with pytest.raises(ExtractionVerified):
        sync(check=True)
