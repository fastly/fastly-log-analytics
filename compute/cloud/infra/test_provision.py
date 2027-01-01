"""Synthetic boundary tests; these responses are not recorded API evidence."""

import base64
import hashlib
import io
import json
import logging
import os
import re
import shutil
import subprocess
import sys
import tarfile
import uuid
from pathlib import Path
from typing import Any

import httpx
import provision
import pytest


def test_plan_is_deterministic_isolated_and_contains_no_credentials() -> None:
    first = provision.resource_plan("team-a")
    second = provision.resource_plan("team-a")
    assert (
        first["services"]
        == second["services"]
        == {
            "compute": "team-a",
            "worker": "team-a-worker",
            "front": "team-a-front",
        }
    )
    assert (
        first["stores"]
        == second["stores"]
        == {
            "secret": "team-a_secrets",
            "config": "team-a_config",
            "kv": "team-a_state",
        }
    )
    assert (
        first["links"]
        == second["links"]
        == {
            "secret": "fla_secrets",
            "config": "fla_config",
            "kv": "fla_state",
        }
    )
    assert re.fullmatch(r"^fla-[0-9a-f]{24}\.global\.ssl\.fastly\.net$", first["domains"]["front"])
    assert first["public_base_url"] == "https://" + first["domains"]["front"].replace(
        ".global.ssl.fastly.net", ".freetls.fastly.net"
    )
    assert first["domains"]["front"] != second["domains"]["front"]
    assert first["domains"]["compute"] != second["domains"]["compute"]
    assert first["domains"]["worker"] != second["domains"]["worker"]
    assert first["domains"]["compute"] != first["domains"]["worker"]
    assert set(first["secret_keys"]) == {
        "session_key",
        "front_key",
        "cdn_key",
        "worker_secret",
        "admin_setup_hash",
        "fastly_token",
    }
    assert "secret_values" not in json.dumps(first)
    assert first != provision.resource_plan("team-b")


@pytest.mark.parametrize("name", ["", "../fla", "Team", "a_b", "-fla", "fla\nx"])
def test_unsafe_install_names_are_rejected(name: str) -> None:
    with pytest.raises(ValueError, match="name"):
        provision.resource_plan(name)


@pytest.mark.parametrize(
    "host",
    ["127.0.0.1", "::1", "http://origin.example", "origin.example/path", "x\nY:z"],
)
def test_backend_rejects_non_domain_origins(host: str) -> None:
    with pytest.raises(ValueError, match="domain"):
        provision.backend("fla", host)


def test_static_tls_backend_has_matching_hostnames() -> None:
    assert provision.backend("fla_tick", "team-a.edgecompute.app", shield=True) == {
        "name": "fla_tick",
        "address": "team-a.edgecompute.app",
        "override_host": "team-a.edgecompute.app",
        "ssl_sni_hostname": "team-a.edgecompute.app",
        "ssl_cert_hostname": "team-a.edgecompute.app",
        "use_ssl": "1",
        "ssl_check_cert": "1",
        "port": "443",
        "prefer_ipv6": "0",
        "connect_timeout": "5000",
        "first_byte_timeout": "60000",
        "between_bytes_timeout": "60000",
        "shield": "iad-va-us",
    }


def test_storage_backends_use_the_shared_front_peer_and_fixed_regional_hosts() -> None:
    plan = provision.resource_plan("team-a")
    for role in ("compute", "worker"):
        backends = {item["name"]: item for item in plan["backends"][role]}
        assert backends["api_fastly"]["address"] == "api.fastly.com"
        assert backends["rt_fastly"]["address"] == "rt.fastly.com"
        assert backends["fla_front"]["address"] == provision.public_host_for_domain(plan["domains"]["front"])
        assert backends["fos_eu_central_1"]["address"] == ("eu-central-1.object.fastlystorage.app")
        for name, item in backends.items():
            assert item["connect_timeout"] == "5000"
            assert item["between_bytes_timeout"] == "60000"
            expected_ttfb = "12000" if name.startswith("fos_") else "60000"
            assert item["first_byte_timeout"] == expected_ttfb, f"{role}/{name}"
        assert all(
            item["address"] == item["override_host"] == item["ssl_cert_hostname"] == item["ssl_sni_hostname"]
            for item in backends.values()
        )


def test_front_app_and_tick_backends_are_shielded() -> None:
    front = {item["name"]: item for item in provision.resource_plan("team-a")["backends"]["front"]}
    assert front["fla"]["shield"] == "iad-va-us"
    assert front["fla_tick"]["shield"] == "iad-va-us"
    assert "shield" not in front["fla_clock"]
    assert "shield" not in front["fla_flush_clock"]


def test_front_has_separate_tick_and_flush_clocks_routed_to_the_shielded_tick_backend() -> None:
    plan = provision.resource_plan("team-a")
    front = {item["name"]: item for item in plan["backends"]["front"]}
    assert (plan["healthcheck"]["name"], plan["healthcheck"]["path"]) == (
        "fla_clock",
        "/_tick",
    )
    flush = plan["flush_healthcheck"]
    assert (flush["name"], flush["path"]) == ("fla_flush", "/_flush")
    assert {k: v for k, v in flush.items() if k not in ("name", "path")} == {
        k: v for k, v in plan["healthcheck"].items() if k not in ("name", "path")
    }
    assert front["fla_flush_clock"]["healthcheck"] == "fla_flush"
    assert front["fla_flush_clock"]["request_condition"] == "fla_clock_never"
    assert provision.TICK_CONDITION == ('req.url.path == "/_tick" || req.url.path == "/_flush"')
    assert '"/_flush"' in provision.APP_CONDITION


def test_shield_safe_vcl_contracts_falco_cannot_inject() -> None:
    # Falco hardcodes fastly.ff.visits_this_service, fastly_info.state, and req.restarts.
    vcl = (Path(__file__).parents[1] / "vcl/front/main.vcl").read_text()
    recv = vcl[: vcl.index("sub vcl_hash")]
    assert re.search(
        r"# Edge and shield cache across seconds for the sleep TTL Compute returns in x-fla-tick-ttl\.\s+"
        r"set req\.url = req\.url\.path;",
        recv,
    )
    assert re.search(
        r"if \(req\.restarts == 0\) \{\s+"
        r"set req\.enable_segmented_caching = true;\s+"
        r"set segmented_caching\.block_size = 20971520;\s+"
        r"\} else \{\s+"
        r"set req\.enable_segmented_caching = false;\s+\}",
        recv,
    )
    assert "if (req.restarts > 0 || " in recv
    fetch = vcl[vcl.index("sub vcl_fetch") : vcl.index("sub vcl_deliver")]
    assert re.search(
        r"if \(beresp\.status != 200 && beresp\.status != 206 && beresp\.status != 304 && "
        r"beresp\.status != 416 && beresp\.status != 503 && beresp\.status != 504\) \{\s+"
        r'error 628 "Bad Gateway";',
        fetch,
    )
    assert re.search(
        r"if \(fastly\.ff\.visits_this_service == 0\) \{\s+"
        r"unset beresp\.http\.x-fla-tick-ttl;\s+\}",
        fetch,
    )
    deliver = vcl[vcl.index("sub vcl_deliver") : vcl.index("sub vcl_error")]
    assert re.search(
        r"#RATELIMIT_END\s+if \(fastly\.ff\.visits_this_service == 0\) \{\s+"
        r"unset resp\.http\.x-fla-auth-fail;",
        deliver,
    )
    assert (
        'set resp.http.x-fla-fos-cache = if(fastly_info.state ~ "^HIT" '
        '&& fastly_info.state !~ "(SYNTH|PASS)", "HIT", "MISS");'
    ) in deliver
    # Fastly VCL decodes %XX inside "..." before regex compilation (falco does not).
    bad_percent_regex = re.findall(r'~\s*"[^"]*%[0-9a-fA-F]{2}[^"]*"', vcl)
    assert not bad_percent_regex, f'Use {{"..."}} for percent-encoded VCL regexes: {bad_percent_regex}'
    assert re.search(
        r"fastly\.ff\.visits_this_service == 0 &&\s+"
        r"\(req\.method == \"GET\" \|\| req\.method == \"HEAD\"\) &&\s+"
        r"req\.restarts < 1 &&\s+"
        r"resp\.status >= 500 && resp\.status < 600 &&\s+"
        r"resp\.status != 503 && resp\.status != 504\s+"
        r"\) \{\s+return\(restart\);",
        deliver,
    )
    error = vcl[vcl.index("sub vcl_error") :]
    assert re.search(
        r"fastly\.ff\.visits_this_service == 0 &&\s+"
        r"req\.http\.x-fla-fos-service &&\s+"
        r"\(req\.method == \"GET\" \|\| req\.method == \"HEAD\"\) &&\s+"
        r"req\.restarts < 1 &&\s+"
        r"\(obj\.status == 628 \|\| \(obj\.status >= 500 && obj\.status < 600 && obj\.status != 503 && obj\.status != 504\)\)\s+"
        r"\) \{\s+return\(restart\);",
        error,
    )


def test_existing_install_storage_backends_are_added_without_replacing_others() -> None:
    class BackendsAPI:
        def __init__(self) -> None:
            self.items: list[dict[str, Any]] = [{"name": "customer", "address": "customer.example"}]
            self.puts: list[str] = []

        def request(self, method, path, payload=None, *, form=False):
            if method == "GET":
                assert path == "/service/app/version/3/backend"
                return list(self.items)
            if method == "PUT":
                self.puts.append(path)
                for idx, item in enumerate(self.items):
                    if path == f"/service/app/version/3/backend/{item['name']}":
                        self.items[idx] = payload
                        return payload
                raise AssertionError(f"unexpected PUT {path}")
            assert path == "/service/app/version/3/backend"
            assert method == "POST"
            self.items.append(payload)
            return payload

    api = BackendsAPI()
    provision.prepare_storage_backends(api, "/service/app/version/3", "front.example")
    assert api.items[0] == {"name": "customer", "address": "customer.example"}
    assert any(item["name"] == "rt_fastly" and item["address"] == "rt.fastly.com" for item in api.items)
    assert len(api.items) == 12
    assert all(
        item["first_byte_timeout"] == ("12000" if item["name"].startswith("fos_") else "60000")
        for item in api.items[1:]
    )
    fos_item = next(item for item in api.items if item["name"] == "fos_us_east_1")
    fos_item["first_byte_timeout"] = 60000
    provision.prepare_storage_backends(api, "/service/app/version/3", "front.example")
    assert api.puts == ["/service/app/version/3/backend/fos_us_east_1"]
    assert fos_item["first_byte_timeout"] == 60000
    assert next(item for item in api.items if item["name"] == "fos_us_east_1")["first_byte_timeout"] == "12000"
    api.puts.clear()
    provision.prepare_storage_backends(api, "/service/app/version/3", "front.example")
    assert api.puts == []
    assert len(api.items) == 12
    api.items[1]["address"] = "different.example"
    with pytest.raises(ValueError, match="backend"):
        provision.prepare_storage_backends(api, "/service/app/version/3", "front.example")


def test_setup_code_only_persists_hash_and_generated_keys_are_independent(
    monkeypatch,
) -> None:
    monkeypatch.setattr(provision.time, "time", lambda: 1_799_999_999.875)
    values = provision.initial_secrets("api-token")
    assert set(values) == {
        "session_key",
        "front_key",
        "cdn_key",
        "worker_secret",
        "admin_setup_hash",
        "fastly_token",
    }
    assert json.loads(values["admin_setup_hash"])["expires_at"] == 0
    assert values["fastly_token"] == "api-token"
    keys = [values[key] for key in ("session_key", "front_key", "cdn_key", "worker_secret")]
    assert len(set(keys)) == 4
    assert all(len(key) >= 43 for key in keys)


def test_initial_secrets_requires_api_token() -> None:
    with pytest.raises(ValueError, match="Fastly API token"):
        provision.initial_secrets("")


def test_no_erl_render_strips_all_marked_declarations_and_calls() -> None:
    vcl = provision.load_vcl(rate_limiting=False)
    assert "#RATELIMIT" not in vcl
    assert "ratelimit." not in vcl
    assert "ratecounter " not in vcl
    assert "penaltybox " not in vcl
    assert 'set req.http.x-fla-front-rl = "0";' in vcl
    assert "unset resp.http.x-fla-auth-fail;" in vcl
    assert 'table.lookup(fla_front_auth, "front_key", "")' in vcl


def test_no_erl_render_rejects_source_without_rate_limit_flag() -> None:
    with pytest.raises(ValueError, match="rate-limit flag"):
        provision.load_vcl(False, source="sub vcl_recv {\n}\n")


class SyntheticAPI:
    def __init__(self) -> None:
        self.calls: list[tuple[str, str, object, bool]] = []

    def request(self, method: str, path: str, payload: object = None, *, form: bool = False) -> object:
        self.calls.append((method, path, payload, form))
        if path.endswith("/version"):
            return [{"number": 2, "active": True}, {"number": 3, "active": False}]
        if path.endswith("/generated_vcl"):
            return {"content": "pragma optional_param ratelimit_opt_in true;"}
        raise AssertionError(f"Unexpected synthetic API request: {method} {path}")


def test_erl_detection_reads_active_generated_vcl_only() -> None:
    api = SyntheticAPI()
    assert provision.account_has_rate_limiting(api, "front-id") is True
    assert [call[:2] for call in api.calls] == [
        ("GET", "/service/front-id/version"),
        ("GET", "/service/front-id/version/2/generated_vcl"),
    ]


def test_erl_detection_distinguishes_unavailable_from_unknown() -> None:
    class NoERL(SyntheticAPI):
        def request(self, method, path, payload=None, *, form=False):
            if path.endswith("/generated_vcl"):
                return {"content": "pragma optional_param ratelimit_opt_in false;"}
            return super().request(method, path, payload, form=form)

    class Unavailable(SyntheticAPI):
        def request(self, *args, **kwargs):
            raise provision.APIError("Fastly GET /service/front-id/version returned 403")

    assert provision.account_has_rate_limiting(NoERL(), "front-id") is False
    assert provision.account_has_rate_limiting(Unavailable(), "front-id") is None


def test_api_errors_never_echo_response_bodies_or_tokens(monkeypatch, caplog) -> None:
    def denied(request: httpx.Request) -> httpx.Response:
        assert request.headers.get("Fastly-Key") == "sensitive-deploy-token"
        return httpx.Response(400, content=b"sensitive-deploy-token")

    monkeypatch.setattr(provision, "HTTP_TRANSPORT", httpx.MockTransport(denied))
    api = provision.FastlyAPI("sensitive-deploy-token")
    with pytest.raises(provision.APIError) as failure:
        api.request("POST", "/service", {"name": "test"}, form=True)
    assert str(failure.value) == "Fastly POST /service returned 400"
    assert "sensitive" not in repr(api)
    assert "sensitive" not in caplog.text
    event = json.loads(caplog.records[-1].message)
    assert event["status"] == 400
    assert event["duration_ms"] >= 0


def test_secret_api_uses_base64_json_without_a_subprocess(monkeypatch) -> None:
    captured: list[httpx.Request] = []

    def accepted(request: httpx.Request) -> httpx.Response:
        captured.append(request)
        return httpx.Response(200, content=b'{"name":"front_key"}')

    monkeypatch.setattr(provision, "HTTP_TRANSPORT", httpx.MockTransport(accepted))
    provision.put_secret(provision.FastlyAPI("deploy-token"), "store-id", "front_key", "abc")
    request = captured[0]
    assert request.method == "PUT"
    assert str(request.url).endswith("/resources/stores/secret/store-id/secrets")
    assert json.loads(request.content) == {
        "name": "front_key",
        "secret": base64.b64encode(b"abc").decode(),
    }


def test_default_cli_dry_run_needs_no_token_and_performs_no_writes() -> None:
    result = subprocess.run(
        [
            sys.executable,
            str(Path(provision.__file__)),
            "bootstrap",
            "--name",
            "dry-test",
        ],
        text=True,
        capture_output=True,
        check=True,
        env={"PATH": "", "HOME": str(Path.cwd())},
    )
    assert json.loads(result.stdout)["services"]["front"] == "dry-test-front"
    assert result.stderr == ""


def test_admin_reset_replaces_hash_without_seeding_or_resetting_other_keys(
    monkeypatch,
) -> None:
    monkeypatch.setattr(provision.time, "time", lambda: 1_799_999_999.875)

    class SecretAPI:
        def __init__(self):
            self.writes = []

        def request(self, method, path, payload=None, *, form=False):
            self.writes.append((method, path, payload))
            return {}

    api = SecretAPI()
    previous_code = provision.admin_reset(api, "store-id")
    previous_value = api.writes[0][2]["secret"]
    api.writes.clear()
    code = provision.admin_reset(api, "store-id")
    assert code != previous_code
    assert api.writes[0][2]["secret"] != previous_value
    value = base64.b64decode(api.writes[0][2]["secret"]).decode()
    assert json.loads(value) == {
        "sha256": hashlib.sha256(code.encode()).hexdigest(),
        "expires_at": 1_800_000_899,
    }
    assert code not in value
    assert api.writes == [
        (
            "PUT",
            "/resources/stores/secret/store-id/secrets",
            {
                "name": "admin_setup_hash",
                "secret": base64.b64encode(value.encode()).decode(),
            },
        )
    ]


@pytest.mark.parametrize("command", ["admin-reset", "admin-setup-code"])
def test_cli_prints_setup_code_once_with_expiry_and_replacement_guidance(
    command, inventory_path, monkeypatch, capsys
) -> None:
    api = SyntheticBootstrapAPI()
    monkeypatch.setattr(provision, "FastlyAPI", lambda token: api)
    monkeypatch.setenv("FASTLY_API_TOKEN", "synthetic-deploy-token")
    monkeypatch.delenv("FLA_APP_TOKEN", raising=False)

    def unexpected_prompt(message):
        pytest.fail("No additional app credential should be requested")

    monkeypatch.setattr(provision.getpass, "getpass", unexpected_prompt)
    assert provision.main([command, "--apply", "--secret-store-id", "store-id"]) == 0
    output = capsys.readouterr()
    prefix = "One-time admin setup code (shown only once; only its hash is stored): "
    code = output.out.split(prefix)[1].splitlines()[0]
    assert output.out.count(code) == 1
    assert "15 minutes" in output.out
    assert "invalidates" in output.out
    assert "previous" in output.out
    assert "synthetic-deploy-token" not in output.out + output.err
    secret = next(
        payload["secret"]
        for _, _, payload, _ in api.calls
        if isinstance(payload, dict) and payload.get("name") == "admin_setup_hash"
    )
    assert json.loads(base64.b64decode(secret))["sha256"] == hashlib.sha256(code.encode()).hexdigest()


def test_bootstrap_prints_no_setup_code_and_stores_an_expired_placeholder(inventory_path, monkeypatch, capsys) -> None:
    api = SyntheticBootstrapAPI()
    monkeypatch.setattr(provision, "FastlyAPI", lambda token: api)
    monkeypatch.setenv("FASTLY_API_TOKEN", "synthetic-deploy-token")
    args = ["bootstrap", "--apply", "--inventory", str(inventory_path), "--no-erl"]
    assert provision.main(args) == 0
    assert "setup code" not in capsys.readouterr().out
    secret = next(
        payload["secret"]
        for _, _, payload, _ in api.calls
        if isinstance(payload, dict) and payload.get("name") == "admin_setup_hash"
    )
    assert json.loads(base64.b64decode(secret))["expires_at"] == 0


@pytest.mark.parametrize("legacy_app_token", [None, "synthetic-deploy-token"])
def test_bootstrap_prompts_only_for_the_deploy_token(inventory_path, monkeypatch, capsys, legacy_app_token) -> None:
    api = SyntheticBootstrapAPI()
    monkeypatch.delenv("FASTLY_API_TOKEN", raising=False)
    if legacy_app_token is None:
        monkeypatch.delenv("FLA_APP_TOKEN", raising=False)
    else:
        monkeypatch.setenv("FLA_APP_TOKEN", legacy_app_token)
    prompts = []
    credentials = {
        "Local deploy token: ": "synthetic-deploy-token",
    }

    def prompt(message):
        prompts.append(message)
        return credentials[message]

    def connect(token):
        assert token == "synthetic-deploy-token"
        return api

    monkeypatch.setattr(provision.getpass, "getpass", prompt)
    monkeypatch.setattr(provision, "FastlyAPI", connect)
    assert provision.main(["bootstrap", "--apply", "--inventory", str(inventory_path), "--no-erl"]) == 0
    assert prompts == ["Local deploy token: "]
    writes = {
        fields["name"]: base64.b64decode(fields["secret"]).decode()
        for method, path, fields, _ in api.calls
        if method == "PUT" and path.endswith("/secrets")
    }
    assert set(writes) == set(provision.resource_plan()["secret_keys"])
    assert writes["fastly_token"] == "synthetic-deploy-token"
    assert not any(method == "DELETE" for method, *_ in api.calls)
    output = capsys.readouterr()
    for token in credentials.values():
        assert token not in output.out + output.err + inventory_path.read_text()


def test_deploy_token_falls_back_to_the_products_fastly_api_key(monkeypatch) -> None:
    monkeypatch.delenv("FASTLY_API_TOKEN", raising=False)
    monkeypatch.setenv("FASTLY_API_KEY", "synthetic-product-key")
    monkeypatch.setattr(provision.getpass, "getpass", lambda _: pytest.fail("prompted despite FASTLY_API_KEY"))
    assert provision._credential("FASTLY_API_TOKEN", "Local deploy token: ") == "synthetic-product-key"
    monkeypatch.setenv("FASTLY_API_TOKEN", "synthetic-deploy-token")
    assert provision._credential("FASTLY_API_TOKEN", "Local deploy token: ") == "synthetic-deploy-token"


def test_load_dotenv_skips_repo_dotenv_under_pytest_and_loads_explicit_file(tmp_path: Path, monkeypatch) -> None:
    monkeypatch.delenv("FASTLY_API_TOKEN", raising=False)
    monkeypatch.delenv("FASTLY_API_KEY", raising=False)
    monkeypatch.delenv("TEST_FLA_DOTENV_KEY", raising=False)
    monkeypatch.setenv("TEST_FLA_PRESET", "already-set")

    provision._load_dotenv()
    assert "FASTLY_API_KEY" not in os.environ

    custom_env = tmp_path / "custom.env"
    custom_env.write_text(
        '# comment\nexport TEST_FLA_DOTENV_KEY="explicit-val"\nTEST_FLA_PRESET=overwritten\n',
        encoding="utf-8",
    )
    provision._load_dotenv(custom_env)
    assert os.environ["TEST_FLA_DOTENV_KEY"] == "explicit-val"
    assert os.environ["TEST_FLA_PRESET"] == "already-set"


def test_admin_reset_securely_prompts_without_environment_token(monkeypatch, capsys) -> None:
    api = SyntheticBootstrapAPI()
    monkeypatch.delenv("FASTLY_API_TOKEN", raising=False)
    prompts = []

    def prompt(message):
        prompts.append(message)
        return "synthetic-prompt-token"

    def connect(token):
        assert token == "synthetic-prompt-token"
        return api

    monkeypatch.setattr(provision.getpass, "getpass", prompt)
    monkeypatch.setattr(provision, "FastlyAPI", connect)
    assert provision.main(["admin-reset", "--secret-store-id", "store-id", "--apply"]) == 0
    assert prompts == ["Local deploy token: "]
    output = capsys.readouterr()
    assert "synthetic-prompt-token" not in output.out + output.err


def test_failed_admin_reset_does_not_print_a_code(monkeypatch, capsys) -> None:
    class FailedAPI:
        def request(self, *args, **kwargs):
            raise provision.APIError("Fastly PUT secrets returned 403")

    monkeypatch.setattr(provision, "FastlyAPI", lambda token: FailedAPI())
    monkeypatch.setenv("FASTLY_API_TOKEN", "synthetic-deploy-token")
    assert provision.main(["admin-reset", "--secret-store-id", "store-id", "--apply"]) == 1
    output = capsys.readouterr()
    assert output.out == ""
    assert "403" in output.err


@pytest.fixture
def reset_http(monkeypatch):
    state: dict[str, object] = {"calls": [], "fail_method": None}
    monkeypatch.setenv("FASTLY_API_TOKEN", "synthetic-token-never-real")
    monkeypatch.setattr(provision.secrets, "token_urlsafe", lambda size: "synthetic-setup-code")

    def respond(request: httpx.Request) -> httpx.Response:
        calls = state["calls"]
        assert isinstance(calls, list)
        calls.append(request)
        if request.method == state["fail_method"]:
            return httpx.Response(403, content=b"synthetic-token-never-real")
        if request.method == "GET":
            assert str(request.url) == ("https://api.fastly.com/resources/stores/secret")
            return httpx.Response(200, json=[{"id": "test-store", "name": "fla_secrets"}])
        assert request.method == "PUT"
        assert str(request.url).endswith("/secret/test-store/secrets")
        return httpx.Response(200, json={})

    state["respond"] = respond
    monkeypatch.setattr(provision, "HTTP_TRANSPORT", httpx.MockTransport(respond))
    return state


@pytest.mark.parametrize("command", ["admin-reset", "admin-setup-code"])
def test_setup_code_guidance_does_not_claim_edge_readiness_or_extend_expiry(
    reset_http, monkeypatch, capsys, command
) -> None:
    clock = [1_800_000_000]
    monkeypatch.setattr(provision.time, "time", lambda: clock[0])
    respond = reset_http["respond"]

    def delayed_write(request: httpx.Request) -> httpx.Response:
        response = respond(request)
        if request.method == "PUT":
            clock[0] += 75
        return response

    def unexpected_sleep(seconds):
        pytest.fail("Code rotation must not sleep or poll for readiness")

    monkeypatch.setattr(provision, "HTTP_TRANSPORT", httpx.MockTransport(delayed_write))
    monkeypatch.setattr(provision.time, "sleep", unexpected_sleep)
    assert provision.main([command, "--apply"]) == 0
    output = capsys.readouterr()
    assert "about a minute or longer" in output.out
    assert "API write success does not confirm edge readiness" in output.out
    assert "Wait before retrying" in output.out
    assert "repeated submissions or regenerating codes" in output.out
    assert "Open /share-login" in output.out
    assert "Expires 15 minutes after generation" in output.out
    assert output.out.count("synthetic-setup-code") == 1
    assert output.err == ""
    assert [request.method for request in reset_http["calls"]] == ["GET", "PUT"]
    payload = json.loads(reset_http["calls"][1].content)
    stored = json.loads(base64.b64decode(payload["secret"]))
    assert stored["expires_at"] == 1_800_000_900


@pytest.mark.parametrize(
    "command,verbose,expected_events",
    [
        ("admin-reset", False, 0),
        ("admin-reset", True, 2),
        ("admin-setup-code", False, 2),
    ],
)
def test_reset_http_diagnostics_are_opt_in_only_for_admin_reset(
    reset_http, command, verbose, expected_events, caplog, capsys
) -> None:
    args = [command, "--apply"] + (["--verbose"] if verbose else [])
    with caplog.at_level(logging.INFO, logger=provision.LOG.name):
        assert provision.main(args) == 0
    events = [json.loads(record.message) for record in caplog.records]
    assert len(events) == expected_events
    assert all(event["status"] == 200 for event in events)
    assert all(event["event"] == "fastly.api" for event in events)
    assert len(reset_http["calls"]) == 2
    output = capsys.readouterr()
    assert output.out.count("synthetic-setup-code") == 1
    assert "synthetic-token-never-real" not in output.out + output.err + caplog.text


@pytest.mark.parametrize("tty", [False, True])
@pytest.mark.parametrize("no_color", [None, "1", ""])
def test_admin_reset_output_colors_only_for_terminal_without_no_color(
    reset_http, monkeypatch, capsys, tty, no_color
) -> None:
    monkeypatch.setattr(provision.sys.stdout, "isatty", lambda: tty)
    if no_color is None:
        monkeypatch.delenv("NO_COLOR", raising=False)
    else:
        monkeypatch.setenv("NO_COLOR", no_color)
    assert provision.main(["admin-reset", "--apply"]) == 0
    output = capsys.readouterr()
    assert ("\x1b[" in output.out) == (tty and no_color is None)
    assert re.sub(r"\x1b\[[0-9;]*m", "", output.out) == (
        "One-time admin setup code (shown only once; only its hash is stored): synthetic-setup-code\n"
        "Open /share-login and enter it under First-time setup or admin reset "
        "('Initial setup code (first-time admin)').\n"
        "Expires 15 minutes after generation. Generating a replacement invalidates the previous code.\n"
        "New codes may take about a minute or longer to reach the app. "
        "API write success does not confirm edge readiness.\n"
        "Wait before retrying; avoid repeated submissions or regenerating codes.\n"
    )
    assert output.err == ""


@pytest.mark.parametrize("fail_method", ["GET", "PUT"])
def test_quiet_reset_keeps_http_failures_visible_and_restores_other_command_logging(
    reset_http, fail_method, caplog, capsys
) -> None:
    reset_http["fail_method"] = fail_method
    with caplog.at_level(logging.INFO, logger=provision.LOG.name):
        assert provision.main(["admin-reset", "--apply"]) == 1
        output = capsys.readouterr()
        assert output.out == ""
        assert f"Error: Fastly {fail_method}" in output.err
        assert "403" in output.err
        errors = [json.loads(record.message) for record in caplog.records if record.levelno >= logging.ERROR]
        assert len(errors) == 1
        assert errors[0]["status"] == 403
        assert "synthetic-token-never-real" not in output.err + caplog.text
        caplog.clear()
        reset_http["fail_method"] = None
        assert provision.main(["admin-setup-code", "--apply"]) == 0
        assert len(caplog.records) == 2


@pytest.fixture
def make_project():
    root = Path(__file__).parent / f".test-make-{uuid.uuid4()} with spaces"
    try:
        (root / "compute" / "cloud" / "infra").mkdir(parents=True)
        yield root
    finally:
        shutil.rmtree(root)


@pytest.mark.parametrize("directory", [".", "compute/cloud"])
@pytest.mark.parametrize("name", [None, "team-a"])
@pytest.mark.parametrize("verbose", [False, True])
@pytest.mark.parametrize(
    "dotenv_value",
    [None, "synthetic dotenv token with spaces", '$(touch "$FAKE_UV_MARKER")'],
)
def test_make_admin_reset_uses_project_env_without_exposing_credentials(
    make_project, directory, name, dotenv_value, verbose
) -> None:
    source = Path(provision.__file__).resolve().parents[3]
    for relative in ("Makefile", "compute/cloud/Makefile"):
        if (source / relative).exists():
            shutil.copyfile(source / relative, make_project / relative)
    fake_bin = make_project / "bin"
    fake_bin.mkdir()
    fake_uv = fake_bin / "uv"
    fake_uv.write_text(
        f"#!{sys.executable}\n"
        "import json, os, pathlib, sys\n"
        "pathlib.Path(os.environ['FAKE_UV_CAPTURE']).write_text(json.dumps({\n"
        "    'args': sys.argv[1:], 'cwd': os.getcwd(),\n"
        "    'token': os.environ.get('FASTLY_API_TOKEN'),\n"
        "}))\n"
    )
    fake_uv.chmod(0o700)
    capture = make_project / "capture.json"
    marker = make_project / "shell-executed"
    env = {
        key: value
        for key, value in os.environ.items()
        if key not in {"MAKEFLAGS", "MFLAGS", "MAKELEVEL", "FASTLY_API_TOKEN"}
    }
    env.update(
        PATH=str(fake_bin) + os.pathsep + os.environ["PATH"],
        FAKE_UV_CAPTURE=str(capture),
        FAKE_UV_MARKER=str(marker),
    )
    expected_token = None
    if dotenv_value is not None:
        (make_project / ".env").write_text(f"FASTLY_API_TOKEN={dotenv_value}\n")
    if name is not None:
        expected_token = "synthetic-environment-token"
        env["FASTLY_API_TOKEN"] = expected_token
    args = ["make", "admin-reset"]
    if name is not None:
        args.append(f"NAME={name}")
    if verbose:
        args.append("VERBOSE=1")
    result = subprocess.run(
        args,
        cwd=make_project / directory,
        env=env,
        text=True,
        capture_output=True,
        check=False,
    )
    assert not marker.exists(), "Make executed dotenv content as a shell command"
    assert result.returncode == 0, result.stdout + result.stderr
    dotenv_args = ["--env-file", str(make_project / ".env")] if dotenv_value is not None else []
    assert json.loads(capture.read_text()) == {
        "args": [
            "run",
            *dotenv_args,
            "infra/provision.py",
            "admin-reset",
            "--name",
            name or "fla",
            "--apply",
            *(["--verbose"] if verbose else []),
        ],
        "cwd": str(make_project / "compute" / "cloud"),
        "token": expected_token,
    }
    assert result.stdout == ""
    assert result.stderr == ""
    if expected_token:
        assert expected_token not in result.stdout + result.stderr
    if dotenv_value is not None:
        assert dotenv_value not in result.stdout + result.stderr
        assert (make_project / ".env").read_text() == (f"FASTLY_API_TOKEN={dotenv_value}\n")
    assert not list((make_project / "compute" / "cloud" / "infra").iterdir())


def test_root_make_without_target_only_prints_help(make_project, monkeypatch) -> None:
    source = Path(provision.__file__).resolve().parents[3]
    for relative in ("Makefile", "compute/cloud/Makefile"):
        shutil.copyfile(source / relative, make_project / relative)
    fake_bin = make_project / "bin"
    fake_bin.mkdir()
    marker = make_project / "uv-was-invoked"
    fake_uv = fake_bin / "uv"
    fake_uv.write_text(f"#!{sys.executable}\nfrom pathlib import Path\nPath({str(marker)!r}).touch()\n")
    fake_uv.chmod(0o700)
    monkeypatch.setenv("PATH", str(fake_bin) + os.pathsep + os.environ["PATH"])
    for key in ("MAKEFLAGS", "MFLAGS", "MAKELEVEL"):
        monkeypatch.delenv(key, raising=False)
    result = subprocess.run(
        ["make", "--no-print-directory"],
        cwd=make_project,
        text=True,
        capture_output=True,
        check=False,
    )
    assert result.returncode == 0, result.stdout + result.stderr
    assert not marker.exists(), "Bare make invoked a credential-changing command"
    assert "make admin-reset" in result.stdout
    assert "NAME" in result.stdout
    assert result.stderr == ""


@pytest.fixture
def inventory_path():
    path = Path(__file__).parent / f".test-{uuid.uuid4()}.local.json"
    try:
        yield path
    finally:
        path.unlink(missing_ok=True)


class SyntheticBootstrapAPI:
    """Deliberately synthetic write responses; no recorded-API claim."""

    def __init__(self) -> None:
        self.calls: list[tuple[str, str, Any, bool]] = []

    def request(self, method, path, payload=None, *, form=False):
        self.calls.append((method, path, payload, form))
        if method == "GET":
            if path.endswith("/validate"):
                return {"status": "ok"}
            return []
        if path == "/service":
            return {"id": payload["name"] + "-id"}
        if path.startswith("/resources/stores/") and path.count("/") == 3:
            return {"id": payload["name"] + "-id"}
        if path.endswith("/dictionary"):
            return {"id": payload["name"] + "-id"}
        return {}


def test_bootstrap_drafts_wire_isolated_resources_and_never_activate(
    inventory_path,
) -> None:
    api = SyntheticBootstrapAPI()
    inventory = provision.bootstrap(
        api,
        provision.resource_plan("team-a"),
        inventory_path,
        rate_limiting=False,
        api_token="api-token",
    )
    saved = inventory_path.read_text()
    assert json.loads(saved) == inventory
    assert inventory["activated"] is False
    assert inventory["configured"] is True
    assert all(secret not in saved for secret in ("app-token", "api-token", "admin_setup_hash"))
    links = [(path, fields) for method, path, fields, _ in api.calls if method == "POST" and path.endswith("/resource")]
    assert len(links) == 6
    for role in ("team-a", "team-a-worker"):
        assert {
            entry["name"]: entry["resource_id"]
            for path, entry in links
            if path == f"/service/{role}-id/version/1/resource"
        } == {
            "fla_secrets": "team-a_secrets-id",
            "fla_config": "team-a_config-id",
            "fla_state": "team-a_state-id",
        }
    backends = [fields for _, path, fields, _ in api.calls if path.endswith("/backend")]
    assert len(backends) == 30
    assert all(fields["prefer_ipv6"] == "0" for fields in backends)
    tick = next(fields for fields in backends if fields["name"] == "fla_tick")
    assert tick["shield"] == "iad-va-us"
    assert tick["request_condition"] == "fla_tick"
    assert all(
        fields["address"] == fields["override_host"] == fields["ssl_sni_hostname"] == fields["ssl_cert_hostname"]
        for fields in backends
    )
    calls = [(method, path) for method, path, *_ in api.calls]
    assert not any("/activate" in path or "/package" in path for _, path in calls)
    assert not any("object-storage" in path for _, path in calls)
    secret_writes = {
        fields["name"]: base64.b64decode(fields["secret"]).decode()
        for method, path, fields, _ in api.calls
        if method == "PUT" and path.endswith("/secrets")
    }
    front_key = next(fields["item_value"] for method, path, fields, _ in api.calls if path.endswith("/item/front_key"))
    assert front_key == secret_writes["front_key"]
    auth_epoch = next(
        fields["item_value"] for method, path, fields, _ in api.calls if path.endswith("/item/auth_epoch")
    )
    assert auth_epoch == "0"
    assert set(secret_writes) == set(provision.resource_plan()["secret_keys"])
    assert secret_writes["fastly_token"] == "api-token"
    assert not any(method == "DELETE" for method, *_ in api.calls)
    assert json.loads(secret_writes["admin_setup_hash"])["expires_at"] == 0
    assert inventory["dictionaries"]["static_fos"]["name"] == "fla_static_fos"
    static_dict_post = next(
        fields
        for method, path, fields, _ in api.calls
        if method == "POST" and path.endswith("/dictionary") and fields["name"] == "fla_static_fos"
    )
    assert static_dict_post["write_only"] == "true"


def test_bootstrap_failure_retains_nonsecret_inventory_for_cleanup(
    inventory_path,
) -> None:
    class FailedAPI(SyntheticBootstrapAPI):
        def request(self, method, path, payload=None, *, form=False):
            if path.endswith("/secrets"):
                raise provision.APIError("Fastly PUT secrets returned 403")
            return super().request(method, path, payload, form=form)

    with pytest.raises(provision.APIError, match="403"):
        provision.bootstrap(
            FailedAPI(),
            provision.resource_plan("team-a"),
            inventory_path,
            rate_limiting=True,
            api_token="api-token",
        )
    saved = json.loads(inventory_path.read_text())
    assert saved["services"]["front"]["id"] == "team-a-front-id"
    assert saved["dictionaries"]["credentials"]["id"] == "fla_fos_credentials-id"
    assert saved["activated"] is False
    assert "configured" not in saved


def test_existing_install_refuses_adoption_before_any_write(inventory_path) -> None:
    class Existing(SyntheticBootstrapAPI):
        def request(self, method, path, payload=None, *, form=False):
            if path.startswith("/service?"):
                self.calls.append((method, path, payload, form))
                return [{"name": "team-a-worker"}]
            return super().request(method, path, payload, form=form)

    api = Existing()
    with pytest.raises(ValueError, match="refusing adoption"):
        provision.bootstrap(
            api,
            provision.resource_plan("team-a"),
            inventory_path,
            rate_limiting=False,
            api_token="api-token",
        )
    assert all(method == "GET" for method, *_ in api.calls)
    assert not inventory_path.exists()


def test_bootstrap_refuses_existing_inventory_without_api_calls(
    inventory_path,
) -> None:
    original = '{"install_name":"team-a","configured":true}\n'
    inventory_path.write_text(original)
    api = SyntheticBootstrapAPI()
    with pytest.raises(ValueError, match="Inventory already exists"):
        provision.bootstrap(
            api,
            provision.resource_plan("team-a"),
            inventory_path,
            rate_limiting=False,
            api_token="api-token",
        )
    assert api.calls == []
    assert inventory_path.read_text() == original


def test_bootstrap_requires_api_token_before_writes(inventory_path) -> None:
    api = SyntheticBootstrapAPI()
    with pytest.raises(ValueError, match="Fastly API token"):
        provision.bootstrap(
            api,
            provision.resource_plan("team-a"),
            inventory_path,
            rate_limiting=False,
            api_token="",
        )
    assert api.calls == []
    assert not inventory_path.exists()


def test_recorded_get_contracts_drive_rate_limiting_detection() -> None:
    fixtures = Path(__file__).resolve().parents[1] / "tests" / "fixtures" / "fastly-api"
    versions = json.loads((fixtures / "test-service-versions.json").read_text())
    vcl = json.loads((fixtures / "test-service-generated-vcl.json").read_text())
    missing = json.loads((fixtures / "missing-service.json").read_text())
    assert versions["status"] == vcl["status"] == 200
    assert missing["status"] == 404

    class RecordedAPI:
        def request(self, method, path, payload=None, *, form=False):
            assert method == "GET"
            if path.endswith("/generated_vcl"):
                return vcl["response"]
            return versions["response"]

    expected = bool(provision.re.search(r"ratelimit_opt_in\s+true\b", vcl["response"]["content"]))
    assert provision.account_has_rate_limiting(RecordedAPI(), "TEST_SERVICE") is expected


def test_falco_executes_no_erl_variant_and_auth_failure_stripping() -> None:
    path = provision.VCL / "tests-no-erl" / f".main-{uuid.uuid4()}.vcl"
    try:
        path.write_text(
            'table fla_front_auth {\n  "front_key": "test-front-key-not-a-live-secret",\n}\n'
            "table fla_fos_buckets {}\ntable fla_fos_credentials {}\n" + provision.load_vcl(False)
        )
        result = subprocess.run(
            ["falco", "test", "-f", "*.no-erl.vcl", str(path)],
            text=True,
            capture_output=True,
            check=True,
        )
        # falco colours its summary when CI=true, splitting the counts with ANSI codes.
        output = re.sub(r"\x1b\[[0-9;]*m", "", result.stdout + result.stderr)
        assert "2 passed, 0 failed" in output
    finally:
        path.unlink(missing_ok=True)


class SyntheticFrontAPI:
    def __init__(self, *, valid: bool = True, name: str = "team-a-front"):
        self.valid = valid
        self.name = name
        self.calls: list[tuple[str, str, Any, bool]] = []

    def request(self, method, path, payload=None, *, form=False):
        self.calls.append((method, path, payload, form))
        if path == "/service/front-id":
            return {"name": self.name, "type": "vcl"}
        if path == "/service/front-id/version":
            return [{"number": 2, "active": True, "locked": True}]
        if path.endswith("/clone"):
            return {"number": 3}
        if path.endswith("/validate"):
            return {"status": "ok" if self.valid else "error"}
        if path.endswith("/vcl/main"):
            return {}
        if path.endswith("/condition/fla_app") and method == "PUT":
            return {}
        if path.endswith("/condition/fla_tick") and method == "PUT":
            return {}
        if path.endswith("/healthcheck") and method == "GET":
            return [{"name": "fla_clock", "host": "team-a.global.ssl.fastly.net"}]
        if path.endswith("/backend") and method == "GET":
            return [{"name": name} for name in ("fla", "fla_tick", "fla_clock")]
        if method == "POST" and path.endswith(("/healthcheck", "/backend")):
            return {}
        raise AssertionError("Unexpected synthetic front request")


def _front_inventory(path):
    value = {
        "services": {"front": {"id": "front-id", "name": "team-a-front", "version": 2}},
        "rate_limiting": True,
        "activated": True,
        "configured": True,
    }
    path.write_text(json.dumps(value))
    return value


def test_front_update_validates_new_draft_without_activation(inventory_path) -> None:
    _front_inventory(inventory_path)
    api = SyntheticFrontAPI()
    result = provision.prepare_front(api, inventory_path, rate_limiting=False)
    assert result["services"]["front"]["version"] == 3
    assert result["activated"] is False
    assert result["configured"] is True
    uploaded = next(fields for _, path, fields, _ in api.calls if path.endswith("/vcl/main"))
    assert 'set req.http.x-fla-front-rl = "0";' in uploaded["content"]
    assert not any("/activate" in path for _, path, *_ in api.calls)
    assert json.loads(inventory_path.read_text()) == result
    posted = {
        fields["name"]: fields
        for method, path, fields, _ in api.calls
        if method == "POST" and path.startswith("/service/front-id/version/3/")
    }
    assert posted["fla_flush"]["path"] == "/_flush"
    assert posted["fla_flush"]["host"] == "team-a.freetls.fastly.net"
    assert posted["fla_flush_clock"]["healthcheck"] == "fla_flush"
    tick = next(
        fields for method, path, fields, _ in api.calls if method == "PUT" and path.endswith("/condition/fla_tick")
    )
    assert tick["statement"] == provision.TICK_CONDITION


def test_front_update_keeps_an_existing_flush_clock(inventory_path) -> None:
    _front_inventory(inventory_path)
    api = SyntheticFrontAPI()
    original = api.request

    def request(method, path, payload=None, *, form=False):
        if method == "GET" and path.endswith("/healthcheck"):
            api.calls.append((method, path, payload, form))
            return [
                {"name": "fla_clock", "host": "team-a.global.ssl.fastly.net"},
                {"name": "fla_flush", "host": "team-a.global.ssl.fastly.net"},
            ]
        if method == "GET" and path.endswith("/backend"):
            api.calls.append((method, path, payload, form))
            return [{"name": "fla_clock"}, {"name": "fla_flush_clock"}]
        return original(method, path, payload, form=form)

    api.request = request  # type: ignore[method-assign]
    provision.prepare_front(api, inventory_path, rate_limiting=False)
    assert not any(method == "POST" and path.endswith(("/healthcheck", "/backend")) for method, path, *_ in api.calls)


def test_front_validation_failure_retains_unactivated_draft_for_recovery(
    inventory_path,
) -> None:
    _front_inventory(inventory_path)
    with pytest.raises(provision.APIError, match="validation failed"):
        provision.prepare_front(SyntheticFrontAPI(valid=False), inventory_path, rate_limiting=False)
    saved = json.loads(inventory_path.read_text())
    assert saved["services"]["front"]["version"] == 3
    assert saved["configured"] is False
    assert saved["activated"] is False


def test_front_update_refuses_mismatched_inventory_before_writes(
    inventory_path,
) -> None:
    original = _front_inventory(inventory_path)
    api = SyntheticFrontAPI(name="someone-else")
    with pytest.raises(ValueError, match="identity"):
        provision.prepare_front(api, inventory_path, rate_limiting=False)
    assert all(method == "GET" for method, *_ in api.calls)
    assert json.loads(inventory_path.read_text()) == original


def test_flush_clock_requires_the_install_clock() -> None:
    class Draft:
        def request(self, method, path):
            assert method == "GET" and path.endswith("/healthcheck")
            return [{"name": "flp_clock", "host": "other.example"}]

    with pytest.raises(ValueError, match="no fla_clock health check"):
        provision.ensure_flush_clock(Draft(), "/service/front-id/version/3")


@pytest.fixture
def package(monkeypatch):
    directory = Path(__file__).parent / f".package-{uuid.uuid4()}"
    directory.mkdir()
    path = directory / "fla.tar.gz"
    sha = "a" * 40
    wasm = b"\x00asm\x01\x00\x00\x00" + sha.encode()
    with tarfile.open(path, "w:gz") as archive:
        entry = tarfile.TarInfo("bin/fla.wasm")
        entry.size = len(wasm)
        archive.addfile(entry, io.BytesIO(wasm))
    (directory / "provenance.json").write_text(
        json.dumps(
            {
                "build_sha": sha,
                "package_sha256": hashlib.sha256(path.read_bytes()).hexdigest(),
            }
        )
    )

    def git(root, *args):
        if args[0] == "status":
            return ""
        if args[0] == "ls-tree":
            assert args[2:] == ("--", *provision._wasm_deploy.CLOUD_RELEASE_INPUTS)
            return "040000 tree same-app-tree\tcompute"
        if args[0] == "show":
            return (provision.VCL / "main.vcl").read_text() + "\n# frozen-test-source\n"
        raise AssertionError("Unexpected Git boundary request")

    monkeypatch.setattr(provision, "_git", git, raising=False)

    def public_front(request: httpx.Request) -> httpx.Response:
        assert str(request.url) == "https://front.example/version"
        assert request.headers.get("Fastly-Key") is None
        return httpx.Response(200, json={"build_sha": sha})

    monkeypatch.setattr(provision, "HTTP_TRANSPORT", httpx.MockTransport(public_front))
    try:
        yield path
    finally:
        shutil.rmtree(directory)


def test_deploy_provenance_rejects_modified_artifact_before_api_calls(package) -> None:
    package.write_bytes(package.read_bytes() + b"tampered")
    with pytest.raises(ValueError, match="Package"):
        provision.verify_provenance(Path.cwd(), package)


@pytest.mark.parametrize("changed_input", ["compute", "frontend"])
def test_deploy_provenance_rejects_changed_runtime_source(package, monkeypatch, changed_input) -> None:
    def changed(root, *args):
        if args[0] == "status":
            return ""
        assert args[0] == "ls-tree"
        trees = {"compute": "compute-tree", "frontend": "frontend-tree"}
        if args[1] == "HEAD":
            trees[changed_input] = "new-tree"
        return "\n".join(f"040000 tree {tree}\t{path}" for path, tree in trees.items())

    monkeypatch.setattr(provision, "_git", changed)
    with pytest.raises(ValueError, match="source changed"):
        provision.verify_provenance(Path.cwd(), package)


def test_deploy_provenance_rejects_uncommitted_frontend_input(package, monkeypatch) -> None:
    def dirty(root, *args):
        assert args[:4] == ("status", "--porcelain", "--untracked-files=all", "--")
        return " M frontend/app/page.tsx" if "frontend" in args[4:] else ""

    monkeypatch.setattr(provision, "_git", dirty)
    with pytest.raises(ValueError, match="uncommitted inputs; commit compute/, frontend/"):
        provision.verify_provenance(Path.cwd(), package)


def test_deploy_provenance_requires_embedded_built_sha_not_current_head(
    package,
) -> None:
    wasm = b"\x00asm\x01\x00\x00\x00" + b"b" * 40
    with tarfile.open(package, "w:gz") as archive:
        entry = tarfile.TarInfo("bin/fla.wasm")
        entry.size = len(wasm)
        archive.addfile(entry, io.BytesIO(wasm))
    metadata = json.loads((package.parent / "provenance.json").read_text())
    metadata["package_sha256"] = hashlib.sha256(package.read_bytes()).hexdigest()
    (package.parent / "provenance.json").write_text(json.dumps(metadata))
    with pytest.raises(ValueError, match="built SHA"):
        provision.verify_provenance(Path.cwd(), package)


class SyntheticDeployAPI(SyntheticFrontAPI):
    def __init__(self, *, fail_worker: bool = False, drop_activations: int = 0):
        super().__init__()
        self.fail_worker = fail_worker
        self.drop_activations = drop_activations
        self.active: set[str] = set()
        self.uploads: list[tuple[str, int, str]] = []

    def request(self, method, path, payload=None, *, form=False):
        if path in {"/service/compute-id", "/service/worker-id"}:
            self.calls.append((method, path, payload, form))
            return {
                "name": "team-a" if path.endswith("compute-id") else "team-a-worker",
                "type": "wasm",
            }
        if path.endswith("/version"):
            self.calls.append((method, path, payload, form))
            return [{"number": 2, "active": True, "locked": True}]
        if path.endswith("/package") and method == "GET":
            self.calls.append((method, path, payload, form))
            return {"metadata": {"files_hash": "matching-files-hash"}}
        if path.endswith("/backend"):
            self.calls.append((method, path, payload, form))
            return [] if method == "GET" else {}
        if path.endswith("/activate"):
            self.calls.append((method, path, payload, form))
            if self.drop_activations:
                self.drop_activations -= 1
            else:
                self.active.add(path.removesuffix("/activate"))
            return {"status": "ok"}
        if method == "GET" and "/version/" in path and path.count("/") == 4:
            self.calls.append((method, path, payload, form))
            return {"active": path in self.active, "locked": path in self.active}
        if path.endswith(("/purge/fla-html", "/secrets")):
            self.calls.append((method, path, payload, form))
            return {"status": "ok"}
        if path.endswith("/generated_vcl"):
            self.calls.append((method, path, payload, form))
            return {"content": "pragma optional_param ratelimit_opt_in true;"}
        return super().request(method, path, payload, form=form)

    def upload_package(self, service_id, version, path):
        if self.fail_worker and service_id == "worker-id":
            raise provision.APIError("Synthetic package upload failure")
        self.uploads.append((service_id, version, hashlib.sha256(path.read_bytes()).hexdigest()))
        return {}


def _deploy_inventory(path):
    value = _front_inventory(path)
    value["services"]["front"]["domain"] = "front.example"
    value["install_name"] = "team-a"
    value["stores"] = {"secret": {"id": "secret-id"}, "config": {"id": "config-id"}}
    value["services"].update(
        {
            "compute": {"id": "compute-id", "name": "team-a", "version": 2},
            "worker": {"id": "worker-id", "name": "team-a-worker", "version": 2},
        }
    )
    path.write_text(json.dumps(value))


def test_deploy_uploads_identical_artifact_before_paired_activation_and_html_purge(package, inventory_path) -> None:
    _deploy_inventory(inventory_path)
    api = SyntheticDeployAPI()
    result = provision.deploy(api, inventory_path, package, "team-a")
    assert api.uploads == [
        ("compute-id", 3, hashlib.sha256(package.read_bytes()).hexdigest()),
        ("worker-id", 3, hashlib.sha256(package.read_bytes()).hexdigest()),
    ]
    assert [path for _, path, *_ in api.calls if path.endswith("/activate")] == [
        "/service/worker-id/version/3/activate",
        "/service/compute-id/version/3/activate",
        "/service/front-id/version/3/activate",
    ]
    assert api.calls[-1][:2] == ("POST", "/service/front-id/purge/fla-html")
    assert result["build_sha"] == "a" * 40
    assert result["activated"] is True
    front_vcl = next(fields["content"] for _, path, fields, _ in api.calls if path.endswith("/vcl/main"))
    assert "# frozen-test-source" in front_vcl


EARLY_HINTS = {
    "version": 1,
    "routes": {
        "/": [
            "</_next/static/chunks/a.css>; rel=preload; as=style",
            "</_next/static/chunks/b.js>; rel=preload; as=script",
        ],
        "/admin/rum": [
            "</_next/static/chunks/a.css>; rel=preload; as=style",
            "</_next/static/chunks/c.js>; rel=preload; as=script",
            "</duckdb/1.2.3/duckdb-eh.wasm>; rel=prefetch",
        ],
    },
}


def add_early_hints(package: Path, hints: dict = EARLY_HINTS) -> bytes:
    data = json.dumps(hints).encode()
    (package.parent / "early-hints.json").write_bytes(data)
    provenance_path = package.parent / "provenance.json"
    provenance = json.loads(provenance_path.read_text())
    provenance["early_hints_sha256"] = hashlib.sha256(data).hexdigest()
    provenance_path.write_text(json.dumps(provenance))
    return data


def test_early_hints_render_one_link_per_argument_on_normalized_routes() -> None:
    block = provision.early_hints_vcl(EARLY_HINTS)
    early, final = block.split("sub fla_hint_links {")

    assert early.count('set var.fla_hint_route = regsub(req.url.path, "(\\.html|/)$", "");') == 1
    assert (
        '  if (var.fla_hint_route == "/") {\n'
        "    early_hints(\n"
        '      {"link: </_next/static/chunks/a.css>; rel=preload; as=style"},\n'
        '      {"link: </_next/static/chunks/b.js>; rel=preload; as=script"}\n'
        "    );\n"
        '  } else if (var.fla_hint_route == "/admin/rum") {\n'
        "    early_hints(\n"
        '      {"link: </_next/static/chunks/a.css>; rel=preload; as=style"},\n'
        '      {"link: </_next/static/chunks/c.js>; rel=preload; as=script"}\n'
        "    );\n"
    ) in early
    # Chrome ignores prefetch in a 103; it only belongs on the final response.
    assert "rel=prefetch" not in early
    assert "Cookie" not in block
    assert (
        '  } else if (var.fla_hint_route == "/admin/rum") {\n'
        '    set resp.http.Link = {"</_next/static/chunks/a.css>; rel=preload; as=style, '
        "</_next/static/chunks/c.js>; rel=preload; as=script, "
        '</duckdb/1.2.3/duckdb-eh.wasm>; rel=prefetch"};\n'
    ) in final


def test_front_vcl_without_hints_keeps_an_empty_hint_sub() -> None:
    plain = provision.load_vcl(True)
    hinted = provision.load_vcl(True, early_hints=EARLY_HINTS)

    assert "sub fla_early_hints {\n}\n" in plain
    assert "sub fla_hint_links {\n}\n" in plain
    assert "early_hints(" not in plain
    assert provision._EARLY_HINTS_BLOCK.sub("", hinted) == provision._EARLY_HINTS_BLOCK.sub("", plain)
    with pytest.raises(ValueError, match="no early hints block"):
        provision.load_vcl(True, source="sub vcl_recv {\n}\n", early_hints=EARLY_HINTS)


def test_front_vcl_keys_app_shells_by_the_release_build() -> None:
    sha = "0123456789abcdef0123456789abcdef01234567"
    plain = provision.load_vcl(True)
    keyed = provision.load_vcl(True, build_sha=sha)

    assert "sub fla_build_hash {\n}\n" in plain
    assert keyed.count(f'set req.hash += "build:{sha}";') == 1
    assert provision._BUILD_KEY_BLOCK.sub("", keyed) == provision._BUILD_KEY_BLOCK.sub("", plain)
    legacy = "sub vcl_recv {\n}\n"
    assert provision.load_vcl(True, source=legacy, build_sha=sha) == legacy
    for bad in ("A" * 40, "a" * 39, 'a" ; error 600; "'):
        with pytest.raises(ValueError, match="build SHA"):
            provision.load_vcl(True, build_sha=bad)


def test_front_vcl_advertises_http3_on_the_first_tls_hop() -> None:
    recv = provision.load_vcl(False).split("sub vcl_recv {", 1)[1]
    tls_redirect = recv.index('error 801 "Force TLS";')
    first_hop = recv.index("if (req.restarts == 0 && fastly.ff.visits_this_service == 0) {\n    h3.alt_svc();\n")

    assert recv.count("h3.alt_svc();") == 1
    assert tls_redirect < first_hop


SAFE_LINK = "</a.css>; rel=preload; as=style"


@pytest.mark.parametrize(
    "routes",
    [
        {"/api/files": [SAFE_LINK, SAFE_LINK]},
        {'/x") { error 600; } if ("': [SAFE_LINK, SAFE_LINK]},
        {"/dashboard\n": [SAFE_LINK, SAFE_LINK]},
        {"/dashboard": [SAFE_LINK, '</a.js>; rel=preload"}; error 600; {"']},
        {"/dashboard": [SAFE_LINK, "</a.js>\r\nSet-Cookie: x=1"]},
        {"/dashboard": [SAFE_LINK, "<//evil.example/a.js>; rel=preload"]},
        {"/dashboard": [SAFE_LINK]},
        {"/dashboard": [SAFE_LINK, "</a.wasm>; rel=prefetch", "</b.wasm>; rel=prefetch"]},
        {"/dashboard": {"links": [SAFE_LINK, SAFE_LINK]}},
        {"/dashboard": [f"</{'a' * 200}.js>; rel=preload; as=script"] * 20},
    ],
)
def test_early_hints_reject_values_that_could_escape_or_overflow(routes) -> None:
    with pytest.raises(ValueError):
        provision.load_vcl(True, early_hints={"version": 1, "routes": routes})


@pytest.mark.parametrize("rate_limiting", [True, False])
def test_falco_lints_front_with_injected_early_hints(rate_limiting) -> None:
    provision.lint_front(rate_limiting, early_hints=EARLY_HINTS, build_sha="a" * 40)


def test_deploy_provenance_binds_early_hints_to_the_build(package) -> None:
    data = add_early_hints(package)
    verified = provision.verify_provenance(Path.cwd(), package)
    assert verified["early_hints_sha256"] == hashlib.sha256(data).hexdigest()
    assert provision._wasm_deploy.load_early_hints(package, verified) == EARLY_HINTS

    (package.parent / "early-hints.json").write_bytes(data.replace(b"b.js", b"c.js"))
    with pytest.raises(ValueError, match="Early hints changed"):
        provision.verify_provenance(Path.cwd(), package)
    (package.parent / "early-hints.json").unlink()
    with pytest.raises(ValueError, match="Early hints changed"):
        provision.verify_provenance(Path.cwd(), package)


def test_deploy_uploads_front_vcl_with_the_builds_early_hints(package, inventory_path) -> None:
    add_early_hints(package)
    _deploy_inventory(inventory_path)
    api = SyntheticDeployAPI()

    provision.deploy(api, inventory_path, package, "team-a")

    front_vcl = next(fields["content"] for _, path, fields, _ in api.calls if path.endswith("/vcl/main"))
    assert "# frozen-test-source" in front_vcl
    assert '{"link: </_next/static/chunks/b.js>; rel=preload; as=script"}' in front_vcl
    assert f'set req.hash += "build:{"a" * 40}";' in front_vcl


def test_deploy_retries_an_activation_that_returned_200_but_did_not_take(package, inventory_path) -> None:
    _deploy_inventory(inventory_path)
    api = SyntheticDeployAPI(drop_activations=1)
    result = provision.deploy(api, inventory_path, package, "team-a")
    activations = [path for _, path, *_ in api.calls if path.endswith("/activate")]
    assert activations[:2] == ["/service/worker-id/version/3/activate"] * 2
    assert "/service/worker-id/version/3" in api.active
    assert result["activated"] is True


def test_deploy_stops_when_activation_never_takes(package, inventory_path, monkeypatch) -> None:
    monkeypatch.setattr(provision.time, "sleep", lambda _: None)
    _deploy_inventory(inventory_path)
    api = SyntheticDeployAPI(drop_activations=99)
    with pytest.raises(provision.APIError, match="worker-id version 3 is not active"):
        provision.deploy(api, inventory_path, package, "team-a")
    assert json.loads(inventory_path.read_text())["activated"] is False
    assert not any("/compute-id/version/3/activate" in p for _, p, *_ in api.calls)


def test_first_deploy_issues_and_announces_the_only_initial_setup_code(package, inventory_path) -> None:
    _deploy_inventory(inventory_path)
    api = SyntheticDeployAPI()
    announced: list[str] = []
    provision.deploy(api, inventory_path, package, "team-a", announce=announced.append)
    writes = [
        (index, payload)
        for index, (method, path, payload, _) in enumerate(api.calls)
        if method == "PUT" and path == "/resources/stores/secret/secret-id/secrets"
    ]
    assert len(writes) == 1 and len(announced) == 1
    stored = json.loads(base64.b64decode(writes[0][1]["secret"]))
    assert stored["sha256"] == hashlib.sha256(announced[0].encode()).hexdigest()
    last_activation = max(index for index, (_, path, *_) in enumerate(api.calls) if path.endswith("/activate"))
    assert writes[0][0] > last_activation
    assert json.loads(inventory_path.read_text())["admin_code_issued"] is True

    again = SyntheticDeployAPI()
    provision.deploy(again, inventory_path, package, "team-a", announce=announced.append)
    assert len(announced) == 1
    assert not any(path.endswith("/secrets") for _, path, *_ in again.calls)


def test_failed_second_upload_never_activates_or_purges(package, inventory_path) -> None:
    _deploy_inventory(inventory_path)
    api = SyntheticDeployAPI(fail_worker=True)
    with pytest.raises(provision.APIError, match="upload failure"):
        provision.deploy(api, inventory_path, package, "team-a")
    assert not any("/activate" in path or "/purge/" in path for _, path, *_ in api.calls)
    assert json.loads(inventory_path.read_text())["activated"] is False


def test_remote_package_mismatch_stops_before_activation(package, inventory_path) -> None:
    class DifferentPackage(SyntheticDeployAPI):
        def request(self, method, path, payload=None, *, form=False):
            if path == "/service/worker-id/version/3/package":
                return {"metadata": {"files_hash": "different-package-hash"}}
            return super().request(method, path, payload, form=form)

    _deploy_inventory(inventory_path)
    api = DifferentPackage()
    with pytest.raises(provision.APIError, match="package hashes differ"):
        provision.deploy(api, inventory_path, package, "team-a")
    assert not any("/activate" in path for _, path, *_ in api.calls)


def test_package_upload_uses_multipart_binary_without_token_arguments(package, monkeypatch) -> None:
    captured: list[httpx.Request] = []

    def accepted(request: httpx.Request) -> httpx.Response:
        captured.append(request)
        return httpx.Response(200, content=b'{"metadata":{"files_hash":"synthetic-files-hash"}}')

    monkeypatch.setattr(provision, "HTTP_TRANSPORT", httpx.MockTransport(accepted))
    api = provision.FastlyAPI("deploy-token")
    api.upload_package("compute-id", 3, package)
    request = captured[0]
    assert request.method == "PUT"
    assert str(request.url).endswith("/service/compute-id/version/3/package")
    assert request.headers.get("Expect") == "100-continue"
    assert request.headers.get("Content-Type", "").startswith("multipart/form-data; boundary=")
    assert package.read_bytes() in request.content
    assert b"deploy-token" not in request.content
    assert b'name="package"; filename="fla.tar.gz"' in request.content


def test_package_upload_retries_one_transient_transport_failure(package, monkeypatch) -> None:
    requests: list[httpx.Request] = []

    def flaky(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        if len(requests) == 1:
            raise httpx.ConnectError("airport uplink reset", request=request)
        return httpx.Response(200, content=b'{"metadata":{"files_hash":"synthetic-files-hash"}}')

    monkeypatch.setattr(provision, "HTTP_TRANSPORT", httpx.MockTransport(flaky))
    monkeypatch.setattr(provision.time, "sleep", lambda _: None)
    result = provision.FastlyAPI("deploy-token").upload_package("compute-id", 3, package)

    assert result == {"metadata": {"files_hash": "synthetic-files-hash"}}
    assert len(requests) == 2
    assert requests[0].content == requests[1].content


def test_read_request_retries_one_transient_transport_failure(monkeypatch) -> None:
    requests: list[httpx.Request] = []

    def flaky(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        if len(requests) == 1:
            raise httpx.ConnectError("uplink reset before response", request=request)
        return httpx.Response(200, json={"id": "compute-id"})

    monkeypatch.setattr(provision, "HTTP_TRANSPORT", httpx.MockTransport(flaky))
    monkeypatch.setattr(provision.time, "sleep", lambda _: None)

    result = provision.FastlyAPI("deploy-token").request("GET", "/service/compute-id")

    assert result == {"id": "compute-id"}
    assert len(requests) == 2


def test_validate_request_retries_transient_5xx_and_stops_after_three_failures(monkeypatch) -> None:
    attempts = 0

    def flaky_validate(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        if attempts == 1:
            return httpx.Response(502, json={"msg": "bad gateway"})
        return httpx.Response(200, json={"status": "ok"})

    monkeypatch.setattr(provision, "HTTP_TRANSPORT", httpx.MockTransport(flaky_validate))
    monkeypatch.setattr(provision.time, "sleep", lambda _: None)

    result = provision.FastlyAPI("deploy-token").request("GET", "/service/front-id/version/4/validate")
    assert result == {"status": "ok"}
    assert attempts == 2

    fail_attempts = 0

    def failing_validate(request: httpx.Request) -> httpx.Response:
        nonlocal fail_attempts
        fail_attempts += 1
        return httpx.Response(500, json={"msg": "internal error"})

    monkeypatch.setattr(provision, "HTTP_TRANSPORT", httpx.MockTransport(failing_validate))

    with pytest.raises(provision.APIError, match="returned 500") as exc_info:
        provision.FastlyAPI("deploy-token").request("GET", "/service/front-id/version/4/validate")
    assert exc_info.value.status == 500
    assert fail_attempts == 3


def test_package_upload_stops_after_three_transport_failures(package, monkeypatch) -> None:
    attempts = 0

    def unavailable(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        raise httpx.ReadTimeout("airport uplink stalled", request=request)

    monkeypatch.setattr(provision, "HTTP_TRANSPORT", httpx.MockTransport(unavailable))
    monkeypatch.setattr(provision.time, "sleep", lambda _: None)

    with pytest.raises(provision.APIError, match="/version/3/package failed"):
        provision.FastlyAPI("deploy-token").upload_package("compute-id", 3, package)
    assert attempts == 3


def test_package_upload_does_not_retry_malformed_json(package, monkeypatch, caplog) -> None:
    attempts = 0

    def malformed(request: httpx.Request) -> httpx.Response:
        nonlocal attempts
        attempts += 1
        return httpx.Response(200, content=b'{"metadata":')

    monkeypatch.setattr(provision, "HTTP_TRANSPORT", httpx.MockTransport(malformed))

    with pytest.raises(provision.APIError, match="/version/3/package failed"):
        provision.FastlyAPI("deploy-token").upload_package("compute-id", 3, package)

    assert attempts == 1
    terminal = json.loads(caplog.records[-1].message)
    assert terminal["status"] == 200
    assert terminal["error_type"] == "JSONDecodeError"


def test_package_upload_allows_longer_than_default_api_timeout(package, monkeypatch) -> None:
    timeouts: dict[str, dict[str, float]] = {}

    def accepted(request: httpx.Request) -> httpx.Response:
        timeouts[request.method] = request.extensions["timeout"]
        return httpx.Response(200, content=b'{"metadata":{"files_hash":"synthetic-files-hash"}}')

    monkeypatch.setattr(provision, "HTTP_TRANSPORT", httpx.MockTransport(accepted))
    api = provision.FastlyAPI("deploy-token")
    api.upload_package("compute-id", 3, package)
    api.request("GET", "/service/compute-id")
    assert timeouts["PUT"]["write"] >= 300
    assert timeouts["PUT"]["read"] >= 300
    assert timeouts["GET"]["read"] == 90.0


def test_deploy_waits_for_matching_front_sha_before_purging(package, inventory_path, monkeypatch) -> None:
    probe_calls: list[str] = []
    clock = [0.0]
    monkeypatch.setattr(provision.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(provision.time, "sleep", lambda delay: clock.__setitem__(0, clock[0] + delay))

    def propagating(request: httpx.Request) -> httpx.Response:
        probe_calls.append(str(request.url))
        assert request.headers.get("Fastly-Key") is None
        if len(probe_calls) == 1:
            return httpx.Response(503, text="not propagated")
        return httpx.Response(200, json={"build_sha": ("b" if len(probe_calls) == 2 else "a") * 40})

    class GuardedPurge(SyntheticDeployAPI):
        def request(self, method, path, payload=None, *, form=False):
            if path.endswith("/purge/fla-html"):
                assert len(probe_calls) == 3, "Purge raced first-activation propagation"
            return super().request(method, path, payload, form=form)

    monkeypatch.setattr(provision, "HTTP_TRANSPORT", httpx.MockTransport(propagating))
    _deploy_inventory(inventory_path)
    result = provision.deploy(GuardedPurge(), inventory_path, package, "team-a")
    assert result["html_purged"] is True
    assert probe_calls == ["https://front.example/version"] * 3


def test_front_readiness_timeout_does_not_purge_or_hide_activated_state(package, inventory_path, monkeypatch) -> None:
    clock = [0.0]
    monkeypatch.setattr(provision.time, "monotonic", lambda: clock[0])
    monkeypatch.setattr(provision.time, "sleep", lambda delay: clock.__setitem__(0, clock[0] + delay))

    def unavailable(request: httpx.Request) -> httpx.Response:
        return httpx.Response(503, text="not propagated")

    monkeypatch.setattr(provision, "HTTP_TRANSPORT", httpx.MockTransport(unavailable))
    _deploy_inventory(inventory_path)
    api = SyntheticDeployAPI()
    with pytest.raises(provision.APIError, match="readiness timed out"):
        provision.deploy(api, inventory_path, package, "team-a")
    assert clock[0] == 180
    assert not any("/purge/" in path for _, path, *_ in api.calls)
    saved = json.loads(inventory_path.read_text())
    assert saved["activated"] is True
    assert saved["html_purged"] is False


def test_purge_only_never_uploads_or_activates_services(package, inventory_path) -> None:
    _deploy_inventory(inventory_path)
    inventory = json.loads(inventory_path.read_text())
    inventory.update(activated=True, build_sha="a" * 40, html_purged=False)
    inventory_path.write_text(json.dumps(inventory))
    api = SyntheticDeployAPI()
    result = provision.purge_html(api, inventory_path)
    assert [(method, path) for method, path, *_ in api.calls] == [
        ("GET", "/service/front-id"),
        ("POST", "/service/front-id/purge/fla-html"),
    ]
    assert api.uploads == []
    assert result["html_purged"] is True
    assert json.loads(inventory_path.read_text()) == result


def test_readiness_forbidden_fails_without_retrying_or_purging(package, inventory_path, monkeypatch) -> None:
    def forbidden(request: httpx.Request) -> httpx.Response:
        return httpx.Response(403, text="forbidden")

    def unexpected_sleep(delay):
        pytest.fail("A permanent front authorization error must not be retried")

    monkeypatch.setattr(provision, "HTTP_TRANSPORT", httpx.MockTransport(forbidden))
    monkeypatch.setattr(provision.time, "sleep", unexpected_sleep)
    _deploy_inventory(inventory_path)
    api = SyntheticDeployAPI()
    with pytest.raises(provision.APIError, match="readiness returned 403"):
        provision.deploy(api, inventory_path, package, "team-a")
    assert not any("/purge/" in path for _, path, *_ in api.calls)


def test_render_terraform_delegates_to_shared_terraform_gen() -> None:
    from backend.utils.terraform_gen import generate_cloud_terraform

    files = generate_cloud_terraform(
        {"install_name": "team-a", "fos_region": "us-east-1"},
        "replace-with-fos-access-key",
        "replace-with-fos-secret-key",
    )
    assert "cloud_compute.tf.json" in files
    assert "team-a" in files["cloud_compute.tf.json"]
    assert "fastly_service_vcl" in files["cloud_compute.tf.json"]


def test_bootstrap_seeds_auth_epoch_zero_and_deploy_leaves_epoch_untouched(package, inventory_path) -> None:
    bootstrap_api = SyntheticBootstrapAPI()
    provision.bootstrap(
        bootstrap_api,
        provision.resource_plan("team-a"),
        inventory_path,
        rate_limiting=True,
        api_token="api-token",
    )
    epoch_writes = [
        (method, path, payload, form)
        for method, path, payload, form in bootstrap_api.calls
        if path.endswith("/item/auth_epoch")
    ]
    assert epoch_writes == [
        ("PUT", "/service/team-a-front-id/dictionary/fla_front_auth-id/item/auth_epoch", {"item_value": "0"}, True)
    ]

    _deploy_inventory(inventory_path)
    deploy_api = SyntheticDeployAPI()
    provision.deploy(deploy_api, inventory_path, package, "team-a")
    assert not any(path.endswith("/item/auth_epoch") for _, path, *_ in deploy_api.calls)


class SyntheticRecoverAPI:
    """Synthetic Fastly API supporting surviving stores/services for Mode A relink tests."""

    def __init__(
        self,
        *,
        services: list[dict] | None = None,
        stores: dict[str, list[dict]] | None = None,
        versions: dict[str, list[dict]] | None = None,
        resources: dict[tuple[str, int], list[dict]] | None = None,
        dictionaries: dict[tuple[str, int], list[dict]] | None = None,
        backends: dict[tuple[str, int], list[dict]] | None = None,
        config_items: list[dict] | None = None,
    ) -> None:
        self.calls: list[tuple[str, str, Any, bool]] = []
        self.services = list(services or [])
        self.stores = stores or {}
        self.versions = {k: list(v) for k, v in (versions or {}).items()}
        self.resources = {k: list(v) for k, v in (resources or {}).items()}
        self.dictionaries = {k: list(v) for k, v in (dictionaries or {}).items()}
        self.backends = {k: [dict(item) for item in v] for k, v in (backends or {}).items()}
        self.config_items = list(config_items or [])
        self._created_seq = 0

    def request(self, method, path, payload=None, *, form=False):
        self.calls.append((method, path, payload, form))
        if method == "GET":
            if path.startswith("/service?"):
                return list(self.services) if "page=1&" in path else []
            if path.endswith("/validate"):
                return {"status": "ok"}
            for kind, endpoint in provision._stores.STORE_ENDPOINTS.items():
                if path == endpoint:
                    return {"data": list(self.stores.get(kind, []))}
                if path.startswith(endpoint + "/") and path.endswith("/items"):
                    return list(self.config_items)
                if path.startswith(endpoint + "/"):
                    store_id = path.split("/")[-1]
                    for item in self.stores.get(kind, []):
                        if item["id"] == store_id:
                            return item
                    raise provision.APIError(f"Fastly GET {path} returned 404")
            m = re.fullmatch(r"/service/([^/]+)/version", path)
            if m:
                return list(self.versions.get(m.group(1), [{"number": 1, "active": True}]))
            m = re.fullmatch(r"/service/([^/]+)/version/(\d+)/resource", path)
            if m:
                return list(self.resources.get((m.group(1), int(m.group(2))), []))
            m = re.fullmatch(r"/service/([^/]+)/version/(\d+)/dictionary", path)
            if m:
                return list(self.dictionaries.get((m.group(1), int(m.group(2))), []))
            m = re.fullmatch(r"/service/([^/]+)/version/(\d+)/backend", path)
            if m:
                return [dict(item) for item in self.backends.get((m.group(1), int(m.group(2))), [])]
            m = re.fullmatch(r"/service/([^/]+)/version/(\d+)", path)
            if m:
                number = int(m.group(2))
                found = [v for v in self.versions.get(m.group(1), []) if int(v["number"]) == number]
                return {"number": number, "active": bool(found and found[0].get("active"))}
            if path.endswith("/generated_vcl"):
                return {"content": ""}
            return []
        if method == "PUT":
            m = re.fullmatch(r"/service/([^/]+)/version/(\d+)/clone", path)
            if m:
                sid = m.group(1)
                ver = int(m.group(2))
                # Fastly numbers a clone after the service's newest version, not after its source.
                new_ver = max((int(v["number"]) for v in self.versions.get(sid, [])), default=ver) + 1
                self.versions.setdefault(sid, []).append({"number": new_ver, "active": False})
                self.resources[(sid, new_ver)] = list(self.resources.get((sid, ver), []))
                self.backends[(sid, new_ver)] = [dict(item) for item in self.backends.get((sid, ver), [])]
                return {"number": new_ver}
            m = re.fullmatch(r"/service/([^/]+)/version/(\d+)/activate", path)
            if m:
                for version in self.versions.setdefault(m.group(1), []):
                    version["active"] = int(version["number"]) == int(m.group(2))
                return {"status": "ok"}
            m = re.fullmatch(r"/service/([^/]+)/version/(\d+)/backend/([^/]+)", path)
            if m:
                for item in self.backends.get((m.group(1), int(m.group(2))), []):
                    if item["name"] == m.group(3):
                        item.update(payload)
                        return dict(item)
                raise provision.APIError(f"Fastly PUT {path} returned 404")
            return {}
        if method == "POST":
            if path == "/service":
                self._created_seq += 1
                return {"id": f"{payload['name']}-new-{self._created_seq}"}
            if path.endswith("/dictionary"):
                return {"id": f"{payload['name']}-new-dict"}
            m = re.fullmatch(r"/service/([^/]+)/version/(\d+)/backend", path)
            if m:
                self.backends.setdefault((m.group(1), int(m.group(2))), []).append(dict(payload))
            return {}
        return {}


def _surviving_stores(name: str = "team-a") -> dict[str, list[dict]]:
    return {
        "secret": [{"id": f"{name}-secret-surviving", "name": f"{name}_secrets"}],
        "config": [{"id": f"{name}-config-surviving", "name": f"{name}_config"}],
        "kv": [{"id": f"{name}-kv-surviving", "name": f"{name}_state"}],
    }


@pytest.mark.parametrize(
    "argv",
    [
        ["recover", "--mode", "relink", "--name", "team-a"],
        [
            "recover",
            "--mode",
            "fos",
            "--base-url",
            "https://team-a.freetls.fastly.net",
            "--service-id",
            "svc123",
            "--bucket",
            "my-bucket",
            "--region",
            "us-east-1",
        ],
    ],
)
def test_recover_dry_run_requires_no_credentials_and_makes_no_writes(
    argv: list[str],
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    monkeypatch.delenv("FASTLY_API_TOKEN", raising=False)
    monkeypatch.delenv("FASTLY_API_KEY", raising=False)
    monkeypatch.delenv("FLA_ADMIN_COOKIE", raising=False)
    monkeypatch.setattr(provision.getpass, "getpass", lambda _prompt="": pytest.fail("must not prompt on dry-run"))
    monkeypatch.setattr(
        provision,
        "HTTP_TRANSPORT",
        httpx.MockTransport(lambda _req: pytest.fail("must not make HTTP calls on dry-run")),
    )
    assert provision.main(argv) == 0
    captured = capsys.readouterr()
    assert captured.err == ""
    data = json.loads(captured.out)
    assert data["writes"] is False
    assert "use_fos_keys" not in data


def test_recover_fos_rejects_removed_use_fos_keys_flag(capsys: pytest.CaptureFixture[str]) -> None:
    with pytest.raises(SystemExit) as exc:
        provision.main(
            [
                "recover",
                "--mode",
                "fos",
                "--base-url",
                "https://team-a.freetls.fastly.net",
                "--service-id",
                "svc123",
                "--bucket",
                "my-bucket",
                "--region",
                "us-east-1",
                "--use-fos-keys",
            ]
        )
    assert exc.value.code == 2
    assert "unrecognized arguments: --use-fos-keys" in capsys.readouterr().err


def test_recover_relink_recreates_deleted_compute_and_worker_preserving_front_and_stores(
    inventory_path: Path,
) -> None:
    api = SyntheticRecoverAPI(
        services=[{"id": "front-surviving", "name": "team-a-front", "type": "vcl"}],
        stores=_surviving_stores("team-a"),
        versions={"front-surviving": [{"number": 4, "active": True}]},
        dictionaries={
            ("front-surviving", 4): [
                {"id": "dict-auth-old", "name": "fla_front_auth"},
                {"id": "dict-buckets-old", "name": "fla_fos_buckets"},
                {"id": "dict-creds-old", "name": "fla_fos_credentials"},
            ]
        },
        config_items=[{"item_key": "window_s", "item_value": "300"}],
    )
    result = provision.recover_relink(
        api,
        provision.resource_plan("team-a"),
        inventory_path,
        api_token="sentinel-token-relink",
    )
    assert result["recreated_services"] == ["compute", "worker"]
    assert result["reused_services"] == ["front"]
    assert result["front_keys_rotated"] is False
    inv = result["inventory"]
    assert inv["configured"] is True
    assert inv["activated"] is False
    assert inv["admin_code_issued"] is True
    assert inv["services"]["front"]["id"] == "front-surviving"
    assert inv["dictionaries"]["front_auth"]["id"] == "dict-auth-old"

    created_services = [
        payload["name"] for method, path, payload, _ in api.calls if method == "POST" and path == "/service"
    ]
    assert created_services == ["team-a", "team-a-worker"]

    # Zero secret writes because front survived.
    assert not any(method == "PUT" and path.endswith("/secrets") for method, path, *_ in api.calls)

    # Both recreated services link all 3 surviving stores.
    links = [
        (path, payload) for method, path, payload, _ in api.calls if method == "POST" and path.endswith("/resource")
    ]
    assert len(links) == 6
    assert all(
        entry["resource_id"] in {"team-a-secret-surviving", "team-a-config-surviving", "team-a-kv-surviving"}
        for _, entry in links
    )

    # Config store updated with new service IDs while preserving custom window_s="300".
    config_puts = {
        path.split("/item/")[-1]: payload["item_value"]
        for method, path, payload, _ in api.calls
        if method == "PUT" and "/resources/stores/config/" in path and "/item/" in path
    }
    assert config_puts["fla_service_id"] == inv["services"]["compute"]["id"]
    assert config_puts["worker_service_id"] == inv["services"]["worker"]["id"]
    assert config_puts["front_service_id"] == "front-surviving"
    assert config_puts["front_auth_dictionary_id"] == "dict-auth-old"
    assert "window_s" not in config_puts  # preserved existing custom value

    saved = inventory_path.read_text()
    assert "sentinel-token-relink" not in saved


def test_recover_relink_recreates_deleted_front_and_rotates_front_keys_only(
    inventory_path: Path,
    caplog: pytest.LogCaptureFixture,
) -> None:
    stores = _surviving_stores("team-a")
    full_links = [
        {"id": "l1", "name": "fla_secrets", "resource_id": stores["secret"][0]["id"]},
        {"id": "l2", "name": "fla_config", "resource_id": stores["config"][0]["id"]},
        {"id": "l3", "name": "fla_state", "resource_id": stores["kv"][0]["id"]},
    ]
    api = SyntheticRecoverAPI(
        services=[
            {"id": "compute-surviving", "name": "team-a", "type": "wasm"},
            {"id": "worker-surviving", "name": "team-a-worker", "type": "wasm"},
        ],
        stores=stores,
        versions={
            "compute-surviving": [{"number": 2, "active": True}],
            "worker-surviving": [{"number": 3, "active": True}],
        },
        resources={
            ("compute-surviving", 2): full_links,
            ("worker-surviving", 3): full_links,
        },
    )
    result = provision.recover_relink(
        api,
        provision.resource_plan("team-a"),
        inventory_path,
        api_token="sentinel-front-token",
        rate_limiting=False,
    )
    assert result["recreated_services"] == ["front"]
    assert result["reused_services"] == ["compute", "worker"]
    assert result["front_keys_rotated"] is True
    assert result["inventory"]["dictionaries"]["static_fos"]["name"] == "fla_static_fos"
    assert any(
        method == "POST"
        and path.endswith("/dictionary")
        and payload == {"name": "fla_static_fos", "write_only": "true"}
        for method, path, payload, _ in api.calls
    )

    secret_writes = {
        payload["name"]: base64.b64decode(payload["secret"]).decode()
        for method, path, payload, _ in api.calls
        if method == "PUT" and path.endswith("/secrets")
    }
    assert set(secret_writes) == {"front_key", "cdn_key"}

    dict_writes = {
        path.split("/item/")[-1]: payload["item_value"]
        for method, path, payload, _ in api.calls
        if method == "PUT" and "/dictionary/" in path and "/item/" in path
    }
    assert dict_writes["front_key"] == secret_writes["front_key"]
    assert dict_writes["cdn_key"] == secret_writes["cdn_key"]
    assert dict_writes["auth_epoch"] == "0"

    saved = inventory_path.read_text()
    for secret in ("sentinel-front-token", secret_writes["front_key"], secret_writes["cdn_key"]):
        assert secret not in saved
        assert secret not in caplog.text


def test_recover_relink_repairs_broken_store_links_on_surviving_compute_service(
    inventory_path: Path,
) -> None:
    stores = _surviving_stores("team-a")
    api = SyntheticRecoverAPI(
        services=[
            {"id": "compute-surviving", "name": "team-a", "type": "wasm"},
            {"id": "worker-surviving", "name": "team-a-worker", "type": "wasm"},
            {"id": "front-surviving", "name": "team-a-front", "type": "vcl"},
        ],
        stores=stores,
        versions={
            "compute-surviving": [{"number": 5, "active": True}],
            "worker-surviving": [{"number": 2, "active": True}],
            "front-surviving": [{"number": 3, "active": True}],
        },
        resources={
            ("compute-surviving", 5): [
                {"id": "l1", "name": "fla_secrets", "resource_id": stores["secret"][0]["id"]},
                {"id": "l2", "name": "fla_config", "resource_id": stores["config"][0]["id"]},
                {"id": "other", "name": "flp_state", "resource_id": "other-store"},
                {"id": "wrong", "name": "fla_state", "resource_id": "wrong-store"},
            ],
            ("worker-surviving", 2): [
                {"id": "l1", "name": "fla_secrets", "resource_id": stores["secret"][0]["id"]},
                {"id": "l2", "name": "fla_config", "resource_id": stores["config"][0]["id"]},
                {"id": "l3", "name": "fla_state", "resource_id": stores["kv"][0]["id"]},
            ],
        },
        dictionaries={
            ("front-surviving", 3): [
                {"id": "d1", "name": "fla_front_auth"},
                {"id": "d2", "name": "fla_fos_buckets"},
                {"id": "d3", "name": "fla_fos_credentials"},
            ]
        },
    )
    result = provision.recover_relink(
        api,
        provision.resource_plan("team-a"),
        inventory_path,
        api_token="api-token",
    )
    assert result["inventory"]["services"]["compute"]["version"] == 6
    assert [path for method, path, *_ in api.calls if method == "DELETE"] == [
        "/service/compute-surviving/version/6/resource/wrong"
    ]
    assert any(
        method == "PUT" and path == "/service/compute-surviving/version/5/clone" for method, path, *_ in api.calls
    )
    assert any(
        method == "POST"
        and path == "/service/compute-surviving/version/6/resource"
        and payload == {"name": "fla_state", "resource_id": stores["kv"][0]["id"]}
        for method, path, payload, _ in api.calls
    )


FLA_FRONT_DICTIONARIES = [
    {"id": "dict-auth-old", "name": "fla_front_auth"},
    {"id": "dict-buckets-old", "name": "fla_fos_buckets"},
    {"id": "dict-creds-old", "name": "fla_fos_credentials"},
]


def test_bundled_config_keys_match_the_runtime_config_keys() -> None:
    setup = (Path(provision.__file__).resolve().parents[1] / "src" / "setup.rs").read_text()
    block = re.search(r"pub const CONFIG_KEYS: &\[&str\] = &\[(.*?)\];", setup, re.DOTALL)
    assert block is not None
    assert tuple(re.findall(r'"([^"]+)"', block.group(1))) == provision.BUNDLED_CONFIG_KEYS


def test_recover_relink_keeps_a_surviving_front_and_rewrites_the_stale_config_bundle(inventory_path: Path) -> None:
    stale = json.dumps(
        {
            "fla_service_id": "deleted-compute",
            "worker_service_id": "deleted-worker",
            "worker_host": "deleted-worker.edgecompute.app",
            "compute_host": "deleted.edgecompute.app",
            "window_s": "300",
        }
    )
    api = SyntheticRecoverAPI(
        services=[{"id": "front-surviving", "name": "team-a-front", "type": "vcl"}],
        stores=_surviving_stores("team-a"),
        versions={"front-surviving": [{"number": 4, "active": True}]},
        dictionaries={("front-surviving", 4): FLA_FRONT_DICTIONARIES},
        config_items=[
            {"item_key": "window_s", "item_value": "300"},
            {"item_key": "dev_telemetry", "item_value": "1"},
            {"item_key": "fla_config_bundle", "item_value": stale},
        ],
    )
    result = provision.recover_relink(api, provision.resource_plan("team-a"), inventory_path, api_token="api-token")
    services = result["inventory"]["services"]
    config_puts = [
        (path.rsplit("/", 1)[-1], payload["item_value"])
        for method, path, payload, _ in api.calls
        if method == "PUT" and path.startswith("/resources/stores/config/")
    ]
    key, raw = config_puts[-1]
    assert key == "fla_config_bundle"
    assert [name for name, _ in config_puts].count(key) == 1
    bundle = json.loads(raw)
    assert set(bundle) == set(provision.BUNDLED_CONFIG_KEYS)
    assert bundle["fla_service_id"] == services["compute"]["id"]
    assert bundle["worker_service_id"] == services["worker"]["id"]
    assert bundle["front_service_id"] == "front-surviving"
    assert bundle["compute_host"] == services["compute"]["domain"]
    assert bundle["worker_host"] == services["worker"]["domain"]
    assert bundle["front_auth_dictionary_id"] == "dict-auth-old"
    assert bundle["window_s"] == "300"
    assert "deleted" not in raw


def test_recover_relink_repoints_a_surviving_front_at_a_recreated_compute_host(inventory_path: Path) -> None:
    old, new, front_host = "team-a-deleted.edgecompute.app", "team-a-dr.edgecompute.app", "team-a.global.ssl.fastly.net"
    api = SyntheticRecoverAPI(
        services=[{"id": "front-surviving", "name": "team-a-front", "type": "vcl"}],
        stores=_surviving_stores("team-a"),
        versions={"front-surviving": [{"number": 4, "active": True}]},
        dictionaries={("front-surviving", 4): FLA_FRONT_DICTIONARIES},
        backends={
            ("front-surviving", 4): [
                {**provision.backend("fla", old, shield=True), "request_condition": "fla_app"},
                {**provision.backend("fla_tick", old, shield=True), "request_condition": "fla_tick"},
                {
                    **provision.backend("fla_clock", front_host),
                    "request_condition": "fla_clock_never",
                    "healthcheck": "fla_clock",
                },
            ]
        },
        config_items=[{"item_key": "public_base_url", "item_value": f"https://{front_host}"}],
    )
    result = provision.recover_relink(
        api, provision.resource_plan("team-a", compute_host=new), inventory_path, api_token="api-token"
    )
    assert result["recreated_services"] == ["compute", "worker"]
    assert result["inventory"]["services"]["front"]["version"] == 5
    assert result["reconciled_peer_backends"] == {"front": ["fla", "fla_tick"]}
    assert result["activated_services"] == ["front"]
    fields = provision.PEER_BACKEND_FIELDS
    draft = {item["name"]: {field: item[field] for field in fields} for item in api.backends[("front-surviving", 5)]}
    assert draft == {
        "fla": dict.fromkeys(fields, new),
        "fla_tick": dict.fromkeys(fields, new),
        "fla_clock": dict.fromkeys(fields, front_host),
    }
    assert {item["address"] for item in api.backends[("front-surviving", 4)] if item["name"] != "fla_clock"} == {old}
    puts = [path for method, path, *_ in api.calls if method == "PUT"]
    assert puts.index("/service/front-surviving/version/5/activate") > puts.index(
        "/resources/stores/config/team-a-config-surviving/item/fla_config_bundle"
    )


def test_recover_relink_edits_clones_of_active_versions_and_never_activates_a_leftover_draft(
    inventory_path: Path,
) -> None:
    stores = _surviving_stores("team-a")
    old_front, new_front = "team-a-deleted.global.ssl.fastly.net", "team-a-dr.global.ssl.fastly.net"
    links = [
        {"id": "l1", "name": "fla_secrets", "resource_id": stores["secret"][0]["id"]},
        {"id": "l2", "name": "fla_config", "resource_id": stores["config"][0]["id"]},
        {"id": "l3", "name": "fla_state", "resource_id": stores["kv"][0]["id"]},
    ]
    compute_backends = [
        provision.backend("fla_worker", "team-a-worker.edgecompute.app"),
        provision.backend("fla_front", old_front),
    ]
    worker_backends = [
        provision.backend("fla_compute", "team-a.edgecompute.app"),
        provision.backend("fla_front", old_front),
    ]
    # Each surviving service has an unlocked draft above its active version, e.g. from an aborted deploy upload.
    api = SyntheticRecoverAPI(
        services=[
            {"id": "compute-surviving", "name": "team-a", "type": "wasm"},
            {"id": "worker-surviving", "name": "team-a-worker", "type": "wasm"},
        ],
        stores=stores,
        versions={
            "compute-surviving": [{"number": 2, "active": True}, {"number": 3, "active": False}],
            "worker-surviving": [{"number": 5, "active": True}, {"number": 6, "active": False}],
        },
        resources={
            ("compute-surviving", 2): links,
            ("compute-surviving", 3): links,
            ("worker-surviving", 5): links[:2],
            ("worker-surviving", 6): links,
        },
        backends={
            ("compute-surviving", 2): compute_backends,
            ("compute-surviving", 3): compute_backends,
            ("worker-surviving", 5): worker_backends,
            ("worker-surviving", 6): worker_backends,
        },
        config_items=[
            {"item_key": "compute_host", "item_value": "team-a.edgecompute.app"},
            {"item_key": "worker_host", "item_value": "team-a-worker.edgecompute.app"},
        ],
    )
    result = provision.recover_relink(
        api,
        provision.resource_plan("team-a", public_host=new_front),
        inventory_path,
        api_token="api-token",
        rate_limiting=False,
    )
    services = result["inventory"]["services"]
    assert (services["compute"]["version"], services["worker"]["version"]) == (4, 7)
    assert result["activated_services"] == ["compute", "worker"]
    clones = [path for method, path, *_ in api.calls if method == "PUT" and path.endswith("/clone")]
    assert clones == ["/service/worker-surviving/version/5/clone", "/service/compute-surviving/version/2/clone"]
    assert any(
        method == "POST"
        and path == "/service/worker-surviving/version/7/resource"
        and payload == {"name": "fla_state", "resource_id": stores["kv"][0]["id"]}
        for method, path, payload, _ in api.calls
    )
    assert not [
        (method, path)
        for method, path, *_ in api.calls
        if method != "GET" and re.match(r"/service/(compute-surviving/version/3|worker-surviving/version/6)(/|$)", path)
    ]
    assert {v["number"] for v in api.versions["compute-surviving"] if v["active"]} == {4}
    assert {v["number"] for v in api.versions["worker-surviving"] if v["active"]} == {7}
    for draft in (("compute-surviving", 4), ("worker-surviving", 7)):
        assert {item["name"]: item["address"] for item in api.backends[draft]}["fla_front"] == (
            provision.public_host_for_domain(new_front)
        )


def test_recover_relink_errors_when_store_missing_or_front_needs_erl_choice(
    inventory_path: Path,
) -> None:
    missing_kv_api = SyntheticRecoverAPI(
        stores={
            "secret": [{"id": "s1", "name": "team-a_secrets"}],
            "config": [{"id": "c1", "name": "team-a_config"}],
            "kv": [],
        }
    )
    with pytest.raises(ValueError, match="--kv-store-id"):
        provision.recover_relink(
            missing_kv_api,
            provision.resource_plan("team-a"),
            inventory_path,
            api_token="api-token",
            rate_limiting=False,
        )
    assert not any(method in {"POST", "PUT", "DELETE"} for method, *_ in missing_kv_api.calls)

    missing_front_api = SyntheticRecoverAPI(stores=_surviving_stores("team-a"))
    with pytest.raises(ValueError, match="--no-erl"):
        provision.recover_relink(
            missing_front_api,
            provision.resource_plan("team-a"),
            inventory_path,
            api_token="api-token",
            rate_limiting=None,
        )
    assert not any(method in {"POST", "PUT", "DELETE"} for method, *_ in missing_front_api.calls)


def test_recover_fos_posts_with_origin_json_cookie_and_returns_response(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    caplog: pytest.LogCaptureFixture,
) -> None:
    seen: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(request)
        return httpx.Response(
            200,
            json={
                "ok": True,
                "service_id": "svc123",
                "source": "dr_state",
                "views_restored": 2,
                "catalog_generation": 7,
                "front_synced": True,
            },
        )

    monkeypatch.setattr(provision, "HTTP_TRANSPORT", httpx.MockTransport(handler))
    monkeypatch.setenv("FASTLY_API_TOKEN", "sentinel-fastly-token")
    monkeypatch.setenv("FLA_ADMIN_COOKIE", "fla_session=sentinel-session-cookie")

    rc = provision.main(
        [
            "recover",
            "--mode",
            "fos",
            "--base-url",
            "https://team-a.freetls.fastly.net",
            "--service-id",
            "svc123",
            "--bucket",
            "my-bucket",
            "--region",
            "us-east-1",
            "--prefix",
            "prod/",
            "--apply",
        ]
    )
    assert rc == 0
    assert len(seen) == 1
    req = seen[0]
    assert req.method == "POST"
    assert str(req.url) == "https://team-a.freetls.fastly.net/api/admin/provision/recover"
    assert req.headers["origin"] == "https://team-a.freetls.fastly.net"
    assert req.headers["content-type"].startswith("application/json")
    assert req.headers["cookie"] == "fla_session=sentinel-session-cookie"
    body = json.loads(req.content)
    assert body == {
        "token": "sentinel-fastly-token",
        "service_id": "svc123",
        "fos_bucket": "my-bucket",
        "fos_region": "us-east-1",
        "fos_prefix": "prod/",
    }

    captured = capsys.readouterr()
    assert json.loads(captured.out)["ok"] is True
    for secret in ("sentinel-fastly-token", "sentinel-session-cookie"):
        assert secret not in captured.out
        assert secret not in captured.err
        assert secret not in caplog.text


def test_recover_fos_error_redacts_body_token_and_cookie(
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
    caplog: pytest.LogCaptureFixture,
) -> None:
    def failing(_request: httpx.Request) -> httpx.Response:
        return httpx.Response(
            401,
            text="unauthorized sentinel-fastly-token sentinel-session-cookie",
        )

    monkeypatch.setattr(provision, "HTTP_TRANSPORT", httpx.MockTransport(failing))
    monkeypatch.setenv("FASTLY_API_TOKEN", "sentinel-fastly-token")
    monkeypatch.setenv("FLA_ADMIN_COOKIE", "sentinel-session-cookie")

    rc = provision.main(
        [
            "recover",
            "--mode",
            "fos",
            "--base-url",
            "https://team-a.freetls.fastly.net",
            "--service-id",
            "svc123",
            "--bucket",
            "my-bucket",
            "--region",
            "us-east-1",
            "--apply",
        ]
    )
    assert rc == 1
    captured = capsys.readouterr()
    assert "401" in captured.err
    for secret in ("sentinel-fastly-token", "sentinel-session-cookie"):
        assert secret not in captured.out
        assert secret not in captured.err
        assert secret not in caplog.text


def test_recover_fos_derives_base_url_from_inventory_and_rejects_http_url(
    inventory_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    inventory_path.write_text(json.dumps({"services": {"front": {"domain": "team-inv.global.ssl.fastly.net"}}}))
    rc = provision.main(
        [
            "recover",
            "--mode",
            "fos",
            "--inventory",
            str(inventory_path),
            "--service-id",
            "svc123",
            "--bucket",
            "my-bucket",
            "--region",
            "us-east-1",
        ]
    )
    assert rc == 0
    plan = json.loads(capsys.readouterr().out)
    assert plan["base_url"] == "https://team-inv.freetls.fastly.net"
    assert plan["writes"] is False

    monkeypatch.setattr(
        provision,
        "HTTP_TRANSPORT",
        httpx.MockTransport(lambda _req: pytest.fail("http:// must be rejected before network call")),
    )
    rc_bad = provision.main(
        [
            "recover",
            "--mode",
            "fos",
            "--base-url",
            "http://insecure.example",
            "--service-id",
            "svc123",
            "--bucket",
            "my-bucket",
            "--region",
            "us-east-1",
        ]
    )
    assert rc_bad == 1
    assert "https://" in capsys.readouterr().err


def test_recover_relink_rejects_invalid_store_id_before_network_and_in_dry_run(
    inventory_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    api = SyntheticRecoverAPI(stores=_surviving_stores("team-a"))
    with pytest.raises(ValueError, match="Invalid kv store ID"):
        provision.recover_relink(
            api,
            provision.resource_plan("team-a"),
            inventory_path,
            api_token="api-token",
            kv_store_id="../evil",
            rate_limiting=False,
        )
    assert api.calls == []
    assert not inventory_path.exists()

    rc = provision.main(["recover", "--mode", "relink", "--name", "team-a", "--kv-store-id", "../evil"])
    assert rc == 1
    assert "Invalid kv store ID" in capsys.readouterr().err


def test_recover_relink_missing_front_dictionary_fails_before_any_mutations(
    inventory_path: Path,
) -> None:
    api = SyntheticRecoverAPI(
        stores=_surviving_stores("team-a"),
        services=[{"id": "front-surviving", "name": "team-a-front", "type": "vcl"}],
        versions={"front-surviving": [{"number": 3, "active": True, "locked": True}]},
        dictionaries={
            ("front-surviving", 3): [
                {"id": "d-auth", "name": "fla_front_auth"},
                {"id": "d-buckets", "name": "fla_fos_buckets"},
                {"id": "d-other", "name": "flp_fos_credentials"},
            ]
        },
    )
    with pytest.raises(ValueError, match="fla_fos_credentials"):
        provision.recover_relink(
            api,
            provision.resource_plan("team-a"),
            inventory_path,
            api_token="api-token",
            rate_limiting=False,
        )
    assert not any(method in {"POST", "PUT", "DELETE"} for method, *_ in api.calls)
    assert not inventory_path.exists()


def test_recover_latest_version_and_normalize_origin_edge_cases() -> None:
    class _FakeVersionAPI:
        def request(self, _method: str, _path: str) -> list[dict[str, object]]:
            return [{"number": 7, "active": "0", "locked": "false"}]

    ver, immutable = provision._latest_version(_FakeVersionAPI(), "svc-1")
    assert ver == 7
    assert immutable is False

    for bad_url in (
        "https://@fla.example.com",
        "https://fla.example.com?",
        "https://fla.example.com#",
    ):
        with pytest.raises(ValueError, match="without credentials, query, or fragment"):
            provision._normalize_origin(bad_url)


def test_default_compute_and_worker_domains_are_independent_csprng_opaque() -> None:
    plan_a = provision.resource_plan("acme-prod")
    plan_b = provision.resource_plan("acme-prod")

    front_re = re.compile(r"^fla-[0-9a-f]{24}\.global\.ssl\.fastly\.net$")
    assert front_re.fullmatch(plan_a["domains"]["front"]), f"unexpected front host: {plan_a['domains']['front']}"
    assert front_re.fullmatch(plan_b["domains"]["front"]), f"unexpected front host: {plan_b['domains']['front']}"
    assert "acme" not in plan_a["domains"]["front"]
    assert "prod" not in plan_a["domains"]["front"]
    assert plan_a["domains"]["front"] != plan_b["domains"]["front"]
    assert plan_a["public_base_url"] == "https://" + plan_a["domains"]["front"].replace(
        ".global.ssl.fastly.net", ".freetls.fastly.net"
    )
    assert plan_a["generated_domains"] == {"front": True, "compute": True, "worker": True}

    opaque_re = re.compile(r"^fla-[0-9a-f]{24}\.edgecompute\.app$")
    for role in ("compute", "worker"):
        host_a = plan_a["domains"][role]
        host_b = plan_b["domains"][role]
        assert opaque_re.fullmatch(host_a), f"unexpected {role} host: {host_a}"
        assert opaque_re.fullmatch(host_b), f"unexpected {role} host: {host_b}"
        assert "acme" not in host_a
        assert "prod" not in host_a
        assert host_a != host_b
    assert plan_a["domains"]["compute"] != plan_a["domains"]["worker"]


def test_explicit_host_overrides_are_preserved() -> None:
    plan = provision.resource_plan(
        "team-a",
        public_host="analytics.example.com",
        compute_host="custom-compute.edgecompute.app",
        worker_host="custom-worker.edgecompute.app",
    )
    assert plan["domains"] == {
        "front": "analytics.example.com",
        "compute": "custom-compute.edgecompute.app",
        "worker": "custom-worker.edgecompute.app",
    }
    assert plan["public_base_url"] == "https://analytics.example.com"
    assert plan["generated_domains"] == {"front": False, "compute": False, "worker": False}


def test_explicit_freetls_public_host_registers_global_ssl_service_domain() -> None:
    plan = provision.resource_plan("team-a", public_host="foo.freetls.fastly.net")
    assert plan["domains"]["front"] == "foo.global.ssl.fastly.net"
    assert plan["public_base_url"] == "https://foo.freetls.fastly.net"
    assert plan["generated_domains"]["front"] is False


def test_rebuild_plan_keeps_freetls_public_base_url_for_generated_front_collision() -> None:
    plan = provision.resource_plan("team-a")
    new_front = "fla-" + "a" * 24 + ".global.ssl.fastly.net"
    rebuilt = provision._rebuild_plan_with_domains(
        plan,
        {**plan["domains"], "front": new_front},
        plan["generated_domains"],
    )
    assert rebuilt["domains"]["front"] == new_front
    assert rebuilt["public_base_url"] == "https://fla-" + "a" * 24 + ".freetls.fastly.net"
    assert rebuilt["generated_domains"]["front"] is True


def test_idempotent_reuse_of_persisted_and_legacy_inventory_domains(tmp_path: Path) -> None:
    inv_path = tmp_path / "team-a-resources.local.json"
    inv_path.write_text(
        json.dumps(
            {
                "install_name": "team-a",
                "services": {
                    "front": {"id": "f1", "domain": "team-a.global.ssl.fastly.net"},
                    "compute": {"id": "c1", "domain": "team-a.edgecompute.app"},
                    "worker": {"id": "w1", "domain": "team-a-worker.edgecompute.app"},
                },
            }
        )
    )
    persisted = provision.load_inventory_domains(inv_path)
    plan = provision.resource_plan("team-a", existing_domains=persisted)
    assert plan["domains"] == {
        "front": "team-a.global.ssl.fastly.net",
        "compute": "team-a.edgecompute.app",
        "worker": "team-a-worker.edgecompute.app",
    }
    assert plan["public_base_url"] == "https://team-a.freetls.fastly.net"
    assert plan["generated_domains"] == {"front": False, "compute": False, "worker": False}


def test_bootstrap_retries_409_domain_collision_and_persists_winner(
    inventory_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(provision, "lint_front", lambda _rl: None)
    api = SyntheticBootstrapAPI()
    plan = provision.resource_plan("team-a")
    initial_compute_domain = plan["domains"]["compute"]
    domain_attempts: list[str] = []
    saved_before_post: list[str] = []

    orig_request = api.request

    def colliding_request(method: str, path: str, payload: object = None, *, form: bool = False) -> object:
        if method == "POST" and path.endswith("/version/1/domain"):
            assert isinstance(payload, dict)
            name = payload["name"]
            if name.endswith(".edgecompute.app") and len(domain_attempts) < 2:
                domain_attempts.append(name)
                persisted = json.loads(inventory_path.read_text())
                saved_before_post.append(persisted["services"]["compute"]["domain"])
                raise provision.APIError(f"Fastly POST {path} returned 409", status=409)
        return orig_request(method, path, payload, form=form)

    api.request = colliding_request  # type: ignore[method-assign]
    inv = provision.bootstrap(
        api,
        plan,
        inventory_path,
        rate_limiting=False,
        api_token="api-token",
    )
    assert len(domain_attempts) == 2
    assert saved_before_post == domain_attempts
    winning_compute = inv["services"]["compute"]["domain"]
    assert winning_compute != initial_compute_domain
    assert winning_compute not in domain_attempts
    assert re.fullmatch(r"^fla-[0-9a-f]{24}\.edgecompute\.app$", winning_compute)
    # Front backend & Config Store must reflect the winning domain after 409 rotation.
    front_backend_puts = [
        payload
        for method, path, payload, _form in api.calls
        if method == "POST" and path.endswith("/version/1/backend") and payload.get("name") == "fla"
    ]
    assert front_backend_puts[-1]["address"] == winning_compute
    config_puts = {
        path.rsplit("/", 1)[-1]: payload["item_value"]
        for method, path, payload, _form in api.calls
        if method == "PUT" and "/resources/stores/config/" in path and "/item/" in path
    }
    assert config_puts["compute_host"] == winning_compute


def test_recover_relink_reuses_surviving_legacy_fastly_and_config_domains(
    inventory_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(provision, "lint_front", lambda _rl: None)
    stores = _surviving_stores("team-a")
    api = SyntheticRecoverAPI(
        stores=stores,
        services=[{"id": "front-surviving", "name": "team-a-front", "type": "vcl"}],
        versions={"front-surviving": [{"number": 3, "active": True, "locked": True}]},
        dictionaries={
            ("front-surviving", 3): [
                {"id": "d-auth", "name": "fla_front_auth"},
                {"id": "d-buckets", "name": "fla_fos_buckets"},
                {"id": "d-creds", "name": "fla_fos_credentials"},
            ]
        },
        config_items=[
            {"item_key": "public_base_url", "item_value": "https://team-a.global.ssl.fastly.net"},
            {"item_key": "compute_host", "item_value": "team-a.edgecompute.app"},
            {"item_key": "worker_host", "item_value": "team-a-worker.edgecompute.app"},
        ],
    )
    provision.recover_relink(
        api,
        provision.resource_plan("team-a"),
        inventory_path,
        api_token="api-token",
        rate_limiting=False,
    )
    inv = json.loads(inventory_path.read_text())
    assert inv["services"]["compute"]["domain"] == "team-a.edgecompute.app"
    assert inv["services"]["worker"]["domain"] == "team-a-worker.edgecompute.app"
    assert inv["services"]["front"]["domain"] == "team-a.global.ssl.fastly.net"
    config_puts = {
        path.rsplit("/", 1)[-1]: payload["item_value"]
        for method, path, payload, _form in api.calls
        if method == "PUT" and "/resources/stores/config/" in path and "/item/" in path
    }
    assert config_puts["public_base_url"] == "https://team-a.freetls.fastly.net"


def test_recover_relink_preserves_existing_freetls_public_base_url(
    inventory_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setattr(provision, "lint_front", lambda _rl: None)
    stores = _surviving_stores("team-a")
    inventory_path.write_text(
        json.dumps(
            {
                "install_name": "team-a",
                "services": {
                    "front": {"id": "front-surviving", "domain": "team-a.global.ssl.fastly.net"},
                },
            }
        )
    )
    api = SyntheticRecoverAPI(
        stores=stores,
        services=[{"id": "front-surviving", "name": "team-a-front", "type": "vcl"}],
        versions={"front-surviving": [{"number": 3, "active": True, "locked": True}]},
        dictionaries={
            ("front-surviving", 3): [
                {"id": "d-auth", "name": "fla_front_auth"},
                {"id": "d-buckets", "name": "fla_fos_buckets"},
                {"id": "d-creds", "name": "fla_fos_credentials"},
            ]
        },
        config_items=[
            {"item_key": "public_base_url", "item_value": "https://team-a.freetls.fastly.net"},
            {"item_key": "compute_host", "item_value": "team-a.edgecompute.app"},
            {"item_key": "worker_host", "item_value": "team-a-worker.edgecompute.app"},
        ],
    )
    provision.recover_relink(
        api,
        provision.resource_plan("team-a"),
        inventory_path,
        api_token="api-token",
        rate_limiting=False,
    )
    config_puts = {
        path.rsplit("/", 1)[-1]: payload["item_value"]
        for method, path, payload, _form in api.calls
        if method == "PUT" and "/resources/stores/config/" in path and "/item/" in path
    }
    assert config_puts["public_base_url"] == "https://team-a.freetls.fastly.net"


def test_fastly_api_reuses_persistent_http_client_and_respects_transport_swap(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    t1 = httpx.MockTransport(lambda req: httpx.Response(200, json={"call": req.url.path}))
    t2 = httpx.MockTransport(lambda req: httpx.Response(200, json={"swapped": req.url.path}))
    created_clients: list[httpx.Client] = []
    orig_client_factory = provision._http_client

    def spy_client(*, timeout: float, transport: httpx.BaseTransport | None = None) -> httpx.Client:
        c = orig_client_factory(timeout=timeout, transport=transport)
        created_clients.append(c)
        return c

    monkeypatch.setattr(provision, "_http_client", spy_client)
    monkeypatch.setattr(provision, "HTTP_TRANSPORT", t1)

    with provision.FastlyAPI("tok-1") as api:
        assert api.request("GET", "/service") == {"call": "/service"}
        assert api.request("GET", "/service/s1") == {"call": "/service/s1"}
        assert len(created_clients) == 1
        assert not created_clients[0].is_closed

        # Swapping module-level HTTP_TRANSPORT recycles the client cleanly.
        monkeypatch.setattr(provision, "HTTP_TRANSPORT", t2)
        assert api.request("GET", "/service/s2") == {"swapped": "/service/s2"}
        assert len(created_clients) == 2
        assert created_clients[0].is_closed
        assert not created_clients[1].is_closed

    assert created_clients[1].is_closed


def test_fastly_api_ignores_mock_mode_and_opens_no_db_connection(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import psycopg
    import psycopg_pool

    from backend.core.fastly import client as fastly_client

    monkeypatch.setenv("FASTLY_MOCK_MODE", "1")
    monkeypatch.setenv("FASTLY_API_MOCK", "1")
    monkeypatch.delenv("FLA_PRODUCTION", raising=False)
    assert fastly_client.is_mock_mode() is True

    def forbid_mock(*_args: object, **_kwargs: object) -> object:
        raise AssertionError("CLI FastlyAPI must stay isolated from backend mock mode")

    def forbid_db(*_args: object, **_kwargs: object) -> object:
        raise AssertionError("CLI FastlyAPI must not open a database connection")

    monkeypatch.setattr(fastly_client, "is_mock_mode", forbid_mock)
    monkeypatch.setattr(fastly_client, "mock_response", forbid_mock)
    monkeypatch.setattr(psycopg, "connect", forbid_db)
    monkeypatch.setattr(psycopg_pool.ConnectionPool, "__init__", forbid_db)

    seen: list[tuple[str, str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append((request.method, request.url.path))
        if request.url.path == "/service":
            return httpx.Response(200, json={"id": "real-transport-svc"})
        return httpx.Response(404, json={"msg": "not found"})

    with provision.FastlyAPI("deploy-token", transport=httpx.MockTransport(handler)) as api:
        assert api.request("POST", "/service", {"name": "demo"}, form=True) == {"id": "real-transport-svc"}
        with pytest.raises(provision.APIError, match="returned 404"):
            api.request("GET", "/service/missing")

        monkeypatch.setenv("FLA_PRODUCTION", "1")
        assert api.request("POST", "/service", {"name": "prod"}, form=True) == {"id": "real-transport-svc"}

    assert seen == [
        ("POST", "/service"),
        ("GET", "/service/missing"),
        ("POST", "/service"),
    ]


def test_shared_pure_helpers_reused_from_fastly_client() -> None:
    from backend.core.fastly import client as fastly_client

    assert provision.API_BASE == "https://api.fastly.com"
    assert provision.API_BASE is fastly_client.API_BASE
    assert provision.SHIELD_MAP is fastly_client.SHIELD_MAP
    assert provision.FOS_REGIONS == tuple(fastly_client.SHIELD_MAP.keys())
    assert provision.region_endpoint is fastly_client.region_endpoint
    assert provision.region_endpoint("us-east-1") == "us-east-1.object.fastlystorage.app"
    assert provision.vcl_has_rate_limiting is fastly_client.vcl_has_rate_limiting
    assert provision.vcl_has_rate_limiting("pragma optional_param ratelimit_opt_in true;") is True
    assert provision.vcl_has_rate_limiting("pragma optional_param ratelimit_opt_in false;") is False


def test_wait_for_front_probes_freetls_host_for_global_ssl_domain() -> None:
    sha = "a" * 40
    seen: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(str(request.url))
        return httpx.Response(200, json={"build_sha": sha})

    provision.wait_for_front(
        "team-a.global.ssl.fastly.net",
        sha,
        timeout_s=5,
        interval_s=0.01,
        transport=httpx.MockTransport(handler),
    )
    assert seen == ["https://team-a.freetls.fastly.net/version"]


def _make_static_bundle(tmp_path: Path, build_sha: str) -> tuple[Path, Path, dict[str, Any]]:
    import io
    import tarfile

    archive_path = tmp_path / "static-assets.tar.gz"
    manifest_path = tmp_path / "static-manifest.json"
    asn_raw = b"1\tFastly\n"
    asn_hash = hashlib.sha256(asn_raw).hexdigest()[:16]
    entries = [
        (
            "/_next/static/chunks/app.js",
            "static/immutable/_next/static/chunks/app.js",
            True,
            "application/javascript",
            b"console.log('app');",
            b"gz-app",
            b"br-app",
        ),
        (
            "/duckdb/1.33.1/duckdb-eh.wasm",
            "static/immutable/duckdb/1.33.1/duckdb-eh.wasm",
            True,
            "application/wasm",
            b"\x00asm1234",
            b"gz-wasm",
            b"br-wasm",
        ),
        (
            "/_next/static/chunks/tiny.js",
            "static/immutable/_next/static/chunks/tiny.js",
            True,
            "application/javascript",
            b"1",
            None,
            None,
        ),
        (
            "/geo/asn-names.tsv",
            f"static/hash/{asn_hash}/geo/asn-names.tsv",
            False,
            "text/tab-separated-values; charset=utf-8",
            asn_raw,
            None,
            b"br-tsv",
        ),
    ]
    assets: list[dict[str, Any]] = []
    with tarfile.open(archive_path, "w:gz") as archive:
        for path, key, immutable, content_type, raw, gz, br in entries:
            variants: dict[str, dict[str, Any]] = {}
            for name, obj_key, data, enc in (
                ("identity", key, raw, None),
                ("gzip", f"{key}.gz", gz, "gzip"),
                ("br", f"{key}.br", br, "br"),
            ):
                if data is None:
                    continue
                arcname = f"objects/{obj_key}"
                info = tarfile.TarInfo(arcname)
                info.size = len(data)
                archive.addfile(info, io.BytesIO(data))
                variants[name] = {
                    "key": obj_key,
                    "archive_path": arcname,
                    "size": len(data),
                    "sha256": hashlib.sha256(data).hexdigest(),
                    "content_encoding": enc,
                }
            assets.append(
                {
                    "path": path,
                    "key": key,
                    "immutable": immutable,
                    "content_type": content_type,
                    "variants": variants,
                }
            )
    manifest = {"version": 1, "build_sha": build_sha, "assets": assets}
    manifest_path.write_text(json.dumps(manifest))
    return archive_path, manifest_path, manifest


def test_static_fos_vcl_rendering_validation_and_falco_lint(tmp_path: Path) -> None:
    sha = "d" * 40
    asn_sha = hashlib.sha256(b"1\tFastly\n").hexdigest()
    asn_hash = asn_sha[:16]
    manifest = {
        "assets": [
            {"path": "/_next/static/chunks/app.js", "variants": {"identity": {}, "gzip": {}, "br": {}}},
            {"path": "/_next/static/chunks/tiny.js", "variants": {"identity": {}}},
            {
                "path": "/duckdb/1.33.1/extensions/v1.5.4/wasm_eh/parquet.duckdb_extension.wasm",
                "variants": {"identity": {}, "gzip": {}, "br": {}},
            },
            {
                "path": "/geo/asn-names.tsv",
                "key": f"static/hash/{asn_hash}/geo/asn-names.tsv",
                "variants": {
                    "identity": {"sha256": asn_sha, "key": f"static/hash/{asn_hash}/geo/asn-names.tsv"},
                    "br": {"key": f"static/hash/{asn_hash}/geo/asn-names.tsv.br"},
                },
            },
            {"path": "/_next/static/media/font.woff2", "variants": {"identity": {}}},
        ]
    }
    variants = provision.static_fos_variants_from_manifest(manifest)
    assert variants == {
        "/_next/static/chunks/tiny.js": "",
        "/geo/asn-names.tsv": "br",
    }
    hashes = provision.static_fos_hashes_from_manifest(manifest)
    assert hashes == {"/geo/asn-names.tsv": asn_hash}
    rendered = provision.load_vcl(True, build_sha=sha, static_fos_region="eu-central-1", static_manifest=manifest)
    assert "sub fla_static_fos_rewrite {" in rendered
    assert f'"/geo/asn-names.tsv": "{asn_hash}",' in rendered
    assert "set req.backend = F_fos_eu_central_1;" in rendered
    assert 'set req.http.x-fla-static-backend = "1";' in rendered
    assert '"/_next/static/chunks/tiny.js": "",' in rendered
    assert '"/geo/asn-names.tsv": "br",' in rendered
    assert "!req.http.x-fla-static-fos" in provision.APP_CONDITION
    assert "_next/static/" in provision.APP_CONDITION
    provision.lint_front(True, build_sha=sha, static_fos_region="eu-central-1", static_manifest=manifest)
    provision.lint_front(False, build_sha=sha, static_fos_region="us-east-1", static_manifest=manifest)
    with pytest.raises(ValueError, match="Unsafe static"):
        provision.static_fos_vcl(variants={'/_next/static/a"; error 600; "': ""})
    with pytest.raises(ValueError, match="Unsafe static"):
        provision.static_fos_vcl(variants={"/_next/static/./a.js": ""})
    with pytest.raises(ValueError, match="Invalid static content hash"):
        provision.static_fos_vcl(hashes={"/geo/asn-names.tsv": "not-16-hex"})
    with pytest.raises(ValueError, match="Unsupported static FOS region"):
        provision.static_fos_vcl(region="mars-1")

    # Execute the generated rewrite table under falco test.
    vcl_file = tmp_path / "gen_static.vcl"
    test_file = tmp_path / "gen_static.test.vcl"
    vcl_file.write_text(
        'table fla_front_auth {\n  "front_key": "test-front-key",\n}\n'
        "table fla_fos_buckets {}\n"
        "table fla_fos_credentials {}\n"
        'table fla_static_fos {\n  "bucket": "fos-test-static",\n  "region": "us-east-1",\n'
        '  "ak": "fixture-ak",\n  "sk": "fixture-sk",\n}\n'
        'backend F_fos_us_east_1 {\n  .host = "us-east-1.object.fastlystorage.app";\n  .port = "443";\n}\n'
        + provision.load_vcl(False, build_sha=sha, static_fos_region="us-east-1", static_manifest=manifest)
    )
    test_file.write_text(
        "// @scope: recv\n"
        "sub generated_rewrite_maps_mutable_and_fails_closed {\n"
        '  testing.inject_variable("req.is_ssl", true);\n'
        '  set req.http.Fastly-Orig-Accept-Encoding = "br, gzip";\n'
        '  set req.url = "/geo/asn-names.tsv";\n'
        '  testing.call_subroutine("vcl_recv");\n'
        "  assert.not_error();\n"
        f'  assert.equal(req.url, "/static/hash/{asn_hash}/geo/asn-names.tsv.br");\n'
        '  set req.url = "/geo/unmapped.tsv";\n'
        '  testing.call_subroutine("vcl_recv");\n'
        "  assert.error(623);\n"
        "}\n"
    )
    result = subprocess.run(
        ["falco", "test", "-f", "*.test.vcl", str(vcl_file)],
        text=True,
        capture_output=True,
        check=True,
    )
    output = re.sub(r"\x1b\[[0-9;]*m", "", result.stdout + result.stderr)
    assert "1 passed, 0 failed" in output


class _SyntheticStaticFOSAPI(SyntheticDeployAPI):
    def __init__(self) -> None:
        super().__init__()
        self.access_keys: list[dict[str, Any]] = []
        self.dictionaries: dict[str, dict[str, Any]] = {}
        self.dict_items: dict[str, dict[str, str]] = {}
        self.conditions: dict[str, dict[str, Any]] = {}
        self.front_backends: dict[str, dict[str, Any]] = {
            "fla": {"name": "fla"},
            "fla_tick": {"name": "fla_tick"},
            "fla_clock": {"name": "fla_clock"},
            "fla_flush_clock": {"name": "fla_flush_clock"},
        }
        self.front_versions = [{"number": 2, "active": True, "locked": True}]
        self.config_items: dict[str, str] = {}
        self.key_seq = 0

    def request(self, method, path, payload=None, *, form=False):
        if path == "/service/front-id/version" and method == "GET":
            self.calls.append((method, path, payload, form))
            return list(self.front_versions)
        if path == "/service/front-id/version/2/clone" and method == "PUT":
            self.calls.append((method, path, payload, form))
            draft = {"number": 3, "active": False, "locked": False}
            self.front_versions.append(draft)
            return draft
        if path == "/resources/object-storage/access-keys" and method == "GET":
            self.calls.append((method, path, payload, form))
            return {"data": list(self.access_keys)}
        if path == "/resources/object-storage/access-keys" and method == "POST":
            self.calls.append((method, path, payload, form))
            self.key_seq += 1
            entry = {
                "access_key": f"ak-{self.key_seq}",
                "secret_key": f"sk-{self.key_seq}-secret",
                "description": payload["description"],
                "permission": payload["permission"],
                "buckets": payload.get("buckets"),
            }
            self.access_keys.append(entry)
            return entry
        if path.startswith("/resources/object-storage/access-keys/") and method == "DELETE":
            self.calls.append((method, path, payload, form))
            ak = path.rsplit("/", 1)[-1]
            self.access_keys = [k for k in self.access_keys if k["access_key"] != ak]
            return None
        if path.startswith("/service/front-id/version/") and path.endswith("/dictionary") and method == "GET":
            self.calls.append((method, path, payload, form))
            return list(self.dictionaries.values())
        if path.startswith("/service/front-id/version/") and path.endswith("/dictionary") and method == "POST":
            self.calls.append((method, path, payload, form))
            d_id = f"dict-{payload['name']}"
            entry = {"id": d_id, "name": payload["name"], "write_only": payload.get("write_only") == "true"}
            self.dictionaries[payload["name"]] = entry
            self.dict_items[d_id] = {}
            return entry
        if "/dictionary/" in path and path.endswith("/info") and method == "GET":
            self.calls.append((method, path, payload, form))
            d_id = path.split("/dictionary/")[1].split("/")[0]
            return {"item_count": len(self.dict_items.get(d_id, {}))}
        if "/dictionary/" in path and "/item/" in path and method == "PUT":
            self.calls.append((method, path, payload, form))
            d_id, rest = path.split("/dictionary/")[1].split("/item/")
            self.dict_items.setdefault(d_id, {})[rest] = payload["item_value"]
            return {"item_key": rest}
        if "/dictionary/" in path and path.endswith("/items") and method == "GET":
            self.calls.append((method, path, payload, form))
            return []
        if path.startswith("/service/front-id/version/") and path.endswith("/condition") and method == "GET":
            self.calls.append((method, path, payload, form))
            return list(self.conditions.values())
        if path.startswith("/service/front-id/version/") and path.endswith("/condition") and method == "POST":
            self.calls.append((method, path, payload, form))
            self.conditions[payload["name"]] = dict(payload)
            return dict(payload)
        if path.startswith("/service/front-id/version/") and "/condition/" in path and method == "PUT":
            self.calls.append((method, path, payload, form))
            name = path.rsplit("/", 1)[-1]
            self.conditions[name] = dict(payload)
            return dict(payload)
        if path.startswith("/service/front-id/version/") and path.endswith("/backend") and method == "GET":
            self.calls.append((method, path, payload, form))
            return list(self.front_backends.values())
        if path.startswith("/service/front-id/version/") and path.endswith("/backend") and method == "POST":
            self.calls.append((method, path, payload, form))
            self.front_backends[payload["name"]] = dict(payload)
            return dict(payload)
        if path.startswith("/service/front-id/version/") and "/backend/" in path and method == "PUT":
            self.calls.append((method, path, payload, form))
            name = path.rsplit("/", 1)[-1]
            self.front_backends[name] = dict(payload)
            return dict(payload)
        if path.endswith("/purge/fla-static") and method == "POST":
            self.calls.append((method, path, payload, form))
            return {"status": "ok"}
        if path.startswith("/resources/stores/config/") and path.endswith("/items") and method == "GET":
            self.calls.append((method, path, payload, form))
            return [{"item_key": k, "item_value": v} for k, v in self.config_items.items()]
        if path.startswith("/resources/stores/config/") and "/item/" in path and method == "PUT":
            self.calls.append((method, path, payload, form))
            key = path.split("/item/", 1)[1]
            self.config_items[key] = payload["item_value"]
            return {"item_key": key}
        return super().request(method, path, payload, form=form)


def test_ensure_static_fos_is_idempotent_scopes_ro_key_and_keeps_secrets_out_of_inventory(
    inventory_path: Path,
) -> None:
    _deploy_inventory(inventory_path)
    api = _SyntheticStaticFOSAPI()
    s3_calls: list[tuple[str, str, bytes]] = []

    def s3_handler(request: httpx.Request) -> httpx.Response:
        s3_calls.append((request.method, str(request.url), request.content))
        assert request.headers["Authorization"].startswith("AWS4-HMAC-SHA256 Credential=")
        return httpx.Response(200)

    transport = httpx.MockTransport(s3_handler)
    inv = provision.ensure_static_fos(api, inventory_path, "team-a", front_version=3, transport=transport)
    saved_text = inventory_path.read_text()
    bucket = inv["static_fos"]["bucket"]
    assert bucket.startswith("team-a-static-")
    assert inv["static_fos"] == {"bucket": bucket, "region": "us-east-1"}
    assert "sk-" not in saved_text
    assert "ak-" not in saved_text
    assert api.dictionaries["fla_static_fos"]["write_only"] is True
    assert api.dict_items["dict-fla_static_fos"]["bucket"] == bucket
    assert api.dict_items["dict-fla_static_fos"]["region"] == "us-east-1"
    assert api.front_backends["fos_us_east_1"]["first_byte_timeout"] == provision.FOS_FIRST_BYTE_TIMEOUT_MS
    assert api.front_backends["fos_us_east_1"]["shield"] == "iad-va-us"
    assert api.front_backends["fos_us_east_1"]["request_condition"] == "fla_fos_us_east_1"
    assert len(s3_calls) == 1 and s3_calls[0][0] == "PUT" and s3_calls[0][1].endswith(f"/{bucket}")
    # Temp read-write-admin key deleted; only bucket-scoped read-only-objects key remains.
    assert len(api.access_keys) == 1
    assert api.access_keys[0]["permission"] == "read-only-objects"
    assert api.access_keys[0]["buckets"] == [bucket]
    ro_ak = api.access_keys[0]["access_key"]

    # Second run is idempotent: no new bucket PUT, no key rotation.
    s3_calls.clear()
    provision.ensure_static_fos(api, inventory_path, "team-a", front_version=3, transport=transport)
    assert s3_calls == []
    assert [k["access_key"] for k in api.access_keys] == [ro_ak]


def test_create_static_fos_bucket_sends_location_constraint_for_non_us_east(
    inventory_path: Path,
) -> None:
    _deploy_inventory(inventory_path)
    inv = json.loads(inventory_path.read_text())
    inv["static_fos"] = {"region": "eu-central-1"}
    inventory_path.write_text(json.dumps(inv))
    api = _SyntheticStaticFOSAPI()
    seen_bodies: list[bytes] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen_bodies.append(request.content)
        assert request.url.host == "eu-central-1.object.fastlystorage.app"
        return httpx.Response(200)

    provision.ensure_static_fos(api, inventory_path, "team-a", front_version=3, transport=httpx.MockTransport(handler))
    assert b"<LocationConstraint>eu-central-1</LocationConstraint>" in seen_bodies[0]
    assert api.front_backends["fos_eu_central_1"]["address"] == "eu-central-1.object.fastlystorage.app"


def test_upload_static_assets_head_skips_sets_mime_encoding_retries_and_cleans_temp_key(
    tmp_path: Path,
) -> None:
    sha = "e" * 40
    archive_path, _manifest_path, manifest = _make_static_bundle(tmp_path, sha)
    api = _SyntheticStaticFOSAPI()
    wasm_raw = b"\x00asm1234"
    objects: dict[str, dict[str, str | bytes | None]] = {
        "static/immutable/duckdb/1.33.1/duckdb-eh.wasm": {
            "content_type": "application/wasm",
            "content_encoding": None,
            "data": wasm_raw,
            "etag": hashlib.md5(wasm_raw, usedforsecurity=False).hexdigest(),
            "sha256": hashlib.sha256(wasm_raw).hexdigest(),
        },
    }
    puts: list[tuple[str, str, str | None, str | None]] = []
    wasm_br_attempts = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal wasm_br_attempts
        key = request.url.path.split("/team-a-static-abc/", 1)[1]
        assert request.headers["Authorization"].startswith("AWS4-HMAC-SHA256 Credential=")
        if request.method == "HEAD":
            if key in objects:
                entry = objects[key]
                data = entry["data"]
                etag = entry["etag"]
                assert isinstance(data, bytes)
                assert isinstance(etag, str)
                headers = {
                    "Content-Length": str(len(data)),
                    "Content-Type": str(entry["content_type"]),
                    "ETag": f'"{etag}"',
                }
                if entry["content_encoding"] is not None:
                    headers["Content-Encoding"] = str(entry["content_encoding"])
                if entry["sha256"] is not None:
                    headers["x-amz-meta-sha256"] = str(entry["sha256"])
                return httpx.Response(200, headers=headers)
            return httpx.Response(404)
        if request.method == "PUT":
            if key.endswith("duckdb-eh.wasm.br") and wasm_br_attempts == 0:
                wasm_br_attempts += 1
                return httpx.Response(503)
            meta_sha = request.headers.get("x-amz-meta-sha256")
            puts.append((key, request.headers["Content-Type"], request.headers.get("Content-Encoding"), meta_sha))
            objects[key] = {
                "content_type": request.headers["Content-Type"],
                "content_encoding": request.headers.get("Content-Encoding"),
                "data": request.content,
                "etag": hashlib.md5(request.content, usedforsecurity=False).hexdigest(),
                "sha256": meta_sha,
            }
            return httpx.Response(200)
        raise AssertionError(f"Unexpected S3 method {request.method}")

    stats = provision.upload_static_assets(
        api,
        name="team-a",
        bucket="team-a-static-abc",
        region="us-east-1",
        archive_path=archive_path,
        manifest=manifest,
        transport=httpx.MockTransport(handler),
    )
    assert stats["skipped"] == 1
    assert stats["uploaded"] == 8
    assert api.access_keys == []
    assert all(meta_sha and re.fullmatch(r"[0-9a-f]{64}", meta_sha) for _, _, _, meta_sha in puts)
    assert (
        "static/immutable/duckdb/1.33.1/duckdb-eh.wasm.br",
        "application/wasm",
        "br",
        hashlib.sha256(b"br-wasm").hexdigest(),
    ) in puts
    assert (
        "static/immutable/duckdb/1.33.1/duckdb-eh.wasm.gz",
        "application/wasm",
        "gzip",
        hashlib.sha256(b"gz-wasm").hexdigest(),
    ) in puts
    asn_raw = b"1\tFastly\n"
    asn_hash = hashlib.sha256(asn_raw).hexdigest()[:16]
    assert (
        f"static/hash/{asn_hash}/geo/asn-names.tsv.br",
        "text/tab-separated-values; charset=utf-8",
        "br",
        hashlib.sha256(b"br-tsv").hexdigest(),
    ) in puts
    assert (
        "static/immutable/_next/static/chunks/app.js",
        "application/javascript",
        None,
        hashlib.sha256(b"console.log('app');").hexdigest(),
    ) in puts
    assert not any(key.startswith("static/0") for key, _, _, _ in puts)

    # Second run skips everything when objects already exist with matching metadata.
    stats2 = provision.upload_static_assets(
        api,
        name="team-a",
        bucket="team-a-static-abc",
        region="us-east-1",
        archive_path=archive_path,
        manifest=manifest,
        transport=httpx.MockTransport(handler),
    )
    assert stats2 == {"uploaded": 0, "skipped": 9, "put_ops": 0, "head_ops": 9}


def test_ensure_static_fos_rejects_non_write_only_dictionary(inventory_path: Path) -> None:
    _deploy_inventory(inventory_path)
    inv = json.loads(inventory_path.read_text())
    inv["static_fos"] = {"bucket": "team-a-static-123456", "region": "us-east-1"}
    inventory_path.write_text(json.dumps(inv))
    for bad_flag in (False, None, "true", 0):
        api = _SyntheticStaticFOSAPI()
        api.dictionaries["fla_static_fos"] = {"id": "dict-bad", "name": "fla_static_fos", "write_only": bad_flag}
        with pytest.raises(ValueError, match="write_only"):
            provision.ensure_static_fos(api, inventory_path, "team-a", front_version=3)
        assert not any(method == "PUT" and "/dictionary/" in path for method, path, *_ in api.calls)


def test_ensure_static_fos_backend_reconciles_drift_and_rejects_bad_condition_type() -> None:
    api = _SyntheticStaticFOSAPI()
    base = "/service/front-id/version/3"
    api.conditions["fla_fos_us_east_1"] = {
        "name": "fla_fos_us_east_1",
        "type": "CACHE",
        "statement": 'req.http.x-fla-fos-region == "us-east-1"',
    }
    with pytest.raises(ValueError, match="condition type"):
        provision.ensure_static_fos_backend(api, base, "us-east-1")

    api.conditions["fla_fos_us_east_1"] = {
        "name": "fla_fos_us_east_1",
        "type": "REQUEST",
        "statement": "true",
    }
    api.front_backends["fos_us_east_1"] = {
        **provision.backend("fos_us_east_1", "us-east-1.object.fastlystorage.app", shield=True),
        "use_ssl": "0",
        "ssl_check_cert": "0",
        "port": "80",
        "prefer_ipv6": "1",
        "shield": "",
        "request_condition": "wrong",
        "first_byte_timeout": "60000",
    }
    provision.ensure_static_fos_backend(api, base, "us-east-1")
    assert api.conditions["fla_fos_us_east_1"]["statement"] == 'req.http.x-fla-fos-region == "us-east-1"'
    updated = api.front_backends["fos_us_east_1"]
    assert updated["use_ssl"] == "1"
    assert updated["ssl_check_cert"] == "1"
    assert updated["port"] == "443"
    assert updated["prefer_ipv6"] == "0"
    assert updated["shield"] == provision.SHIELD_MAP["us-east-1"]
    assert updated["request_condition"] == "fla_fos_us_east_1"
    assert updated["first_byte_timeout"] == provision.FOS_FIRST_BYTE_TIMEOUT_MS

    # Second pass issues zero PUTs when aligned.
    api.calls.clear()
    provision.ensure_static_fos_backend(api, base, "us-east-1")
    assert not any(method == "PUT" for method, *_ in api.calls)


def test_create_temp_fos_key_cleans_up_on_incomplete_secret() -> None:
    class _BrokenKeyAPI(_SyntheticStaticFOSAPI):
        def request(self, method, path, payload=None, *, form=False):
            if path == "/resources/object-storage/access-keys" and method == "POST":
                self.calls.append((method, path, payload, form))
                entry = {"access_key": "orphan-ak", "secret_key": ""}
                self.access_keys.append(entry)
                return entry
            return super().request(method, path, payload, form=form)

    api = _BrokenKeyAPI()
    with pytest.raises(provision.APIError, match="incomplete credentials"):
        provision._create_temp_fos_key(
            api,
            description="fla-static-upload-team-a",
            permission="read-write-objects",
            buckets=["team-a-static-abc"],
        )
    assert any(
        method == "DELETE" and path == "/resources/object-storage/access-keys/orphan-ak"
        for method, path, *_ in api.calls
    )
    assert api.access_keys == []


def test_upload_static_assets_rejects_bad_buckets_types_keys_sizes_and_head_mismatches(
    tmp_path: Path,
) -> None:
    sha = "e" * 40
    archive_path, _manifest_path, manifest = _make_static_bundle(tmp_path, sha)
    api = _SyntheticStaticFOSAPI()

    for bad_bucket in ("../evil", "BAD", "ab", "bad/bucket", "a" * 64):
        with pytest.raises(ValueError, match="bucket"):
            provision._s3_request(
                "HEAD",
                "us-east-1",
                bad_bucket,
                "k",
                access_key="ak",
                secret_key="sk",
                transport=httpx.MockTransport(lambda _r: httpx.Response(200)),
            )
        with pytest.raises(ValueError, match="bucket"):
            provision.upload_static_assets(
                api,
                name="team-a",
                bucket=bad_bucket,
                region="us-east-1",
                archive_path=archive_path,
                manifest=manifest,
                transport=httpx.MockTransport(lambda _r: httpx.Response(404)),
            )

    for bad_key in (
        "static/immutable/_next/static/chunks/bad file.js",
        'static/immutable/_next/static/chunks/a"b.js',
        "static/immutable/_next/static/./a.js",
        "static/immutable/_next/static/../a.js",
        "static/immutable/_next/static/chunks/a.js\n",
    ):
        with pytest.raises(ValueError, match="Unsafe static object key"):
            provision._validate_static_object_key(bad_key)

    # Disallowed / CR-LF / extension-mismatched content_type.
    for bad_ct in ("text/html", "application/javascript\r\nX-Inject: 1", "application/wasm"):
        bad_manifest = json.loads(json.dumps(manifest))
        bad_manifest["assets"][0]["content_type"] = bad_ct
        with pytest.raises(ValueError, match="Content-Type"):
            provision.upload_static_assets(
                api,
                name="team-a",
                bucket="team-a-static-abc",
                region="us-east-1",
                archive_path=archive_path,
                manifest=bad_manifest,
                transport=httpx.MockTransport(lambda _r: httpx.Response(404)),
            )

    # bool size, negative size, oversized size, uppercase sha, mismatched key, duplicate key, bad arcname.
    for mutator in (
        lambda m: m["assets"][2]["variants"]["identity"].__setitem__("size", True),
        lambda m: m["assets"][0]["variants"]["identity"].__setitem__("size", -1),
        lambda m: m["assets"][0]["variants"]["identity"].__setitem__("size", provision.MAX_ASSET_BYTES + 1),
        lambda m: m["assets"][0]["variants"]["identity"].__setitem__("sha256", "A" * 64),
        lambda m: m["assets"][0]["variants"]["identity"].__setitem__("key", f"static/{sha}/_next/static/chunks/app.js"),
        lambda m: m["assets"][0]["variants"]["identity"].__setitem__("archive_path", "other/path"),
        lambda m: m["assets"].append(json.loads(json.dumps(m["assets"][0]))),
    ):
        bad_manifest = json.loads(json.dumps(manifest))
        mutator(bad_manifest)
        with pytest.raises(ValueError):
            provision.upload_static_assets(
                api,
                name="team-a",
                bucket="team-a-static-abc",
                region="us-east-1",
                archive_path=archive_path,
                manifest=bad_manifest,
                transport=httpx.MockTransport(lambda _r: httpx.Response(404)),
            )

    # HEAD 200 mismatch matrix forces re-upload; valid ETag without x-amz-meta-sha256 skips.
    tiny = manifest["assets"][2]
    tiny_manifest = {"version": 1, "build_sha": sha, "assets": [tiny]}
    tiny_raw = b"1"
    tiny_md5 = hashlib.md5(tiny_raw, usedforsecurity=False).hexdigest()
    bad_heads = [
        {"Content-Type": "application/javascript", "ETag": f'"{tiny_md5}"'},  # missing Content-Length
        {"Content-Length": "1", "Content-Type": "text/html", "ETag": f'"{tiny_md5}"'},  # wrong Content-Type
        {
            "Content-Length": "1",
            "Content-Type": "application/javascript",
            "Content-Encoding": "gzip",
            "ETag": f'"{tiny_md5}"',
        },  # unexpected encoding
        {"Content-Length": "1", "Content-Type": "application/javascript"},  # no ETag or sha256
        {
            "Content-Length": "1",
            "Content-Type": "application/javascript",
            "x-amz-meta-sha256": "0" * 64,
        },  # wrong sha256
        {
            "Content-Length": "1",
            "Content-Type": "application/javascript",
            "ETag": '"' + "0" * 32 + '"',
        },  # wrong ETag
    ]
    for head_headers in bad_heads:
        stats = provision.upload_static_assets(
            api,
            name="team-a",
            bucket="team-a-static-abc",
            region="us-east-1",
            archive_path=archive_path,
            manifest=tiny_manifest,
            transport=httpx.MockTransport(
                lambda r, h=head_headers: httpx.Response(200, headers=h) if r.method == "HEAD" else httpx.Response(200)
            ),
        )
        assert stats == {"uploaded": 1, "skipped": 0, "put_ops": 1, "head_ops": 1}, head_headers

    etag_ok_stats = provision.upload_static_assets(
        api,
        name="team-a",
        bucket="team-a-static-abc",
        region="us-east-1",
        archive_path=archive_path,
        manifest=tiny_manifest,
        transport=httpx.MockTransport(
            lambda r: (
                httpx.Response(
                    200,
                    headers={
                        "Content-Length": "1",
                        "Content-Type": "application/javascript",
                        "ETag": f'"{tiny_md5}"',
                    },
                )
                if r.method == "HEAD"
                else pytest.fail("Expected HEAD ETag match to skip PUT")
            )
        ),
    )
    assert etag_ok_stats == {"uploaded": 0, "skipped": 1, "put_ops": 0, "head_ops": 1}


def test_open_static_inputs_requires_both_digests_and_refuses_symlinks(package: Path, tmp_path: Path) -> None:
    sha = "a" * 40
    archive_path, manifest_path, _manifest = _make_static_bundle(tmp_path, sha)
    with pytest.raises(ValueError, match="both static_assets_sha256 and static_manifest_sha256"):
        with provision._open_static_inputs(package, {"build_sha": sha}, archive_path, manifest_path):
            pass
    archive_sha = hashlib.sha256(archive_path.read_bytes()).hexdigest()
    manifest_sha = hashlib.sha256(manifest_path.read_bytes()).hexdigest()
    with pytest.raises(ValueError, match="both static_assets_sha256 and static_manifest_sha256"):
        with provision._open_static_inputs(
            package,
            {"build_sha": sha, "static_manifest_sha256": manifest_sha},
            archive_path,
            manifest_path,
        ):
            pass
    symlink_path = tmp_path / "symlink-assets.tar.gz"
    symlink_path.symlink_to(archive_path)
    with pytest.raises(OSError):
        with provision._open_static_inputs(
            package,
            {
                "build_sha": sha,
                "static_assets_sha256": archive_sha,
                "static_manifest_sha256": manifest_sha,
            },
            symlink_path,
            manifest_path,
        ):
            pass


def test_upload_static_cli_requires_provenance_install_name_and_deploy_lock(
    package: Path,
    inventory_path: Path,
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
    capsys: pytest.CaptureFixture[str],
) -> None:
    import fcntl

    sha = "a" * 40
    archive_path, manifest_path, _manifest = _make_static_bundle(tmp_path, sha)
    pkg_archive = package.parent / "static-assets.tar.gz"
    pkg_manifest = package.parent / "static-manifest.json"
    pkg_archive.write_bytes(archive_path.read_bytes())
    pkg_manifest.write_bytes(manifest_path.read_bytes())
    prov_path = package.parent / "provenance.json"
    prov = json.loads(prov_path.read_text())
    prov["static_assets_sha256"] = hashlib.sha256(pkg_archive.read_bytes()).hexdigest()
    prov["static_manifest_sha256"] = hashlib.sha256(pkg_manifest.read_bytes()).hexdigest()
    prov_path.write_text(json.dumps(prov))

    _deploy_inventory(inventory_path)
    inv = json.loads(inventory_path.read_text())
    inv["static_fos"] = {"bucket": "team-a-static-abc", "region": "us-east-1"}
    inventory_path.write_text(json.dumps(inv))

    lock_path = tmp_path / "fla-deploy.lock"
    monkeypatch.setattr(provision, "_DEPLOY_LOCK_PATH", lock_path)
    monkeypatch.setenv("FASTLY_API_TOKEN", "sentinel-token")

    # Lock contention fails closed.
    with lock_path.open("a") as held:
        fcntl.flock(held, fcntl.LOCK_EX | fcntl.LOCK_NB)
        rc_locked = provision.main(
            [
                "upload-static",
                "--name",
                "team-a",
                "--inventory",
                str(inventory_path),
                "--package",
                str(package),
                "--static-assets",
                str(pkg_archive),
                "--static-manifest",
                str(pkg_manifest),
                "--apply",
            ]
        )
    assert rc_locked == 1
    assert "fla-deploy.lock" in capsys.readouterr().err

    # Mismatched install name fails closed.
    rc_name = provision.main(
        [
            "upload-static",
            "--name",
            "other-team",
            "--inventory",
            str(inventory_path),
            "--package",
            str(package),
            "--static-assets",
            str(pkg_archive),
            "--static-manifest",
            str(pkg_manifest),
            "--apply",
        ]
    )
    assert rc_name == 1
    assert "install name" in capsys.readouterr().err

    # Tampered provenance fails closed.
    prov_path.unlink()
    rc_missing = provision.main(
        [
            "upload-static",
            "--name",
            "team-a",
            "--inventory",
            str(inventory_path),
            "--package",
            str(package),
            "--static-assets",
            str(pkg_archive),
            "--static-manifest",
            str(pkg_manifest),
            "--apply",
        ]
    )
    assert rc_missing == 1
    assert "provenance.json" in capsys.readouterr().err


def test_deploy_uploads_static_before_activation_and_purges_after_readiness(
    package: Path, inventory_path: Path, tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    sha = "a" * 40
    archive_path, manifest_path, _manifest = _make_static_bundle(tmp_path, sha)
    prov_path = package.parent / "provenance.json"
    prov = json.loads(prov_path.read_text())
    prov["static_assets_sha256"] = hashlib.sha256(archive_path.read_bytes()).hexdigest()
    prov["static_manifest_sha256"] = hashlib.sha256(manifest_path.read_bytes()).hexdigest()
    prov_path.write_text(json.dumps(prov))
    (package.parent / "static-assets.tar.gz").write_bytes(archive_path.read_bytes())
    (package.parent / "static-manifest.json").write_bytes(manifest_path.read_bytes())

    _deploy_inventory(inventory_path)
    inv = json.loads(inventory_path.read_text())
    inv["build_sha"] = "f" * 40
    inventory_path.write_text(json.dumps(inv))

    api = _SyntheticStaticFOSAPI()
    api.config_items["window_s"] = "300"
    api.config_items["install_name"] = "team-a"
    events: list[str] = []
    orig_request = api.request

    def tracked_request(method, path, payload=None, *, form=False):
        if path.endswith("/activate"):
            events.append(f"activate:{path}")
        elif path.endswith("/purge/fla-html"):
            events.append("purge:fla-html")
        elif path.endswith("/purge/fla-static"):
            events.append("purge:fla-static")
        return orig_request(method, path, payload, form=form)

    api.request = tracked_request  # type: ignore[method-assign]
    orig_git = provision._git
    real_main_vcl = (Path(__file__).parents[1] / "vcl/front/main.vcl").read_text()
    monkeypatch.setattr(
        provision,
        "_git",
        lambda root, *args: real_main_vcl if args[0] == "show" else orig_git(root, *args),
    )

    s3_objects: dict[str, int] = {}

    def s3_handler(request: httpx.Request) -> httpx.Response:
        if request.method == "HEAD":
            return httpx.Response(404)
        if request.method == "GET" and request.url.params.get("list-type") == "2":
            events.append("s3:LIST")
            body = "".join(f"<Contents><Key>{k}</Key><Size>{v}</Size></Contents>" for k, v in s3_objects.items())
            xml = f'<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/"><IsTruncated>false</IsTruncated>{body}</ListBucketResult>'
            return httpx.Response(200, content=xml.encode(), headers={"Content-Type": "application/xml"})
        if request.method == "PUT":
            events.append("s3:PUT")
            if "/static/" in request.url.path:
                key = "static/" + request.url.path.split("/static/", 1)[1]
                s3_objects[key] = len(request.content)
            return httpx.Response(200)
        if request.method == "DELETE":
            events.append("s3:DELETE")
            return httpx.Response(204)
        raise AssertionError(f"Unexpected S3 request: {request.method} {request.url}")

    result = provision.deploy(
        api,
        inventory_path,
        package,
        "team-a",
        s3_transport=httpx.MockTransport(s3_handler),
    )
    assert result["static_purged"] is True
    assert api.dict_items["dict-fla_static_fos"]["build_sha"] == sha
    assert api.dict_items["dict-fla_static_fos"]["prev_build_sha"] == "f" * 40
    first_activate = next(i for i, e in enumerate(events) if e.startswith("activate:"))
    assert all(i < first_activate for i, e in enumerate(events) if e == "s3:PUT")
    purge_static_idx = events.index("purge:fla-static")
    list_idx = events.index("s3:LIST")
    assert events[purge_static_idx - 1] == "purge:fla-html"
    assert list_idx > purge_static_idx
    uploaded_vcl = next(fields["content"] for _, path, fields, _ in api.calls if path.endswith("/vcl/main"))
    asn_hash = hashlib.sha256(b"1\tFastly\n").hexdigest()[:16]
    assert "sub fla_static_fos_rewrite {" in uploaded_vcl
    assert f'"/geo/asn-names.tsv": "{asn_hash}",' in uploaded_vcl
    assert "set req.backend = F_fos_us_east_1;" in uploaded_vcl
    assert '"/_next/static/chunks/tiny.js": "",' in uploaded_vcl
    assert "static_fos_usage" not in api.config_items
    bundle_raw = api.config_items["fla_config_bundle"]
    assert len(bundle_raw.encode("utf-8")) < 8000
    bundle = json.loads(bundle_raw)
    assert bundle["window_s"] == "300"
    assert bundle["install_name"] == "team-a"
    usage_raw = bundle["static_fos_usage"]
    usage = json.loads(usage_raw)
    assert set(usage.keys()) == {
        "schema_version",
        "updated_at",
        "active_bytes",
        "immutable_bytes",
        "hashed_bytes",
        "object_count",
        "retired_30d_bytes",
        "billed_floor_bytes",
        "last_deploy_class_a_ops",
        "cumulative_class_a_ops",
        "last_deploy_put_ops",
        "last_deploy_head_ops",
        "last_deploy_list_ops",
        "last_deploy_delete_ops",
        "min_billed_days",
    }
    assert usage["schema_version"] == 1
    assert usage["min_billed_days"] == 30
    assert usage["updated_at"].endswith("Z")
    assert usage["object_count"] == 9
    assert usage["active_bytes"] == usage["immutable_bytes"] + usage["hashed_bytes"]
    assert usage["retired_30d_bytes"] == 0
    assert usage["billed_floor_bytes"] == usage["active_bytes"]
    assert usage["last_deploy_put_ops"] == 9
    assert usage["last_deploy_head_ops"] == 9
    assert usage["last_deploy_list_ops"] == 1
    assert usage["last_deploy_delete_ops"] == 0
    assert usage["last_deploy_class_a_ops"] == 10  # PUT (9) + LIST (1) + DELETE (0), NOT HEAD (9)!
    assert usage["cumulative_class_a_ops"] == 10
    for forbidden in (
        result["static_fos"]["bucket"],
        result["static_fos"]["region"],
        "ak-",
        "sk-",
        "front.example",
        "static/",
    ):
        assert forbidden not in usage_raw
    state_path = provision.static_fos_state_path(inventory_path)
    assert state_path.is_file()
    assert (state_path.stat().st_mode & 0o777) == 0o600
    state_path.unlink(missing_ok=True)


def test_prune_static_assets_retains_keep_builds_tracks_30d_ledger_and_guards_bucket(
    tmp_path: Path,
) -> None:
    import datetime

    state_path = tmp_path / "static-fos-state.json"
    t0 = datetime.datetime(2026, 10, 1, 12, 0, 0, tzinfo=datetime.UTC)
    old_key = "static/hash/0000000000000001/favicon.ico"
    b1_key = "static/hash/1111111111111111/favicon.ico"
    b2_key = "static/hash/2222222222222222/favicon.ico"
    b3_key = "static/hash/3333333333333333/favicon.ico"
    shared_key = "static/immutable/_next/static/chunks/shared.js"
    invalid_static_key = "static/not-valid/../evil"
    outside_key = "processed/request/keep.parquet"

    # Empty active manifest refuses before creating any temp key or calling S3.
    api = _SyntheticStaticFOSAPI()
    with pytest.raises(ValueError, match="empty active manifest"):
        provision.prune_static_assets(
            api,
            name="team-a",
            bucket="team-a-static-abc",
            region="us-east-1",
            state_path=state_path,
            active_build_sha="3" * 40,
            active_objects={},
            keep_builds=2,
            transport=httpx.MockTransport(lambda _r: pytest.fail("must not call S3")),
            now=t0,
        )
    assert api.access_keys == []
    assert not any(path.startswith("/resources/object-storage/") for _, path, *_ in api.calls)

    # Seed state with two previous builds (b2 newest, b1 older) and one 31-day-old + one 5-day-old retired entry.
    state_path.write_text(
        json.dumps(
            {
                "retained_builds": [
                    {"build_sha": "2" * 40, "objects": {b2_key: 200, shared_key: 500}},
                    {"build_sha": "1" * 40, "objects": {b1_key: 100, shared_key: 500}},
                ],
                "retired_ledger": [
                    {"key": "static/hash/aaaaaaaaaaaaaaaa/old.ico", "size": 999, "deleted_at": "2026-08-31T11:59:59Z"},
                    {
                        "key": "static/hash/bbbbbbbbbbbbbbbb/recent.ico",
                        "size": 40,
                        "deleted_at": "2026-09-26T12:00:00Z",
                    },
                ],
                "cumulative_class_a_ops": 7,
            }
        )
    )

    list_calls = 0
    deleted: list[str] = []

    def s3_handler(request: httpx.Request) -> httpx.Response:
        nonlocal list_calls
        assert request.headers["Authorization"].startswith("AWS4-HMAC-SHA256 Credential=")
        if request.method == "GET":
            assert request.url.params.get("list-type") == "2"
            assert request.url.params.get("prefix") == "static/"
            list_calls += 1
            if list_calls == 1:
                xml = (
                    '<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
                    "<IsTruncated>true</IsTruncated>"
                    "<NextContinuationToken>page/2</NextContinuationToken>"
                    f"<Contents><Key>{old_key}</Key><Size>10</Size></Contents>"
                    f"<Contents><Key>{b1_key}</Key><Size>100</Size></Contents>"
                    f"<Contents><Key>{outside_key}</Key><Size>900</Size></Contents>"
                    "</ListBucketResult>"
                )
            else:
                assert request.url.params.get("continuation-token") == "page/2"
                xml = (
                    '<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
                    "<IsTruncated>false</IsTruncated>"
                    f"<Contents><Key>{b2_key}</Key><Size>200</Size></Contents>"
                    f"<Contents><Key>{b3_key}</Key><Size>300</Size></Contents>"
                    f"<Contents><Key>{shared_key}</Key><Size>500</Size></Contents>"
                    f"<Contents><Key>{invalid_static_key}</Key><Size>50</Size></Contents>"
                    "</ListBucketResult>"
                )
            return httpx.Response(200, content=xml.encode(), headers={"Content-Type": "application/xml"})
        if request.method == "DELETE":
            key = request.url.path.split("/team-a-static-abc/", 1)[1]
            deleted.append(key)
            return httpx.Response(204)
        raise AssertionError(f"Unexpected S3 method {request.method}")

    stats = provision.prune_static_assets(
        api,
        name="team-a",
        bucket="team-a-static-abc",
        region="us-east-1",
        state_path=state_path,
        active_build_sha="3" * 40,
        active_objects={b3_key: 300, shared_key: 500},
        keep_builds=2,
        put_ops=3,
        transport=httpx.MockTransport(s3_handler),
        now=t0,
    )
    assert api.access_keys == []
    assert deleted == [old_key, b1_key]
    assert b2_key not in deleted
    assert b3_key not in deleted
    assert shared_key not in deleted
    assert outside_key not in deleted
    assert invalid_static_key not in deleted
    assert stats == {
        "list_ops": 2,
        "delete_ops": 2,
        "deleted_count": 2,
        "deleted_bytes": 110,
        "retired_30d_bytes": 150,  # 40 (recent) + 10 (old_key) + 100 (b1_key); 999 (>30d) dropped!
        "retained_builds": 2,
        "cumulative_class_a_ops": 14,  # 7 + put(3) + list(2) + delete(2)
    }
    saved = json.loads(state_path.read_text())
    assert [entry["build_sha"] for entry in saved["retained_builds"]] == ["3" * 40, "2" * 40]
    assert len(saved["retired_ledger"]) == 3
    assert all(entry["deleted_at"].endswith("Z") for entry in saved["retired_ledger"])
    assert (state_path.stat().st_mode & 0o777) == 0o600


def test_deploy_rejects_keep_builds_less_than_one(package: Path, inventory_path: Path) -> None:
    _deploy_inventory(inventory_path)
    api = _SyntheticStaticFOSAPI()
    with pytest.raises(ValueError, match="keep_builds"):
        provision.deploy(api, inventory_path, package, "team-a", keep_builds=0)


def test_put_config_items_preserves_static_fos_usage_in_bundle() -> None:
    api = _SyntheticStaticFOSAPI()
    prior_usage = json.dumps({"schema_version": 1, "active_bytes": 123}, separators=(",", ":"))
    existing = {
        "window_s": "300",
        "fla_config_bundle": json.dumps({"window_s": "300", "static_fos_usage": prior_usage}),
    }
    provision._put_config_items(api, "/resources/stores/config/cfg-1", existing, {"window_s": "600"})
    bundle = json.loads(api.config_items["fla_config_bundle"])
    assert bundle == {"window_s": "600", "static_fos_usage": prior_usage}
    assert "static_fos_usage" not in api.config_items


def test_upload_static_assets_caps_concurrent_large_puts_and_uses_extended_write_timeout(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import io
    import tarfile
    import threading
    import time

    sha = "d" * 40
    large_size = provision.STATIC_FOS_LARGE_PUT_BYTES + 16
    archive_path = tmp_path / "large-assets.tar.gz"
    assets: list[dict[str, object]] = []
    with tarfile.open(archive_path, "w:gz") as tf:
        for idx in range(4):
            rel = f"_next/static/chunks/large-{idx}.js"
            key = f"static/immutable/{rel}"
            payload = (f"// chunk-{idx}\n".encode() + b"x" * large_size)[:large_size]
            info = tarfile.TarInfo(name=f"objects/{key}")
            info.size = len(payload)
            tf.addfile(info, io.BytesIO(payload))
            assets.append(
                {
                    "path": f"/{rel}",
                    "content_type": "application/javascript",
                    "key": key,
                    "variants": {
                        "identity": {
                            "key": key,
                            "archive_path": f"objects/{key}",
                            "sha256": hashlib.sha256(payload).hexdigest(),
                            "size": len(payload),
                            "content_encoding": None,
                        }
                    },
                }
            )
    manifest = {"version": 1, "build_sha": sha, "assets": assets}

    seen_timeouts: list[float | httpx.Timeout] = []
    real_http_client = provision._http_client

    def spy_http_client(
        *,
        timeout: float | httpx.Timeout,
        transport: httpx.BaseTransport | None = None,
        limits: httpx.Limits | None = None,
    ) -> httpx.Client:
        seen_timeouts.append(timeout)
        return real_http_client(timeout=timeout, transport=transport, limits=limits)

    monkeypatch.setattr(provision, "_http_client", spy_http_client)

    lock = threading.Lock()
    active_puts = 0
    max_active_puts = 0

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal active_puts, max_active_puts
        if request.method == "HEAD":
            return httpx.Response(404)
        if request.method == "PUT":
            with lock:
                active_puts += 1
                max_active_puts = max(max_active_puts, active_puts)
            try:
                time.sleep(0.05)
                return httpx.Response(200)
            finally:
                with lock:
                    active_puts -= 1
        raise AssertionError(f"Unexpected method {request.method}")

    api = _SyntheticStaticFOSAPI()
    stats = provision.upload_static_assets(
        api,
        name="team-a",
        bucket="team-a-static-abc",
        region="us-east-1",
        archive_path=archive_path,
        manifest=manifest,
        transport=httpx.MockTransport(handler),
        max_workers=4,
    )
    assert stats == {"uploaded": 4, "skipped": 0, "put_ops": 4, "head_ops": 4}
    assert max_active_puts <= provision.STATIC_FOS_LARGE_PUT_WORKERS
    assert len(seen_timeouts) == 1
    assert isinstance(seen_timeouts[0], httpx.Timeout)
    assert seen_timeouts[0].write == 300.0


def test_s3_request_retries_408_but_not_403() -> None:
    attempts_408 = 0

    def handler_408(_request: httpx.Request) -> httpx.Response:
        nonlocal attempts_408
        attempts_408 += 1
        return httpx.Response(408 if attempts_408 == 1 else 200)

    resp = provision._s3_request(
        "PUT",
        "us-east-1",
        "team-a-static-abc",
        "static/immutable/a.js",
        access_key="ak",
        secret_key="sk",
        body=b"ok",
        transport=httpx.MockTransport(handler_408),
        attempts=3,
    )
    assert resp.status_code == 200
    assert attempts_408 == 2

    attempts_403 = 0

    def handler_403(_request: httpx.Request) -> httpx.Response:
        nonlocal attempts_403
        attempts_403 += 1
        return httpx.Response(403)

    resp_403 = provision._s3_request(
        "PUT",
        "us-east-1",
        "team-a-static-abc",
        "static/immutable/a.js",
        access_key="ak",
        secret_key="sk",
        body=b"no",
        transport=httpx.MockTransport(handler_403),
        attempts=3,
    )
    assert resp_403.status_code == 403
    assert attempts_403 == 1


def test_upload_static_assets_runs_concurrent_keepalive_requests_and_cleans_up_on_failure(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import threading

    sha = "e" * 40
    archive_path, _manifest_path, manifest = _make_static_bundle(tmp_path, sha)
    api = _SyntheticStaticFOSAPI()

    for bad_workers in (0, -1, True, "2"):
        with pytest.raises(ValueError, match="max_workers"):
            provision.upload_static_assets(
                api,
                name="team-a",
                bucket="team-a-static-abc",
                region="us-east-1",
                archive_path=archive_path,
                manifest=manifest,
                transport=httpx.MockTransport(lambda _r: httpx.Response(404)),
                max_workers=bad_workers,  # type: ignore[arg-type]
            )

    created_clients: list[tuple[httpx.Client, httpx.Limits | None]] = []
    real_http_client = provision._http_client

    def spy_http_client(
        *,
        timeout: float,
        transport: httpx.BaseTransport | None = None,
        limits: httpx.Limits | None = None,
    ) -> httpx.Client:
        client = real_http_client(timeout=timeout, transport=transport, limits=limits)
        created_clients.append((client, limits))
        return client

    monkeypatch.setattr(provision, "_http_client", spy_http_client)

    head_barrier = threading.Barrier(2, timeout=5.0)
    barrier_lock = threading.Lock()
    barrier_used = 0
    put_count = 0
    head_count = 0

    def concurrent_handler(request: httpx.Request) -> httpx.Response:
        nonlocal barrier_used, put_count, head_count
        if request.method == "HEAD":
            with barrier_lock:
                head_count += 1
                enter_barrier = barrier_used < 2
                if enter_barrier:
                    barrier_used += 1
            if enter_barrier:
                head_barrier.wait()
            return httpx.Response(404)
        if request.method == "PUT":
            with barrier_lock:
                put_count += 1
            return httpx.Response(200)
        raise AssertionError(f"Unexpected S3 method {request.method}")

    stats = provision.upload_static_assets(
        api,
        name="team-a",
        bucket="team-a-static-abc",
        region="us-east-1",
        archive_path=archive_path,
        manifest=manifest,
        transport=httpx.MockTransport(concurrent_handler),
        max_workers=3,
    )
    assert stats == {"uploaded": 9, "skipped": 0, "put_ops": 9, "head_ops": 9}
    assert head_count == 9
    assert put_count == 9
    assert len(created_clients) == 1
    client, limits = created_clients[0]
    assert client.is_closed
    assert limits is not None
    assert limits.max_connections == 3
    assert limits.max_keepalive_connections == 3
    assert api.access_keys == []

    # Partial failure aborts queued PUTs and waits for in-flight workers before deleting temp_key.
    in_flight = 0
    in_flight_at_delete: list[int] = []
    state_lock = threading.Lock()
    fail_entered = threading.Event()
    slow_head_started = threading.Event()
    slow_head_release = threading.Event()
    puts_after_fail: list[str] = []
    failed_once = False

    class _TrackingAPI(_SyntheticStaticFOSAPI):
        def request(self, method, path, payload=None, *, form=False):
            if method == "DELETE" and path.startswith("/resources/object-storage/access-keys/"):
                with state_lock:
                    in_flight_at_delete.append(in_flight)
            return super().request(method, path, payload, form=form)

    tracking_api = _TrackingAPI()

    def failing_handler(request: httpx.Request) -> httpx.Response:
        nonlocal in_flight, failed_once
        with state_lock:
            in_flight += 1
        try:
            key = request.url.path.split("/team-a-static-abc/", 1)[1]
            if request.method == "HEAD":
                if not slow_head_started.is_set():
                    slow_head_started.set()
                    assert fail_entered.wait(timeout=5.0)
                    assert slow_head_release.wait(timeout=5.0)
                return httpx.Response(404)
            if request.method == "PUT":
                with state_lock:
                    is_first_fail = not failed_once
                    if is_first_fail:
                        failed_once = True
                if is_first_fail:
                    assert slow_head_started.wait(timeout=5.0)
                    fail_entered.set()
                    # Release the blocked HEAD shortly after returning 403 so abort is observed.
                    timer = threading.Timer(0.05, slow_head_release.set)
                    timer.start()
                    return httpx.Response(403)
                with state_lock:
                    puts_after_fail.append(key)
                return httpx.Response(200)
            raise AssertionError(f"Unexpected S3 method {request.method}")
        finally:
            with state_lock:
                in_flight -= 1

    with pytest.raises(provision.APIError) as exc_info:
        provision.upload_static_assets(
            tracking_api,
            name="team-a",
            bucket="team-a-static-abc",
            region="us-east-1",
            archive_path=archive_path,
            manifest=manifest,
            transport=httpx.MockTransport(failing_handler),
            max_workers=2,
        )
    assert exc_info.value.status == 403
    assert in_flight_at_delete == [0]
    assert tracking_api.access_keys == []
    assert len(puts_after_fail) < 8


def test_prune_static_assets_reuses_keepalive_client_runs_concurrent_deletes_and_cleans_up_on_failure(
    tmp_path: Path,
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import datetime
    import threading

    state_path = tmp_path / "static-fos-state.json"
    t0 = datetime.datetime(2026, 10, 1, 12, 0, 0, tzinfo=datetime.UTC)
    keep_key = "static/hash/3333333333333333/favicon.ico"
    del_keys = [f"static/hash/{i:016x}/favicon.ico" for i in range(1, 5)]

    api = _SyntheticStaticFOSAPI()
    for bad_workers in (0, -1, True, "2"):
        with pytest.raises(ValueError, match="max_workers"):
            provision.prune_static_assets(
                api,
                name="team-a",
                bucket="team-a-static-abc",
                region="us-east-1",
                state_path=state_path,
                active_build_sha="3" * 40,
                active_objects={keep_key: 100},
                keep_builds=1,
                transport=httpx.MockTransport(lambda _r: pytest.fail("must not call S3")),
                now=t0,
                max_workers=bad_workers,  # type: ignore[arg-type]
            )

    created_clients: list[tuple[httpx.Client, httpx.Limits | None]] = []
    real_http_client = provision._http_client

    def spy_http_client(
        *,
        timeout: float,
        transport: httpx.BaseTransport | None = None,
        limits: httpx.Limits | None = None,
    ) -> httpx.Client:
        client = real_http_client(timeout=timeout, transport=transport, limits=limits)
        created_clients.append((client, limits))
        return client

    monkeypatch.setattr(provision, "_http_client", spy_http_client)

    delete_barrier = threading.Barrier(2, timeout=5.0)
    lock = threading.Lock()
    barrier_entries = 0
    deleted: list[str] = []

    def handler(request: httpx.Request) -> httpx.Response:
        nonlocal barrier_entries
        if request.method == "GET":
            xml = (
                '<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
                "<IsTruncated>false</IsTruncated>"
                f"<Contents><Key>{keep_key}</Key><Size>100</Size></Contents>"
                + "".join(f"<Contents><Key>{k}</Key><Size>25</Size></Contents>" for k in del_keys)
                + "</ListBucketResult>"
            )
            return httpx.Response(200, content=xml.encode(), headers={"Content-Type": "application/xml"})
        if request.method == "DELETE":
            key = request.url.path.split("/team-a-static-abc/", 1)[1]
            with lock:
                enter = barrier_entries < 2
                if enter:
                    barrier_entries += 1
            if enter:
                delete_barrier.wait()
            with lock:
                deleted.append(key)
            return httpx.Response(204)
        raise AssertionError(f"Unexpected S3 method {request.method}")

    stats = provision.prune_static_assets(
        api,
        name="team-a",
        bucket="team-a-static-abc",
        region="us-east-1",
        state_path=state_path,
        active_build_sha="3" * 40,
        active_objects={keep_key: 100},
        keep_builds=1,
        put_ops=2,
        transport=httpx.MockTransport(handler),
        now=t0,
        max_workers=3,
    )
    assert sorted(deleted) == sorted(del_keys)
    assert stats == {
        "list_ops": 1,
        "delete_ops": 4,
        "deleted_count": 4,
        "deleted_bytes": 100,
        "retired_30d_bytes": 100,
        "retained_builds": 1,
        "cumulative_class_a_ops": 7,  # put(2) + list(1) + delete(4)
    }
    assert len(created_clients) == 1
    client, limits = created_clients[0]
    assert client.is_closed
    assert limits is not None
    assert limits.max_connections == 3
    assert limits.max_keepalive_connections == 3
    assert api.access_keys == []

    # Partial DELETE failure keeps previous retained_builds and waits for in-flight threads before key cleanup.
    prev_retained = json.loads(state_path.read_text())["retained_builds"]
    in_flight = 0
    in_flight_at_delete: list[int] = []
    fail_lock = threading.Lock()
    failed_once = False
    slow_started = threading.Event()
    fail_sent = threading.Event()

    class _TrackingAPI(_SyntheticStaticFOSAPI):
        def request(self, method, path, payload=None, *, form=False):
            if method == "DELETE" and path.startswith("/resources/object-storage/access-keys/"):
                with fail_lock:
                    in_flight_at_delete.append(in_flight)
            return super().request(method, path, payload, form=form)

    tracking_api = _TrackingAPI()

    def failing_handler(request: httpx.Request) -> httpx.Response:
        nonlocal in_flight, failed_once
        with fail_lock:
            in_flight += 1
        try:
            if request.method == "GET":
                xml = (
                    '<ListBucketResult xmlns="http://s3.amazonaws.com/doc/2006-03-01/">'
                    "<IsTruncated>false</IsTruncated>"
                    + "".join(f"<Contents><Key>{k}</Key><Size>10</Size></Contents>" for k in del_keys)
                    + "</ListBucketResult>"
                )
                return httpx.Response(200, content=xml.encode(), headers={"Content-Type": "application/xml"})
            if request.method == "DELETE":
                with fail_lock:
                    first = not failed_once
                    if first:
                        failed_once = True
                if first:
                    assert slow_started.wait(timeout=5.0)
                    fail_sent.set()
                    return httpx.Response(403)
                if not slow_started.is_set():
                    slow_started.set()
                    assert fail_sent.wait(timeout=5.0)
                return httpx.Response(204)
            raise AssertionError(f"Unexpected S3 method {request.method}")
        finally:
            with fail_lock:
                in_flight -= 1

    with pytest.raises(provision.APIError) as exc_info:
        provision.prune_static_assets(
            tracking_api,
            name="team-a",
            bucket="team-a-static-abc",
            region="us-east-1",
            state_path=state_path,
            active_build_sha="4" * 40,
            active_objects={keep_key: 100},
            keep_builds=1,
            transport=httpx.MockTransport(failing_handler),
            now=t0,
            max_workers=2,
        )
    assert exc_info.value.status == 403
    assert in_flight_at_delete == [0]
    assert tracking_api.access_keys == []
    saved = json.loads(state_path.read_text())
    assert saved["retained_builds"] == prev_retained
    assert saved["cumulative_class_a_ops"] > 7
