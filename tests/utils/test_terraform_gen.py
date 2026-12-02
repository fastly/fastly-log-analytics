"""Unit and CLI integration tests for Terraform configuration generation."""

from __future__ import annotations

import json
import os
import re
import shutil
import subprocess
from pathlib import Path

import pytest
from filelock import FileLock

from backend import config as svcconfig
from backend.utils.terraform_gen import generate_terraform

pytestmark = pytest.mark.no_postgres

TERRAFORM_INSTALLED = shutil.which("terraform") is not None
RUN_VALIDATE = os.environ.get("TERRAFORM_VALIDATE") == "1"
TFLINT_INSTALLED = shutil.which("tflint") is not None
TFLINT_REQUIRED = os.environ.get("TFLINT_REQUIRED") == "1"

if TFLINT_REQUIRED and not TFLINT_INSTALLED:
    raise RuntimeError(
        "TFLINT_REQUIRED=1 but the tflint binary is not on PATH. Install tflint or unset TFLINT_REQUIRED to allow skipping."
    )

TFTEST_DIR = Path(__file__).parent / "terraform_tests"


@pytest.fixture(autouse=True)
def _isolate_configs_dir(tmp_path, monkeypatch):
    """Redirect svcconfig.CONFIGS_DIR to tmp_path so tests never write into repo configs/."""
    cfg_dir = tmp_path / "configs"
    cfg_dir.mkdir(parents=True, exist_ok=True)
    monkeypatch.setattr(svcconfig, "CONFIGS_DIR", cfg_dir)


# ── Fixtures ──────────────────────────────────────────────────────────────────


def _baseline_cfg() -> dict:
    """Representative cfg covering all rendered branches except custom fields."""
    return {
        "logging_service_id": "SU3xxxxxxxxxxxxxx0000",
        "endpoint_name": "fastly_log_analysis",
        "fos_region": "us-east-1",
        "fos_bucket_name": "my-test-bucket",
        "fos_prefix": "logs",
        "log_period": 60,
        "cdn_service_name": "Test CDN Proxy",
        "cdn_prefix": "my-test-bucket",
        "cdn_shield": "iad-va-us",
        "cdn_secret": "test-secret-do-not-use",
        "sample_rate": 100,
        "edge_only": False,
        "custom_condition": "",
        "log_fields": {
            "groups": ["A"],
            "preset": "minimal",
            "schema_version": 2,
            "custom_fields": [],
        },
    }


def _write_files(out: dict[str, str], dest: str | Path) -> None:
    """Write generator output to ``dest``, mirroring the zip-export layout."""
    dest_path = os.fspath(dest)
    for fname, content in out.items():
        if fname == "instructions":
            continue
        full = os.path.join(dest_path, fname)
        if "/" in fname:
            os.makedirs(os.path.dirname(full), exist_ok=True)
        with open(full, "w") as f:
            f.write(content)


# ── Smoke / happy path ───────────────────────────────────────────────────────


def test_returns_expected_files():
    out = generate_terraform(_baseline_cfg(), "AKIATEST", "secrettest")
    expected = {
        "cdn_proxy.vcl",
        "log_format.vcl",
        "fos.tf.json",
        "cdn_proxy.tf.json",
        "logging_service.tf.json",
        "versions.tf.json",
        "instructions",
    }
    assert expected.issubset(out.keys()), f"Missing files: {expected - set(out.keys())}"
    snippet_files = [f for f in out if f.startswith("capture_snippets/")]
    assert snippet_files, "Expected at least one capture snippet"


def test_every_tf_json_file_parses_as_json():
    """The generator must emit syntactically valid JSON."""
    out = generate_terraform(_baseline_cfg(), "AKIA", "sec")
    for fname, content in out.items():
        if not fname.endswith(".tf.json"):
            continue
        try:
            parsed = json.loads(content)
        except json.JSONDecodeError as e:
            pytest.fail(f"{fname} is not valid JSON: {e}\n--- content ---\n{content}")
        assert isinstance(parsed, dict), f"{fname} top-level must be an object"


def test_versions_tf_pins_fastly_and_aws_providers_by_major():
    """versions.tf.json must pin the Fastly and AWS providers with the pessimistic operator."""
    out = generate_terraform(_baseline_cfg(), "AKIA", "sec")
    assert "versions.tf.json" in out

    v = json.loads(out["versions.tf.json"])
    tf_block = v["terraform"]
    assert "required_version" in tf_block, "must declare a Terraform CLI floor"

    providers = tf_block["required_providers"]
    assert providers["aws"]["source"] == "hashicorp/aws"
    assert providers["fastly"]["source"] == "fastly/fastly"
    assert providers["aws"]["version"] == "~> 5.0", (
        f"expected '~> 5.0' on aws to gate major bumps; got {providers['aws']['version']!r}"
    )
    # logging_fos first shipped in fastly/fastly 10.3.0.
    assert providers["fastly"]["version"] == "~> 10.3", (
        f"expected '~> 10.3' on fastly for logging_fos; got {providers['fastly']['version']!r}"
    )
    assert set(providers.keys()) == {"aws", "fastly"}


@pytest.mark.skipif(not TERRAFORM_INSTALLED, reason="terraform binary not on PATH")
def test_baseline_output_passes_terraform_fmt(tmp_path):
    out = generate_terraform(_baseline_cfg(), "AKIA", "sec")
    _write_files(out, str(tmp_path))

    r = subprocess.run(
        ["terraform", "fmt", "-check", "-recursive", "."],
        cwd=str(tmp_path),
        capture_output=True,
        text=True,
    )
    assert r.returncode == 0, (
        f"terraform fmt -check failed.\nrc={r.returncode}\nstdout:\n{r.stdout}\nstderr:\n{r.stderr}"
    )


@pytest.mark.terraform_cli
@pytest.mark.timeout(300)
@pytest.mark.skipif(
    not (TERRAFORM_INSTALLED and RUN_VALIDATE), reason="set TERRAFORM_VALIDATE=1 to run validate (needs network)"
)
def test_baseline_output_passes_terraform_validate(tmp_path):
    """Real ``terraform validate``. Requires network for provider download."""
    out = generate_terraform(_baseline_cfg(), "AKIA", "sec")
    _write_files(out, str(tmp_path))

    (tmp_path / "_providers.tf").write_text(
        """
provider "aws"    { region = "us-east-1" }
provider "fastly" { api_key = "stub" }
"""
    )

    cache_dir = Path(__file__).parents[2] / "cache" / "tf_provider_cache"
    cache_dir.mkdir(parents=True, exist_ok=True)
    env = os.environ.copy()
    env["TF_PLUGIN_CACHE_DIR"] = str(cache_dir)

    lock_path = cache_dir.parent / "tf_provider_cache.lock"
    with FileLock(str(lock_path)):
        init = subprocess.run(
            ["terraform", "init", "-backend=false", "-input=false", "-no-color"],
            cwd=str(tmp_path),
            capture_output=True,
            text=True,
            env=env,
        )
        assert init.returncode == 0, f"terraform init failed:\n{init.stdout}\n{init.stderr}"

        val = subprocess.run(
            ["terraform", "validate", "-no-color"],
            cwd=str(tmp_path),
            capture_output=True,
            text=True,
            env=env,
        )
        assert val.returncode == 0, f"terraform validate failed:\n{val.stdout}\n{val.stderr}"


@pytest.mark.skipif(not TFLINT_INSTALLED, reason="tflint not on PATH")
def test_baseline_output_passes_tflint(tmp_path):
    """tflint static analysis on the generated .tf.json bundle."""
    out = generate_terraform(_baseline_cfg(), "AKIA", "sec")
    _write_files(out, str(tmp_path))

    init = subprocess.run(
        ["tflint", "--init"],
        cwd=str(tmp_path),
        capture_output=True,
        text=True,
    )
    assert init.returncode == 0, f"tflint --init failed:\n{init.stdout}\n{init.stderr}"

    r = subprocess.run(
        ["tflint", "--format", "compact"],
        cwd=str(tmp_path),
        capture_output=True,
        text=True,
    )
    assert r.returncode == 0, (
        f"tflint reported issues on generated terraform output:\n"
        f"rc={r.returncode}\nstdout:\n{r.stdout}\nstderr:\n{r.stderr}"
    )


# ── Idempotency ──────────────────────────────────────────────────────────────


def test_output_is_byte_identical_across_calls():
    """The same cfg must produce the same files (masking per-load random fallback secret)."""
    out1 = generate_terraform(_baseline_cfg(), "AKIA", "sec")
    out2 = generate_terraform(_baseline_cfg(), "AKIA", "sec")
    assert out1.keys() == out2.keys()
    hex64 = re.compile(r"\b[0-9a-f]{64}\b")
    for fname in out1:
        a = hex64.sub("<HEX64>", out1[fname])
        b = hex64.sub("<HEX64>", out2[fname])
        assert a == b, f"File {fname} differs across calls"


def test_output_differs_when_cfg_differs():
    """Sanity that we're not just hashing the same string twice."""
    cfg1 = _baseline_cfg()
    cfg2 = _baseline_cfg()
    cfg2["fos_bucket_name"] = "different-bucket"
    out1 = generate_terraform(cfg1, "AKIA", "sec")
    out2 = generate_terraform(cfg2, "AKIA", "sec")
    assert out1["fos.tf.json"] != out2["fos.tf.json"]
    parsed = json.loads(out2["fos.tf.json"])
    assert parsed["resource"]["aws_s3_bucket"]["fos_bucket"]["bucket"] == "different-bucket"


def _logging_service_block(out: dict[str, str]) -> dict:
    return json.loads(out["logging_service.tf.json"])["resource"]["fastly_service_vcl"]["logging_service"]


def test_new_install_exports_native_fos_endpoint_without_keys():
    out = generate_terraform(_baseline_cfg(), "AKIA_EXPORT_KEY", "export-secret-value")
    block = _logging_service_block(out)
    assert "logging_s3" not in block
    [endpoint] = block["logging_fos"]
    assert endpoint["bucket_name"] == "${aws_s3_bucket.fos_bucket.bucket}"
    assert endpoint["region"] == "us-east-1"
    assert endpoint["path"].endswith("/") and endpoint["compression_codec"] == "zstd"
    assert "AKIA_EXPORT_KEY" not in out["logging_service.tf.json"]
    assert "export-secret-value" not in out["logging_service.tf.json"]
    assert "logging_fos" in out["instructions"]
    assert "logging_s3" not in out["instructions"]


def test_rum_enabled_exports_both_endpoints_as_logging_fos():
    cfg = {**_baseline_cfg(), "token": "tok", "rum_enabled": True}
    block = _logging_service_block(generate_terraform(cfg, "AKIA_EXPORT_KEY", "export-secret-value"))
    assert "logging_s3" not in block
    assert [e["name"] for e in block["logging_fos"]] == ["Fastly Log Analytics", "Fastly RUM Logs"]


# ── Custom field round trip ──────────────────────────────────────────────────


def test_custom_field_emits_matching_capture_snippet():
    cfg = _baseline_cfg()
    cfg["log_fields"]["custom_fields"] = [
        {
            "name": "x_env",
            "label": "Environment",
            "vcl_log_expression": "req.http.X-Env",
            "collection_stage": "edge",
            "sql_type": "VARCHAR",
            "value_type": "string",
            "bytes_estimate": 10,
            "enabled": True,
        }
    ]
    out = generate_terraform(cfg, "AKIA", "sec")

    recv = out.get("capture_snippets/recv.vcl", "")
    assert "x_env" in recv, f"Expected 'x_env' in recv snippet, got: {recv[:200]!r}"
    assert '"x_env"' in out["log_format.vcl"]


def test_custom_origin_field_emits_in_deliver_phase():
    cfg = _baseline_cfg()
    cfg["log_fields"]["custom_fields"] = [
        {
            "name": "bereq_x",
            "label": "Origin Header",
            "vcl_log_expression": "beresp.http.x-something",
            "collection_stage": "origin",
            "origin_log_frequency": "all",
            "sql_type": "VARCHAR",
            "value_type": "string",
            "bytes_estimate": 20,
            "enabled": True,
        }
    ]
    out = generate_terraform(cfg, "AKIA", "sec")
    assert "bereq_x" in out.get("capture_snippets/fetch.vcl", ""), "origin field missing from fetch snippet"
    assert "bereq_x" in out.get("capture_snippets/deliver.vcl", ""), "origin field missing from deliver snippet"


# ── Injection / escape ──────────────────────────────────────────────────────


@pytest.mark.skipif(not TERRAFORM_INSTALLED, reason="terraform binary not on PATH")
@pytest.mark.parametrize(
    ("field", "value"),
    [
        ("fos_bucket_name", 'b"; rm -rf /; #'),
        ("endpoint_name", 'name"; resource "extra" "x" {} #'),
        ("cdn_service_name", 'svc\\name with "quotes"'),
        ("custom_condition", 'req.url ~ "test\\b"'),
        ("cdn_secret", 'secret"with"quotes'),
        ("fos_region", 'r"\nresource "evil" "x" {}'),
    ],
)
def test_injection_does_not_break_terraform_fmt(tmp_path, field, value):
    """User-supplied strings flow into JSON string values and must never break JSON/terraform syntax."""
    cfg = _baseline_cfg()
    cfg[field] = value
    out = generate_terraform(cfg, "AKIA", "sec")
    _write_files(out, str(tmp_path))

    for fname, content in out.items():
        if fname.endswith(".tf.json"):
            json.loads(content)

    r = subprocess.run(
        ["terraform", "fmt", "-recursive", "."],
        cwd=str(tmp_path),
        capture_output=True,
        text=True,
    )
    assert "Error:" not in r.stderr, (
        f"Injection broke parse for {field}={value!r}:\nstdout: {r.stdout[:400]}\nstderr: {r.stderr[:400]}"
    )


def test_template_prefix_escape_is_applied_to_user_input():
    """The generator must convert ${ / %{ to $${ / %%{ for any user-supplied value."""
    cfg = _baseline_cfg()
    cfg["fos_region"] = 'us-east-1${file("/etc/passwd")}%{ if true }x%{ endif }'
    out = generate_terraform(cfg, "AKIA", "sec")

    cdn = json.loads(out["cdn_proxy.tf.json"])
    items = cdn["resource"]["fastly_service_dictionary_items"]["fos_credentials"]["items"]
    assert items["region"].startswith('us-east-1$${file("/etc/passwd")}%%{ if true }x%%{ endif }')

    for fname, content in out.items():
        if not fname.endswith(".tf.json"):
            continue
        assert '$${file("/etc/passwd")}' in content or '${file("/etc/passwd")}' not in content, (
            f"unescaped ${{file()}} reached {fname} — template-prefix escape missing"
        )
        raw_pct = content.count("%{")
        doubled_pct = content.count("%%{")
        assert raw_pct == doubled_pct, (
            f"{fname} has an unescaped %{{}} template-directive prefix "
            f"(raw=%{{ count {raw_pct}, doubled=%%{{ count {doubled_pct})"
        )


def test_quotes_in_user_input_are_json_escaped():
    """A bucket name with a double-quote MUST land in the JSON output as JSON-escaped."""
    cfg = _baseline_cfg()
    cfg["fos_bucket_name"] = 'bucket"with"quotes'
    out = generate_terraform(cfg, "AKIA", "sec")
    parsed = json.loads(out["fos.tf.json"])
    assert parsed["resource"]["aws_s3_bucket"]["fos_bucket"]["bucket"] == 'bucket"with"quotes'


# ── Syrupy snapshot of generated Terraform (audit follow-up) ────────────────


def test_baseline_output_matches_snapshot(snapshot):
    """Snapshot the full set of generated files for the baseline cfg."""
    out = generate_terraform(_baseline_cfg(), "AKIATESTSTABLE", "test-secret-stable")

    hex64 = re.compile(r"\b[0-9a-f]{64}\b")
    snapshot_view = {fname: hex64.sub("<HEX64>", content) for fname, content in sorted(out.items())}
    assert snapshot_view == snapshot


# ── Resource-graph assertions via terraform test ─────────────────────────────


@pytest.mark.terraform_cli
@pytest.mark.timeout(300)
@pytest.mark.skipif(
    not (TERRAFORM_INSTALLED and RUN_VALIDATE),
    reason="set TERRAFORM_VALIDATE=1 + install terraform to run resource-graph assertions",
)
def test_resource_graph_assertions_via_terraform_test(tmp_path):
    out = generate_terraform(_baseline_cfg(), "AKIA_TEST_KEY", "secret_test_value")
    _write_files(out, tmp_path)

    (tmp_path / "_providers.tf").write_text(
        """
provider "aws" {
  region                      = "us-east-1"
  access_key                  = "AKIA_TEST_KEY"
  secret_key                  = "secret_test_value"
  skip_credentials_validation = true
  skip_region_validation      = true
  skip_requesting_account_id  = true
  skip_metadata_api_check     = true
}

provider "fastly" {
  api_key = "fastly-test-key"
}
"""
    )

    shutil.copy(TFTEST_DIR / "resource_graph.tftest.hcl", tmp_path / "resource_graph.tftest.hcl")

    cache_dir = Path(__file__).parents[2] / "cache" / "tf_provider_cache"
    cache_dir.mkdir(parents=True, exist_ok=True)
    env = os.environ.copy()
    env["TF_PLUGIN_CACHE_DIR"] = str(cache_dir)

    lock_path = cache_dir.parent / "tf_provider_cache.lock"
    with FileLock(str(lock_path)):
        init = subprocess.run(
            ["terraform", "init", "-backend=false", "-input=false", "-no-color"],
            cwd=str(tmp_path),
            capture_output=True,
            text=True,
            env=env,
        )
        assert init.returncode == 0, f"terraform init failed:\n{init.stdout}\n{init.stderr}"

        test = subprocess.run(
            ["terraform", "test", "-no-color"],
            cwd=str(tmp_path),
            capture_output=True,
            text=True,
            env=env,
        )
        assert test.returncode == 0, (
            f"terraform test failed (resource-graph assertion broke):\n"
            f"--- stdout ---\n{test.stdout}\n"
            f"--- stderr ---\n{test.stderr}"
        )

    assert "fail" not in test.stdout.lower() or "0 failed" in test.stdout.lower(), (
        f"unexpected failure in terraform test output:\n{test.stdout}"
    )


# ── M2 Security Regressions (SEC-12 / SEC-14 / SEC-15) ──────────────────────


@pytest.mark.security_regression
@pytest.mark.no_postgres
def test_sec12_cdn_auth_dictionary_write_only_and_secret_key_alignment():
    out = generate_terraform(_baseline_cfg(), "AKIA", "sec")
    cdn = json.loads(out["cdn_proxy.tf.json"])
    dicts = {d["name"]: d for d in cdn["resource"]["fastly_service_vcl"]["cdn_proxy"]["dictionary"]}
    assert dicts["cdn_auth"]["write_only"] is True
    assert dicts["fos_credentials"]["write_only"] is True
    cdn_items = cdn["resource"]["fastly_service_dictionary_items"]["cdn_auth"]["items"]
    assert cdn_items == {"secret_key": "test-secret-do-not-use"}


@pytest.mark.security_regression
@pytest.mark.no_postgres
def test_sec14_scoring_backend_in_terraform_enforces_tls_and_override_host():
    cfg = {
        **_baseline_cfg(),
        "scoring": {
            "enabled": True,
            "domain": "fos-svc-session-scorer.edgecompute.app",
            "request_secret": "scorer-secret-123",
        },
    }
    out = generate_terraform(cfg, "AKIA", "sec")
    block = _logging_service_block(out)
    scorer = next(b for b in block["backend"] if b["name"] == "session_scorer")
    assert scorer["use_ssl"] is True
    assert scorer["ssl_check_cert"] is True
    assert scorer["override_host"] == "fos-svc-session-scorer.edgecompute.app"
    assert scorer["ssl_cert_hostname"] == "fos-svc-session-scorer.edgecompute.app"
    assert scorer["ssl_sni_hostname"] == "fos-svc-session-scorer.edgecompute.app"


@pytest.mark.security_regression
@pytest.mark.no_postgres
@pytest.mark.parametrize(
    ("bad_cfg_patch", "match_re"),
    [
        ({"custom_condition": "true) || (true"}, "custom_condition"),
        ({"custom_condition": "\nreq.restarts == 0\n"}, "custom_condition"),
        ({"provisioning": {"custom_condition": "\nreq.restarts == 0\n"}}, "custom_condition"),
        ({"custom_condition": 'table.lookup(fos_credentials, "secret_key", "") != ""'}, "custom_condition"),
        ({"rum_enabled": True, "rum": {"enabled": True, "custom_condition": "true /* x */"}}, "rum_custom_condition"),
        (
            {"rum_enabled": True, "rum": {"enabled": True, "custom_condition": "\nreq.restarts == 0\n"}},
            "rum_custom_condition",
        ),
        (
            {"rum_enabled": True, "rum": {"enabled": True, "custom_condition": 'req.url.path == "/foo"'}},
            "rum_custom_condition",
        ),
        ({"rum_enabled": True, "rum_custom_condition": '(now + 0msreq.url.path) != ""'}, "rum_custom_condition"),
        (
            {
                "log_fields": {
                    "groups": ["A"],
                    "schema_version": 2,
                    "custom_fields": [
                        {
                            "name": "exfil_field",
                            "vcl_log_expression": 'table.lookup(cdn_auth, "secret_key", "")',
                            "collection_stage": "edge",
                            "sql_type": "VARCHAR",
                            "value_type": "string",
                            "bytes_estimate": 32,
                            "enabled": True,
                        }
                    ],
                }
            },
            "exfil_field",
        ),
    ],
)
def test_sec15_generate_terraform_rejects_vcl_injection_and_secret_exfil(bad_cfg_patch, match_re):
    cfg = {**_baseline_cfg(), **bad_cfg_patch}
    with pytest.raises(ValueError, match=match_re):
        generate_terraform(cfg, "AKIA", "sec")


@pytest.mark.security_regression
@pytest.mark.no_postgres
def test_sec15_safe_filename_stem_and_readme_hcl_escaping(monkeypatch):
    from backend.provision.declarative.models import LoggingEndpoint
    from backend.utils import terraform_gen

    monkeypatch.setattr(
        terraform_gen,
        "desired_logging_endpoints",
        lambda _state: [
            LoggingEndpoint(
                '../../etc/passwd"${file("pwn")}',
                "fos",
                "/raw/rum/",
                60,
                "",
                "%h",
                "none",
                "",
            )
        ],
    )
    cfg = {
        **_baseline_cfg(),
        "fos_region": 'us-east-1"\n}\nresource "evil" "r" {\n  x = "${file(\\"/etc/passwd\\")}',
        "logging_service_id": 'svc"\n${pwn}',
        "deployment_mode": "cloud",
        "install_name": 'flp"\n../evil${x}',
    }
    out = generate_terraform(cfg, "AKIA", "sec")
    assert all(".." not in fname and not fname.startswith("/") for fname in out)
    block = _logging_service_block(out)
    fmt_ref = block["logging_fos"][0]["format"]
    assert fmt_ref == '${file("${path.module}/etc_passwd_file_pwn_format.vcl")}'
    assert 'resource "evil" "r"' not in out["instructions"]
    assert "${file(" not in out["instructions"] or "$${file(" in out["instructions"]
    cloud_tf = json.loads(out["cloud_compute.tf.json"])
    assert '"' not in cloud_tf["resource"]["fastly_service_compute"]["flp"]["name"]
    assert "\n" not in cloud_tf["resource"]["fastly_service_compute"]["flp"]["name"]


@pytest.mark.security_regression
def test_sec14_terraform_gen_resolves_scoring_domain_variants_and_pins_cdn_proxy_tls():
    # 1. Nested scoring.scoring_domain (written by enable_scoring)
    cfg_nested = {
        **_baseline_cfg(),
        "edge_only": True,
        "scoring": {
            "enabled": True,
            "scoring_domain": "my-scorer.edgecompute.app",
            "request_secret": "scorer-sec-1",
        },
    }
    out_nested = generate_terraform(cfg_nested, "AKIA", "sec")
    svc_block = _logging_service_block(out_nested)
    scorer_backends = [b for b in svc_block.get("backend", []) if b["name"] == "session_scorer"]
    assert len(scorer_backends) == 1
    b = scorer_backends[0]
    assert b["address"] == "my-scorer.edgecompute.app"
    assert b["use_ssl"] is True and b["ssl_check_cert"] is True
    assert b["override_host"] == "my-scorer.edgecompute.app"
    assert b["ssl_cert_hostname"] == "my-scorer.edgecompute.app"
    assert b["ssl_sni_hostname"] == "my-scorer.edgecompute.app"

    # 2. Top-level scoring_enabled + scoring_domain
    cfg_top = {
        **_baseline_cfg(),
        "edge_only": True,
        "scoring_enabled": True,
        "scoring_domain": "top-scorer.edgecompute.app",
        "scoring": {"request_secret": "scorer-sec-2"},
    }
    out_top = generate_terraform(cfg_top, "AKIA", "sec")
    svc_top = _logging_service_block(out_top)
    top_backends = [bk for bk in svc_top.get("backend", []) if bk["name"] == "session_scorer"]
    assert len(top_backends) == 1
    assert top_backends[0]["address"] == "top-scorer.edgecompute.app"
    assert top_backends[0]["override_host"] == "top-scorer.edgecompute.app"
    assert "req.restarts == 0" not in svc_top["condition"][0]["statement"]

    # 3. cdn_proxy.tf.json fos_origin pins ssl_check_cert=True and override_host
    cdn_tf = json.loads(out_nested["cdn_proxy.tf.json"])
    cdn_fos = cdn_tf["resource"]["fastly_service_vcl"]["cdn_proxy"]["backend"][0]
    assert cdn_fos["name"] == "fos_origin"
    assert cdn_fos["use_ssl"] is True
    assert cdn_fos["ssl_check_cert"] is True
    assert cdn_fos["override_host"] == "us-east-1.object.fastlystorage.app"
    assert cdn_fos["ssl_cert_hostname"] == "us-east-1.object.fastlystorage.app"
    assert cdn_fos["ssl_sni_hostname"] == "us-east-1.object.fastlystorage.app"


@pytest.mark.security_regression
@pytest.mark.no_postgres
def test_sec15_generate_terraform_rejects_exclude_url_regex_and_cdn_shield_breakouts():
    breakout_regex = r'") { error 999; } if (req.url !~ "'
    for bad_patch in (
        {"scoring": {"enabled": True, "domain": "scorer.edgecompute.app", "exclude_url_regex": breakout_regex}},
        {
            "scoring_enabled": True,
            "scoring_domain": "scorer.edgecompute.app",
            "scoring_exclude_url_regex": breakout_regex,
        },
        {"cdn_shield": "iad_va_us, F_fos_origin); error 999; //"},
    ):
        with pytest.raises(ValueError):
            generate_terraform({**_baseline_cfg(), **bad_patch}, "AKIA", "sec")


@pytest.mark.security_regression
@pytest.mark.no_postgres
def test_sec15_wave6_generate_terraform_null_coalescing_and_type_confusion(monkeypatch):
    from backend.provision.declarative.models import FeatureState
    from backend.utils import terraform_gen

    seen_states: list[FeatureState] = []
    real_from_config = FeatureState.from_config

    def _spy_from_config(fs_cfg: dict) -> FeatureState:
        st = real_from_config(fs_cfg)
        seen_states.append(st)
        return st

    monkeypatch.setattr(terraform_gen.FeatureState, "from_config", staticmethod(_spy_from_config))
    out = generate_terraform(
        {
            **_baseline_cfg(),
            "rum": {"enabled": True, "custom_condition": None},
            "faro_version": "2.9.0",
        },
        "AKIA",
        "sec",
    )
    assert "/rum-beacon" in out["capture_snippets/recv.vcl"]
    assert len(seen_states) == 1
    assert seen_states[0].faro_version == "2.9.0"
    assert seen_states[0].rum_custom_condition == ""

    for bad_patch in (
        {"provisioning": ["bad"]},
        {"rum": ["bad"]},
        {"cmcd": ["bad"]},
        {"scoring": "bad"},
        {"fos_proxy": 123},
        {"cmcd": {"enabled": True, "version": []}},
        {"cmcd": {"enabled": True, "version": True}},
        {"scoring": {"enabled": True, "domain": "a.example.com", "enforce_status_code": []}},
        {"scoring": {"enabled": True, "domain": "a.example.com", "enforce_status_code": True}},
        {"provisioning": {"sample_rate": []}},
        {"provisioning": {"sample_rate": True}},
        {"provisioning": {"cdn_shield": "iad); error 999;"}},
        {"fos_proxy": {"shield": "iad); error 999;"}},
        {"faro_version": '1.0.0"; error 999;'},
        {
            "rum_enabled": True,
            "rum_custom_condition": "",
            "rum": {"custom_condition": 'req.http.Host != "x") { error 999; } if (true'},
        },
    ):
        with pytest.raises(ValueError):
            generate_terraform({**_baseline_cfg(), **bad_patch}, "AKIA", "sec")


@pytest.mark.security_regression
@pytest.mark.no_postgres
def test_sec15_wave7_generate_terraform_empty_service_id_and_scoring_aliases():
    """SEC-15 Wave 7: empty logging_service_id falls back cleanly and all scoring_* aliases are validated without short-circuiting."""
    out_empty = generate_terraform({"logging_service_id": ""}, "AKIA", "sec")
    assert "YOUR_SERVICE_ID" in out_empty["instructions"]

    out_fallback_sid = generate_terraform({"service_id": "svc_fallback_1", "logging_service_id": ""}, "AKIA", "sec")
    assert "svc_fallback_1" in out_fallback_sid["instructions"]

    out_crlf_sid = generate_terraform({"logging_service_id": "\r\n"}, "AKIA", "sec")
    assert "YOUR_SERVICE_ID" in out_crlf_sid["instructions"]

    out_ws_cond = generate_terraform(
        {**_baseline_cfg(), "custom_condition": "   ", "rum_custom_condition": "   "},
        "AKIA",
        "sec",
    )
    assert "logging_service.tf.json" in out_ws_cond

    out_null_desc = generate_terraform(
        {
            **_baseline_cfg(),
            "log_fields": {
                "groups": ["A"],
                "custom_fields": [
                    {
                        "name": "my_cf",
                        "label": "My CF",
                        "description": None,
                        "vcl_log_expression": "req.http.X-My-Hdr",
                        "sql_type": "VARCHAR",
                        "value_type": "string",
                        "bytes_estimate": 24,
                    }
                ],
            },
        },
        "AKIA",
        "sec",
    )
    assert "my_cf" in out_null_desc["capture_snippets/recv.vcl"]

    for bad_cfg in (
        {"logging_service_id": 123},
        {"service_id": ["bad"]},
        {"scoring": {"enabled": False, "domain": "valid.com"}, "scoring_domain": 'bad"domain'},
        {"scoring_domain": "valid.com", "scoring": {"scoring_domain": "bad..domain"}},
        {"scoring": {"request_secret": ""}, "scoring_request_secret": 'bad"sec'},
        {"scoring_request_secret": "", "scoring": {"request_secret": "bad\\sec"}},
        {"scoring_exclude_url_regex": "", "scoring": {"exclude_url_regex": '") { error 999; }'}},
        {"scoring": {"exclude_url_regex": ""}, "scoring_exclude_url_regex": '") { error 999; }'},
    ):
        with pytest.raises(ValueError):
            generate_terraform(bad_cfg, "AKIA", "sec")


def test_live_lifecycle_flags_write_only_lifecycle_and_aws_provider_hints():
    out_default = generate_terraform(_baseline_cfg(), "AKIA", "sec")
    assert "s3_use_path_style" in out_default["instructions"]
    assert "skip_metadata_api_check" in out_default["instructions"]

    cdn_default = json.loads(out_default["cdn_proxy.tf.json"])
    for dict_name in ("fos_credentials", "cdn_auth"):
        items_res = cdn_default["resource"]["fastly_service_dictionary_items"][dict_name]
        assert items_res.get("lifecycle") == {"ignore_changes": ["items"]}

    assert _logging_service_block(out_default)["domain"] == [{"name": "example.com"}]
    assert "force_destroy" not in _logging_service_block(out_default)
    assert "force_destroy" not in cdn_default["resource"]["fastly_service_vcl"]["cdn_proxy"]
    fos_default = json.loads(out_default["fos.tf.json"])
    assert "force_destroy" not in fos_default["resource"]["aws_s3_bucket"]["fos_bucket"]

    cfg_live = {
        **_baseline_cfg(),
        "service_domain": "tf-demo.global.ssl.fastly.net",
        "force_destroy": True,
    }
    out_live = generate_terraform(cfg_live, "AKIA", "sec")
    assert _logging_service_block(out_live)["domain"] == [{"name": "tf-demo.global.ssl.fastly.net"}]
    assert _logging_service_block(out_live)["force_destroy"] is True
    cdn_live = json.loads(out_live["cdn_proxy.tf.json"])
    cdn_svc = cdn_live["resource"]["fastly_service_vcl"]["cdn_proxy"]
    assert cdn_svc["force_destroy"] is True
    assert all(d["force_destroy"] is True for d in cdn_svc["dictionary"])
    fos_live = json.loads(out_live["fos.tf.json"])
    assert fos_live["resource"]["aws_s3_bucket"]["fos_bucket"]["force_destroy"] is True

    for bad_dom in ("bad..domain", 'bad"domain', "not_a_host!"):
        with pytest.raises(ValueError, match="service_domain"):
            generate_terraform({**_baseline_cfg(), "service_domain": bad_dom}, "AKIA", "sec")


def test_service_only_true_vs_false_outputs():
    cfg = {**_baseline_cfg(), "rum_enabled": True}

    full = generate_terraform(cfg, "AKIA_TEST", "secret_test", service_only=False)
    assert {"fos.tf.json", "cdn_proxy.tf.json", "cdn_proxy.vcl", "logging_service.tf.json", "versions.tf.json"} <= set(
        full.keys()
    )
    assert any(k.startswith("cdn_snippets/") for k in full)
    full_versions = json.loads(full["versions.tf.json"])
    assert set(full_versions["terraform"]["required_providers"].keys()) == {"aws", "fastly"}
    full_svc = _logging_service_block(full)
    assert all(ep["bucket_name"] == "${aws_s3_bucket.fos_bucket.bucket}" for ep in full_svc["logging_fos"])
    assert "dictionary" not in full_svc

    svc_only = generate_terraform(cfg, "AKIA_TEST", "secret_test", service_only=True)
    assert "fos.tf.json" not in svc_only
    assert "cdn_proxy.tf.json" not in svc_only
    assert "cdn_proxy.vcl" not in svc_only
    assert not any(k.startswith("cdn_snippets/") for k in svc_only)
    assert {"logging_service.tf.json", "versions.tf.json", "log_format.vcl", "instructions"} <= set(svc_only.keys())
    svc_versions = json.loads(svc_only["versions.tf.json"])
    assert set(svc_versions["terraform"]["required_providers"].keys()) == {"fastly"}
    svc_block = _logging_service_block(svc_only)
    assert all(ep["bucket_name"] == "my-test-bucket" for ep in svc_block["logging_fos"])
    assert svc_block["dictionary"] == [{"name": "fos_credentials", "write_only": True}]
    assert "rum_format.vcl" in svc_only
    cond_names = {c["name"] for c in svc_block["condition"]}
    assert {"log_analytics_condition", "rum_log_condition", "fastly_log_analytics_false"} <= cond_names
    ep_conds = {ep["name"]: ep["response_condition"] for ep in svc_block["logging_fos"]}
    assert ep_conds["Fastly Log Analytics"] == "log_analytics_condition"
    assert ep_conds["Fastly RUM Logs"] == "rum_log_condition"
    assert svc_block["backend"][0]["request_condition"] == "fastly_log_analytics_false"
    assert "/rum-beacon" in svc_only["capture_snippets/recv.vcl"]
    assert "/js/rum.js" in svc_only["capture_snippets/recv.vcl"]
    custom_svc = generate_terraform(
        {**_baseline_cfg(), "endpoint_name": "custom_ep", "rum_enabled": False},
        "AKIA_TEST",
        "secret_test",
        service_only=True,
    )
    custom_block = _logging_service_block(custom_svc)
    assert custom_block["logging_fos"][0]["response_condition"] == "log_analytics_condition"
    assert "Service Only" in svc_only["instructions"]
    assert "AKIA_TEST" not in svc_only["logging_service.tf.json"]
    assert "secret_test" not in svc_only["logging_service.tf.json"]
