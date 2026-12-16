from __future__ import annotations

import contextlib
import json
import os
import re
import shutil
import socket
import subprocess
import threading
import time
import tomllib
from http.client import HTTPConnection
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[2]
OTEL_ENV = (
    "OTEL_EXPORTER",
    "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT",
    "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT",
)


def test_every_clickhouse_server_image_uses_the_chart_version() -> None:
    chart = yaml.safe_load((ROOT / "deploy/chart/clickhouse/values.yaml").read_text())
    version = chart["image"]["tag"]
    found = {}
    for path in (
        "docker-compose.yml",
        "docker-compose.prod.yml",
        "docker-compose.multipod.yml",
        ".github/workflows/e2e.yml",
        ".github/workflows/e2e-nightly.yml",
        ".github/workflows/perf-nightly.yml",
    ):
        found[path] = re.findall(r"image: clickhouse/clickhouse-server:(\S+)", (ROOT / path).read_text())
    assert all(found.values()), found
    assert {tag.removesuffix("-alpine") for tags in found.values() for tag in tags} == {version}, found


def test_custom_compose_tags_use_narrow_syntax_hook():
    config = yaml.safe_load((ROOT / ".pre-commit-config.yaml").read_text())
    hooks = [hook for repo in config["repos"] for hook in repo["hooks"] if hook["id"] == "check-yaml"]
    generic = next(hook for hook in hooks if "alias" not in hook)
    tagged = next(hook for hook in hooks if hook.get("alias") == "check-compose-tagged-yaml")
    assert tagged["args"] == ["--unsafe"]
    for filename in (
        "docker-compose.prod.yml",
        "docker-compose.admin-mtls.prod.yml",
    ):
        assert re.search(generic["exclude"], filename)
        assert re.search(tagged["files"], filename)
    for filename in (
        "docker-compose.yml",
        "docker-compose.admin-mtls.yml",
        "config.yml",
        ".github/workflows/ci.yml",
    ):
        assert not re.search(generic["exclude"], filename)
        assert not re.search(tagged["files"], filename)


@pytest.mark.no_postgres
def test_gitleaks_checkout_fetches_full_history_and_scan_stays_strict() -> None:
    workflow = yaml.safe_load((ROOT / ".github/workflows/ci.yml").read_text())
    backend_steps = workflow["jobs"]["backend"]["steps"]
    checkout = next(step for step in backend_steps if str(step.get("uses", "")).startswith("actions/checkout@"))
    install = next(step for step in backend_steps if step.get("name") == "Install gitleaks")
    scan = next(step for step in backend_steps if step.get("name") == "Secret scan (gitleaks)")

    assert checkout["uses"] == "actions/checkout@3d3c42e5aac5ba805825da76410c181273ba90b1"
    assert checkout["with"]["fetch-depth"] == 0
    assert "GITLEAKS_VERSION=8.30.1" in install["run"].splitlines()
    assert scan["run"] == "gitleaks detect --no-banner --redact --config .gitleaks.toml --exit-code 1"


@pytest.mark.no_postgres
def test_cloud_build_and_native_acceptance_still_run_when_browser_engine_tests_fail() -> None:
    workflow = yaml.safe_load((ROOT / ".github/workflows/ci.yml").read_text())
    steps = {step.get("name"): step for step in workflow["jobs"]["cloud-ci"]["steps"]}
    browser_ran = "steps.cloud_browser_test.outcome == 'failure'"

    assert steps["Cloud browser engine tests & STATIC_EXPORT verification"]["id"] == "cloud_browser_test"
    for name, needs in (
        ("Install Fastly CLI", browser_ran),
        ("Cloud release build with the Fastly CLI", "steps.fastly_cli.outcome == 'success'"),
        ("Install Cloud acceptance browser", browser_ran),
        ("Cloud native browser acceptance (CSP, engine, runtime)", "steps.cloud_playwright.outcome == 'success'"),
    ):
        condition = steps[name]["if"]
        assert "!cancelled()" in condition and needs in condition, name
        assert "continue-on-error" not in steps[name], name
    assert steps["Install Fastly CLI"]["id"] == "fastly_cli"
    assert steps["Install Cloud acceptance browser"]["id"] == "cloud_playwright"


@pytest.mark.parametrize(
    "path",
    [
        "docs/example.md",
        "CHANGELOG.md",
        "AGENTS.md",
        "configs/example.json",
    ],
)
@pytest.mark.no_postgres
def test_gitleaks_does_not_exempt_security_sensitive_documentation_or_configs(path: str) -> None:
    config = tomllib.loads((ROOT / ".gitleaks.toml").read_text())
    allowed_paths = config["allowlist"]["paths"]

    assert not any(re.search(pattern, path) for pattern in allowed_paths)


def _render_prod_compose(otel_values: dict[str, str] | None = None) -> dict:
    env = os.environ.copy()
    env.setdefault("POSTGRES_PASSWORD", "placeholder")
    env.setdefault("CLICKHOUSE_PASSWORD", "placeholder")
    env.setdefault("HIGH_SCALE_CURSOR_SECRET", "placeholder")
    for name in OTEL_ENV:
        env.pop(name, None)
    env.update(otel_values or {})
    result = subprocess.run(
        [
            "docker",
            "compose",
            "--env-file",
            "/dev/null",
            "-f",
            "docker-compose.yml",
            "-f",
            "docker-compose.prod.yml",
            "config",
            "--format",
            "json",
        ],
        cwd=ROOT,
        env=env,
        check=True,
        capture_output=True,
        text=True,
    )
    return json.loads(result.stdout)


def test_prod_compose_keeps_otel_export_disabled_by_default() -> None:
    backend_env = _render_prod_compose()["services"]["backend"]["environment"]

    assert backend_env["OTEL_EXPORTER"] == "none"
    assert backend_env["OTEL_EXPORTER_OTLP_METRICS_ENDPOINT"] == ""
    assert backend_env["OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"] == ""


def test_prod_compose_passes_operator_otel_settings_without_defaults() -> None:
    metrics = "metrics-endpoint-from-operator"
    traces = "traces-endpoint-from-operator"
    backend_env = _render_prod_compose(
        {
            "OTEL_EXPORTER": "otlp",
            "OTEL_EXPORTER_OTLP_METRICS_ENDPOINT": metrics,
            "OTEL_EXPORTER_OTLP_TRACES_ENDPOINT": traces,
        }
    )["services"]["backend"]["environment"]

    assert backend_env["OTEL_EXPORTER"] == "otlp"
    assert backend_env["OTEL_EXPORTER_OTLP_METRICS_ENDPOINT"] == metrics
    assert backend_env["OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"] == traces


@pytest.mark.no_postgres
def test_prod_compose_keeps_healthy_dependency_gates_and_a_shallow_backend_probe() -> None:
    services = _render_prod_compose()["services"]

    for name in ("backend", "worker"):
        conditions = {dep: spec["condition"] for dep, spec in services[name]["depends_on"].items()}
        assert conditions == {"postgres": "service_healthy", "clickhouse": "service_healthy"}, name
    probe = services["backend"]["healthcheck"]["test"][-1]
    assert "http://127.0.0.1:8000/api/health'" in probe
    assert "deep=" not in probe and '"status":"ok"' in probe


def test_standard_observability_verifier_is_copied_into_runtime_image() -> None:
    dockerfile = (ROOT / "backend/Dockerfile").read_text().split(" AS runner", 1)[1]
    assert "COPY --chown=app:app catalog_data/ ./catalog_data/" in dockerfile
    assert "COPY --chown=app:app frontend/public/geo/asn-names.tsv ./frontend/public/geo/" in dockerfile
    assert "COPY --chown=app:app scripts/dev/verify_observability.py scripts/dev/" in dockerfile
    assert "scripts/restore_from_fos.py" in dockerfile
    assert "--create-home" in dockerfile and "USER app" in dockerfile
    frontend_df = (ROOT / "frontend/Dockerfile").read_text()
    assert "'ca-certificates=" not in frontend_df


def test_local_and_multipod_compose_bind_loopback_and_wire_cursor_secret() -> None:
    for rel in ("docker-compose.yml", "docker-compose.multipod.yml"):
        raw = (ROOT / rel).read_text(encoding="utf-8")
        assert "HIGH_SCALE_CURSOR_SECRET=" in raw, f"{rel} missing HIGH_SCALE_CURSOR_SECRET"
        assert "SESSION_TOKEN_SECRET=" in raw, f"{rel} missing SESSION_TOKEN_SECRET"
    assert '"127.0.0.1:80:80"' in (ROOT / "docker-compose.yml").read_text(encoding="utf-8")


@pytest.mark.no_postgres
def test_deploy_validation_has_one_local_and_ci_entry_point() -> None:
    make = (ROOT / "Makefile").read_text().split("\ndeploy-validate:\n", 1)[1].split("\n\n", 1)[0]
    workflow = yaml.safe_load((ROOT / ".github/workflows/ci.yml").read_text())
    step = next(
        step
        for job in workflow["jobs"].values()
        for step in job.get("steps", [])
        if step.get("name") == "Deploy config validation (compose + helm chart)"
    )
    command = "bash scripts/validate_deploy_config.sh"
    assert make.strip() == command
    assert step["run"] == command
    assert step["env"]["REQUIRE_HELM"] == "1"


@pytest.mark.no_postgres
def test_deploy_validation_entry_point_runs_all_current_surfaces() -> None:
    missing = [command for command in ("docker", "helm") if not shutil.which(command)]
    if missing:
        pytest.skip(f"Missing deployment validation tools: {', '.join(missing)}")
    result = subprocess.run(
        ["bash", "scripts/validate_deploy_config.sh"],
        cwd=ROOT,
        capture_output=True,
        text=True,
        timeout=120,
    )
    assert result.returncode == 0, result.stderr
    expected = [
        "Validating Compose: docker-compose.yml",
        "Validating Compose: docker-compose.yml + docker-compose.prod.yml",
        "Validating Compose: docker-compose.multipod.yml",
        "Validating Compose: docker-compose.multipod.yml + docker-compose.observability.yml",
        "Validating Compose: docker-compose.yml + docker-compose.admin-mtls.yml",
        ("Validating Compose: docker-compose.yml + docker-compose.admin-mtls.yml + docker-compose.public-https.yml"),
        (
            "Validating Compose: docker-compose.yml + docker-compose.prod.yml"
            " + docker-compose.admin-mtls.yml + docker-compose.admin-mtls.prod.yml"
        ),
        "Validating Helm chart: deploy/chart/fastly-log-analytics",
        "Validating Helm chart: deploy/chart/clickhouse",
        "Validating Helm chart: deploy/chart/admin-gateway",
    ]
    assert [line for line in result.stdout.splitlines() if line.startswith("Validating ")] == expected
    assert result.stdout.splitlines()[-1] == "Deploy configuration validation passed."


def _minimal_observability_chart(*extra: str) -> list[dict]:
    result = subprocess.run(
        [
            "helm",
            "template",
            "telemetry-test",
            str(ROOT / "deploy/chart/fastly-log-analytics"),
            "--set",
            "global.privateObservability.enabled=true",
            "--set",
            "secrets.existingSecret=fixture-secret",
            *extra,
        ],
        check=True,
        capture_output=True,
        text=True,
        timeout=30,
    )
    return [doc for doc in yaml.safe_load_all(result.stdout) if doc]


def _assert_private_observability_network_policies(docs: list[dict]) -> None:
    policies = {
        doc["metadata"]["name"]: doc["spec"]
        for doc in docs
        if doc["kind"] == "NetworkPolicy" and "-telemetry-" in doc["metadata"]["name"]
    }
    expected = {
        "telemetry-test-fastly-log-analytics-telemetry-prometheus": {
            "selector": {
                "app.kubernetes.io/name": "fastly-log-analytics-prometheus",
                "app.kubernetes.io/instance": "telemetry-test",
            },
            "ports": [9090],
        },
        "telemetry-test-fastly-log-analytics-telemetry-tempo": {
            "selector": {
                "app.kubernetes.io/name": "fastly-log-analytics-tempo",
                "app.kubernetes.io/instance": "telemetry-test",
            },
            "ports": [4318, 3200],
        },
    }
    assert set(policies) == set(expected)
    for name, contract in expected.items():
        assert policies[name] == {
            "podSelector": {"matchLabels": contract["selector"]},
            "policyTypes": ["Ingress", "Egress"],
            "ingress": [
                {
                    "from": [{"podSelector": {}}],
                    "ports": [{"protocol": "TCP", "port": port} for port in contract["ports"]],
                }
            ],
            "egress": [],
        }


@pytest.mark.no_postgres
def test_private_helm_receivers_are_bounded_persistent_and_have_no_grafana() -> None:
    docs = _minimal_observability_chart()
    deployments = {doc["metadata"]["name"]: doc for doc in docs if doc["kind"] == "Deployment"}
    receivers = [doc for name, doc in deployments.items() if name.endswith(("-prometheus", "-tempo"))]
    assert len(receivers) == 2
    assert not any(name.endswith(("-grafana", "-exporter")) for name in deployments)
    telemetry_pvcs = [
        doc for doc in docs if doc["kind"] == "PersistentVolumeClaim" and "-telemetry-" in doc["metadata"]["name"]
    ]
    assert len(telemetry_pvcs) == 2
    for pvc in telemetry_pvcs:
        assert "storageClassName" not in pvc["spec"]
        assert pvc["spec"]["resources"]["requests"]["storage"] == "6Gi"
    for receiver in receivers:
        spec = receiver["spec"]
        assert spec["strategy"]["type"] == "Recreate"
        pod = spec["template"]["spec"]
        assert pod["securityContext"]["runAsNonRoot"] is True
        container = pod["containers"][0]
        assert container["resources"]["limits"] == {"cpu": "500m", "memory": "512Mi"}
        assert container["securityContext"]["readOnlyRootFilesystem"] is True
        assert container["env"] == [{"name": "GOMEMLIMIT", "value": "384MiB"}]
        assert any("persistentVolumeClaim" in volume for volume in pod["volumes"])
    prometheus = next(doc for doc in receivers if doc["metadata"]["name"].endswith("-prometheus"))
    args = prometheus["spec"]["template"]["spec"]["containers"][0]["args"]
    assert "--storage.tsdb.retention.time=24h" in args
    assert "--storage.tsdb.retention.size=512MB" in args
    assert "--web.enable-remote-write-receiver" not in args
    services = [doc for doc in docs if doc["kind"] == "Service" and doc["metadata"]["name"] in {"prometheus", "tempo"}]
    assert len(services) == 2
    assert all(doc["spec"].get("type", "ClusterIP") == "ClusterIP" for doc in services)
    _assert_private_observability_network_policies(docs)


def test_private_helm_wires_backend_and_real_high_scale_worker_without_duplicate_env() -> None:
    docs = _minimal_observability_chart(
        "--set",
        "secrets.existingSecret=fixture-secret",
    )
    deployments = [doc for doc in docs if doc["kind"] == "Deployment"]
    selected = [doc for doc in deployments if doc["metadata"]["name"].endswith(("-backend", "-worker"))]
    assert len(selected) == 2
    for doc in selected:
        entries = doc["spec"]["template"]["spec"]["containers"][0]["env"]
        env = {entry["name"]: entry.get("value") for entry in entries}
        assert len(env) == len(entries)
        assert env["OTEL_EXPORTER"] == "otlp"
        assert env["OTEL_EXPORTER_OTLP_METRICS_ENDPOINT"] == "http://prometheus:9090/api/v1/otlp/v1/metrics"
        assert env["OTEL_EXPORTER_OTLP_TRACES_ENDPOINT"] == "http://tempo:4318/v1/traces"


@pytest.mark.parametrize(
    "extra",
    [
        ["--set", "observability.enabled=true"],
        ["--set", "otel.exporter=none"],
        ["--set", "otel.exporter=otlp"],
    ],
)
def test_private_helm_rejects_mixed_profiles_and_conflicting_sdk_configuration(
    extra,
) -> None:
    with pytest.raises(subprocess.CalledProcessError):
        _minimal_observability_chart(*extra)


class HeaderEcho(BaseHTTPRequestHandler):
    def do_GET(self):
        body = json.dumps(dict(self.headers)).encode()
        self.send_response(200)
        self.send_header("Content-Type", "application/json")
        self.send_header("Content-Length", str(len(body)))
        self.end_headers()
        self.wfile.write(body)

    def log_message(self, *args):
        pass


@pytest.mark.no_postgres
def test_public_gateway_strips_both_admin_credentials_and_keeps_analyst_marker(
    tmp_path,
):
    if not shutil.which("caddy"):
        if os.getenv("ADMIN_MTLS_TEST_REQUIRED") == "1":
            pytest.fail("Missing validation tool: caddy >=2.8 (install explicitly)")
        pytest.skip("Optional Caddy runtime not installed; set ADMIN_MTLS_TEST_REQUIRED=1 to require it")
    rendered = subprocess.run(
        [
            "helm",
            "template",
            "public-test",
            str(ROOT / "deploy/chart/fastly-log-analytics"),
            "--set",
            "secrets.existingSecret=fixture-secret",
            "--set",
            "adminGateway.enabled=true",
            "--set",
            "adminGateway.existingSecret=operator-secret",
            "--set",
            "adminGateway.host=admin.example.com",
            "--set",
            "adminGateway.image=registry.example.com/fla-admin-gateway:test",
        ],
        capture_output=True,
        text=True,
    )
    assert rendered.returncode == 0, rendered.stderr
    docs = list(yaml.safe_load_all(rendered.stdout))
    config_map = next(
        doc for doc in docs if doc["kind"] == "ConfigMap" and doc["metadata"]["name"].endswith("-public-gateway")
    )
    upstream = ThreadingHTTPServer(("127.0.0.1", 0), HeaderEcho)
    thread = threading.Thread(target=upstream.serve_forever, daemon=True)
    thread.start()
    with socket.socket() as reserve:
        reserve.bind(("127.0.0.1", 0))
        port = reserve.getsockname()[1]
    config = config_map["data"]["Caddyfile"].replace(":8080 {", f":{port} {{")
    for component, app_port in (("backend", 8000), ("frontend", 3000)):
        config = config.replace(
            f"public-test-fastly-log-analytics-{component}:{app_port}",
            f"127.0.0.1:{upstream.server_port}",
        )
    path = tmp_path / "Caddyfile"
    path.write_text(config)
    process = subprocess.Popen(
        ["caddy", "run", "--config", str(path), "--adapter", "caddyfile"],
        env={
            **os.environ,
            "XDG_DATA_HOME": str(tmp_path / "data"),
            "XDG_CONFIG_HOME": str(tmp_path / "config"),
        },
        stdout=subprocess.DEVNULL,
        stderr=subprocess.PIPE,
        text=True,
    )
    try:
        deadline = time.monotonic() + 10
        while time.monotonic() < deadline:
            assert process.poll() is None, "Public Caddy failed to start"
            try:
                with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                    break
            except OSError:
                time.sleep(0.05)
        else:
            pytest.fail("Public Caddy readiness timed out")
        for request_path in ("/dashboard", "/api/bootstrap"):
            connection = HTTPConnection("127.0.0.1", port, timeout=3)
            try:
                connection.request(
                    "GET",
                    request_path,
                    headers={
                        "X-Admin-Gateway-Token": "forged",
                        "X-Remote-Analyst": "true",
                    },
                )
                response = connection.getresponse()
                assert response.status == 200
                headers = {key.lower(): value for key, value in json.loads(response.read()).items()}
                assert "x-admin-gateway-token" not in headers
                assert headers["x-remote-analyst"] == "true"
                assert headers["x-proxied-by-caddy"] == "true"
            finally:
                connection.close()

        fe_conn = HTTPConnection("127.0.0.1", port, timeout=3)
        try:
            fe_conn.request(
                "GET",
                "/dashboard",
                headers={
                    "Accept-Encoding": "gzip",
                    "X-Test-Padding": "p" * 1024,
                },
            )
            fe_resp = fe_conn.getresponse()
            assert fe_resp.status == 200
            assert fe_resp.getheader("Content-Encoding") == "gzip"
            import gzip

            fe_headers = {key.lower(): value for key, value in json.loads(gzip.decompress(fe_resp.read())).items()}
            assert "accept-encoding" not in fe_headers
        finally:
            fe_conn.close()
    finally:
        process.terminate()
        process.communicate(timeout=10)
        upstream.shutdown()
        upstream.server_close()
        thread.join(timeout=5)
        for child in tuple(tmp_path.iterdir()):
            if child.is_dir():
                shutil.rmtree(child)
            else:
                child.unlink()


_ORIGIN_SECRET = "origin-verify-sentinel-7f3a"
_ADMIN_SENTINEL = "admin-gateway-sentinel-91c2"
_CLIENT = "203.0.113.9"


def _require_caddy() -> None:
    if not shutil.which("caddy"):
        if os.getenv("ADMIN_MTLS_TEST_REQUIRED") == "1":
            pytest.fail("Missing validation tool: caddy >=2.8 (install explicitly)")
        pytest.skip("Optional Caddy runtime not installed; set ADMIN_MTLS_TEST_REQUIRED=1 to require it")


def _free_port() -> int:
    with socket.socket() as reserve:
        reserve.bind(("127.0.0.1", 0))
        return reserve.getsockname()[1]


@contextlib.contextmanager
def _header_echo():
    upstream = ThreadingHTTPServer(("127.0.0.1", 0), HeaderEcho)
    thread = threading.Thread(target=upstream.serve_forever, daemon=True)
    thread.start()
    try:
        yield upstream.server_port
    finally:
        upstream.shutdown()
        upstream.server_close()
        thread.join(timeout=5)


@contextlib.contextmanager
def _running_caddy(config: str, port: int, workdir: Path, origin_secret: str | None):
    """Run Caddy on ``config``; the yielded list receives its combined output once it stops."""
    workdir.mkdir()
    path = workdir / "Caddyfile"
    path.write_text(config)
    env = {**os.environ, "XDG_DATA_HOME": str(workdir / "data"), "XDG_CONFIG_HOME": str(workdir / "config")}
    env.pop("FLA_ORIGIN_VERIFY_SECRET", None)
    if origin_secret is not None:
        env["FLA_ORIGIN_VERIFY_SECRET"] = origin_secret
    process = subprocess.Popen(
        ["caddy", "run", "--config", str(path), "--adapter", "caddyfile"],
        env=env,
        stdout=subprocess.PIPE,
        stderr=subprocess.STDOUT,
        text=True,
    )
    output: list[str] = []
    try:
        deadline = time.monotonic() + 10
        while True:
            assert process.poll() is None, f"Caddy failed to start:\n{process.communicate()[0]}"
            try:
                with socket.create_connection(("127.0.0.1", port), timeout=0.2):
                    break
            except OSError:
                assert time.monotonic() < deadline, "Caddy readiness timed out"
                time.sleep(0.05)
        yield output
    finally:
        process.terminate()
        output.append(process.communicate(timeout=10)[0])
        shutil.rmtree(workdir)


def _upstream_headers(port: int, headers: dict[str, str]) -> dict[str, str]:
    connection = HTTPConnection("127.0.0.1", port, timeout=3)
    try:
        connection.request("GET", "/api/probe", headers=headers)
        response = connection.getresponse()
        assert response.status == 200
        return {key.lower(): value for key, value in json.loads(response.read()).items()}
    finally:
        connection.close()


@pytest.mark.no_postgres
def test_public_gateway_trusts_fastly_client_ip_only_with_the_origin_value_and_strict_forwarded_for(
    tmp_path,
):
    _require_caddy()
    rendered = subprocess.run(
        [
            "helm",
            "template",
            "public-test",
            str(ROOT / "deploy/chart/fastly-log-analytics"),
            "--set",
            "secrets.existingSecret=fixture-secret",
            "--set",
            "adminGateway.enabled=true",
            "--set",
            "adminGateway.existingSecret=operator-secret",
            "--set",
            "adminGateway.host=admin.example.com",
            "--set",
            "adminGateway.image=registry.example.com/fla-admin-gateway:test",
            "--set",
            "publicGateway.trustedProxies={127.0.0.1/32}",
            "--set",
            "publicGateway.originVerify.existingSecret=edge-origin",
        ],
        capture_output=True,
        text=True,
    )
    assert rendered.returncode == 0, rendered.stderr
    config_map = next(
        doc
        for doc in yaml.safe_load_all(rendered.stdout)
        if doc and doc["kind"] == "ConfigMap" and doc["metadata"]["name"].endswith("-public-gateway")
    )
    port = _free_port()
    with _header_echo() as echo_port:
        config = config_map["data"]["Caddyfile"].replace(":8080 {", f":{port} {{")
        for component, app_port in (("backend", 8000), ("frontend", 3000)):
            config = config.replace(
                f"public-test-fastly-log-analytics-{component}:{app_port}", f"127.0.0.1:{echo_port}"
            )

        def forwarded_for(xff: str, verify: str | None) -> str:
            headers = {"X-Forwarded-For": xff, "Fastly-Client-IP": _CLIENT}
            if verify is not None:
                headers["X-FLA-Origin-Verify"] = verify
            upstream = _upstream_headers(port, headers)
            assert "x-fla-origin-verify" not in upstream
            return upstream["x-forwarded-for"]

        # The ingress (trusted 127.0.0.1) appended a Fastly POP address.
        with _running_caddy(config, port, tmp_path / "configured", _ORIGIN_SECRET):
            assert forwarded_for("151.101.1.1", _ORIGIN_SECRET) == _CLIENT
            assert forwarded_for("151.101.1.1", "wrong") == "151.101.1.1"
            assert forwarded_for("151.101.1.1", None) == "151.101.1.1"
            # A client-written Fastly address left of the real peer is never the client.
            assert forwarded_for("151.101.1.1, 198.51.100.7", _ORIGIN_SECRET) == "198.51.100.7"
        # Opting in with an empty Secret value fails closed.
        with _running_caddy(config, port, tmp_path / "empty", ""):
            assert forwarded_for("151.101.1.1", None) == "151.101.1.1"
            assert forwarded_for("151.101.1.1", "") == "151.101.1.1"


def _root_caddyfile_with_loopback_as_fastly(port: int, echo_port: int) -> str:
    config = (ROOT / "Caddyfile").read_text()
    replacements = (
        (":80 {", f":{port} {{"),
        ("127.0.0.1:8000", f"127.0.0.1:{echo_port}"),
        ("127.0.0.1:3000", f"127.0.0.1:{echo_port}"),
    )
    for old, new in replacements:
        assert old in config, old
        config = config.replace(old, new)
    config, edge = re.subn(r"remote_ip 23\.235\.32\.0/20 [^\n]+", "remote_ip 127.0.0.1/32", config)
    assert edge == 1
    modules = subprocess.run(["caddy", "list-modules"], capture_output=True, text=True, check=True).stdout
    if "http.handlers.rate_limit" not in modules:
        config, order = re.subn(r"\n\s*order rate_limit before reverse_proxy\n", "\n", config)
        config, limit = re.subn(
            r"\n\t\t@share_login path /api/share/login\n\t\trate_limit @share_login \{.*?\n\t\t\}\n",
            "\n",
            config,
            flags=re.S,
        )
        assert (order, limit) == (1, 1)
    return config


@pytest.mark.no_postgres
def test_compose_caddyfile_gates_fastly_client_ip_on_the_origin_value_and_never_logs_it(tmp_path):
    _require_caddy()
    port = _free_port()
    with _header_echo() as echo_port:
        config = _root_caddyfile_with_loopback_as_fastly(port, echo_port)

        def forwarded_for(verify: str | None) -> str:
            headers = {"Fastly-Client-IP": _CLIENT, "X-FLA-Admin-Gateway": _ADMIN_SENTINEL}
            if verify is not None:
                headers["X-FLA-Origin-Verify"] = verify
            upstream = _upstream_headers(port, headers)
            assert "x-fla-origin-verify" not in upstream
            assert "x-fla-admin-gateway" not in upstream
            return upstream["x-forwarded-for"]

        with _running_caddy(config, port, tmp_path / "unset", None) as unset_output:
            assert forwarded_for(None) == _CLIENT
        with _running_caddy(config, port, tmp_path / "configured", _ORIGIN_SECRET) as configured_output:
            assert forwarded_for(None) == "127.0.0.1"
            assert forwarded_for("wrong") == "127.0.0.1"
            assert forwarded_for(_ORIGIN_SECRET) == _CLIENT

    logs = "".join(unset_output + configured_output)
    assert logs.count('"msg":"handled request"') == 4
    assert _ORIGIN_SECRET not in logs
    assert _ADMIN_SENTINEL not in logs


@pytest.mark.no_postgres
@pytest.mark.parametrize(
    "path",
    [
        "Caddyfile",
        "caddy/Caddyfile.local",
        "caddy/Caddyfile.multipod",
        "deploy/chart/admin-gateway/files/Caddyfile",
        "deploy/chart/fastly-log-analytics/templates/public-gateway.yaml",
    ],
)
def test_caddy_log_filters_name_headers_the_way_caddy_logs_them(path: str) -> None:
    # Caddy logs Go-canonical header names and matches filter fields
    # case-sensitively, so a field like X-FLA-Admin-Gateway is never deleted.
    names = re.findall(r"request>headers>([\w-]+) delete", (ROOT / path).read_text())
    assert names
    assert names == ["-".join(part.capitalize() for part in name.split("-")) for name in names]


@pytest.mark.no_postgres
def test_admin_gateway_caddyfile_adapts_with_static_cache_and_compression() -> None:
    if not shutil.which("caddy"):
        if os.getenv("ADMIN_MTLS_TEST_REQUIRED") == "1":
            pytest.fail("Missing validation tool: caddy >=2.8 (install explicitly)")
        pytest.skip("Optional Caddy runtime not installed; set ADMIN_MTLS_TEST_REQUIRED=1 to require it")
    caddyfile = ROOT / "deploy/chart/admin-gateway/files/Caddyfile"
    env = {
        **os.environ,
        "ADMIN_GATEWAY_HOST": "admin.example.com",
        "ADMIN_GATEWAY_PORT": "8443",
        "ADMIN_GATEWAY_BIND": "127.0.0.1",
        "ADMIN_GATEWAY_SECRET": "test-admin-secret",
        "ADMIN_GATEWAY_FRONTEND": "127.0.0.1:3000",
        "ADMIN_GATEWAY_BACKEND": "127.0.0.1:8000",
    }
    proc = subprocess.run(
        ["caddy", "adapt", "--config", str(caddyfile), "--adapter", "caddyfile"],
        env=env,
        capture_output=True,
        text=True,
        timeout=15,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr
    adapted = json.loads(proc.stdout)
    server = next(iter(adapted["apps"]["http"]["servers"].values()))
    serialized = json.dumps(server)
    assert "/_next/static/*" in serialized
    assert "zstd" in serialized and "gzip" in serialized
    assert "Accept-Encoding" in serialized
