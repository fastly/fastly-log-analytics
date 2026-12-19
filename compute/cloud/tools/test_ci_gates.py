"""Keep the dedicated Cloud job and local gate wired to the same checks."""

import re
from pathlib import Path

import pytest
import yaml

ROOT = Path(__file__).resolve().parents[3]


def cloud_job() -> dict:
    workflow = yaml.safe_load((ROOT / ".github/workflows/ci.yml").read_text())
    return next(job for job in workflow["jobs"].values() if job["name"] == "Cloud Compute & Browser Engine")


def test_cloud_ci_mirrors_every_workflow_make_gate() -> None:
    make = (ROOT / "Makefile").read_text()
    recipe = make.split("\ncloud-ci: test-e2e-security\n", 1)[1].split("\n\n", 1)[0]
    workflow_commands = "\n".join(step.get("run", "") for step in cloud_job()["steps"])
    assert re.findall(r"\$\(MAKE\) ([\w-]+)", recipe) == re.findall(
        r"^\s*make ([\w-]+)\s*$", workflow_commands, re.MULTILINE
    )
    assert "\t$(MAKE) generated-check\n" in recipe
    generated_check = make.split("\ngenerated-check:\n", 1)[1].split("\n\n", 1)[0]
    assert generated_check == "\t$(MAKE) openapi-drift\n\t$(MAKE) cloud-sync-check"
    sync_check = make.split("\ncloud-sync-check:\n", 1)[1].split("\n\n", 1)[0]
    assert sync_check.startswith("\tgit diff --exit-code compute/cloud/src/logging/catalog.json")
    assert "\t$(MAKE) -j1 test-ci test-frontend-ci cloud-ci\n" in make.split("\nci:\n", 1)[1].split("\n\n", 1)[0]
    assert "FALCO_REQUIRED=1 FLA_FAIL_ON_SKIP=1 $(MAKE) vcl-test" in recipe
    assert "FLA_FAIL_ON_SKIP=1 $(MAKE) cloud-infra-test" in recipe
    security = make.split("\ntest-e2e-security:\n", 1)[1].split("\n\n", 1)[0]
    for selector, target in (("tests/e2e_security", security), ("[cloud]", recipe)):
        step = next(step for step in cloud_job()["steps"] if selector in step.get("run", ""))
        assert step["run"] in target
        for key, value in step["env"].items():
            assert f"{key}={value}" in target


def test_cloud_ci_checks_openapi_drift() -> None:
    make = (ROOT / "Makefile").read_text()
    recipe = make.split("\ncloud-ci: test-e2e-security\n", 1)[1].split("\n\n", 1)[0]
    workflow_commands = "\n".join(step.get("run", "") for step in cloud_job()["steps"])
    assert "$(MAKE) generated-check" in recipe
    assert re.search(r"^\s*make generated-check\s*$", workflow_commands, re.MULTILINE)
    generated_check = make.split("\ngenerated-check:\n", 1)[1].split("\n\n", 1)[0]
    assert "$(MAKE) openapi-drift" in generated_check


def test_fast_ci_runs_deterministic_release_confidence_tests() -> None:
    make = (ROOT / "Makefile").read_text()
    fast_ci = make.split("\nfast-ci:\n", 1)[1].split("\n\n", 1)[0]
    recipe = make.split("\nrelease-confidence-tests:\n", 1)[1].split("\n\n", 1)[0]

    assert "$(MAKE) release-confidence-tests" in fast_ci
    for test in (
        "test_canonical_fixture_ingest_and_query_parity",
        "test_admin_attachment_analyst_scope_and_revocation_lifecycle",
        "test_custom_field_lifecycle_validates_changes_rejects_unsupported_values_and_removes",
        "canonical_fixture_has_cross_stack_ingest_parity",
        "storage_tree_replays_the_same_cursor_after_a_failed_list",
        "analyst_attachment_is_read_only_and_revocation_invalidates_the_session",
        "custom_field_lifecycle_rejects_bad_types_and_allows_change_and_removal_before_commit",
    ):
        assert test in recipe


def test_release_confidence_offline_uses_existing_cloud_soak() -> None:
    make = (ROOT / "Makefile").read_text()
    recipe = make.split("\nrelease-confidence-offline:\n", 1)[1].split("\n\n", 1)[0]
    assert "$(MAKE) cloud-soak" in recipe
    assert (ROOT / "CONTRIBUTING.md").read_text().count("make release-confidence-offline") >= 1


@pytest.mark.parametrize("makefile", [ROOT / "Makefile", ROOT / "compute/cloud/Makefile"])
def test_no_live_load_or_deploy_check_targets_in_makefiles(makefile: Path) -> None:
    make = makefile.read_text()
    for target in (
        "loadtest-deploy-check:",
        "loadtest-campaign:",
        "deploy-test:",
        "deploy-check:",
        "require-lt-config:",
    ):
        assert f"\n{target}" not in make


def test_cloud_job_supplies_database_required_by_shared_vcl_tests() -> None:
    job = cloud_job()
    assert job["services"]["postgres"]["image"] == "postgres:16-alpine"
    assert "5432:5432" in job["services"]["postgres"]["ports"]
    assert job["env"]["TEST_METADATA_DSN"] == job["env"]["METADATA_DSN"]


def test_nightly_selects_the_matrix_browser_in_playwright_config() -> None:
    workflow = yaml.safe_load((ROOT / ".github/workflows/e2e-nightly.yml").read_text())
    job = workflow["jobs"]["playwright-nightly"]
    step = next(step for step in job["steps"] if step.get("name", "").startswith("Run Playwright"))
    assert step["env"]["PROJECTS"] == "${{ matrix.browser }}"
    assert step["env"]["PLAYWRIGHT_WORKERS"] == "1"


def test_cloud_acceptance_builds_current_assets_before_playwright_readiness_wait() -> None:
    make = (ROOT / "Makefile").read_text()
    recipe = make.split("\ncloud-e2e:\n", 1)[1].split("\n\n", 1)[0]
    prepare, run = recipe.strip().splitlines()
    assert "node e2e/cloud/native-servers.mjs --build-only" in prepare
    assert "FLA_E2E_NATIVE=1" in run
    assert "PROJECTS=chromium PLAYWRIGHT_WORKERS=1" in run
    assert "npx playwright test --project=chromium" in run


def test_compute_lint_and_wasm_checks_use_workspace_toolchain_and_strict_warnings() -> None:
    make = (ROOT / "Makefile").read_text()
    for target in ("compute-lint", "compute-wasm-check"):
        recipe = make.split(f"\n{target}:\n", 1)[1].split("\n\n", 1)[0]
        assert all(line.startswith("\tcd compute && ") for line in recipe.splitlines())
        assert "-- -D warnings" in recipe


@pytest.mark.parametrize("fail_build", [False, True])
@pytest.mark.parametrize("cross_device", [False, True])
def test_cloud_export_prunes_only_a_snapshot_and_cleans_it_up(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch, fail_build: bool, cross_device: bool
) -> None:
    import errno
    import subprocess
    from types import SimpleNamespace

    from compute.cloud.tools.build_e2e_export import build

    subprocess.run(["git", "init", "-q", str(tmp_path)], check=True)
    ignore = "frontend/public/duckdb/\nfrontend/node_modules/\nfrontend/ignored.fixture\n"
    (tmp_path / ".gitignore").write_text(ignore)
    frontend = tmp_path / "frontend"
    (frontend / "app/api").mkdir(parents=True)
    (tmp_path / "catalog_data").mkdir()
    (tmp_path / "catalog_data/catalogs.json").write_text("{}")
    (frontend / "static-export-policy.json").write_text((ROOT / "frontend/static-export-policy.json").read_text())
    (frontend / "node_modules").mkdir()
    (frontend / "node_modules/fixture.json").write_text("{}")
    (frontend / "app/dashboard").mkdir()
    (frontend / "app/api/route.ts").write_text("export const dynamic = 'force-dynamic'")
    page = frontend / "app/dashboard/page.tsx"
    page.write_text("export const dynamic = 'force-dynamic'")
    (frontend / ".env.local").write_text("LOCAL_ONLY=fixture")
    (frontend / "ignored.fixture").write_text("generated local cache")
    destination = tmp_path / "target/cloud-e2e/web-out"
    destination.mkdir(parents=True)
    (destination / "obsolete.html").write_text("stale export")
    snapshots: list[Path] = []

    if cross_device:

        def link(source: str, destination: str) -> None:
            raise OSError(errno.EXDEV, "Cross-device link")

        monkeypatch.setattr("compute.cloud.tools.build_e2e_export.os.link", link)

    def run(command: list[str], *, cwd: Path, env: dict[str, str], check: bool) -> None:
        snapshots.append(cwd)
        assert check is True
        assert (cwd.parent / ".git").is_dir()
        assert (cwd.parent / ".gitignore").read_text() == ignore
        assert not (cwd / "app/api").exists()
        assert not (cwd / ".env.local").exists()
        assert not (cwd / "ignored.fixture").exists()
        assert (cwd.parent / "catalog_data/catalogs.json").read_text() == "{}"
        assert (cwd / "node_modules/fixture.json").read_text() == "{}"
        assert (cwd / "app/dashboard/page.tsx").read_text() == "export const dynamic = 'force-static'"
        assert env["STATIC_EXPORT"] == "1"
        assert env["NEXT_PUBLIC_DEPLOYMENT_MODE"] == "cloud"
        if "build" in command:
            if fail_build:
                raise subprocess.CalledProcessError(1, command)
            (cwd / "out").mkdir()
            (cwd / "out/dashboard.html").write_text("current export")

    monkeypatch.setattr(
        "compute.cloud.tools.build_e2e_export.subprocess",
        SimpleNamespace(run=run, check_output=subprocess.check_output),
    )
    if fail_build:
        with pytest.raises(subprocess.CalledProcessError):
            build(tmp_path)
        assert (destination / "obsolete.html").exists()
    else:
        assert build(tmp_path) == destination
        assert (destination / "dashboard.html").read_text() == "current export"
        assert not (destination / "obsolete.html").exists()
    assert snapshots
    assert all(not snapshot.exists() for snapshot in snapshots)
    assert (frontend / "app/api/route.ts").exists()
    assert page.read_text() == "export const dynamic = 'force-dynamic'"


def test_ci_workflow_curl_downloads_verify_sha256_checksums() -> None:
    workflows_dir = ROOT / ".github/workflows"
    dockerfile = (ROOT / "backend/Dockerfile").read_text()
    dockerfile_falco = re.search(r"ARG FALCO_VERSION=([^\s]+)", dockerfile)
    assert dockerfile_falco is not None
    expected_falco_version = dockerfile_falco.group(1)
    dockerfile_fastly = re.search(r"ARG FASTLY_CLI_VERSION=([^\s]+)", dockerfile)
    assert dockerfile_fastly is not None

    checked_steps = 0
    falco_steps: list[str] = []
    fastly_steps: list[str] = []
    for wf_path in sorted(workflows_dir.glob("*.yml")):
        workflow = yaml.safe_load(wf_path.read_text())
        for job_name, job in (workflow.get("jobs") or {}).items():
            for step in job.get("steps") or []:
                run = step.get("run") or ""
                if "curl " not in run or "/releases/download/" not in run:
                    continue
                checked_steps += 1
                label = f"{wf_path.name}:{job_name}:{step.get('name', '<unnamed>')}"
                code = "\n".join(line for line in run.splitlines() if not line.lstrip().startswith("#"))
                assert not re.search(r"curl\b[^\n]*(\\\n[^\n]*)*\|\s*(?:sudo\s+)?(?:tar|sh|bash)\b", code), (
                    f"{label} pipes curl directly into tar/sh without checksum verification"
                )
                sha_pos = code.find("sha256sum -c")
                assert sha_pos != -1, f"{label} missing sha256sum -c verification"
                install_matches = list(re.finditer(r"^\s*(?:sudo\s+)?(?:tar|unzip|install)\s", code, re.MULTILINE))
                assert install_matches, f"{label} missing install/extract command"
                assert sha_pos < install_matches[0].start(), f"{label} verifies sha256sum after extraction/install"
                digests = re.findall(r"\b[0-9a-f]{64}\b", code)
                assert len(digests) >= 2, f"{label} must pin both amd64 and arm64 64-hex SHA-256 digests"
                assert "x86_64" in code and "aarch64" in code, f"{label} must handle x86_64 and aarch64"
                if step.get("name") == "Install falco":
                    falco_steps.append(code)
                if step.get("name") == "Install Fastly CLI":
                    fastly_steps.append(code)

    assert checked_steps == 7
    assert len(fastly_steps) == 1
    assert f"FASTLY_CLI_VERSION={dockerfile_fastly.group(1)}" in fastly_steps[0]
    assert len(falco_steps) == 2
    for run in falco_steps:
        assert f"FALCO_VERSION={expected_falco_version}" in run
    assert falco_steps[0] == falco_steps[1]
