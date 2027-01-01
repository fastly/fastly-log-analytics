import hashlib
import io
import json
import subprocess
import sys
import tarfile
from collections.abc import Callable
from pathlib import Path

import pytest
import release
from release import (
    check_static_assets,
    extract_early_hints,
    frozen_source,
    prepare_static_export_tree,
    restore_node_modules,
    restore_scorer_pkg,
    restore_web_out,
    save_scorer_pkg,
    save_web_caches,
    save_web_out,
    scorer_pkg_cache_key,
    snapshot_sources,
    stabilize_mtimes,
    verify_source,
    web_out_cache_key,
)


def test_static_export_uses_policy_from_its_snapshot(tmp_path: Path) -> None:
    web = tmp_path / "frontend"
    for relative in ("app/alerts/page.tsx", "app/admin/rum/page.tsx", "app/sessions/stream/page.tsx"):
        page = web / relative
        page.parent.mkdir(parents=True, exist_ok=True)
        page.write_text('export const dynamic = "force-dynamic";')
    (web / "static-export-policy.json").write_text(json.dumps({"prunePaths": ["app/alerts"]}))

    prepare_static_export_tree(web)

    assert not (web / "app/alerts").exists()
    assert (web / "app/admin/rum/page.tsx").is_file()
    assert (web / "app/sessions/stream/page.tsx").is_file()

    (web / "static-export-policy.json").write_text(json.dumps({"prunePaths": ["app/admin/rum"]}))
    prepare_static_export_tree(web)

    assert not (web / "app/admin/rum").exists()
    assert (web / "app/sessions/stream/page.tsx").is_file()


def test_static_export_prunes_colocated_tests_with_their_helpers(tmp_path: Path) -> None:
    web = tmp_path / "frontend"
    helper = web / "__tests__/helpers/page-smoke.tsx"
    helper.parent.mkdir(parents=True)
    helper.write_text("export const client = 1")
    tests = [web / "app/logs/_sections/state.test.tsx", web / "lib/cloud-engine/cache.test.ts"]
    for test in tests:
        test.parent.mkdir(parents=True)
        test.write_text("import { client } from '@/__tests__/helpers/page-smoke'")
    source = web / "lib/cloud-engine/cache.ts"
    source.write_text("export const cache = new Map()")
    dependency = web / "node_modules/example/cache.test.ts"
    dependency.parent.mkdir(parents=True)
    dependency.touch()
    (web / "static-export-policy.json").write_text(json.dumps({"prunePaths": ["__tests__"]}))

    prepare_static_export_tree(web)

    assert not helper.exists()
    assert not any(test.exists() for test in tests)
    assert source.is_file()
    assert dependency.is_file()


def git(root: Path, *args: str) -> str:
    return subprocess.check_output(["git", "-C", str(root), *args], text=True).strip()


@pytest.fixture
def repository(tmp_path: Path) -> Path:
    git(tmp_path, "init", "-q")
    git(tmp_path, "config", "user.email", "test@example.invalid")
    git(tmp_path, "config", "user.name", "Test")
    (tmp_path / "compute/cloud").mkdir(parents=True)
    (tmp_path / "compute/cloud/source.rs").write_text("fn main() {}")
    (tmp_path / "frontend").mkdir()
    (tmp_path / "frontend/package-lock.json").write_text("{}")
    (tmp_path / "frontend/static-export-policy.json").write_text(
        json.dumps({"prunePaths": [], "earlyHintsDuckdbRoutes": ["/dashboard"]})
    )
    (tmp_path / ".gitignore").write_text("compute/cloud/pkg/\ntarget/\n")
    git(tmp_path, "add", ".gitignore", "compute", "frontend")
    git(tmp_path, "commit", "-qm", "Initial")
    return tmp_path


def test_dirty_runtime_cannot_be_released(repository: Path) -> None:
    (repository / "compute/cloud/source.rs").write_text("fn main() { panic!() }")
    with pytest.raises(RuntimeError, match="uncommitted"):
        frozen_source(repository)


def test_untracked_runtime_cannot_be_omitted_from_provenance(repository: Path) -> None:
    (repository / "compute/cloud/new.rs").write_text("fn other() {}")
    with pytest.raises(RuntimeError, match="uncommitted"):
        frozen_source(repository)


def test_snapshot_builds_committed_bytes_not_concurrent_edits(repository: Path, tmp_path: Path) -> None:
    built_sha = frozen_source(repository)
    (repository / "compute/cloud/source.rs").write_text("concurrent edit")
    destination = tmp_path / "snapshot"
    destination.mkdir()
    snapshot_sources(repository, built_sha, destination)
    assert (destination / "compute/cloud/source.rs").read_text() == "fn main() {}"


def test_unrelated_commit_does_not_change_built_runtime_identity(
    repository: Path,
) -> None:
    built_sha = frozen_source(repository)
    (repository / "notes.txt").write_text("unrelated")
    git(repository, "add", "notes.txt")
    git(repository, "commit", "-qm", "Documentation")
    verify_source(repository, built_sha)
    (repository / "compute/cloud/source.rs").write_text("fn main() { panic!() }")
    git(repository, "add", "compute/cloud/source.rs")
    git(repository, "commit", "-qm", "Different runtime")
    with pytest.raises(RuntimeError, match="changed"):
        verify_source(repository, built_sha)


@pytest.mark.parametrize(
    "embedded",
    ["frontend/app.tsx", "compute/common/lib.rs", "catalog_data/catalogs.json", "backend/static/rum.js"],
)
def test_commit_to_any_embedded_input_after_build_changes_runtime_identity(repository: Path, embedded: str) -> None:
    built_sha = frozen_source(repository)
    path = repository / embedded
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text("uncommitted")
    with pytest.raises(RuntimeError, match="uncommitted"):
        verify_source(repository, built_sha)
    git(repository, "add", embedded)
    git(repository, "commit", "-qm", "Change an embedded input")
    with pytest.raises(RuntimeError, match="source changed"):
        verify_source(repository, built_sha)


def test_release_web_cache_reuses_and_invalidates_by_lockfile(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    cache_dir = tmp_path / "cache"
    cache_dir.mkdir()
    web = tmp_path / "web"
    web.mkdir()
    (web / "package-lock.json").write_text('{"lockfileVersion": 3, "v": 1}')
    npm_calls: list[list[str]] = []

    def fake_run(cmd: list[str], cwd: Path, check: bool) -> None:
        npm_calls.append(cmd)
        if cmd[:2] == ["npm", "ci"]:
            (cwd / "node_modules").mkdir(exist_ok=True)
            (cwd / "node_modules" / "marker.txt").write_text(f"installed-{len(npm_calls)}")

    monkeypatch.setattr(subprocess, "run", fake_run)

    restore_node_modules(web, cache_dir)
    assert len(npm_calls) == 1
    assert (web / "node_modules" / "marker.txt").read_text() == "installed-1"
    (web / ".next/cache").mkdir(parents=True)
    (web / ".next/cache/webpack.pack").write_text("cached-webpack")
    (web / "tsconfig.tsbuildinfo").write_text("cached-tsbuildinfo")
    (web / "public/duckdb/1.0").mkdir(parents=True)
    (web / "public/duckdb/1.0/duckdb-eh.wasm").write_text("cached-duckdb")
    save_web_caches(web, cache_dir, npm_ready=True)
    assert (cache_dir / "node_modules" / "marker.txt").is_file()
    assert (cache_dir / "next-cache/webpack.pack").is_file()
    assert (cache_dir / "tsconfig.tsbuildinfo").is_file()
    assert (cache_dir / "duckdb/1.0/duckdb-eh.wasm").is_file()

    # Second run with identical package-lock.json skips npm ci and restores caches
    restore_node_modules(web, cache_dir)
    assert [call[:2] for call in npm_calls] == [["npm", "ci"], ["npm", "run"]]
    assert npm_calls[1][2:] == ["postinstall", "--if-present"]
    assert (web / "node_modules" / "marker.txt").read_text() == "installed-1"
    assert (web / ".next/cache/webpack.pack").read_text() == "cached-webpack"
    assert (web / "tsconfig.tsbuildinfo").read_text() == "cached-tsbuildinfo"
    assert (web / "public/duckdb/1.0/duckdb-eh.wasm").read_text() == "cached-duckdb"
    save_web_caches(web, cache_dir, npm_ready=True)

    # Third run with modified package-lock.json invalidates cache and runs npm ci
    (web / "package-lock.json").write_text('{"lockfileVersion": 3, "v": 2}')
    restore_node_modules(web, cache_dir)
    assert len(npm_calls) == 3
    assert npm_calls[2][:2] == ["npm", "ci"]
    assert (web / "node_modules" / "marker.txt").read_text() == "installed-3"
    assert not (web / ".next/cache").exists()
    assert not (web / "tsconfig.tsbuildinfo").exists()
    assert not (web / "public/duckdb").exists()


def test_stabilize_mtimes_preserves_unchanged_file_timestamps(tmp_path: Path) -> None:
    state_file = tmp_path / "mtimes.json"
    snap1 = tmp_path / "snap1"
    snap1.mkdir()
    (snap1 / "unchanged.rs").write_text("pub fn a() {}")
    (snap1 / "changed.rs").write_text("pub fn b() { 1 }")
    stabilize_mtimes(snap1, state_file)
    unchanged_mtime_1 = (snap1 / "unchanged.rs").stat().st_mtime_ns
    changed_mtime_1 = (snap1 / "changed.rs").stat().st_mtime_ns

    snap2 = tmp_path / "snap2"
    snap2.mkdir()
    (snap2 / "unchanged.rs").write_text("pub fn a() {}")
    (snap2 / "changed.rs").write_text("pub fn b() { 2 }")
    stabilize_mtimes(snap2, state_file)
    assert (snap2 / "unchanged.rs").stat().st_mtime_ns == unchanged_mtime_1
    assert (snap2 / "changed.rs").stat().st_mtime_ns >= changed_mtime_1
    assert json.loads(state_file.read_text())["changed.rs"][0] != (hashlib.sha256(b"pub fn b() { 1 }").hexdigest())


def test_web_out_cache_reuses_and_invalidates_by_web_tree_sha(tmp_path: Path) -> None:
    cache_dir = tmp_path / "cache"
    cache_dir.mkdir()
    web = tmp_path / "web"
    (web / "out").mkdir(parents=True)
    (web / "out/index.html").write_text("<html>v1</html>")

    assert not restore_web_out(web, cache_dir, "tree-sha-1")
    save_web_out(web, cache_dir, "tree-sha-1", web_out_ready=True)
    assert not (web / "out").exists()
    assert (cache_dir / "web-out/index.html").read_text() == "<html>v1</html>"

    assert restore_web_out(web, cache_dir, "tree-sha-1")
    assert (web / "out/index.html").read_text() == "<html>v1</html>"
    save_web_out(web, cache_dir, "tree-sha-1", web_out_ready=True)

    # Different web_tree_sha invalidates cached out/
    assert not restore_web_out(web, cache_dir, "tree-sha-2")
    assert not (cache_dir / "web-out").exists()


def test_static_export_without_maplibre_worker_fails_the_build(tmp_path: Path) -> None:
    out = tmp_path / "out"
    out.mkdir()
    (out / "maplibre-gl-shared.mjs").write_text("shared")
    with pytest.raises(RuntimeError, match="maplibre-gl-worker.mjs"):
        check_static_assets(out)
    (out / "maplibre-gl-worker.mjs").write_text("worker")
    check_static_assets(out)


HEAD = (
    '<!DOCTYPE html><html><head><meta charset="utf-8"/>'
    '<link rel="stylesheet" href="/_next/static/chunks/a.css" data-precedence="next"/>'
    '<link rel="preload" href="/fastly.svg" as="image"/>'
    '<link rel="preload" href="/_next/static/media/f.woff2" as="font" type="font/woff2"/>'
    '<link rel="stylesheet" href="https://cdn.example/evil.css"/>'
    '<link rel="stylesheet" href="/print.css" media="print"/>'
    '<script src="/_next/static/chunks/polyfills.js" noModule=""></script>'
    '<script type="module" src="/_next/static/chunks/mod.js"></script>'
    "{scripts}"
    '</head><body><script src="/_next/static/chunks/late.js"></script></body></html>'
)


def write_export(out: Path, pages: dict[str, int]) -> None:
    for relative, count in pages.items():
        scripts = "".join(f'<script src="/_next/static/chunks/{n}.js" async=""></script>' for n in range(count))
        page = out / relative
        page.parent.mkdir(parents=True, exist_ok=True)
        page.write_text(HEAD.replace("{scripts}", scripts))
    duckdb = out / "duckdb/1.2.3"
    (duckdb / "extensions/v1/wasm_eh").mkdir(parents=True)
    (duckdb / "duckdb-browser-eh.worker.js").write_text("w")
    (duckdb / "duckdb-eh.wasm").write_text("m")
    (duckdb / "extensions/v1/wasm_eh/parquet.duckdb_extension.wasm").write_text("p")


CSS = "</_next/static/chunks/a.css>; rel=preload; as=style"
FONT = "</_next/static/media/f.woff2>; rel=preload; as=font; type=font/woff2; crossorigin"
DUCKDB = [
    "</duckdb/1.2.3/duckdb-browser-eh.worker.js>; rel=prefetch",
    "</duckdb/1.2.3/duckdb-eh.wasm>; rel=prefetch",
]


def script(n: int) -> str:
    return f"</_next/static/chunks/{n}.js>; rel=preload; as=script"


def test_early_hints_order_css_boot_scripts_fonts_then_duckdb_within_ten_links(tmp_path: Path) -> None:
    out = tmp_path / "out"
    write_export(
        out,
        {"index.html": 9, "dashboard.html": 9, "admin/rum.html": 1, "404.html": 3, "_not-found.html": 3},
    )

    routes = extract_early_hints(out, ["/dashboard"])["routes"]

    assert routes == {
        "/": [CSS, *map(script, range(6)), FONT],
        "/admin/rum": [CSS, script(0), FONT],
        "/dashboard": [CSS, *map(script, range(6)), FONT, *DUCKDB],
    }


def test_early_hints_prefer_v2_duckdb_worker_when_present(tmp_path: Path) -> None:
    out = tmp_path / "out"
    write_export(out, {"dashboard.html": 1})
    (out / "duckdb/1.2.3/duckdb-browser-eh.v2.worker.js").write_text("v2")

    routes = extract_early_hints(out, ["/dashboard"])["routes"]

    assert routes["/dashboard"] == [
        CSS,
        script(0),
        FONT,
        "</duckdb/1.2.3/duckdb-browser-eh.v2.worker.js>; rel=prefetch",
        "</duckdb/1.2.3/duckdb-eh.wasm>; rel=prefetch",
    ]


def test_early_hints_skip_routes_with_too_little_to_hint(tmp_path: Path) -> None:
    out = tmp_path / "out"
    write_export(out, {"dashboard.html": 0, "usage.html": 0})
    (out / "usage.html").write_text("<html><head></head><body></body></html>")

    routes = extract_early_hints(out, ["/dashboard"])["routes"]

    assert routes == {"/dashboard": [CSS, FONT, *DUCKDB]}


def test_duckdb_route_needs_two_103_preloads_besides_its_prefetches(tmp_path: Path) -> None:
    out = tmp_path / "out"
    write_export(out, {"dashboard.html": 0})
    (out / "dashboard.html").write_text(
        '<html><head><link rel="stylesheet" href="/_next/static/chunks/a.css"/></head><body></body></html>'
    )

    with pytest.raises(RuntimeError, match="no early hints for /dashboard"):
        extract_early_hints(out, ["/dashboard"])


@pytest.mark.parametrize("page", ["api/x.html", "bad route.html"])
def test_early_hints_reject_unsafe_exported_routes(tmp_path: Path, page: str) -> None:
    out = tmp_path / "out"
    write_export(out, {"dashboard.html": 1, page: 1})

    with pytest.raises(RuntimeError, match="Unsafe exported route"):
        extract_early_hints(out, ["/dashboard"])


def test_early_hints_require_every_duckdb_route_and_one_duckdb_version(tmp_path: Path) -> None:
    out = tmp_path / "out"
    write_export(out, {"dashboard.html": 1})

    with pytest.raises(RuntimeError, match="no early hints for /origin"):
        extract_early_hints(out, ["/dashboard", "/origin"])
    (out / "duckdb/9.9.9").mkdir()
    with pytest.raises(RuntimeError, match="exactly one"):
        extract_early_hints(out, ["/dashboard"])


def test_web_out_cache_key_changes_when_build_recipe_changes() -> None:
    assert web_out_cache_key("tree-sha-1", b"recipe-1") == web_out_cache_key("tree-sha-1", b"recipe-1")
    assert web_out_cache_key("tree-sha-1", b"recipe-1") != web_out_cache_key("tree-sha-1", b"recipe-2")
    assert web_out_cache_key("tree-sha-1", b"recipe-1") != web_out_cache_key("tree-sha-2", b"recipe-1")


def write_package(repository: Path, sha: str) -> Path:
    package = repository / "compute/cloud/pkg/fla.tar.gz"
    package.parent.mkdir(parents=True, exist_ok=True)
    wasm = b"\x00asm" + sha.encode()
    with tarfile.open(package, "w:gz") as archive:
        member = tarfile.TarInfo("bin/main.wasm")
        member.size = len(wasm)
        archive.addfile(member, io.BytesIO(wasm))
    (package.parent / "provenance.json").write_text(
        json.dumps(
            {
                "build_sha": sha,
                "package_sha256": hashlib.sha256(package.read_bytes()).hexdigest(),
            }
        )
    )
    return package


@pytest.fixture
def release_cli(repository: Path, monkeypatch: pytest.MonkeyPatch) -> tuple[Callable[[str], None], list[list[str]]]:
    monkeypatch.setattr(release, "__file__", str(repository / "compute/cloud/tools/release.py"))
    monkeypatch.setattr(sys, "path", [str(Path(__file__).resolve().parents[1]), *sys.path])
    original_open = Path.open
    original_run = subprocess.run
    commands: list[list[str]] = []

    def open_lock(path: Path, *args, **kwargs):
        if path == Path("/tmp/fla-deploy.lock"):
            path = repository / ".deploy.lock"
        return original_open(path, *args, **kwargs)

    def run(command: list[str], *args, **kwargs):
        if command[0] == "git":
            return original_run(command, *args, **kwargs)
        commands.append(command)
        cwd = Path(kwargs["cwd"])
        if command[:2] == ["npm", "ci"]:
            (cwd / "node_modules").mkdir()
        elif command[:2] == ["npx", "next"]:
            out = cwd / "out"
            write_export(out, {"dashboard.html": 1})
            (out / "maplibre-gl-worker.mjs").write_text("worker")
            (out / "maplibre-gl-shared.mjs").write_text("shared")
        elif command[:3] == ["fastly", "compute", "build"]:
            write_package(cwd.parent.parent, kwargs["env"]["FLA_BUILD_SHA"])
        return subprocess.CompletedProcess(command, 0)

    def invoke(command: str) -> None:
        monkeypatch.setattr(sys, "argv", ["release.py", command, "--name", "team-a"])
        release.main()

    monkeypatch.setattr(Path, "open", open_lock)
    monkeypatch.setattr(subprocess, "run", run)
    return invoke, commands


@pytest.mark.parametrize("command", ["verify", "deploy"])
def test_existing_release_reuses_original_artifact_after_unrelated_commit(
    repository: Path, release_cli, capsys: pytest.CaptureFixture[str], command: str
) -> None:
    sha = frozen_source(repository)
    package = write_package(repository, sha)
    contents = package.read_bytes()
    (repository / "notes.txt").write_text("unrelated change")
    git(repository, "add", "notes.txt")
    git(repository, "commit", "-qm", "Documentation")
    invoke, commands = release_cli

    invoke(command)

    assert package.read_bytes() == contents
    captured = capsys.readouterr()
    event = json.loads(captured.out)
    assert captured.err == ""
    assert event["event"] == "release.verified"
    assert event["build_sha"] == sha != git(repository, "rev-parse", "HEAD")
    assert commands == (
        [
            [
                sys.executable,
                "infra/provision.py",
                "deploy",
                "--name",
                "team-a",
                "--package",
                str(package),
            ]
        ]
        if command == "deploy"
        else []
    )


@pytest.mark.parametrize(
    "invalid, error",
    [
        ("missing-package", "Missing"),
        ("missing-provenance", "Missing"),
        ("tampered-package", "Package changed"),
        ("invalid-provenance", "Invalid frozen build provenance"),
        ("corrupt-package", "not a gzip file"),
        ("wrong-embedded-sha", "frozen built SHA"),
        ("dirty-source", "uncommitted"),
        ("untracked-source", "uncommitted"),
        ("changed-source", "source changed"),
        ("dirty-frontend", "uncommitted"),
        ("changed-frontend", "source changed"),
        ("changed-common", "source changed"),
    ],
)
def test_deploy_rejects_invalid_existing_artifact_without_building_or_deploying(
    repository: Path,
    release_cli,
    invalid: str,
    error: str,
) -> None:
    sha = frozen_source(repository)
    package = write_package(repository, sha)
    provenance = package.parent / "provenance.json"
    if invalid == "missing-package":
        package.unlink()
    elif invalid == "missing-provenance":
        provenance.unlink()
    elif invalid == "tampered-package":
        package.write_bytes(package.read_bytes() + b"tampered")
    elif invalid == "invalid-provenance":
        provenance.write_text('{"build_sha": "not-a-commit"}')
    elif invalid == "corrupt-package":
        package.write_bytes(b"not a gzip file")
        provenance.write_text(
            json.dumps(
                {
                    "build_sha": sha,
                    "package_sha256": hashlib.sha256(package.read_bytes()).hexdigest(),
                }
            )
        )
    elif invalid == "wrong-embedded-sha":
        write_package(repository, "0" * 40)
        data = json.loads(provenance.read_text())
        data["build_sha"] = sha
        provenance.write_text(json.dumps(data))
    elif invalid == "untracked-source":
        (repository / "compute/cloud/new.rs").write_text("fn other() {}")
    elif invalid == "dirty-frontend":
        (repository / "frontend/package-lock.json").write_text('{"dirty": true}')
    elif invalid in {"changed-frontend", "changed-common"}:
        changed = repository / ("frontend/app.tsx" if invalid == "changed-frontend" else "compute/common/lib.rs")
        changed.parent.mkdir(parents=True, exist_ok=True)
        changed.write_text("changed after the build")
        git(repository, "add", str(changed))
        git(repository, "commit", "-qm", "Change an embedded input")
    else:
        (repository / "compute/cloud/source.rs").write_text("changed source")
        if invalid == "changed-source":
            git(repository, "add", "compute/cloud/source.rs")
            git(repository, "commit", "-qm", "Change runtime")
    invoke, commands = release_cli

    with pytest.raises((RuntimeError, ValueError, tarfile.ReadError), match=error) as failure:
        invoke("deploy")

    assert commands == []
    diagnostic = str(failure.value) + "\n".join(getattr(failure.value, "__notes__", []))
    assert "make cloud-build" in diagnostic


def test_explicit_build_still_runs_frozen_frontend_and_compute_builds(
    repository: Path, release_cli, capsys: pytest.CaptureFixture[str]
) -> None:
    invoke, commands = release_cli

    invoke("build")

    assert [command[:3] for command in commands] == [
        ["npm", "ci", "--no-audit"],
        ["npx", "next", "build"],
        ["node", "scripts/check-static-budget.mjs", "out/dashboard.html"],
        ["fastly", "compute", "build"],
    ]
    assert json.loads(capsys.readouterr().out)["build_sha"] == frozen_source(repository)
    assert (repository / "compute/cloud/pkg/fla.tar.gz").is_file()
    assert not (repository / "target/release-cache/work").exists()
    assert (repository / "compute/cloud/pkg/early-hints.json").is_file()
    assert (repository / "compute/cloud/pkg/static-assets.tar.gz").is_file()
    assert (repository / "compute/cloud/pkg/static-manifest.json").is_file()
    provenance = json.loads((repository / "compute/cloud/pkg/provenance.json").read_text())
    assert "early_hints_sha256" in provenance
    assert "static_manifest_sha256" in provenance
    assert "static_assets_sha256" in provenance


def test_snapshot_sources_includes_catalog_data_for_cloud_layout(tmp_path: Path) -> None:
    repo = tmp_path / "cloud-repo"
    (repo / "compute/cloud").mkdir(parents=True)
    (repo / "frontend").mkdir(parents=True)
    (repo / "catalog_data").mkdir(parents=True)
    (repo / "compute/cloud/lib.rs").write_text("pub fn ok() {}\n")
    (repo / "frontend/package.json").write_text("{}\n")
    (repo / "catalog_data/catalogs.json").write_text('{"insights": []}\n')
    git(repo, "init", "-q")
    git(repo, "config", "user.email", "test@example.com")
    git(repo, "config", "user.name", "Test")
    git(repo, "add", ".")
    git(repo, "commit", "-qm", "Initial")
    sha = git(repo, "rev-parse", "HEAD")

    destination = tmp_path / "snapshot"
    destination.mkdir()
    snapshot_sources(repo, sha, destination)

    assert (destination / "compute/cloud/lib.rs").is_file()
    assert (destination / "frontend/package.json").is_file()
    assert (destination / "catalog_data/catalogs.json").read_text() == '{"insights": []}\n'


def test_explicit_build_builds_scorer_before_cloud(
    repository: Path, release_cli, capsys: pytest.CaptureFixture[str]
) -> None:
    (repository / "compute/scorer").mkdir(parents=True)
    (repository / "compute/scorer/fastly.toml").write_text('name = "session-scorer"\n')
    git(repository, "add", "compute/scorer/fastly.toml")
    git(repository, "commit", "-qm", "Add scorer manifest")

    invoke, commands = release_cli
    invoke("build")

    assert commands[-2][:3] == ["fastly", "compute", "build"]
    assert commands[-1][:3] == ["fastly", "compute", "build"]
    assert json.loads(capsys.readouterr().out)["build_sha"] == frozen_source(repository)


def test_scorer_pkg_cache_reuses_and_invalidates_by_tree_and_recipe(tmp_path: Path) -> None:
    cache_dir = tmp_path / "cache"
    cache_dir.mkdir()
    snap = tmp_path / "snap"
    scorer_pkg = snap / "compute/scorer/pkg/session-scorer.tar.gz"
    scorer_pkg.parent.mkdir(parents=True)
    scorer_pkg.write_bytes(b"scorer-v1")

    key1 = scorer_pkg_cache_key("scorer:common", b"recipe-1")
    key2 = scorer_pkg_cache_key("scorer:common-changed", b"recipe-1")
    assert key1 != scorer_pkg_cache_key("scorer:common", b"recipe-2")

    assert not restore_scorer_pkg(snap, cache_dir, key1)
    save_scorer_pkg(snap, cache_dir, key1, ready=True)

    snap2 = tmp_path / "snap2"
    snap2.mkdir()
    assert restore_scorer_pkg(snap2, cache_dir, key1)
    assert (snap2 / "compute/scorer/pkg/session-scorer.tar.gz").read_bytes() == b"scorer-v1"

    snap3 = tmp_path / "snap3"
    snap3.mkdir()
    assert not restore_scorer_pkg(snap3, cache_dir, key2)
    assert not (cache_dir / "scorer-pkg").exists()


def test_cloud_build_caches_scorer_and_stabilizes_compute_common_mtimes(
    repository: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    (repository / "compute/scorer/src").mkdir(parents=True)
    (repository / "compute/scorer/fastly.toml").write_text('name = "session-scorer"\n')
    (repository / "compute/common/src").mkdir(parents=True)
    (repository / "compute/common/src/lib.rs").write_text("pub fn v() -> u32 { 1 }\n")
    (repository / "compute/cloud/src").mkdir(parents=True)
    (repository / "compute/cloud/src/main.rs").write_text("fn main() {}\n")
    git(repository, "add", "compute")
    git(repository, "commit", "-qm", "Add scorer and common workspace")

    monkeypatch.setattr(release, "__file__", str(repository / "compute/cloud/tools/release.py"))
    original_open = Path.open
    original_run = subprocess.run
    build_cwds: list[str] = []
    common_mtimes: list[int] = []

    def open_lock(path: Path, *args, **kwargs):
        if path == Path("/tmp/fla-deploy.lock"):
            path = repository / ".deploy.lock"
        return original_open(path, *args, **kwargs)

    def run(command: list[str], *args, **kwargs):
        if command[0] == "git":
            return original_run(command, *args, **kwargs)
        cwd = Path(kwargs["cwd"])
        if command[:2] == ["npm", "ci"]:
            (cwd / "node_modules").mkdir()
        elif command[:2] == ["npx", "next"]:
            out = cwd / "out"
            write_export(out, {"dashboard.html": 1})
            (out / "maplibre-gl-worker.mjs").write_text("worker")
            (out / "maplibre-gl-shared.mjs").write_text("shared")
        elif command[:3] == ["fastly", "compute", "build"]:
            build_cwds.append(cwd.name)
            if cwd.name == "scorer":
                pkg = cwd / "pkg/session-scorer.tar.gz"
                pkg.parent.mkdir(parents=True, exist_ok=True)
                pkg.write_bytes(b"built-scorer")
            else:
                common_mtimes.append((cwd.parent / "common/src/lib.rs").stat().st_mtime_ns)
                write_package(cwd.parent.parent, kwargs["env"]["FLA_BUILD_SHA"])
        return subprocess.CompletedProcess(command, 0)

    monkeypatch.setattr(Path, "open", open_lock)
    monkeypatch.setattr(subprocess, "run", run)

    # First build compiles both scorer and cloud.
    release.build(repository, crate="cloud")
    assert build_cwds == ["scorer", "cloud"]

    # Touch only compute/cloud -> compute/common keeps exact mtime and scorer is restored from cache!
    build_cwds.clear()
    (repository / "compute/cloud/src/main.rs").write_text("fn main() { let _ = 2; }\n")
    git(repository, "add", "compute/cloud/src/main.rs")
    git(repository, "commit", "-qm", "Edit cloud only")
    release.build(repository, crate="cloud")
    assert build_cwds == ["cloud"]
    assert common_mtimes[0] == common_mtimes[1]

    # Touch compute/common -> scorer cache invalidates and scorer rebuilds.
    build_cwds.clear()
    (repository / "compute/common/src/lib.rs").write_text("pub fn v() -> u32 { 2 }\n")
    git(repository, "add", "compute/common/src/lib.rs")
    git(repository, "commit", "-qm", "Edit common")
    release.build(repository, crate="cloud")
    assert build_cwds == ["scorer", "cloud"]


def test_classify_static_object_key_separates_immutable_and_mutable_paths() -> None:
    content_sha = "b" * 64
    short_hash = content_sha[:16]
    assert release.classify_static_object_key("_next/static/chunks/abc123.js", content_sha) == (
        "static/immutable/_next/static/chunks/abc123.js",
        True,
    )
    assert release.classify_static_object_key("duckdb/1.33.1/duckdb-eh.wasm", content_sha) == (
        "static/immutable/duckdb/1.33.1/duckdb-eh.wasm",
        True,
    )
    assert release.classify_static_object_key(
        "duckdb/1.33.1/extensions/v1.5.4/wasm_eh/parquet.duckdb_extension.wasm",
        content_sha,
    ) == (
        "static/immutable/duckdb/1.33.1/extensions/v1.5.4/wasm_eh/parquet.duckdb_extension.wasm",
        True,
    )
    for mutable in (
        "_next/static/fla-static-build/_buildManifest.js",
        "geo/world.topo.json",
        "geo/asn-names.tsv",
        "geo/cbsa.geojson",
        "maplibre-gl-worker.mjs",
        "maplibre-gl-shared.mjs",
        "favicon.ico",
        "fastly.svg",
    ):
        assert release.classify_static_object_key(mutable, content_sha) == (
            f"static/hash/{short_hash}/{mutable}",
            False,
        )
    assert release.classify_static_object_key("favicon.ico", short_hash) == (
        f"static/hash/{short_hash}/favicon.ico",
        False,
    )
    for bad_hash in ("a" * 40, "B" * 16, "not-hex"):
        with pytest.raises(ValueError, match="content hash"):
            release.classify_static_object_key("favicon.ico", bad_hash)
    for bad in ("../secret", "_next/static/%2e%2e/x", "geo//world.topo.json", "index.html", "dashboard.txt"):
        with pytest.raises(ValueError):
            release.classify_static_object_key(bad, content_sha)


def test_package_static_assets_excludes_html_rsc_and_precompresses_variants(tmp_path: Path) -> None:
    sha = "c" * 40
    out = tmp_path / "out"
    cache_dir = tmp_path / "cache"
    pkg_dir = tmp_path / "pkg"
    (out / "_next/static/chunks").mkdir(parents=True)
    (out / "_next/static/fla-static-build").mkdir(parents=True)
    (out / "_next/static/media").mkdir(parents=True)
    (out / "duckdb/1.2.3/extensions/v1/wasm_eh").mkdir(parents=True)
    (out / "geo").mkdir(parents=True)
    (out / "index.html").write_text("<html></html>")
    (out / "dashboard.txt").write_text("rsc")
    (out / "_next/static/chunks/big.js").write_text("console.log('x');\n" * 400)
    (out / "_next/static/chunks/tiny.js").write_text("1")
    (out / "_next/static/fla-static-build/_buildManifest.js").write_text("self.__M={};")
    (out / "_next/static/media/font.woff2").write_bytes(b"wOF2binary")
    (out / "duckdb/1.2.3/duckdb-eh.wasm").write_bytes(b"\x00asm" + b"A" * 1024)
    (out / "duckdb/1.2.3/extensions/v1/wasm_eh/parquet.duckdb_extension.wasm").write_bytes(b"\x00asm" + b"B" * 1024)
    asn_bytes = b"1\tFastly\n" * 100
    worker_bytes = b"export {};\n" * 100
    favicon_bytes = b"\x00\x00\x01\x00"
    svg_bytes = b"<svg>" + b" " * 200 + b"</svg>"
    (out / "geo/asn-names.tsv").write_bytes(asn_bytes)
    (out / "maplibre-gl-worker.mjs").write_bytes(worker_bytes)
    (out / "maplibre-gl-worker-dev.mjs").write_text("dev")
    (out / "favicon.ico").write_bytes(favicon_bytes)
    (out / "fastly.svg").write_bytes(svg_bytes)

    archive_bytes, manifest_bytes = release.package_static_assets(out, sha, cache_dir, pkg_dir)
    manifest = json.loads(manifest_bytes)
    by_path = {entry["path"]: entry for entry in manifest["assets"]}

    assert "/index.html" not in by_path
    assert "/dashboard.txt" not in by_path
    assert "/maplibre-gl-worker-dev.mjs" not in by_path
    assert by_path["/_next/static/chunks/big.js"]["immutable"] is True
    assert set(by_path["/_next/static/chunks/big.js"]["variants"]) == {"identity", "gzip", "br"}
    assert set(by_path["/_next/static/chunks/tiny.js"]["variants"]) == {"identity"}
    assert by_path["/_next/static/fla-static-build/_buildManifest.js"]["immutable"] is False
    assert set(by_path["/_next/static/media/font.woff2"]["variants"]) == {"identity"}
    assert by_path["/duckdb/1.2.3/duckdb-eh.wasm"]["content_type"] == "application/wasm"
    assert by_path["/duckdb/1.2.3/duckdb-eh.wasm"]["immutable"] is True
    ext_entry = by_path["/duckdb/1.2.3/extensions/v1/wasm_eh/parquet.duckdb_extension.wasm"]
    assert ext_entry["immutable"] is True
    assert ext_entry["key"] == "static/immutable/duckdb/1.2.3/extensions/v1/wasm_eh/parquet.duckdb_extension.wasm"

    for rel_path, raw_bytes, expected_ct in (
        ("/geo/asn-names.tsv", asn_bytes, "text/tab-separated-values; charset=utf-8"),
        ("/maplibre-gl-worker.mjs", worker_bytes, "application/javascript"),
        ("/favicon.ico", favicon_bytes, "image/x-icon"),
        ("/fastly.svg", svg_bytes, "image/svg+xml"),
    ):
        entry = by_path[rel_path]
        expected_hash = hashlib.sha256(raw_bytes).hexdigest()[:16]
        expected_base = f"static/hash/{expected_hash}{rel_path}"
        assert entry["immutable"] is False
        assert entry["content_type"] == expected_ct
        assert entry["key"] == expected_base
        for variant_name, variant in entry["variants"].items():
            suffix = "" if variant_name == "identity" else ".gz" if variant_name == "gzip" else ".br"
            assert variant["key"] == f"{expected_base}{suffix}"
            assert variant["key"].startswith(f"static/hash/{expected_hash}/")

    with tarfile.open(fileobj=io.BytesIO(archive_bytes), mode="r:gz") as archive:
        names = set(archive.getnames())
    for entry in manifest["assets"]:
        for variant in entry["variants"].values():
            assert variant["archive_path"] in names


def test_release_deploy_passes_static_artifacts_and_rejects_manifest_tampering(
    repository: Path, release_cli, monkeypatch: pytest.MonkeyPatch
) -> None:
    sha = frozen_source(repository)
    package = write_package(repository, sha)
    out = repository / "tmp-out"
    (out / "_next/static/chunks").mkdir(parents=True)
    (out / "_next/static/chunks/app.js").write_text("console.log(1);\n" * 100)
    archive_bytes, manifest_bytes = release.package_static_assets(out, sha, repository / "tmp-cache", package.parent)
    prov_path = package.parent / "provenance.json"
    prov = json.loads(prov_path.read_text())
    prov["static_assets_sha256"] = hashlib.sha256(archive_bytes).hexdigest()
    prov["static_manifest_sha256"] = hashlib.sha256(manifest_bytes).hexdigest()
    prov_path.write_text(json.dumps(prov))

    invoke, commands = release_cli
    invoke("deploy")
    assert commands == [
        [
            sys.executable,
            "infra/provision.py",
            "deploy",
            "--name",
            "team-a",
            "--package",
            str(package),
            "--static-assets",
            str(package.parent / "static-assets.tar.gz"),
            "--static-manifest",
            str(package.parent / "static-manifest.json"),
        ]
    ]

    (package.parent / "static-manifest.json").write_bytes(manifest_bytes + b" ")
    with pytest.raises(ValueError, match="Static manifest changed"):
        invoke("deploy")

    (package.parent / "static-manifest.json").write_bytes(manifest_bytes)
    (package.parent / "static-assets.tar.gz").write_bytes(archive_bytes + b"tampered")
    with pytest.raises(ValueError, match="Static assets archive changed"):
        invoke("deploy")

    (package.parent / "static-assets.tar.gz").write_bytes(archive_bytes)
    for missing_key in ("static_assets_sha256", "static_manifest_sha256"):
        partial = dict(prov)
        del partial[missing_key]
        prov_path.write_text(json.dumps(partial))
        with pytest.raises(ValueError, match="Invalid frozen build provenance"):
            invoke("deploy")
