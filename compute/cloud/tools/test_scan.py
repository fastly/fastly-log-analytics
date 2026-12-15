from pathlib import Path

import scan
from pytest import MonkeyPatch
from scan import credential_values, find_exposures


def test_scanner_reports_file_but_not_credential_value(tmp_path: Path) -> None:
    environment = tmp_path / ".env"
    environment.write_text("FASTLY_API_TOKEN=synthetic-test-credential-never-real\n")
    source = tmp_path / "source.rs"
    source.write_text('let value = "synthetic-test-credential-never-real";')
    matches = find_exposures([source], credential_values(environment, tmp_path / "state"))
    assert matches == [source]


def test_nested_local_state_secrets_are_scanned(tmp_path: Path) -> None:
    state = tmp_path / "state"
    state.mkdir()
    (state / "install.json").write_text(
        '{"services":{"name":"public"},"credentials":{"session_key":"synthetic-session-material-32-bytes"}}'
    )
    source = tmp_path / "source.rs"
    source.write_text("synthetic-session-material-32-bytes")
    assert find_exposures([source], credential_values(tmp_path / ".env", state)) == [source]


def test_missing_environment_and_state_are_not_errors(tmp_path: Path, monkeypatch: MonkeyPatch) -> None:
    monkeypatch.setattr("scan.os.environ", {})
    assert credential_values(tmp_path / ".env") == set()
    assert credential_values(tmp_path / ".env", tmp_path / "state") == set()


def test_main_scans_only_explicit_state_dirs(tmp_path: Path, monkeypatch: MonkeyPatch) -> None:
    repo = tmp_path / "repo"
    cloud_dir = repo / "compute" / "cloud"
    cloud_dir.mkdir(parents=True)
    source = cloud_dir / "source.rs"
    source.write_text("synthetic-explicit-state-secret-99")

    state = tmp_path / "explicit-state"
    state.mkdir()
    (state / "install.json").write_text('{"credentials":{"session_key":"synthetic-explicit-state-secret-99"}}')

    home = tmp_path / "home"
    (home / ".local-cloud-state").mkdir(parents=True)
    (home / ".local-cloud-state" / "install.json").write_text(
        '{"credentials":{"session_key":"synthetic-home-only-secret-1234"}}'
    )
    home_only_source = cloud_dir / "home_only.rs"
    home_only_source.write_text("synthetic-home-only-secret-1234")

    script_copy = repo / "scripts" / "check_secret_values.py"
    script_copy.parent.mkdir(parents=True)
    script_copy.write_text("# test anchor")

    monkeypatch.setattr("scripts.check_secret_values.__file__", str(script_copy))
    monkeypatch.setattr("scripts.check_secret_values.Path.home", classmethod(lambda cls: home))
    monkeypatch.setattr(
        "scripts.check_secret_values.subprocess.check_output",
        lambda *args, **kwargs: b"compute/cloud/source.rs\0compute/cloud/home_only.rs\0",
    )

    assert scan.main([]) == 0
    assert scan.main(["--state-dir", str(state)]) == 1


def test_main_scans_full_monorepo_when_backend_exists(tmp_path: Path, monkeypatch: MonkeyPatch) -> None:
    repo = tmp_path / "repo"
    (repo / "backend").mkdir(parents=True)
    (repo / "compute" / "cloud").mkdir(parents=True)
    leaked = repo / "backend" / "leaked.py"
    leaked.write_text('TOKEN = "synthetic-monorepo-secret-value-99"\n')

    (repo / ".env").write_text("FASTLY_API_TOKEN=synthetic-monorepo-secret-value-99\n")
    script_copy = repo / "scripts" / "check_secret_values.py"
    script_copy.parent.mkdir(parents=True)
    script_copy.write_text("# test anchor")

    monkeypatch.setattr("scripts.check_secret_values.__file__", str(script_copy))
    seen_commands: list[list[str]] = []

    def fake_check_output(cmd: list[str], **_kwargs: object) -> bytes:
        seen_commands.append(cmd)
        if "backend/leaked.py" in cmd or not any(arg in cmd for arg in ("compute/cloud", "app")):
            return b"backend/leaked.py\0"
        return b""

    monkeypatch.setattr("scripts.check_secret_values.subprocess.check_output", fake_check_output)

    assert scan.main([]) == 1
    assert seen_commands and "compute/cloud" not in seen_commands[0]
