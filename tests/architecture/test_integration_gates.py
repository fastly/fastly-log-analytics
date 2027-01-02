"""Every opt-in test gate is turned on, and required, by some CI workflow.

Real-database tests skip unless their gate is set. A gate no workflow turns on hides a
broken suite behind a green build, as the RUM real-ClickHouse tests showed.
"""

from __future__ import annotations

import os
import re
import subprocess
import sys
from pathlib import Path

import pytest

from tests.gates import SKIP_REASON, gate_from_skip_reason, missing_services, required_gates, skip_failure

ROOT = Path(__file__).resolve().parents[2]
TESTS = ROOT / "tests"
WORKFLOWS = sorted((ROOT / ".github" / "workflows").glob("*.yml"))
_GATE_CALL = re.compile(r"\b(?:require_)?gate\(\s*[\"']([A-Z][A-Z0-9_]*)[\"']\s*\)")
_DIRECT_READ = re.compile(
    r"(?:getenv|environ\.get|environ\[)\(?\s*[\"'](RUN_[A-Z0-9_]+|HIGH_SCALE_POSTGRES_TEST_DSN)[\"']"
)
_REQUIRE = re.compile(r"FLA_REQUIRE_GATES:\s*[\"']?([A-Z0-9_,\s]+?)[\"']?\s*$", re.M)


def _test_sources() -> dict[Path, str]:
    return {p: p.read_text("utf-8") for p in TESTS.rglob("*.py") if p != TESTS / "gates.py"}


def _gates_used() -> set[str]:
    return {name for text in _test_sources().values() for name in _GATE_CALL.findall(text)}


def test_tests_read_gates_only_through_the_gate_helper() -> None:
    direct = {
        f"{path.relative_to(ROOT)}: {m.group(1)}"
        for path, text in _test_sources().items()
        for m in _DIRECT_READ.finditer(text)
    }
    assert not direct, f"use tests.gates.gate/require_gate instead: {sorted(direct)}"


def test_every_gate_is_required_and_turned_on_by_a_workflow() -> None:
    used = _gates_used()
    assert used, "no gates found; the scan pattern no longer matches tests.gates usage"
    covered: set[str] = set()
    for workflow in WORKFLOWS:
        text = workflow.read_text("utf-8")
        for match in _REQUIRE.finditer(text):
            for name in (g.strip() for g in match.group(1).split(",")):
                assert re.search(rf"^\s*{name}:\s*\S", text, re.M), f"{workflow.name} requires {name} but never sets it"
                covered.add(name)
    missing = sorted(used - covered)
    assert not missing, f"gates no CI workflow requires (their tests never run in CI): {missing}"


def test_skip_reasons_round_trip_to_their_gate(monkeypatch: pytest.MonkeyPatch) -> None:
    reason = SKIP_REASON.format(name="RUN_EXAMPLE_GATE")
    assert gate_from_skip_reason(reason) == "RUN_EXAMPLE_GATE"
    assert gate_from_skip_reason(f"Skipped: {reason}") == "RUN_EXAMPLE_GATE"
    assert gate_from_skip_reason("helm binary required") is None
    monkeypatch.setenv("FLA_REQUIRE_GATES", " RUN_A, HIGH_SCALE_POSTGRES_TEST_DSN ,")
    assert required_gates() == {"RUN_A", "HIGH_SCALE_POSTGRES_TEST_DSN"}


def test_gated_modules_share_one_xdist_group() -> None:
    """End to end under xdist: the group must be in place before xdist reads it into node ids."""
    gated = "tests/high_scale/test_postgres_control_integration.py"
    ungated = "tests/architecture/test_integration_gates.py::test_skip_reasons_round_trip_to_their_gate"
    env = {
        k: v
        for k, v in os.environ.items()
        if not (k.startswith(("RUN_", "FLA_REQUIRE_GATES")) or k == "HIGH_SCALE_POSTGRES_TEST_DSN")
    }
    run = subprocess.run(
        [
            sys.executable,
            "-m",
            "pytest",
            "-n",
            "2",
            "-vv",
            "-p",
            "no:cacheprovider",
            gated,
            ungated,
        ],
        cwd=ROOT,
        env=env,
        capture_output=True,
        text=True,
        timeout=300,
    )
    assert run.returncode == 0, run.stdout[-4000:] + run.stderr[-4000:]
    ids = re.findall(r"^\[gw\d+\] \[\s*\d+%\] \w+ (.+)$", run.stdout, re.M)
    gated_ids = [i for i in ids if i.startswith(gated)]
    ungated_ids = [i for i in ids if i.startswith(ungated)]
    assert gated_ids and ungated_ids, run.stdout[-4000:]
    assert all("@real_database" in i for i in gated_ids), gated_ids
    assert not any("@real_database" in i for i in ungated_ids), ungated_ids


def test_missing_services_names_what_a_required_gate_cannot_reach(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("PATH", "/nonexistent")
    monkeypatch.setenv("HIGH_SCALE_POSTGRES_TEST_DSN", "postgresql://fla:unused@127.0.0.1:1/fla_test")
    assert missing_services(frozenset({"RUN_EXAMPLE_GATE", "HIGH_SCALE_POSTGRES_TEST_DSN"})) == [
        "the docker CLI is not installed",
        "the HIGH_SCALE_POSTGRES_TEST_DSN Postgres is not reachable (OperationalError)",
    ]
    assert missing_services(frozenset()) == []


_DETACHED_DOCKER = re.compile(r"[\"']docker[\"'],\s*[\"'](?:run[\"'],\s*[\"']-d|create)[\"'][^\]]*\]", re.S)


def test_detached_test_containers_carry_the_session_label() -> None:
    starts = [(path, m.group(0)) for path, text in _test_sources().items() for m in _DETACHED_DOCKER.finditer(text)]
    assert starts, "no detached docker starts found; the scan pattern no longer matches"
    unlabelled = sorted(str(p.relative_to(ROOT)) for p, call in starts if "container_label_args()" not in call)
    assert not unlabelled, f"label detached containers with tests.gates.container_label_args(): {unlabelled}"


def test_unconfigure_reaps_only_containers_owned_by_this_controller(monkeypatch: pytest.MonkeyPatch) -> None:
    """Nested ``pytest --collect-only`` subprocesses must not reap the parent session's containers."""
    from types import SimpleNamespace

    import tests.conftest as root_conftest
    import tests.gates as gates

    removed: list[str] = []
    monkeypatch.setattr(gates, "remove_session_containers", lambda sid: removed.append(sid) or 0)
    monkeypatch.setenv("FLA_PYTEST_SESSION", "parent-session-id")
    monkeypatch.setattr(root_conftest, "_chdb_cleanup_fn", None)

    monkeypatch.setattr(root_conftest, "_owned_pytest_session_id", None)
    root_conftest.pytest_unconfigure(SimpleNamespace(option=SimpleNamespace(collectonly=True)))
    root_conftest.pytest_unconfigure(SimpleNamespace(option=SimpleNamespace(collectonly=False)))
    assert removed == []

    monkeypatch.setattr(root_conftest, "_owned_pytest_session_id", "owned-session-id")
    root_conftest.pytest_unconfigure(SimpleNamespace(option=SimpleNamespace(collectonly=True)))
    assert removed == []

    root_conftest.pytest_unconfigure(SimpleNamespace(option=SimpleNamespace(collectonly=False)))
    assert removed == ["owned-session-id"]
    assert root_conftest._owned_pytest_session_id is None


def test_unexpected_skips_fail_only_under_fail_on_skip(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("FLA_FAIL_ON_SKIP", raising=False)
    monkeypatch.setenv("FLA_REQUIRE_GATES", "RUN_REQUIRED_GATE")
    missing_tool = "Skipped: could not import 'chdb': No module named 'chdb'"
    assert skip_failure(missing_tool) is None
    assert "RUN_REQUIRED_GATE" in (skip_failure(SKIP_REASON.format(name="RUN_REQUIRED_GATE")) or "")
    monkeypatch.setenv("FLA_FAIL_ON_SKIP", "1")
    assert "could not import 'chdb'" in (skip_failure(missing_tool) or "")
    assert skip_failure("Skipped: site is always keyed") is None
    assert skip_failure(SKIP_REASON.format(name="RUN_OTHER_STEP_GATE")) is None


def test_every_ci_pytest_step_fails_on_unexpected_skips() -> None:
    import yaml

    makefile = (ROOT / "Makefile").read_text("utf-8")
    pytest_targets = {
        match.group(1)
        for match in re.finditer(r"^([a-z0-9-]+):[^\n]*\n((?:\t[^\n]*\n)+)", makefile, re.MULTILINE)
        if re.search(r"^\t[^#\n]*\bpytest\b", match.group(2), re.MULTILINE)
    }
    assert {"vcl-test", "cloud-infra-test", "test-e2e-security"} <= pytest_targets
    runs_pytest = re.compile(
        r"\b(?:uv run|-m) pytest\b|\bmake (?:" + "|".join(sorted(map(re.escape, pytest_targets))) + r")\b"
    )
    unguarded = [
        f"{workflow.name}: {step.get('name')}"
        for workflow in WORKFLOWS
        for job in (yaml.safe_load(workflow.read_text("utf-8")).get("jobs") or {}).values()
        for step in job.get("steps") or []
        if runs_pytest.search(str(step.get("run", ""))) and (step.get("env") or {}).get("FLA_FAIL_ON_SKIP") != "1"
    ]
    assert not unguarded, f'CI pytest steps without FLA_FAIL_ON_SKIP: "1": {unguarded}'
    for line in re.findall(r"^\t[^#\n]*\bpytest\b[^\n]*", makefile, re.MULTILINE):
        paths = re.findall(r"(?<![\w/.=-])((?:compute|scripts|backend)/[\w/.-]+)", line)
        assert not paths or "-p tests.skip_gate" in line, f"pytest outside tests/ must load tests.skip_gate: {line}"
    test_ci = makefile[makefile.index("\ntest-ci:") :].split("\n\n", 1)[0]
    assert test_ci.startswith("\ntest-ci: test-e2e-security\n")
    assert test_ci.count("uv run pytest") == 2 and "FLA_FAIL_ON_SKIP=1" in makefile.split("\ntest-ci:")[0][-800:]
    assert "FLA_FAIL_ON_SKIP=1 uv run pytest -n 0 -m terraform_cli" in test_ci
