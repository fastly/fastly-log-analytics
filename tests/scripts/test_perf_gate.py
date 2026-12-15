from __future__ import annotations

import os
import subprocess
from pathlib import Path

import pytest

REPO_ROOT = Path(__file__).resolve().parents[2]
FIXTURES = REPO_ROOT / "tests" / "fixtures" / "perf_gate"
pytestmark = pytest.mark.no_postgres


def _run_gate(latest_fixture: str) -> subprocess.CompletedProcess[str]:
    env = os.environ.copy()
    env["PERF_GATE_BASELINE"] = str(FIXTURES / "baseline.json")
    env["PERF_GATE_LATEST"] = str(FIXTURES / latest_fixture)
    return subprocess.run(
        ["bash", "scripts/perf_gate.sh"],
        cwd=REPO_ROOT,
        env=env,
        check=False,
        capture_output=True,
        text=True,
    )


def test_perf_gate_fails_when_required_scenario_is_missing() -> None:
    result = _run_gate("latest_missing.json")

    assert result.returncode == 1
    assert "FAIL required scenario 'required_scenario_ms' missing from latest.json" in result.stdout


@pytest.mark.parametrize(
    ("latest_fixture", "expected_returncode", "expected_status"),
    [
        ("latest_within_threshold.json", 0, "required_scenario_ms: actual=110 baseline=100 ceiling=110 OK"),
        (
            "latest_over_threshold.json",
            1,
            "required_scenario_ms: actual=111 baseline=100 ceiling=110 FAIL (>10% over baseline 100)",
        ),
    ],
)
def test_perf_gate_preserves_threshold_behavior(
    latest_fixture: str,
    expected_returncode: int,
    expected_status: str,
) -> None:
    result = _run_gate(latest_fixture)

    assert result.returncode == expected_returncode
    assert expected_status in result.stdout
