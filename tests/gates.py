"""Opt-in gates for tests that need a real database or other heavyweight dependency.

Every such test goes through :func:`gate` or :func:`require_gate`, so the skip reason
always names the variable. CI lists the gates it turns on in ``FLA_REQUIRE_GATES``;
``tests/conftest.py`` fails, rather than skips, a test whose required gate is off, and
``tests/architecture/test_integration_gates.py`` checks that every gate is required by
some workflow.
"""

from __future__ import annotations

import os
import re
import subprocess

import pytest

SKIP_REASON = "set {name} to run"
_REASON_RE = re.compile(r"^set ([A-Z][A-Z0-9_]*) to run$")


def _value(name: str) -> str | None:
    value = os.environ.get(name, "")
    if name.startswith("RUN_"):
        return value if value == "1" else None
    return value or None


def gate(name: str) -> pytest.MarkDecorator:
    """Skip the test or class unless ``name`` is on (``RUN_*`` gates need ``"1"``, others any value)."""
    return pytest.mark.skipif(_value(name) is None, reason=SKIP_REASON.format(name=name))


def require_gate(name: str) -> str:
    """Skip the running test unless ``name`` is on; return its value."""
    value = _value(name)
    if value is None:
        pytest.skip(SKIP_REASON.format(name=name))
    return value


# Skips CI accepts under FLA_FAIL_ON_SKIP=1: tests that can never run on a CI runner. Anything
# else that skips there fails, so a missing tool or dependency cannot pass for a green build.
ALLOWED_SKIPS: tuple[tuple[re.Pattern[str], str], ...] = (
    (
        re.compile(r"live RBAC probes|^share-login (probe failed|returned)|^no scoring labels (configured|exist)"),
        "live probes need a deployed install and FLA_PROBE_* credentials",
    ),
    (re.compile(r"^Explicit read-only live (gate|install gate and inventory)$"), "FLP_LIVE probes a live service"),
    (re.compile(r"^opt-in live network test against the real npm registry"), "reaches the public npm registry"),
    (re.compile(r"^OAuth not configured in this environment"), "no OAuth secrets exist to scan for"),
    (re.compile(r"^site is always keyed$"), "the parametrized site has no unkeyed branch"),
)


def skip_failure(reason: str) -> str | None:
    """Why a skip must fail this run, or ``None`` when it may stand."""
    reason = reason.removeprefix("Skipped: ").strip()
    name = gate_from_skip_reason(reason)
    if name is not None:
        if name in required_gates():
            return f"{name} is listed in FLA_REQUIRE_GATES but is not on, so this test would silently skip"
        return None
    if os.environ.get("FLA_FAIL_ON_SKIP") != "1" or any(p.search(reason) for p, _ in ALLOWED_SKIPS):
        return None
    return (
        f"unexpected skip under FLA_FAIL_ON_SKIP=1: {reason!r}. Provide what the test needs here, or "
        "if it can never run on this runner add the reason to tests.gates.ALLOWED_SKIPS with why"
    )


def gate_from_skip_reason(reason: str) -> str | None:
    """The gate a skip reason names, if it came from :func:`gate` or :func:`require_gate`."""
    match = _REASON_RE.match(reason.removeprefix("Skipped: ").strip())
    return match.group(1) if match else None


def required_gates() -> frozenset[str]:
    """Gates this run must not skip, from the comma-separated ``FLA_REQUIRE_GATES``."""
    return frozenset(g.strip() for g in os.environ.get("FLA_REQUIRE_GATES", "").split(",") if g.strip())


SESSION_LABEL = "fla-pytest-session"


def container_label_args() -> list[str]:
    """``docker run``/``create`` args tagging a container with this pytest session.

    The controller removes every container carrying the tag when the session ends, so a worker
    killed mid-test (pytest-timeout exits it without fixture teardown) cannot leak one.
    """
    return ["--label", f"{SESSION_LABEL}={os.environ['FLA_PYTEST_SESSION']}"]


def remove_session_containers(session_id: str) -> int:
    """Force-remove this session's labelled containers; return how many were still there."""
    try:
        listed = subprocess.run(
            ["docker", "ps", "-aq", "--filter", f"label={SESSION_LABEL}={session_id}"],
            capture_output=True,
            text=True,
            timeout=60,
            check=True,
        )
    except (FileNotFoundError, subprocess.CalledProcessError, subprocess.TimeoutExpired):
        return 0
    ids = listed.stdout.split()
    if ids:
        subprocess.run(["docker", "rm", "-f", *ids], capture_output=True, timeout=120, check=True)
    return len(ids)


def docker_problem() -> str | None:
    """Why the Docker daemon the ``docker`` CLI targets (``DOCKER_HOST`` or its context) is unusable, if it is."""
    try:
        docker = subprocess.run(
            ["docker", "version", "--format", "{{.Server.Version}}"], capture_output=True, timeout=30
        )
    except FileNotFoundError:
        return "the docker CLI is not installed"
    except subprocess.TimeoutExpired:
        return "the Docker daemon did not answer within 30s"
    if docker.returncode != 0:
        return "the Docker daemon is not reachable (start Docker or colima, or set DOCKER_HOST)"
    return None


def missing_services(required: frozenset[str]) -> list[str]:
    """What the required gates need but cannot reach: Docker for any gate, the DSN's Postgres for that gate."""
    problems: list[str] = []
    if not required:
        return problems
    if (docker := docker_problem()) is not None:
        problems.append(docker)
    dsn = _value("HIGH_SCALE_POSTGRES_TEST_DSN") if "HIGH_SCALE_POSTGRES_TEST_DSN" in required else None
    if dsn is not None:
        import psycopg

        try:
            psycopg.connect(dsn, connect_timeout=5).close()
        except psycopg.Error as exc:
            # The class only: a driver message can echo connection details.
            problems.append(f"the HIGH_SCALE_POSTGRES_TEST_DSN Postgres is not reachable ({type(exc).__name__})")
    return problems
