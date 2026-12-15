"""pytest plugin that fails, rather than skips, a test whose required gate is off or that skips unexpectedly.

``tests/conftest.py`` loads it for ``tests/``; suites outside ``tests/`` load it with ``-p tests.skip_gate``.
"""

from __future__ import annotations

import pytest


@pytest.hookimpl(hookwrapper=True)
def pytest_runtest_makereport(item, call):  # noqa: ARG001 — pytest hook signature
    """Fail, rather than skip, a test whose required gate is off or that skips unexpectedly in CI."""
    outcome = yield
    report = outcome.get_result()
    if not report.skipped or hasattr(report, "wasxfail") or not isinstance(report.longrepr, tuple):
        return
    from tests.gates import skip_failure

    failure = skip_failure(str(report.longrepr[2]))
    if failure is not None:
        report.outcome = "failed"
        report.longrepr = failure
