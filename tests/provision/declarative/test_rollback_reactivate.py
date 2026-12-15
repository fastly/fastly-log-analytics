from __future__ import annotations

import logging
from collections.abc import Callable
from typing import Any
from unittest.mock import MagicMock

import pytest

from backend import config as svcconfig
from backend.provision.declarative import reconciler

SID = "srv_rb"
_ORCH_LOGGER = "backend.provision.declarative.orchestrate"


@pytest.fixture
def config_dir(tmp_path, monkeypatch: pytest.MonkeyPatch):
    configs_dir = tmp_path / "configs"
    configs_dir.mkdir(exist_ok=True)
    monkeypatch.setattr("backend.config.CONFIGS_DIR", configs_dir)
    svcconfig.save_config(SID, {"service_id": SID, "log_period": 60, "sample_rate": 100, "scoring": {"enabled": False}})
    return configs_dir


def _versions(*outcomes: Any) -> tuple[Callable[[str, str], Any], list[tuple[str, str]]]:
    calls: list[tuple[str, str]] = []
    pending = list(outcomes)

    def _fetch(service_id: str, token: str) -> Any:
        calls.append((service_id, token))
        outcome = pending.pop(0)
        if isinstance(outcome, Exception):
            raise outcome
        return outcome

    return _fetch, calls


def _run_vcl(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(reconciler, "reconcile_vcl_state", MagicMock(side_effect=RuntimeError("vcl boom")))
    with pytest.raises(RuntimeError, match="vcl boom"):
        reconciler.transactional_vcl_reconcile(SID, "tok")


def _run_iac(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        reconciler, "discover_current_state", lambda *_a, **_k: {"kv_stores": {}, "compute_scorer": None}
    )
    monkeypatch.setattr(reconciler, "reconcile_vcl_state", MagicMock(side_effect=RuntimeError("iac boom")))
    with pytest.raises(RuntimeError, match="iac boom"):
        reconciler.reconcile_infrastructure(SID, "tok", dry_run=False)


_PATHS = [
    pytest.param(_run_vcl, "Failed to re-activate previous Fastly version %s for %s during rollback", id="vcl"),
    pytest.param(_run_iac, "Failed to re-activate previous Fastly version %s for %s during IaC rollback", id="iac"),
]


def _warnings(caplog: pytest.LogCaptureFixture) -> list[tuple[Any, ...]]:
    return [
        (r.msg, r.args, type(r.exc_info[1]) if r.exc_info else None)
        for r in caplog.records
        if r.name == _ORCH_LOGGER and r.levelno == logging.WARNING and "re-activate" in str(r.msg)
    ]


@pytest.mark.parametrize(("run", "_message"), _PATHS)
@pytest.mark.parametrize(
    ("outcomes", "expect_put"),
    [
        pytest.param((5, 6), True, id="moved"),
        pytest.param((5, 5), False, id="unchanged"),
        pytest.param((RuntimeError("down"), 6), False, id="no-previous"),
        pytest.param((5, RuntimeError("down")), False, id="no-current"),
        pytest.param((5, None), False, id="current-none"),
    ],
)
def test_rollback_reactivates_previous_version_only_when_it_moved(
    config_dir,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    run: Callable[[pytest.MonkeyPatch], None],
    _message: str,
    outcomes: tuple[Any, ...],
    expect_put: bool,
) -> None:
    caplog.set_level(logging.WARNING)
    fetch, fetch_calls = _versions(*outcomes)
    puts: list[tuple[tuple[Any, ...], dict[str, Any]]] = []
    monkeypatch.setattr(reconciler, "fetch_active_version", fetch)
    monkeypatch.setattr(reconciler, "fastly", lambda *a, **k: puts.append((a, k)))

    run(monkeypatch)

    assert fetch_calls == [(SID, "tok"), (SID, "tok")]
    expected = [(("PUT", f"/service/{SID}/version/5/activate"), {"token": "tok"})] if expect_put else []
    assert puts == expected
    assert _warnings(caplog) == []


@pytest.mark.parametrize(("run", "message"), _PATHS)
def test_failed_reactivation_is_logged_and_does_not_mask_the_failure(
    config_dir,
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
    run: Callable[[pytest.MonkeyPatch], None],
    message: str,
) -> None:
    caplog.set_level(logging.WARNING)
    fetch, _calls = _versions(5, 6)
    monkeypatch.setattr(reconciler, "fetch_active_version", fetch)

    def _fastly(*_a: Any, **_k: Any) -> None:
        raise ConnectionError("activate refused")

    monkeypatch.setattr(reconciler, "fastly", _fastly)

    run(monkeypatch)

    assert _warnings(caplog) == [(message, (5, SID), ConnectionError)]
