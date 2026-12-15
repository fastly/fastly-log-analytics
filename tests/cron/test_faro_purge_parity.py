from __future__ import annotations

import logging
from collections.abc import Callable
from unittest.mock import patch

import pytest

from backend.cron.jobs import rum_sync
from backend.provision import rum_orchestrator

pytestmark = pytest.mark.no_postgres

_PURGERS = [
    pytest.param(lambda: rum_sync._faro_purge_surrogate_key, "backend.scheduler", id="rum_sync"),
    pytest.param(
        lambda: rum_orchestrator._purge_faro_surrogate_key, "backend.provision.rum_orchestrator", id="rum_orchestrator"
    ),
]


@pytest.mark.parametrize(("purger", "_logger_name"), _PURGERS)
@pytest.mark.parametrize(("sid", "token"), [("", "tok"), ("svc-1", ""), ("", "")])
def test_missing_service_or_token_skips_the_purge(
    purger: Callable[[], Callable[[str, str], None]], _logger_name: str, sid: str, token: str
) -> None:
    with patch("backend.core.fastly.client.fastly") as fastly_mock:
        assert purger()(sid, token) is None
    fastly_mock.assert_not_called()


@pytest.mark.parametrize(("purger", "_logger_name"), _PURGERS)
def test_purge_posts_the_faro_surrogate_key_on_the_logging_service(
    purger: Callable[[], Callable[[str, str], None]], _logger_name: str
) -> None:
    with patch("backend.core.fastly.client.fastly") as fastly_mock:
        assert purger()("logging-svc-42", "tok-abc") is None
    fastly_mock.assert_called_once_with(
        "POST", "/service/logging-svc-42/purge/rum-faro-sdk", token="tok-abc", expect_empty=True
    )


@pytest.mark.parametrize(("purger", "logger_name"), _PURGERS)
@pytest.mark.parametrize("error", [RuntimeError("fastly 503"), ValueError("bad"), OSError("reset")])
def test_purge_failure_is_logged_on_the_caller_logger_and_swallowed(
    purger: Callable[[], Callable[[str, str], None]],
    logger_name: str,
    error: Exception,
    caplog: pytest.LogCaptureFixture,
) -> None:
    caplog.set_level(logging.WARNING)
    with patch("backend.core.fastly.client.fastly", side_effect=error):
        assert purger()("svc-1", "tok-abc") is None
    records = [r for r in caplog.records if "Faro surrogate-key purge failed" in r.getMessage()]
    assert [(r.name, r.levelno, r.msg, r.args, r.exc_info[1] if r.exc_info else None) for r in records] == [
        (logger_name, logging.WARNING, "Faro surrogate-key purge failed for %s (non-fatal)", ("svc-1",), error)
    ]
