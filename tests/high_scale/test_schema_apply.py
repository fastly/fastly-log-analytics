from __future__ import annotations

import logging
from collections.abc import Callable
from typing import Any

import pytest

from backend.high_scale import cold_start_restore
from backend.high_scale.archive import clickhouse_batch

pytestmark = pytest.mark.no_postgres


class _RecordingCH:
    def __init__(self, fail: Callable[[str], bool] = lambda _stmt: False) -> None:
        self.statements: list[str] = []
        self._fail = fail

    def execute(self, stmt: str) -> list[dict[str, Any]]:
        self.statements.append(stmt)
        if self._fail(stmt):
            raise RuntimeError(f"rejected {len(self.statements)}")
        return []


def _warnings(caplog: pytest.LogCaptureFixture, logger_name: str) -> list[tuple[str, str]]:
    return [
        (record.msg, record.getMessage())
        for record in caplog.records
        if record.name == logger_name and record.levelno == logging.WARNING
    ]


@pytest.fixture(autouse=True)
def _local_profile(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("HIGH_SCALE_PROFILE", "local")


def test_restore_and_installer_send_identical_schema_statements() -> None:
    restored, installed = _RecordingCH(), _RecordingCH()
    cold_start_restore._ensure_clickhouse_schema(restored)
    clickhouse_batch.install_clickhouse_schema(installed)  # type: ignore[arg-type]

    assert len(restored.statements) > 20
    assert restored.statements == installed.statements
    assert all(not stmt.lstrip().startswith("--") and stmt == stmt.strip() for stmt in restored.statements)


class _ExistingCfPartsCH(_RecordingCH):
    def execute(self, stmt: str) -> list[dict[str, Any]]:
        super().execute(stmt)
        if "system.columns" in stmt:
            return [{"name": "_cf_sample_prob"}]
        if "system.parts" in stmt:
            return [{"active_parts": 4, "column": "_cf_sample_prob", "with_col": 1}]
        return []


def test_schema_install_is_create_only_with_no_alter_or_system_inspection() -> None:
    restored, installed = _ExistingCfPartsCH(), _ExistingCfPartsCH()
    cold_start_restore._ensure_clickhouse_schema(restored)
    clickhouse_batch.install_clickhouse_schema(installed)  # type: ignore[arg-type]

    assert restored.statements == installed.statements
    # Every start runs this beside working ingest: a dropped view would miss what arrives before it is back.
    assert not [s for s in installed.statements if s.lstrip().upper().startswith("DROP")]
    assert not [s for s in installed.statements if "MATERIALIZE COLUMN" in s.upper()]


def test_map_settings_fallback_retries_without_map_settings_in_both(caplog: pytest.LogCaptureFixture) -> None:
    def _rejects_map_settings(stmt: str) -> bool:
        return "map_serialization_version" in stmt or "max_buckets_in_map" in stmt

    caplog.set_level(logging.WARNING)
    restored, installed = _RecordingCH(_rejects_map_settings), _RecordingCH(_rejects_map_settings)
    cold_start_restore._ensure_clickhouse_schema(restored)
    clickhouse_batch.install_clickhouse_schema(installed)  # type: ignore[arg-type]

    assert installed.statements == restored.statements
    retried = [
        (first, second)
        for first, second in zip(restored.statements, restored.statements[1:], strict=False)
        if _rejects_map_settings(first)
    ]
    assert retried
    assert all(not _rejects_map_settings(second) for _first, second in retried)
    assert _warnings(caplog, "backend.high_scale.cold_start_restore") == []
    assert _warnings(caplog, "backend.high_scale.archive.clickhouse_batch") == []


def test_failures_log_each_caller_own_warning_text(caplog: pytest.LogCaptureFixture) -> None:
    def _rejects_schema(stmt: str) -> bool:
        return not stmt.startswith(("SELECT", "ALTER"))

    caplog.set_level(logging.WARNING)
    restored, installed = _RecordingCH(_rejects_schema), _RecordingCH(_rejects_schema)
    cold_start_restore._ensure_clickhouse_schema(restored)
    clickhouse_batch.install_clickhouse_schema(installed)  # type: ignore[arg-type]

    assert installed.statements == restored.statements
    restore_warnings = _warnings(caplog, "backend.high_scale.cold_start_restore")
    install_warnings = [
        warning
        for warning in _warnings(caplog, "backend.high_scale.archive.clickhouse_batch")
        if warning[0] == "Failed to install schema %s: %s"
    ]
    assert restore_warnings
    assert {msg for msg, _text in restore_warnings} == {"Failed to install ClickHouse schema %s: %s"}
    assert [text for _msg, text in install_warnings] == [
        text.replace("Failed to install ClickHouse schema", "Failed to install schema")
        for _msg, text in restore_warnings
    ]
    assert restore_warnings[0][1].startswith("Failed to install ClickHouse schema publication_schema.sql: rejected ")


def test_restore_without_callable_execute_installs_nothing(monkeypatch: pytest.MonkeyPatch) -> None:
    installs: list[tuple[Any, ...]] = []
    monkeypatch.setattr(cold_start_restore, "install_clickhouse_schema", lambda *args: installs.append(args))

    cold_start_restore._ensure_clickhouse_schema(object())
    assert installs == []

    cold_start_restore._ensure_clickhouse_schema(None)
    assert installs == [()]


def test_installer_without_client_returns_before_reading_schema(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(clickhouse_batch, "get_clickhouse_client", lambda: None)
    monkeypatch.setattr(
        clickhouse_batch, "prepare_schema_sql", lambda *_a, **_k: pytest.fail("schema read without a client")
    )
    assert clickhouse_batch.install_clickhouse_schema() is None
