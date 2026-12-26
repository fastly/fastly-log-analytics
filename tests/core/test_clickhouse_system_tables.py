"""Unit tests for ClickHouse system table maintenance."""

from __future__ import annotations

import logging
from unittest.mock import MagicMock

import pytest

from backend.core.clickhouse import health
from backend.core.clickhouse.constants import ClickHouseError

_SYSTEM_TABLES_SQL = "SELECT name, engine_full FROM system.tables WHERE database = 'system'"


@pytest.mark.no_postgres
def test_metric_log_is_truncated_without_ttl_alter() -> None:
    assert "metric_log" not in health._SYSTEM_LOG_TTL_TABLES
    assert "metric_log" in health._PROFILER_SYSTEM_TABLES

    cl = MagicMock()
    cl.execute.side_effect = lambda sql: (
        [{"name": "metric_log", "engine_full": "MergeTree ORDER BY event_date"}] if sql == _SYSTEM_TABLES_SQL else []
    )
    health.maintain_clickhouse_system_tables(cl)
    executed = [call.args[0] for call in cl.execute.call_args_list]
    assert executed == [
        _SYSTEM_TABLES_SQL,
        "TRUNCATE TABLE IF EXISTS system.metric_log",
    ]


@pytest.mark.no_postgres
@pytest.mark.parametrize(
    "engine_full",
    [
        "MergeTree ORDER BY event_date TTL event_date + toIntervalDay(1)",
        "MergeTree ORDER BY event_date TTL event_date + INTERVAL 1 DAY",
        "MergeTree ORDER BY event_date TTL event_date + INTERVAL 1 DAY DELETE",
        "MergeTree ORDER BY event_date TTL (event_date + toIntervalDay(1))",
        "MergeTree ORDER BY event_date TTL (event_date + INTERVAL 1 DAY)",
        "MergeTree ORDER BY event_time TTL event_time + toIntervalDay(1)",
        "MergeTree ORDER BY event_time TTL toDate(event_time) + INTERVAL 1 DAY",
        "MergeTree ORDER BY event_date TTL event_date + toIntervalHour(24)",
        "MergeTree ORDER BY event_date TTL event_date + INTERVAL 24 HOUR",
        "MergeTree ORDER BY event_date TTL event_date + toIntervalSecond(86400)",
        "MergeTree ORDER BY event_date TTL event_date + INTERVAL 86400 SECOND",
    ],
)
def test_system_log_ttl_present_regex_matches_one_day_variants(engine_full: str) -> None:
    assert health._SYSTEM_LOG_TTL_PRESENT_RE.search(engine_full) is not None


@pytest.mark.no_postgres
@pytest.mark.parametrize(
    "engine_full",
    [
        "",
        "MergeTree ORDER BY event_date",
        "MergeTree ORDER BY event_date TTL event_date + toIntervalDay(30)",
        "MergeTree ORDER BY event_date TTL event_date + INTERVAL 10 DAY",
        "MergeTree ORDER BY event_date TTL event_date + INTERVAL 7 DAY",
        "MergeTree ORDER BY event_date TTL event_date + INTERVAL 1 DAY_INVALID",
    ],
)
def test_system_log_ttl_present_regex_rejects_missing_or_other_ttls(engine_full: str) -> None:
    assert health._SYSTEM_LOG_TTL_PRESENT_RE.search(engine_full) is None


@pytest.mark.no_postgres
def test_alter_ttl_handles_229_and_53_at_warning_and_continues(caplog: pytest.LogCaptureFixture) -> None:
    table_rows = [
        {"name": "asynchronous_metric_log", "engine_full": "MergeTree ORDER BY event_date"},
        {"name": "query_log", "engine_full": "MergeTree ORDER BY event_date"},
        {"name": "part_log", "engine_full": "MergeTree ORDER BY event_date"},
        {"name": "query_log_0", "engine_full": "MergeTree ORDER BY event_date"},
    ]

    def _exec(sql: str):
        if sql == _SYSTEM_TABLES_SQL:
            return table_rows
        if sql == "ALTER TABLE system.asynchronous_metric_log MODIFY TTL event_date + INTERVAL 1 DAY":
            raise ClickHouseError("server error", query_id="q-53", status_code=400, ch_code=53)
        if sql == "ALTER TABLE system.query_log MODIFY TTL event_date + INTERVAL 1 DAY":
            raise ClickHouseError("server error", query_id="q-229", status_code=413, ch_code=229)
        return []

    cl = MagicMock()
    cl.execute.side_effect = _exec

    with caplog.at_level(logging.WARNING, logger="backend.core.clickhouse"):
        health.maintain_clickhouse_system_tables(cl)

    executed = [call.args[0] for call in cl.execute.call_args_list]
    assert "ALTER TABLE system.part_log MODIFY TTL event_date + INTERVAL 1 DAY" in executed
    assert "DROP TABLE IF EXISTS system.query_log_0" in executed

    warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert len(warnings) == 2
    by_msg = "\n".join(r.getMessage() for r in warnings)
    assert "system.asynchronous_metric_log" in by_msg
    assert "action=alter_ttl ch_code=53 reason=type_mismatch" in by_msg
    assert "system.query_log" in by_msg
    assert "action=alter_ttl ch_code=229 reason=query_too_large" in by_msg


@pytest.mark.no_postgres
def test_system_table_failures_log_warning_with_action_and_ch_code(caplog: pytest.LogCaptureFixture) -> None:
    table_rows = [
        {"name": "trace_log", "engine_full": "MergeTree ORDER BY event_date"},
        {"name": "query_log", "engine_full": "MergeTree ORDER BY event_date"},
        {"name": "query_log_1", "engine_full": "MergeTree ORDER BY event_date"},
    ]

    def _exec(sql: str):
        if sql == _SYSTEM_TABLES_SQL:
            return table_rows
        if sql == "TRUNCATE TABLE IF EXISTS system.trace_log":
            raise ClickHouseError("server error", query_id="q-trunc", status_code=500, ch_code=241)
        if sql == "ALTER TABLE system.trace_log MODIFY TTL event_date + INTERVAL 1 DAY":
            raise RuntimeError("boom")
        if sql == "ALTER TABLE system.query_log MODIFY TTL event_date + INTERVAL 1 DAY":
            raise ClickHouseError("server error", query_id="q-alter", status_code=500, ch_code=159)
        if sql == "DROP TABLE IF EXISTS system.query_log_1":
            raise ClickHouseError("server error", query_id="q-drop", status_code=500, ch_code=47)
        return []

    cl = MagicMock()
    cl.execute.side_effect = _exec

    with caplog.at_level(logging.WARNING, logger="backend.core.clickhouse"):
        health.maintain_clickhouse_system_tables(cl)

    warnings = [r for r in caplog.records if r.levelno == logging.WARNING]
    assert len(warnings) == 4
    messages = [r.getMessage() for r in warnings]
    assert any("Failed to truncate system.trace_log (action=truncate ch_code=241)" in m for m in messages)
    assert any("Failed to alter TTL on system.trace_log (action=alter_ttl ch_code=None)" in m for m in messages)
    assert any("Failed to alter TTL on system.query_log (action=alter_ttl ch_code=159)" in m for m in messages)
    assert any("Failed to drop orphan system.query_log_1 (action=drop_orphan ch_code=47)" in m for m in messages)
