"""Focused unit tests for batch-free ``request_aggregates_1h_v2`` builder, fencing, and flags."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import httpx
import pytest

from backend import config
from backend.core.clickhouse import ClickHouseClient
from backend.high_scale import aggregate_query as aq
from backend.high_scale import hourly_rollup as hr
from backend.high_scale.archive import HighScaleBatch
from backend.high_scale.ingest_controller import AggregateBatchAdapter


class _FakeClient:
    def __init__(self, handler=None) -> None:
        self.executed: list[tuple[str, dict[str, Any]]] = []
        self.inserted: list[tuple[str, list[str], list[tuple[Any, ...]]]] = []
        self._handler = handler

    def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        bound = dict(params or {})
        self.executed.append((sql, bound))
        if self._handler is not None:
            return self._handler(sql, bound)
        return []

    def insert_rows(self, table: str, columns: Sequence[str], rows: Sequence[tuple[Any, ...]]) -> None:
        self.inserted.append((table, list(columns), list(rows)))


def _digest_row(source_rows: int = 4, total: int = 20, status: int = 10, batches: int = 2, xor: int = 7) -> dict:
    return {
        "source_rows": source_rows,
        "total_requests": total,
        "status_requests": status,
        "batch_count": batches,
        "batch_xor": xor,
    }


@pytest.mark.no_postgres
def test_mark_hours_dirty_deduplicates_and_enforces_ttl_guard() -> None:
    now = datetime(2026, 12, 23, 12, 0, tzinfo=UTC)
    recent = datetime(2026, 12, 23, 10, 35, tzinfo=UTC)
    too_old = now - timedelta(days=30)
    client = _FakeClient()

    marked = hr.mark_hours_dirty(client, "svc-1", [recent, recent.replace(minute=5), too_old], now=now)

    assert marked == [datetime(2026, 12, 23, 10, 0, tzinfo=UTC)]
    assert len(client.inserted) == 1
    table, cols, rows = client.inserted[0]
    assert table == hr.HOURLY_V2_DIRTY_TABLE
    assert cols == list(hr.HOURLY_V2_DIRTY_COLUMNS)
    assert rows == [("svc-1", datetime(2026, 12, 23, 10, 0, tzinfo=UTC), int(now.timestamp() * 1000))]


@pytest.mark.no_postgres
def test_mark_batch_hours_dirty_uses_rollup_hour_dimensions() -> None:
    now = datetime(2026, 12, 23, 12, 0, tzinfo=UTC)
    hour = datetime(2026, 12, 23, 9, 0, tzinfo=UTC)
    batch_id = "123e4567-e89b-12d3-a456-426614174000"

    def handler(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        assert "FROM request_aggregates" in sql
        assert "dimension IN ('cache', 'status')" in sql
        assert params["batch_id"] == batch_id
        return [{"service_id": "svc-1", "hour": hour}]

    client = _FakeClient(handler)
    marked = hr.mark_batch_hours_dirty(client, "request_aggregates", batch_id, now=now)

    assert marked == [("svc-1", hour)]
    assert client.inserted[0][0] == hr.HOURLY_V2_DIRTY_TABLE
    assert hr.mark_batch_hours_dirty(client, "request_facts", batch_id, now=now) == []


@pytest.mark.no_postgres
def test_build_hour_guards_ttl_settle_grace_and_unpublished_batches() -> None:
    now = datetime(2026, 12, 23, 12, 2, tzinfo=UTC)
    old_client = _FakeClient()
    assert hr.build_hour(old_client, "svc-1", now - timedelta(days=31), now=now).status == "skipped_ttl"
    assert old_client.executed == []

    open_client = _FakeClient()
    assert (
        hr.build_hour(
            open_client, "svc-1", datetime(2026, 12, 23, 11, 0, tzinfo=UTC), now=now, settle_grace_seconds=300
        ).status
        == "open"
    )
    assert open_client.executed == []

    unpub_client = _FakeClient(lambda sql, _p: [{"found": 1}] if "LIMIT 1" in sql else [])
    res = hr.build_hour(unpub_client, "svc-1", datetime(2026, 12, 23, 10, 0, tzinfo=UTC), now=now)
    assert res.status == "unpublished"
    assert unpub_client.inserted == []


@pytest.mark.no_postgres
def test_build_hour_skips_clean_unchanged_hour() -> None:
    now = datetime(2026, 12, 23, 12, 0, tzinfo=UTC)
    hour = datetime(2026, 12, 23, 10, 0, tzinfo=UTC)
    digest = hr.HourDigest(4, 20, 10, 2, 7).digest

    def handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
        if "LIMIT 1" in sql:
            return []
        if hr.HOURLY_V2_MARKER_TABLE in sql:
            return [
                {
                    "latest_generation": 1000,
                    "source_digest": digest,
                    "source_rows": 4,
                    "source_requests": 10,
                    "built_at": 1000,
                }
            ]
        if hr.HOURLY_V2_DIRTY_TABLE in sql:
            return [{"dirty_at": 900}]
        if "groupBitXor" in sql:
            return [_digest_row()]
        raise AssertionError(f"unexpected SQL: {sql}")

    client = _FakeClient(handler)
    res = hr.build_hour(client, "svc-1", hour, now=now)
    assert res.status == "clean"
    assert res.generation == 1000
    assert client.inserted == []


@pytest.mark.no_postgres
def test_build_hour_rebuilds_publishes_marker_and_cleans_stale_generations() -> None:
    now = datetime(2026, 12, 23, 12, 0, tzinfo=UTC)
    hour = datetime(2026, 12, 23, 10, 0, tzinfo=UTC)
    prev_gen = int((now - timedelta(hours=1)).timestamp() * 1000)

    def handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
        if "LIMIT 1" in sql:
            return []
        if hr.HOURLY_V2_MARKER_TABLE in sql:
            return [
                {
                    "latest_generation": prev_gen,
                    "source_digest": "sha256:old",
                    "source_rows": 2,
                    "source_requests": 5,
                    "built_at": prev_gen,
                }
            ]
        if hr.HOURLY_V2_DIRTY_TABLE in sql:
            return [{"dirty_at": prev_gen + 50}]
        if "groupBitXor" in sql:
            return [_digest_row(source_rows=4, total=20, status=10, batches=2, xor=7)]
        if sql.startswith(f"INSERT INTO {hr.HOURLY_V2_TABLE}"):
            assert "GROUP BY service_id, toStartOfHour(bucket_start), dimension, value" in sql
            return []
        if f"FROM {hr.HOURLY_V2_TABLE}" in sql:
            return [{"status_requests": 10}]
        if sql.startswith(f"ALTER TABLE {hr.HOURLY_V2_TABLE} DELETE"):
            assert "mutations_sync=0" in sql
            return []
        raise AssertionError(f"unexpected SQL: {sql}")

    client = _FakeClient(handler)
    res = hr.build_hour(client, "svc-1", hour, now=now)

    assert res.status == "rebuilt"
    assert res.generation == int(now.timestamp() * 1000)
    assert len(client.inserted) == 1
    table, cols, rows = client.inserted[0]
    assert table == hr.HOURLY_V2_MARKER_TABLE
    assert cols == list(hr.HOURLY_V2_MARKER_COLUMNS)
    assert rows[0][2] == res.generation
    assert rows[0][6] >= rows[0][2]
    assert any(sql.startswith(f"ALTER TABLE {hr.HOURLY_V2_TABLE} DELETE") for sql, _ in client.executed)


@pytest.mark.no_postgres
def test_build_hour_aborts_on_status_mismatch_or_concurrent_race() -> None:
    now = datetime(2026, 12, 23, 12, 0, tzinfo=UTC)
    hour = datetime(2026, 12, 23, 10, 0, tzinfo=UTC)

    def mismatch_handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
        if "groupBitXor" in sql:
            return [_digest_row(status=10)]
        if f"FROM {hr.HOURLY_V2_TABLE}" in sql:
            return [{"status_requests": 9}]
        return []

    mismatch_client = _FakeClient(mismatch_handler)
    assert hr.build_hour(mismatch_client, "svc-1", hour, now=now).status == "aborted_mismatch"
    assert mismatch_client.inserted == []

    digest_calls = {"n": 0}

    def race_handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
        if "groupBitXor" in sql:
            digest_calls["n"] += 1
            return [_digest_row(xor=7 if digest_calls["n"] == 1 else 99)]
        if f"FROM {hr.HOURLY_V2_TABLE}" in sql:
            return [{"status_requests": 10}]
        return []

    race_client = _FakeClient(race_handler)
    assert hr.build_hour(race_client, "svc-1", hour, now=now).status == "aborted_race"
    assert race_client.inserted == []


@pytest.mark.no_postgres
def test_build_hour_publishes_empty_marker_when_all_rows_deleted() -> None:
    now = datetime(2026, 12, 23, 12, 0, tzinfo=UTC)
    hour = datetime(2026, 12, 23, 10, 0, tzinfo=UTC)

    def handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
        if "groupBitXor" in sql:
            return [_digest_row(source_rows=0, total=0, status=0, batches=0, xor=0)]
        return []

    client = _FakeClient(handler)
    res = hr.build_hour(client, "svc-1", hour, now=now)
    assert res.status == "rebuilt"
    assert res.source_rows == 0
    assert not any(sql.startswith("INSERT INTO") for sql, _ in client.executed)
    assert client.inserted[0][0] == hr.HOURLY_V2_MARKER_TABLE


@pytest.mark.no_postgres
def test_seed_hour_from_legacy_guards_ttl_and_existing_marker() -> None:
    now = datetime(2026, 12, 23, 12, 0, tzinfo=UTC)
    recent_client = _FakeClient()
    assert (
        hr.seed_hour_from_legacy(recent_client, "svc-1", now - timedelta(days=5), now=now).status == "within_source_ttl"
    )

    old_hour = now - timedelta(days=40)
    already_client = _FakeClient(
        lambda sql, _p: (
            [
                {
                    "latest_generation": 1,
                    "source_digest": "legacy:x",
                    "source_rows": 1,
                    "source_requests": 1,
                    "built_at": 1,
                }
            ]
            if hr.HOURLY_V2_MARKER_TABLE in sql
            else []
        )
    )
    assert hr.seed_hour_from_legacy(already_client, "svc-1", old_hour, now=now).status == "clean"
    assert already_client.inserted == []

    def seed_handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
        if sql.startswith(f"INSERT INTO {hr.HOURLY_V2_TABLE}"):
            assert "FROM request_aggregates_1h" in sql
            assert "high_scale_batch_publications FINAL" in sql
            return []
        if f"FROM {hr.HOURLY_V2_TABLE}" in sql:
            return [{"row_count": 3, "status_requests": 12}]
        return []

    seed_client = _FakeClient(seed_handler)
    res = hr.seed_hour_from_legacy(seed_client, "svc-1", old_hour, now=now)
    assert res.status == "seeded_legacy"
    assert res.source_rows == 3
    assert res.source_requests == 12
    assert seed_client.inserted[0][0] == hr.HOURLY_V2_MARKER_TABLE


@pytest.mark.no_postgres
def test_hourly_rollup_sql_dispatches_to_v2_only_when_enabled(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("HIGH_SCALE_AGG_1H_V2_READ", raising=False)
    legacy_sql = aq.hourly_rollup_sql(
        object(),
        "svc-1",
        select="bucket_start, sum(request_count) AS n",
        where="dimension='cache'",
        group_by="bucket_start",
    )
    assert "FROM request_aggregates_1h " in legacy_sql
    assert "request_aggregates_1h_v2" not in legacy_sql

    v2_client = SimpleNamespace(enable_hourly_rollups_v2=True)
    v2_sql = aq.hourly_rollup_sql(
        v2_client,
        "svc-1",
        select="bucket_start, sum(request_count) AS n",
        where="dimension='cache'",
        group_by="bucket_start",
    )
    assert "FROM request_aggregates_1h_v2 " in v2_sql
    assert "request_aggregates_1h_v2_marker" in v2_sql
    assert "request_aggregates_1h_v2_dirty" in v2_sql
    assert "toStartOfHour(bucket_start) AS bucket_start" in v2_sql
    assert "UNION ALL" in v2_sql


@pytest.mark.no_postgres
def test_delete_batch_rows_marks_dirty_before_deleting_when_flag_enabled(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: list[str] = []

    def handler(req: httpx.Request) -> httpx.Response:
        from urllib.parse import parse_qs

        raw_body = req.content.decode("utf-8")
        sql = req.url.params.get("query") or (parse_qs(raw_body).get("query") or [raw_body])[0]
        if "SELECT DISTINCT service_id" in sql:
            seen.append("select_hours")
            return httpx.Response(200, json={"data": [{"service_id": "svc-1", "hour": "2026-12-23 10:00:00"}]})
        if "INSERT INTO" in sql and hr.HOURLY_V2_DIRTY_TABLE in sql:
            seen.append("mark_dirty")
            return httpx.Response(200, content=b"")
        if "DELETE WHERE" in sql:
            target = sql.split("`")[1]
            seen.append(f"delete:{target}")
            return httpx.Response(200, content=b"")
        return httpx.Response(200, content=b"")

    settings = config.ClickHouseConfig(
        host="127.0.0.1",
        port=8123,
        user="u",
        password="p",
        database="db",
        secure=False,
    )
    monkeypatch.setenv("HIGH_SCALE_AGG_1H_V2_WRITE", "1")
    client = ClickHouseClient(settings, transport=httpx.MockTransport(handler))
    try:
        client.delete_batch_rows("request_aggregates", "123e4567-e89b-12d3-a456-426614174000")
    finally:
        client.close()

    assert seen[:3] == ["select_hours", "mark_dirty", "delete:request_aggregates"]
    assert seen[3:] == ["delete:request_aggregates_1h", "delete:request_aggregates_1h"]


@pytest.mark.no_postgres
def test_aggregate_batch_adapter_marks_hours_dirty_before_visible_when_flag_enabled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    events: list[str] = []

    class _AdapterClient(_FakeClient):
        def insert_rows(self, table: str, columns: Sequence[str], rows: Sequence[tuple[Any, ...]]) -> None:
            if table == "high_scale_batch_publications":
                events.append(f"pub:{rows[0][8]}")
            else:
                events.append(table)
            super().insert_rows(table, columns, rows)

        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            if "SELECT count() AS row_count" in sql:
                return [{"row_count": 2}]
            return super().execute(sql, params)

    monkeypatch.setenv("HIGH_SCALE_AGG_1H_V2_WRITE", "1")
    client = _AdapterClient()
    batch = HighScaleBatch(
        batch_id="b-1",
        service_id="svc-1",
        domain="request_aggregate",
        generation="1",
        rows=(
            {
                "bucket_start": datetime.now(UTC).replace(minute=10, second=0, microsecond=0).isoformat(),
                "dimension": "cache",
                "value": "HIT",
                "count": 3,
            },
            {
                "bucket_start": datetime.now(UTC).replace(minute=10, second=0, microsecond=0).isoformat(),
                "dimension": "status",
                "value": "200",
                "count": 3,
            },
        ),
        before_visible=lambda: events.append("orig_fence"),
    )
    receipt = AggregateBatchAdapter(client).insert(batch)
    assert receipt.rows_inserted == 2
    assert events == ["pub:pending", "request_aggregates", hr.HOURLY_V2_DIRTY_TABLE, "orig_fence", "pub:visible"]


@pytest.mark.no_postgres
def test_backfill_service_dry_run_performs_no_writes() -> None:
    now = datetime(2026, 12, 23, 12, 0, tzinfo=UTC)
    old_hour = now - timedelta(days=35)
    stale_hour = datetime(2026, 12, 23, 10, 0, tzinfo=UTC)
    open_hour = datetime(2026, 12, 23, 11, 0, tzinfo=UTC)

    def handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
        if "SELECT DISTINCT hour" in sql:
            return [{"hour": old_hour}, {"hour": stale_hour}, {"hour": open_hour}]
        return []

    client = _FakeClient(handler)
    report = hr.backfill_service(client, "svc-1", days=90, apply=False, now=now)

    assert report.applied is False
    assert len(report.skipped_ttl) == 1
    assert report.stale == [stale_hour]
    assert report.open_or_unpublished == [open_hour]
    assert client.inserted == []
