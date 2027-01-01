"""Focused unit tests for batch-free ``request_aggregates_1h_v2`` builder, fencing, and flags."""

from __future__ import annotations

from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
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
def test_mark_batch_hours_dirty_supports_request_aggregates_v2() -> None:
    now = datetime(2026, 12, 23, 12, 0, tzinfo=UTC)
    hour = datetime(2026, 12, 23, 9, 0, tzinfo=UTC)
    batch_id = "123e4567-e89b-12d3-a456-426614174000"

    def handler(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        assert "FROM request_aggregates_v2" in sql
        assert "dimension IN ('cache', 'status')" in sql
        assert params["batch_id"] == batch_id
        return [{"service_id": "svc-1", "hour": hour}]

    client = _FakeClient(handler)
    marked = hr.mark_batch_hours_dirty(client, "request_aggregates_v2", batch_id, now=now)

    assert marked == [("svc-1", hour)]
    assert client.inserted[0][0] == hr.HOURLY_V2_DIRTY_TABLE
    assert hr.mark_batch_hours_dirty(client, "request_aggregates_v3", batch_id, now=now) == []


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

    def handler(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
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
        if "AS pub_count" in sql:
            return [{"pub_count": 2, "pub_xor": 11}]
        if "SELECT DISTINCT dimension" in sql:
            return [{"dimension": "cache"}, {"dimension": "status"}]
        if "batch_xor" in sql:
            assert "sipHash64(batch_id," in sql
            assert "toString(batch_id)" not in sql
            return [_digest_row(source_rows=4, total=20, status=10, batches=2, xor=7)]
        if sql.startswith(f"INSERT INTO {hr.HOURLY_V2_TABLE}"):
            assert "AND dimension={dimension:String}" in sql
            assert "GROUP BY service_id, toStartOfHour(bucket_start), dimension, value" in sql
            return []
        if f"FROM {hr.HOURLY_V2_TABLE}" in sql:
            return [{"status_requests": 10, "status_w_requests": 10.0}]
        if sql.startswith(f"ALTER TABLE {hr.HOURLY_V2_TABLE} DELETE"):
            assert "mutations_sync=0" in sql
            return []
        raise AssertionError(f"unexpected SQL: {sql}")

    client = _FakeClient(handler)
    res = hr.build_hour(client, "svc-1", hour, now=now)

    assert res.status == "rebuilt"
    assert res.generation == int(now.timestamp() * 1000)
    assert sum("batch_xor" in sql for sql, _ in client.executed) == 1
    inserted_dims = [
        p["dimension"] for sql, p in client.executed if sql.startswith(f"INSERT INTO {hr.HOURLY_V2_TABLE}")
    ]
    assert inserted_dims == ["cache", "status"]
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
        if "AS pub_count" in sql:
            return [{"pub_count": 2, "pub_xor": 11}]
        if "SELECT DISTINCT dimension" in sql:
            return [{"dimension": "status"}]
        if "batch_xor" in sql:
            return [_digest_row(status=10)]
        if f"FROM {hr.HOURLY_V2_TABLE}" in sql:
            return [{"status_requests": 9}]
        return []

    mismatch_client = _FakeClient(mismatch_handler)
    assert hr.build_hour(mismatch_client, "svc-1", hour, now=now).status == "aborted_mismatch"
    assert mismatch_client.inserted == []

    # Dirty change aborts immediately without a second full-table digest scan.
    dirty_calls = {"n": 0}

    def dirty_race_handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
        if hr.HOURLY_V2_DIRTY_TABLE in sql:
            dirty_calls["n"] += 1
            return [{"dirty_at": 100 if dirty_calls["n"] == 1 else 200}]
        if "AS pub_count" in sql:
            return [{"pub_count": 2, "pub_xor": 11}]
        if "SELECT DISTINCT dimension" in sql:
            return [{"dimension": "status"}]
        if "batch_xor" in sql:
            return [_digest_row()]
        if f"FROM {hr.HOURLY_V2_TABLE}" in sql:
            return [{"status_requests": 10, "status_w_requests": 10.0}]
        return []

    dirty_race_client = _FakeClient(dirty_race_handler)
    assert hr.build_hour(dirty_race_client, "svc-1", hour, now=now).status == "aborted_race"
    assert sum("batch_xor" in sql for sql, _ in dirty_race_client.executed) == 1
    assert dirty_race_client.inserted == []

    # Changed publication digest triggers the exact full-table fallback check.
    pub_calls = {"n": 0}
    digest_calls = {"n": 0}

    def pub_fallback_race_handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
        if "AS pub_count" in sql:
            pub_calls["n"] += 1
            return [{"pub_count": 2 if pub_calls["n"] == 1 else 3, "pub_xor": 11 if pub_calls["n"] == 1 else 19}]
        if "SELECT DISTINCT dimension" in sql:
            return [{"dimension": "status"}]
        if "batch_xor" in sql:
            digest_calls["n"] += 1
            return [_digest_row(xor=7 if digest_calls["n"] == 1 else 99)]
        if f"FROM {hr.HOURLY_V2_TABLE}" in sql:
            return [{"status_requests": 10, "status_w_requests": 10.0}]
        return []

    race_client = _FakeClient(pub_fallback_race_handler)
    assert hr.build_hour(race_client, "svc-1", hour, now=now).status == "aborted_race"
    assert digest_calls["n"] == 2
    assert race_client.inserted == []

    # Unrelated open-hour publish changes pub digest but leaves hour digest identical -> still seals cleanly.
    ok_pub_calls = {"n": 0}

    def pub_fallback_ok_handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
        if "AS pub_count" in sql:
            ok_pub_calls["n"] += 1
            return [{"pub_count": 2 if ok_pub_calls["n"] == 1 else 3, "pub_xor": 11 if ok_pub_calls["n"] == 1 else 19}]
        if "SELECT DISTINCT dimension" in sql:
            return [{"dimension": "status"}]
        if "batch_xor" in sql:
            return [_digest_row(xor=7)]
        if f"FROM {hr.HOURLY_V2_TABLE}" in sql:
            return [{"status_requests": 10, "status_w_requests": 10.0}]
        return []

    ok_client = _FakeClient(pub_fallback_ok_handler)
    assert hr.build_hour(ok_client, "svc-1", hour, now=now).status == "rebuilt"
    assert sum("batch_xor" in sql for sql, _ in ok_client.executed) == 2

    # Missing dimensions when source_rows > 0 fails closed with aborted_race.
    empty_dims_client = _FakeClient(
        lambda sql, _p: (
            [{"pub_count": 1, "pub_xor": 5}]
            if "AS pub_count" in sql
            else ([_digest_row()] if "batch_xor" in sql else [])
        )
    )
    assert hr.build_hour(empty_dims_client, "svc-1", hour, now=now).status == "aborted_race"
    assert empty_dims_client.inserted == []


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
def test_hourly_rollup_sql_always_uses_v2() -> None:
    sql = aq.hourly_rollup_sql(
        object(),
        "svc-1",
        select="bucket_start, sum(request_count) AS n",
        where="dimension='cache'",
        group_by="bucket_start",
    )
    assert "FROM request_aggregates_1h_v2 " in sql
    assert "request_aggregates_1h_v2_marker" in sql
    assert "request_aggregates_1h_v2_dirty" in sql
    assert "toStartOfHour(bucket_start) AS bucket_start" in sql
    assert "UNION ALL" in sql


@pytest.mark.no_postgres
def test_delete_batch_rows_always_marks_dirty_before_deleting() -> None:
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
    client = ClickHouseClient(settings, transport=httpx.MockTransport(handler))
    try:
        client.delete_batch_rows("request_aggregates", "123e4567-e89b-12d3-a456-426614174000")
    finally:
        client.close()

    assert seen == ["select_hours", "mark_dirty", "delete:request_aggregates"]


@pytest.mark.no_postgres
def test_aggregate_batch_adapter_always_marks_hours_dirty_before_visible() -> None:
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

    closed_bucket = (datetime.now(UTC).replace(minute=10, second=0, microsecond=0) - timedelta(hours=2)).isoformat()
    client = _AdapterClient()
    batch = HighScaleBatch(
        batch_id="b-1",
        service_id="svc-1",
        domain="request_aggregate",
        generation="1",
        rows=(
            {
                "bucket_start": closed_bucket,
                "dimension": "cache",
                "value": "HIT",
                "count": 3,
            },
            {
                "bucket_start": closed_bucket,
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
def test_has_unpublished_batch_in_hour_ignores_retired_and_blocks_active() -> None:
    hour = datetime(2026, 12, 28, 17, 0, tzinfo=UTC)
    retired_a = "923ea5fd-db5d-5203-a1fb-761aa0bd186c"
    retired_b = "c435c38d-7da8-5259-a6b5-b7b2fc560081"
    active_c = "11111111-1111-5111-8111-111111111111"
    retired = frozenset({retired_a, retired_b})

    assert (
        hr.has_unpublished_batch_in_hour(
            _FakeClient(lambda _sql, _p: [{"batch_id": retired_a}, {"batch_id": retired_b}]),
            "svc-1",
            hour,
            retired_batch_uuids=retired,
        )
        is False
    )
    assert (
        hr.has_unpublished_batch_in_hour(
            _FakeClient(lambda _sql, _p: [{"batch_id": retired_a}, {"batch_id": active_c}]),
            "svc-1",
            hour,
            retired_batch_uuids=retired,
        )
        is True
    )
    # Overflow past LIMIT 200 re-scans with a bounded LIMIT and scalar params only (never Array(UUID)).
    from backend.core.clickhouse.params import _parameter

    overflow_retired = frozenset(f"00000000-0000-5000-8000-{i:012x}" for i in range(205))
    sorted_retired = sorted(overflow_retired)
    queries: list[str] = []

    def _recording_handler(result_for_second: list[dict[str, Any]]):
        def handler(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
            for value in params.values():
                _parameter(value)
            queries.append(sql)
            if f"LIMIT {hr._UNPUBLISHED_BATCH_SCAN_LIMIT}" in sql:
                return [{"batch_id": bid} for bid in sorted_retired[:200]]
            return result_for_second

        return handler

    assert (
        hr.has_unpublished_batch_in_hour(
            _FakeClient(_recording_handler([{"batch_id": bid} for bid in sorted_retired])),
            "svc-1",
            hour,
            retired_batch_uuids=overflow_retired,
        )
        is False
    )
    assert (
        hr.has_unpublished_batch_in_hour(
            _FakeClient(
                _recording_handler([{"batch_id": bid} for bid in sorted_retired[:200]] + [{"batch_id": active_c}])
            ),
            "svc-1",
            hour,
            retired_batch_uuids=overflow_retired,
        )
        is True
    )
    assert (
        hr.has_unpublished_batch_in_hour(
            _FakeClient(_recording_handler([{"batch_id": f"00000000-0000-5000-8000-{i:012x}"} for i in range(206)])),
            "svc-1",
            hour,
            retired_batch_uuids=overflow_retired,
        )
        is True
    )
    assert all("Array(UUID)" not in sql for sql in queries)
    assert any(f"LIMIT {len(overflow_retired) + 1}" in sql for sql in queries)


@pytest.mark.no_postgres
def test_backfill_service_dry_run_performs_no_writes() -> None:
    now = datetime(2026, 12, 23, 12, 0, tzinfo=UTC)
    old_hour = now - timedelta(days=35)
    stale_hour = datetime(2026, 12, 23, 10, 0, tzinfo=UTC)
    open_hour = datetime(2026, 12, 23, 11, 0, tzinfo=UTC)

    def handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
        if "SELECT DISTINCT toStartOfHour(bucket_start) AS hour" in sql:
            return [{"hour": old_hour}, {"hour": stale_hour}, {"hour": open_hour}]
        return []

    client = _FakeClient(handler)
    report = hr.backfill_service(client, "svc-1", days=90, apply=False, now=now)

    assert report.applied is False
    assert len(report.skipped_ttl) == 1
    assert report.stale == [stale_hour]
    assert report.open_or_unpublished == [open_hour]
    assert client.inserted == []


@pytest.mark.no_postgres
def test_backfill_service_orders_newest_first_isolates_failures_and_skips_clean_digest(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("CLICKHOUSE_ROLLUP_MAX_THREADS", raising=False)
    monkeypatch.delenv("CLICKHOUSE_ROLLUP_MAX_BYTES_BEFORE_EXTERNAL_GROUP_BY", raising=False)
    monkeypatch.delenv("CLICKHOUSE_MAX_BYTES_BEFORE_EXTERNAL_GROUP_BY", raising=False)
    now = datetime(2026, 12, 23, 12, 0, tzinfo=UTC)
    h_bad = datetime(2026, 12, 23, 9, 0, tzinfo=UTC)
    h_good = datetime(2026, 12, 23, 10, 0, tzinfo=UTC)
    h_clean = datetime(2026, 12, 23, 8, 0, tzinfo=UTC)
    seen_settings: list[tuple[str, dict[str, str] | None]] = []
    digest_hours: list[datetime] = []

    class _SettingsClient:
        def __init__(self) -> None:
            self.inserted: list[tuple[str, list[str], list[tuple[Any, ...]]]] = []

        def execute(
            self, sql: str, params: dict[str, Any] | None = None, *, settings: dict[str, str] | None = None
        ) -> list[dict[str, Any]]:
            p = dict(params or {})
            seen_settings.append((sql, settings))
            if "SELECT DISTINCT toStartOfHour(bucket_start) AS hour" in sql:
                assert "ORDER BY hour DESC" in sql
                return [{"hour": h_good}, {"hour": h_bad}, {"hour": h_clean}]
            if hr.HOURLY_V2_MARKER_TABLE in sql:
                if p["h_start"] == h_clean:
                    return [
                        {
                            "latest_generation": 1000,
                            "source_digest": "sha256:clean",
                            "source_rows": 4,
                            "source_requests": 10,
                            "built_at": 1000,
                        }
                    ]
                return []
            if hr.HOURLY_V2_DIRTY_TABLE in sql:
                return [{"dirty_at": 500}] if p["h_start"] == h_clean else [{"dirty_at": 0}]
            if "LIMIT 1" in sql:
                if p["h_start"] == h_bad:
                    raise TimeoutError("HTTP 408")
                return []
            if "AS pub_count" in sql:
                return [{"pub_count": 2, "pub_xor": 11}]
            if "SELECT DISTINCT dimension" in sql:
                return [{"dimension": "status"}]
            if "batch_xor" in sql:
                digest_hours.append(p["h_start"])
                return [_digest_row()]
            if f"FROM {hr.HOURLY_V2_TABLE}" in sql:
                return [{"status_requests": 10, "status_w_requests": 10.0}]
            return []

        def insert_rows(self, table: str, columns: Sequence[str], rows: Sequence[tuple[Any, ...]]) -> None:
            self.inserted.append((table, list(columns), list(rows)))

    client = _SettingsClient()
    report = hr.backfill_service(client, "svc-1", days=1, apply=True, now=now)
    assert report.aborted == [h_bad]
    assert report.rebuilt == [h_good]
    assert report.sealed == [h_clean]
    assert h_clean not in digest_hours
    assert digest_hours == [h_good]
    expected_settings = {
        "max_execution_time": "120",
        "max_threads": "2",
        "max_bytes_before_external_group_by": "134217728",
    }
    timeout_queries = [
        st for sql, st in seen_settings if hr.HOURLY_V2_MARKER_TABLE not in sql and hr.HOURLY_V2_DIRTY_TABLE not in sql
    ]
    assert timeout_queries and all(st == expected_settings for st in timeout_queries)

    # verify_clean=True forces full digest check even on clean sealed hours.
    digest_hours.clear()
    report_verify = hr.backfill_service(client, "svc-1", days=1, apply=True, now=now, verify_clean=True)
    assert h_clean in digest_hours
    assert h_clean in report_verify.rebuilt

    # max_hours caps apply attempts.
    digest_hours.clear()
    capped = hr.backfill_service(client, "svc-1", days=1, apply=True, now=now, verify_clean=True, max_hours=1)
    assert digest_hours == [h_good]
    assert capped.rebuilt == [h_good]

    # Env overrides flow through _rollup_query_settings().
    monkeypatch.setenv("CLICKHOUSE_ROLLUP_MAX_THREADS", "1")
    monkeypatch.setenv("CLICKHOUSE_ROLLUP_MAX_BYTES_BEFORE_EXTERNAL_GROUP_BY", "67108864")
    assert hr._rollup_query_settings() == {
        "max_execution_time": "120",
        "max_threads": "1",
        "max_bytes_before_external_group_by": "67108864",
    }


def _make_dual_write_batch(*, rows: tuple[dict[str, Any], ...] | None = None, before_visible=None) -> HighScaleBatch:
    bucket = (datetime.now(UTC).replace(minute=10, second=0, microsecond=0) - timedelta(hours=2)).isoformat()
    return HighScaleBatch(
        batch_id="b-dual-1",
        service_id="svc-1",
        domain="request_aggregate",
        generation="1",
        rows=rows
        or (
            {"bucket_start": bucket, "dimension": "country", "value": "US", "count": 2},
            {"bucket_start": bucket, "dimension": "status", "value": "200", "count": 2},
            {"bucket_start": bucket, "dimension": "cache", "value": "HIT", "count": 2},
        ),
        before_visible=before_visible,
    )


class _DualWriteAdapterClient(_FakeClient):
    def __init__(
        self,
        *,
        existing_pub: dict[str, Any] | None = None,
        counts: dict[str, list[int]] | None = None,
    ) -> None:
        super().__init__()
        self.events: list[str] = []
        self.deleted: list[tuple[str, str]] = []
        self.existing_pub = existing_pub
        self.counts = {k: list(v) for k, v in (counts or {}).items()}
        self.table_inserts: dict[str, tuple[list[str], list[tuple[Any, ...]]]] = {}
        self.pub_versions: list[tuple[str, int]] = []

    def insert_rows(self, table: str, columns: Sequence[str], rows: Sequence[tuple[Any, ...]]) -> None:
        if table == "high_scale_batch_publications":
            state = str(rows[0][8])
            version = int(rows[0][9])
            self.events.append(f"pub:{state}:v{version}")
            self.pub_versions.append((state, version))
        else:
            self.events.append(table)
            if table in {"request_aggregates", "request_aggregates_v2"}:
                cols, prev = self.table_inserts.get(table, (list(columns), []))
                prev.extend(rows)
                self.table_inserts[table] = (cols, prev)
        super().insert_rows(table, columns, rows)

    def delete_batch_rows(self, table: str, batch_id: str) -> None:
        self.events.append(f"delete:{table}")
        self.deleted.append((table, batch_id))

    def delete_derived_batch_rows(self, table: str, batch_id: str, *, service_id: str) -> None:  # noqa: ARG002
        self.events.append(f"delete_derived:{table}")

    def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        self.executed.append((sql, dict(params or {})))
        if "FROM high_scale_batch_publications" in sql:
            return [] if self.existing_pub is None else [self.existing_pub]
        if "SELECT count() AS row_count" in sql:
            target = sql.split("`")[1]
            self.events.append(f"count:{target}")
            return [{"row_count": self.counts[target].pop(0)}]
        return []


@pytest.mark.no_postgres
def test_aggregate_batch_adapter_dual_write_flag_off_has_zero_v2_queries(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("HIGH_SCALE_AGG_V2_DUAL_WRITE", raising=False)
    client = _DualWriteAdapterClient(counts={"request_aggregates": [3]})
    batch = _make_dual_write_batch(before_visible=lambda: client.events.append("orig_fence"))

    receipt = AggregateBatchAdapter(client).insert(batch)

    assert receipt.rows_inserted == 3
    assert "request_aggregates_v2" not in client.table_inserts
    assert all("request_aggregates_v2" not in sql for sql, _ in client.executed)
    assert client.events == [
        "pub:pending:v1",
        "request_aggregates",
        "count:request_aggregates",
        hr.HOURLY_V2_DIRTY_TABLE,
        "orig_fence",
        "pub:visible:v2",
    ]


@pytest.mark.no_postgres
def test_aggregate_batch_adapter_dual_write_flag_on_publishes_and_verifies_both(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("HIGH_SCALE_AGG_V2_DUAL_WRITE", "1")
    client = _DualWriteAdapterClient(counts={"request_aggregates": [3], "request_aggregates_v2": [3]})
    batch = _make_dual_write_batch(before_visible=lambda: client.events.append("orig_fence"))

    receipt = AggregateBatchAdapter(client).insert(batch)

    assert receipt.rows_inserted == 3
    assert client.table_inserts["request_aggregates"] == client.table_inserts["request_aggregates_v2"]
    written_dims = [row[2] for row in client.table_inserts["request_aggregates_v2"][1]]
    assert written_dims[:2] == ["status", "cache"]
    assert client.events == [
        "pub:pending:v1",
        "request_aggregates",
        "count:request_aggregates",
        "request_aggregates_v2",
        "count:request_aggregates_v2",
        hr.HOURLY_V2_DIRTY_TABLE,
        "orig_fence",
        "pub:visible:v2",
    ]


@pytest.mark.no_postgres
def test_aggregate_batch_adapter_dual_write_v2_partial_insert_cleans_up_and_raises(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from backend.high_scale.archive import PartialInsert

    monkeypatch.setenv("HIGH_SCALE_AGG_V2_DUAL_WRITE", "true")
    client = _DualWriteAdapterClient(counts={"request_aggregates": [3], "request_aggregates_v2": [2]})
    batch = _make_dual_write_batch(before_visible=lambda: client.events.append("orig_fence"))

    with pytest.raises(PartialInsert) as exc_info:
        AggregateBatchAdapter(client).insert(batch)

    assert exc_info.value.rows_inserted == 2
    assert len(client.deleted) == 1
    assert client.deleted[0][0] == "request_aggregates"
    assert hr.HOURLY_V2_DIRTY_TABLE not in client.events
    assert "orig_fence" not in client.events
    assert all(state != "visible" for state, _ in client.pub_versions)


@pytest.mark.no_postgres
def test_aggregate_batch_adapter_dual_write_retry_syncs_missing_v2_and_skips_complete_v2(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("HIGH_SCALE_AGG_V2_DUAL_WRITE", "yes")
    batch = _make_dual_write_batch()
    existing_pub = {
        "batch_id": "ignored",
        "service_id": batch.service_id,
        "domain": batch.domain,
        "generation": batch.generation,
        "batch_digest": batch.digest,
        "expected_rows": len(batch.rows),
        "visible_rows": 0,
        "publication_state": "pending",
        "manifest_version": 1,
    }

    missing_v2 = _DualWriteAdapterClient(
        existing_pub=existing_pub,
        counts={"request_aggregates": [3], "request_aggregates_v2": [0, 3]},
    )
    assert AggregateBatchAdapter(missing_v2).insert(batch).rows_inserted == 3
    assert "request_aggregates" not in missing_v2.table_inserts
    assert "request_aggregates_v2" in missing_v2.table_inserts
    assert missing_v2.events == [
        "count:request_aggregates",
        "count:request_aggregates_v2",
        "pub:pending:v2",
        "request_aggregates_v2",
        "count:request_aggregates_v2",
        hr.HOURLY_V2_DIRTY_TABLE,
        "pub:visible:v3",
    ]

    complete_v2 = _DualWriteAdapterClient(
        existing_pub=existing_pub,
        counts={"request_aggregates": [3], "request_aggregates_v2": [3]},
    )
    assert AggregateBatchAdapter(complete_v2).insert(batch).rows_inserted == 3
    assert complete_v2.table_inserts == {}
    assert complete_v2.events == [
        "count:request_aggregates",
        "count:request_aggregates_v2",
        hr.HOURLY_V2_DIRTY_TABLE,
        "pub:visible:v2",
    ]


@pytest.mark.no_postgres
def test_aggregate_batch_adapter_dual_write_accepts_ttl_evicted_v2_rows(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("HIGH_SCALE_AGG_V2_DUAL_WRITE", "on")
    fresh = (datetime.now(UTC).replace(minute=10, second=0, microsecond=0) - timedelta(hours=2)).isoformat()
    expired = (datetime.now(UTC) - timedelta(days=31)).replace(minute=10, second=0, microsecond=0).isoformat()
    batch = _make_dual_write_batch(
        rows=(
            {"bucket_start": fresh, "dimension": "cache", "value": "HIT", "count": 1},
            {"bucket_start": expired, "dimension": "status", "value": "200", "count": 1},
        )
    )
    client = _DualWriteAdapterClient(counts={"request_aggregates": [2], "request_aggregates_v2": [1]})

    receipt = AggregateBatchAdapter(client).insert(batch)

    assert receipt.rows_inserted == 2
    assert receipt.ttl_expired_rows == 0
    assert client.deleted == []
    assert client.events == [
        "pub:pending:v1",
        "request_aggregates",
        "count:request_aggregates",
        "request_aggregates_v2",
        "count:request_aggregates_v2",
        hr.HOURLY_V2_DIRTY_TABLE,
        "pub:visible:v2",
    ]


@pytest.mark.no_postgres
def test_aggregate_batch_adapter_skips_v1_only_when_flag_false_and_v2_read_write_enabled(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("HIGH_SCALE_AGG_V1_WRITE", "false")
    monkeypatch.setenv("HIGH_SCALE_AGG_V2_DUAL_WRITE", "true")
    monkeypatch.setenv("HIGH_SCALE_AGG_V2_READ", "true")
    client = _DualWriteAdapterClient(counts={"request_aggregates_v2": [3]})
    batch = _make_dual_write_batch(before_visible=lambda: client.events.append("orig_fence"))

    receipt = AggregateBatchAdapter(client).insert(batch)

    assert receipt.rows_inserted == 3
    assert "request_aggregates" not in client.table_inserts
    assert "request_aggregates_v2" in client.table_inserts
    assert all("`request_aggregates`" not in sql for sql, _ in client.executed)
    assert client.events == [
        "pub:pending:v1",
        "request_aggregates_v2",
        "count:request_aggregates_v2",
        hr.HOURLY_V2_DIRTY_TABLE,
        "orig_fence",
        "pub:visible:v2",
    ]

    # hourly_rollup reads request_aggregates_v2 when HIGH_SCALE_AGG_V2_READ=true
    seen_hr: list[str] = []
    hr_client = _FakeClient(lambda sql, _p: (seen_hr.append(sql), [])[1])
    hr.list_candidate_hours(hr_client, "svc-1", now=datetime(2026, 12, 23, 12, 0, tzinfo=UTC))
    hr.compute_hour_digest(hr_client, "svc-1", datetime(2026, 12, 23, 10, 0, tzinfo=UTC))
    assert seen_hr and all("request_aggregates_v2" in sql for sql in seen_hr)
    assert all("FROM request_aggregates " not in sql for sql in seen_hr)


@pytest.mark.no_postgres
@pytest.mark.parametrize(
    ("v2_dual_write", "v2_read"),
    [("false", "true"), ("true", "false"), ("false", "false")],
)
def test_aggregate_batch_adapter_keeps_v1_write_if_v2_not_both_enabled(
    monkeypatch: pytest.MonkeyPatch,
    v2_dual_write: str,
    v2_read: str,
) -> None:
    monkeypatch.setenv("HIGH_SCALE_AGG_V1_WRITE", "false")
    monkeypatch.setenv("HIGH_SCALE_AGG_V2_DUAL_WRITE", v2_dual_write)
    monkeypatch.setenv("HIGH_SCALE_AGG_V2_READ", v2_read)
    counts = {"request_aggregates": [3]}
    if v2_dual_write == "true":
        counts["request_aggregates_v2"] = [3]
    client = _DualWriteAdapterClient(counts=counts)

    receipt = AggregateBatchAdapter(client).insert(_make_dual_write_batch())

    assert receipt.rows_inserted == 3
    assert "request_aggregates" in client.table_inserts


class _SummaryAwareAdapterClient(_DualWriteAdapterClient):
    def __init__(self, *, written_by_table: dict[str, int | None], counts: dict[str, list[int]] | None = None) -> None:
        super().__init__(counts=counts)
        self.written_by_table = written_by_table
        self.pub_batches: list[int] = []

    def insert_rows(self, table: str, columns: Sequence[str], rows: Sequence[tuple[Any, ...]]) -> int | None:
        if table == "high_scale_batch_publications":
            self.pub_batches.append(len(rows))
            states = sorted({str(r[8]) for r in rows})
            self.events.append(f"pub:{','.join(states)}:{len(rows)}")
            return len(rows)
        self.events.append(table)
        return self.written_by_table.get(table)


@pytest.mark.no_postgres
def test_aggregate_batch_adapter_skips_count_when_written_rows_matches_and_falls_back_on_mismatch(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("HIGH_SCALE_AGG_V1_WRITE", "false")
    monkeypatch.setenv("HIGH_SCALE_AGG_V2_DUAL_WRITE", "true")
    monkeypatch.setenv("HIGH_SCALE_AGG_V2_READ", "true")
    clean = _SummaryAwareAdapterClient(written_by_table={"request_aggregates_v2": 3})
    receipt = AggregateBatchAdapter(clean).insert(_make_dual_write_batch())
    assert receipt.rows_inserted == 3
    assert not any(ev.startswith("count:") for ev in clean.events)

    mismatch = _SummaryAwareAdapterClient(
        written_by_table={"request_aggregates_v2": 2},
        counts={"request_aggregates_v2": [3]},
    )
    assert AggregateBatchAdapter(mismatch).insert(_make_dual_write_batch()).rows_inserted == 3
    assert "count:request_aggregates_v2" in mismatch.events

    missing = _SummaryAwareAdapterClient(
        written_by_table={"request_aggregates_v2": None},
        counts={"request_aggregates_v2": [3]},
    )
    assert AggregateBatchAdapter(missing).insert(_make_dual_write_batch()).rows_inserted == 3
    assert "count:request_aggregates_v2" in missing.events


@pytest.mark.no_postgres
def test_aggregate_batch_adapter_insert_many_and_publish_many_coalesce_publications(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from backend.high_scale.archive import ClickHousePublication, InMemoryBatchManifestStore, PublicationStatus

    monkeypatch.setenv("HIGH_SCALE_AGG_V1_WRITE", "false")
    monkeypatch.setenv("HIGH_SCALE_AGG_V2_DUAL_WRITE", "true")
    monkeypatch.setenv("HIGH_SCALE_AGG_V2_READ", "true")
    monkeypatch.setenv("HIGH_SCALE_PERF_DIMS_V1_WRITE", "false")
    monkeypatch.setenv("HIGH_SCALE_PERF_DIMS_V2_DUAL_WRITE", "true")
    monkeypatch.setenv("HIGH_SCALE_PERF_DIMS_V2_READ", "true")

    bucket = (datetime.now(UTC).replace(minute=10, second=0, microsecond=0) - timedelta(hours=2)).isoformat()
    b_agg = HighScaleBatch(
        batch_id="m-agg",
        service_id="svc-1",
        domain="request_aggregate",
        generation="1",
        rows=(
            {"bucket_start": bucket, "dimension": "cache", "value": "HIT", "count": 2},
            {"bucket_start": bucket, "dimension": "status", "value": "200", "count": 2},
        ),
    )
    b_perf = HighScaleBatch(
        batch_id="m-perf",
        service_id="svc-1",
        domain="performance_dimensions",
        generation="1",
        rows=(
            {
                "bucket_start": bucket,
                "dimension": "url",
                "value": "/a",
                "requests": 2,
                "latency_count": 2,
                "latency_sum_ms": 100.0,
                "latency_p50_ms": 50.0,
                "latency_p95_ms": 50.0,
                "latency_p99_ms": 50.0,
                "latency_sk_v": [50.0],
                "latency_sk_w": [2],
            },
        ),
    )
    b_sec = HighScaleBatch(
        batch_id="m-sec",
        service_id="svc-1",
        domain="security_dimensions",
        generation="1",
        rows=(
            {
                "bucket_start": bucket,
                "dimension": "bot",
                "value": "b",
                "requests": 1,
                "wellknown_bot_name": "",
                "bot_category": "",
                "verified_count": 0,
                "impersonator_count": 0,
                "unverified_count": 1,
            },
        ),
    )

    client = _SummaryAwareAdapterClient(
        written_by_table={
            "request_aggregates_v2": 2,
            "performance_minute_dimensions_v2": 1,
            "security_minute_dimensions": 1,
        }
    )
    store = InMemoryBatchManifestStore()
    pub = ClickHousePublication(store, AggregateBatchAdapter(client))

    results = pub.publish_many([b_agg, b_perf, b_sec], max_workers=2)

    assert [(r.batch_id, r.status, r.rows_visible) for r in results] == [
        ("m-agg", PublicationStatus.VISIBLE, 2),
        ("m-perf", PublicationStatus.VISIBLE, 1),
        ("m-sec", PublicationStatus.VISIBLE, 1),
    ]
    pub_selects = [sql for sql, _ in client.executed if "FROM high_scale_batch_publications" in sql]
    assert len(pub_selects) == 1
    assert client.pub_batches == [3, 3]
    assert not any(ev.startswith("count:") for ev in client.events)
    assert client.events.index(hr.HOURLY_V2_DIRTY_TABLE) < client.events.index("pub:visible:3")
    assert all(store.get(b.batch_id).status is PublicationStatus.VISIBLE for b in (b_agg, b_perf, b_sec))
    assert all(sql for sql, _ in client.executed if "FROM high_scale_batch_publications" in sql)


@pytest.mark.no_postgres
def test_aggregate_batch_adapter_insert_many_partial_failure_commits_succeeded_only(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from backend.high_scale.archive import ClickHousePublication, InMemoryBatchManifestStore, PublicationStatus

    bucket = (datetime.now(UTC).replace(minute=10, second=0, microsecond=0) - timedelta(hours=2)).isoformat()
    b1 = HighScaleBatch(
        batch_id="pf-1",
        service_id="svc-1",
        domain="request_aggregate",
        generation="1",
        rows=({"bucket_start": bucket, "dimension": "status", "value": "200", "count": 2},),
    )
    b2 = HighScaleBatch(
        batch_id="pf-2",
        service_id="svc-1",
        domain="security_dimensions",
        generation="1",
        rows=(
            {
                "bucket_start": bucket,
                "dimension": "bot",
                "value": "b",
                "requests": 1,
                "wellknown_bot_name": "",
                "bot_category": "",
                "verified_count": 0,
                "impersonator_count": 0,
                "unverified_count": 1,
            },
        ),
    )

    class _PartialFailClient(_SummaryAwareAdapterClient):
        def insert_rows(self, table: str, columns: Sequence[str], rows: Sequence[tuple[Any, ...]]) -> int | None:
            if table == "security_minute_dimensions":
                raise RuntimeError("boom on security")
            return super().insert_rows(table, columns, rows)

    client = _PartialFailClient(written_by_table={"request_aggregates": 1})
    store = InMemoryBatchManifestStore()
    pub = ClickHousePublication(store, AggregateBatchAdapter(client))

    with pytest.raises(RuntimeError, match="boom on security"):
        pub.publish_many([b1, b2], max_workers=1)

    assert client.pub_batches == [2, 1]
    assert store.get("pf-1").status is PublicationStatus.VISIBLE
    assert store.get("pf-2").status is PublicationStatus.PENDING
    assert hr.HOURLY_V2_DIRTY_TABLE in client.events


@pytest.mark.no_postgres
def test_insert_many_required_batch_failure_cleans_up_succeeded_siblings() -> None:
    from backend.high_scale.archive import ClickHousePublication, InMemoryBatchManifestStore, PublicationStatus
    from backend.high_scale.archive.clickhouse_batch import publication_batch_uuid

    bucket = (datetime.now(UTC).replace(minute=10, second=0, microsecond=0) - timedelta(hours=2)).isoformat()
    b_req = HighScaleBatch(
        batch_id="req-fail",
        service_id="svc-1",
        domain="request_aggregate",
        generation="1",
        rows=({"bucket_start": bucket, "dimension": "status", "value": "200", "count": 2},),
    )
    b_sib = HighScaleBatch(
        batch_id="sib-ok",
        service_id="svc-1",
        domain="security_dimensions",
        generation="1",
        rows=(
            {
                "bucket_start": bucket,
                "dimension": "bot",
                "value": "b",
                "requests": 1,
                "wellknown_bot_name": "",
                "bot_category": "",
                "verified_count": 0,
                "impersonator_count": 0,
                "unverified_count": 1,
            },
        ),
    )

    class _RequiredFailClient(_SummaryAwareAdapterClient):
        def insert_rows(self, table: str, columns: Sequence[str], rows: Sequence[tuple[Any, ...]]) -> int | None:
            if table == "request_aggregates":
                raise RuntimeError("boom on required")
            return super().insert_rows(table, columns, rows)

    client = _RequiredFailClient(written_by_table={"security_minute_dimensions": 1})
    store = InMemoryBatchManifestStore()
    pub = ClickHousePublication(store, AggregateBatchAdapter(client))
    errors: dict[str, BaseException] = {}

    with pytest.raises(RuntimeError, match="boom on required"):
        pub.publish_many(
            [b_req, b_sib],
            max_workers=2,
            required_batch_ids=frozenset({b_req.batch_id}),
            errors_by_batch_id=errors,
        )

    assert "req-fail" in errors
    assert client.pub_batches == [2]
    assert store.get("req-fail").status is PublicationStatus.PENDING
    assert store.get("sib-ok").status is PublicationStatus.PENDING
    expected_sib_uuid = publication_batch_uuid(b_sib.service_id, b_sib.domain, b_sib.generation, b_sib.batch_id)
    assert client.deleted == [("security_minute_dimensions", expected_sib_uuid)]


@pytest.mark.no_postgres
def test_controller_publish_aggregates_batch_uses_publish_many(monkeypatch: pytest.MonkeyPatch) -> None:
    from backend.high_scale.archive import (
        ArchivePublication,
        ClickHousePublication,
        InMemoryBatchManifestStore,
        InMemoryObjectStore,
    )
    from backend.high_scale.ingest_controller import HighScaleIngestController

    monkeypatch.setenv("HIGH_SCALE_AGG_V1_WRITE", "false")
    monkeypatch.setenv("HIGH_SCALE_AGG_V2_DUAL_WRITE", "true")
    monkeypatch.setenv("HIGH_SCALE_AGG_V2_READ", "true")
    monkeypatch.setenv("HIGH_SCALE_PERF_DIMS_V1_WRITE", "false")
    monkeypatch.setenv("HIGH_SCALE_PERF_DIMS_V2_DUAL_WRITE", "true")
    monkeypatch.setenv("HIGH_SCALE_PERF_DIMS_V2_READ", "true")

    class _AnySummaryClient(_SummaryAwareAdapterClient):
        def insert_rows(self, table: str, columns: Sequence[str], rows: Sequence[tuple[Any, ...]]) -> int | None:
            if table == "high_scale_batch_publications":
                return super().insert_rows(table, columns, rows)
            self.events.append(table)
            return len(rows)

    client = _AnySummaryClient(written_by_table={})
    store = InMemoryBatchManifestStore()
    ctrl = HighScaleIngestController(
        ownership=object(),
        ledger=object(),
        archive=ArchivePublication(InMemoryObjectStore()),
        serving=ClickHousePublication(InMemoryBatchManifestStore(), AggregateBatchAdapter(client)),
        aggregates=ClickHousePublication(store, AggregateBatchAdapter(client)),
        worker_id="w-1",
    )
    events = [
        {
            "event_id": "e-1",
            "timestamp": datetime.now(UTC).replace(second=0, microsecond=0).isoformat(),
            "url": "/home",
            "status": 200,
            "cache": "HIT",
            "country": "US",
            "resp_bytes": 100,
            "ttfb": 10,
            "elapsed": 15,
            "asn": "15169",
        }
    ]
    ok, err = ctrl._publish_aggregates_batch("svc-1", "request", "manifest-1", 1, events)

    assert (ok, err) == (True, None)
    assert "request_aggregates" not in client.events
    assert "performance_minute_dimensions" not in client.events
    assert "request_aggregates_v2" in client.events
    pub_selects = [sql for sql, _ in client.executed if "FROM high_scale_batch_publications" in sql]
    assert len(pub_selects) == 1
    assert len(client.pub_batches) == 2
    assert client.pub_batches[0] == client.pub_batches[1] > 1
    assert not any(ev.startswith("count:") for ev in client.events)


@pytest.mark.no_postgres
def test_aggregate_batch_adapter_skips_dirty_mark_for_open_hours(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("HIGH_SCALE_AGG_V2_DUAL_WRITE", raising=False)
    now = datetime.now(UTC)
    open_bucket = now.replace(minute=0, second=0, microsecond=0).isoformat()
    just_closed_dt = (now - timedelta(minutes=62)).replace(minute=0, second=0, microsecond=0)
    just_closed_bucket = just_closed_dt.isoformat()

    open_client = _DualWriteAdapterClient(counts={"request_aggregates": [1]})
    open_batch = _make_dual_write_batch(
        rows=({"bucket_start": open_bucket, "dimension": "status", "value": "200", "count": 1},),
        before_visible=lambda: open_client.events.append("orig_fence"),
    )
    assert AggregateBatchAdapter(open_client).insert(open_batch).rows_inserted == 1
    assert hr.HOURLY_V2_DIRTY_TABLE not in open_client.events
    assert "orig_fence" in open_client.events

    mixed_client = _DualWriteAdapterClient(counts={"request_aggregates": [2]})
    mixed_batch = _make_dual_write_batch(
        rows=(
            {"bucket_start": open_bucket, "dimension": "status", "value": "200", "count": 1},
            {"bucket_start": just_closed_bucket, "dimension": "cache", "value": "HIT", "count": 1},
        ),
    )
    assert AggregateBatchAdapter(mixed_client).insert(mixed_batch).rows_inserted == 2
    dirty_inserts = [rows for tbl, _cols, rows in mixed_client.inserted if tbl == hr.HOURLY_V2_DIRTY_TABLE]
    assert len(dirty_inserts) == 1
    assert [row[1] for row in dirty_inserts[0]] == [just_closed_dt]


@pytest.mark.no_postgres
def test_existing_publications_avoids_code_184_and_reads_only_requested_pairs_on_chdb() -> None:
    import json as _json
    import re as _re
    import uuid as _uuid
    from pathlib import Path as _Path

    from chdb.session import Session as _ChdbSession

    from backend.high_scale.archive.clickhouse_batch import ClickHouseBatchAdapter, prepare_schema_sql

    db_name = f"test_pub_lookup_{_uuid.uuid4().hex[:12]}"
    ddl = _Path("backend/high_scale/sql/publication_schema.sql").read_text(encoding="utf-8")
    ddl = prepare_schema_sql(ddl, replicated=False)

    with _ChdbSession() as db:
        db.query(f"CREATE DATABASE {db_name}")
        try:
            db.query(f"USE {db_name}")
            for stmt in ddl.split(";"):
                if stmt.strip():
                    db.query(stmt)
            db.query(
                "INSERT INTO high_scale_batch_publications "
                "(batch_id, service_id, domain, generation, batch_digest, expected_rows, "
                "visible_rows, quorum_acked, publication_state, manifest_version, updated_at) VALUES "
                "('b1', 'svc-1', 'request', 'gen-1', 'dig-1', 42, 0, 0, 'pending', 1, '2026-12-25 18:00:00.000'), "
                "('b1', 'svc-1', 'request', 'gen-1', 'dig-1', 42, 42, 1, 'visible', 2, '2026-12-25 18:00:01.000'), "
                "('b1', 'svc-1', 'rum', 'gen-1', 'dig-rum-b1', 7, 7, 1, 'visible', 9, '2026-12-25 18:00:02.000'), "
                "('b2', 'svc-1', 'rum', 'gen-1', 'dig-rum-b2', 3, 0, 0, 'pending', 1, '2026-12-25 18:00:02.000'), "
                "('b2', 'svc-1', 'request', 'gen-1', 'dig-b2', 5, 5, 1, 'visible', 1, '2026-12-25 18:00:02.000'), "
                "('b1', 'svc-1', 'request', 'gen-2', 'dig-gen2', 1, 1, 1, 'visible', 5, '2026-12-25 18:00:02.000'), "
                "('b1', 'svc-2', 'request', 'gen-1', 'dig-svc2', 1, 1, 1, 'visible', 5, '2026-12-25 18:00:02.000')"
            )

            class _ChdbClient:
                def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
                    rendered = sql
                    for key, val in (params or {}).items():
                        escaped = str(val).replace("'", "\\'")
                        rendered = _re.sub(rf"\{{{key}:[^}}]+\}}", f"'{escaped}'", rendered)
                    return list(_json.loads(str(db.query(rendered, "JSON")))["data"])

            adapter = ClickHouseBatchAdapter(_ChdbClient())
            found = adapter._existing_publications("svc-1", "gen-1", [("request", "b1")])
            assert ("request", "b1") in found
            row = found[("request", "b1")]
            assert row["publication_state"] == "visible"
            assert row["batch_digest"] == "dig-1"
            assert int(row["expected_rows"]) == 42
            assert int(row["visible_rows"]) == 42
            assert int(row["manifest_version"]) == 2

            pairs = [("request", "b1"), ("rum", "b2"), ("rum", "b2"), ("request", "absent")]
            found = adapter._existing_publications("svc-1", "gen-1", pairs)
            assert {key: (r["batch_digest"], r["publication_state"]) for key, r in found.items()} == {
                ("request", "b1"): ("dig-1", "visible"),
                ("rum", "b2"): ("dig-rum-b2", "pending"),
            }
        finally:
            db.query("USE default")
            db.query(f"DROP DATABASE IF EXISTS {db_name}")


@pytest.mark.no_postgres
def test_hourly_rollup_plan_prunes_live_and_executes_exact_on_chdb() -> None:
    import json as _json
    import re as _re
    import uuid as _uuid
    from datetime import UTC, datetime
    from types import SimpleNamespace

    from chdb.session import Session as _ChdbSession

    from backend.core.clickhouse.constants import ClickHouseError
    from backend.high_scale._common import pk_range_or_expr
    from backend.high_scale.archive import ServingWatermark

    db_name = f"test_hr_plan_{_uuid.uuid4().hex[:12]}"
    t0 = datetime(2026, 12, 27, 10, 0, tzinfo=UTC)
    t_end = datetime(2026, 12, 27, 15, 0, tzinfo=UTC)
    h10, h11, h12, h13, h14 = (int(t0.timestamp()) + i * 3600 for i in range(5))
    b_vis = "11111111-1111-1111-1111-111111111111"
    b_pend = "22222222-2222-2222-2222-222222222222"

    def _wm() -> ServingWatermark:
        return ServingWatermark(
            service_id="svc-1",
            domain="request",
            owner_epoch=1,
            coverage_start=t0,
            coverage_end=t_end,
            last_accepted_cursor=None,
            last_archived_event_id=None,
            last_visible_event_id=None,
            exact=True,
        )

    with _ChdbSession() as db:
        db.query(f"CREATE DATABASE {db_name}")
        try:
            db.query(f"USE {db_name}")
            db.query(
                "CREATE TABLE high_scale_batch_publications ("
                "batch_id UUID, service_id String, domain LowCardinality(String), "
                "generation String, manifest_version UInt64, "
                "publication_state LowCardinality(String), updated_at DateTime64(3, 'UTC')"
                ") ENGINE = MergeTree() ORDER BY (service_id, domain, batch_id)"
            )
            db.query(
                "CREATE TABLE request_aggregates_1h_v2 ("
                "service_id LowCardinality(String), bucket_start DateTime('UTC'), "
                "dimension LowCardinality(String), value String, "
                "request_count UInt64, generation UInt64, w_request_count Float64 DEFAULT 0"
                ") ENGINE = MergeTree() ORDER BY (service_id, dimension, bucket_start, generation, value)"
            )
            db.query(
                "CREATE TABLE request_aggregates_1h_v2_marker ("
                "service_id LowCardinality(String), bucket_start DateTime('UTC'), "
                "generation UInt64, source_digest String, source_rows UInt64, "
                "source_requests UInt64, built_at UInt64, source_w_requests Float64 DEFAULT 0"
                ") ENGINE = MergeTree() ORDER BY (service_id, bucket_start)"
            )
            db.query(
                "CREATE TABLE request_aggregates_1h_v2_dirty ("
                "service_id LowCardinality(String), bucket_start DateTime('UTC'), dirty_at UInt64"
                ") ENGINE = MergeTree() ORDER BY (service_id, bucket_start)"
            )
            db.query(
                "CREATE TABLE request_aggregates ("
                "service_id LowCardinality(String), bucket_start DateTime('UTC'), "
                "dimension LowCardinality(String), value String, "
                "request_count UInt64, batch_id UUID, publication_state LowCardinality(String), "
                "w_request_count Float64 DEFAULT 0"
                ") ENGINE = MergeTree() ORDER BY (service_id, dimension, bucket_start, value, batch_id) "
                "SETTINGS index_granularity = 4"
            )
            db.query(
                "INSERT INTO high_scale_batch_publications VALUES "
                f"(toUUID('{b_vis}'), 'svc-1', 'request_aggregate', 'g1', 1, 'visible', '2026-12-27 10:00:00.000'), "
                f"(toUUID('{b_pend}'), 'svc-1', 'request_aggregate', 'g1', 1, 'pending', '2026-12-27 10:00:00.000')"
            )
            # 10:00 clean gen=2 (gen=1 stale), 11:00 dirty, 12:00 unbuilt, 13:00 clean gen=1, 14:00 clean gen=3.
            db.query(
                "INSERT INTO request_aggregates_1h_v2 VALUES "
                "('svc-1', '2026-12-27 10:00:00', 'status', '200', 999, 1, 999.0), "
                "('svc-1', '2026-12-27 10:00:00', 'status', '200', 100, 2, 100.0), "
                "('svc-1', '2026-12-27 10:00:00', 'url', '/a', 100, 2, 100.0), "
                "('svc-1', '2026-12-27 11:00:00', 'status', '200', 777, 1, 777.0), "
                "('svc-1', '2026-12-27 13:00:00', 'status', '200', 300, 1, 300.0), "
                "('svc-1', '2026-12-27 13:00:00', 'url', '/a', 300, 1, 300.0), "
                "('svc-1', '2026-12-27 14:00:00', 'status', '200', 400, 3, 400.0), "
                "('svc-1', '2026-12-27 14:00:00', 'url', '/b', 400, 3, 400.0)"
            )
            db.query(
                "INSERT INTO request_aggregates_1h_v2_marker VALUES "
                "('svc-1', '2026-12-27 10:00:00', 1, 'd1', 1, 999, 10, 999.0), "
                "('svc-1', '2026-12-27 10:00:00', 2, 'd2', 1, 100, 20, 100.0), "
                "('svc-1', '2026-12-27 11:00:00', 1, 'd3', 1, 777, 20, 777.0), "
                "('svc-1', '2026-12-27 13:00:00', 1, 'd4', 1, 300, 20, 300.0), "
                "('svc-1', '2026-12-27 14:00:00', 3, 'd5', 1, 400, 20, 400.0)"
            )
            db.query("INSERT INTO request_aggregates_1h_v2_dirty VALUES ('svc-1', '2026-12-27 11:00:00', 25)")
            # Live rows: 10:00 must NOT be double-counted even if a late visible row exists; 11:00 & 12:00 read live.
            db.query(
                "INSERT INTO request_aggregates VALUES "
                f"('svc-1', '2026-12-27 10:05:00', 'status', '200', 555, toUUID('{b_vis}'), 'visible', 555.0), "
                f"('svc-1', '2026-12-27 11:05:00', 'status', '200', 20, toUUID('{b_vis}'), 'visible', 20.0), "
                f"('svc-1', '2026-12-27 11:05:00', 'url', '/a', 20, toUUID('{b_vis}'), 'visible', 20.0), "
                f"('svc-1', '2026-12-27 11:10:00', 'status', '200', 999, toUUID('{b_pend}'), 'visible', 999.0), "
                f"('svc-1', '2026-12-27 12:05:00', 'status', '200', 50, toUUID('{b_vis}'), 'visible', 50.0), "
                f"('svc-1', '2026-12-27 12:05:00', 'url', '/b', 50, toUUID('{b_vis}'), 'visible', 50.0), "
                f"('svc-1', '2026-12-27 13:05:00', 'status', '200', 666, toUUID('{b_vis}'), 'visible', 666.0)"
            )

            class _RealChdbClient:
                enable_hourly_rollups = True

                def __init__(self) -> None:
                    self._http = SimpleNamespace(_transport=SimpleNamespace())
                    self.calls: list[str] = []

                def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
                    rendered = sql
                    for key, val in (params or {}).items():
                        if isinstance(val, datetime):
                            lit = (
                                f"toDateTime64('{val.astimezone(UTC).strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]}', 3, 'UTC')"
                            )
                        else:
                            lit = "'" + str(val).replace("'", "\\'") + "'"
                        rendered = _re.sub(rf"\{{{key}:[^}}]+\}}", lit, rendered)
                    self.calls.append(rendered)
                    return list(_json.loads(str(db.query(rendered, "JSON")))["data"])

            client = _RealChdbClient()
            res = aq.query_clickhouse_aggregates_batch(
                client,
                service_id="svc-1",
                domain="request",
                dimensions=["status", "url"],
                start=t0,
                end=t_end,
                watermark=_wm(),
            )
            assert res["status"].request_count == 100 + 20 + 50 + 300 + 400
            assert res["url"].top_values == (("/b", 450), ("/a", 420))
            assert res["url"].request_count == 870

            expected_live_pred = pk_range_or_expr(((h11, h13),), column="bucket_start")
            data_sqls = [s for s in client.calls if "FROM request_aggregates_1h_v2 " in s]
            assert len(data_sqls) == 2
            for sql in data_sqls:
                assert "toStartOfHour(bucket_start) NOT IN" not in sql
                assert expected_live_pred in sql
                assert "WITH _clean_pairs AS (" not in sql
                assert "arrayJoin" not in sql
                assert "tupleElement(p, 1)" not in sql
                assert f"bucket_start = toDateTime({h10}, 'UTC') AND generation = toUInt64(2)" in sql
                assert f"bucket_start = toDateTime({h13}, 'UTC') AND generation = toUInt64(1)" in sql
                assert f"bucket_start = toDateTime({h14}, 'UTC') AND generation = toUInt64(3)" in sql

            # Single clean hour tuple + all-clean window omits request_aggregates entirely.
            c_all_clean = _RealChdbClient()
            r_all_clean = aq.query_clickhouse_aggregates_batch(
                c_all_clean,
                service_id="svc-1",
                domain="request",
                dimensions=["status", "url"],
                start=datetime(2026, 12, 27, 13, 0, tzinfo=UTC),
                end=datetime(2026, 12, 27, 15, 0, tzinfo=UTC),
                watermark=_wm(),
            )
            assert r_all_clean["status"].request_count == 700
            assert not any("FROM request_aggregates " in s for s in c_all_clean.calls)

            # Single clean hour + one dirty hour emits a direct WHERE predicate with no arrayJoin CTE.
            c_one_clean = _RealChdbClient()
            r_one_clean = aq.query_clickhouse_aggregates_batch(
                c_one_clean,
                service_id="svc-1",
                domain="request",
                dimensions=["status", "url"],
                start=datetime(2026, 12, 27, 10, 0, tzinfo=UTC),
                end=datetime(2026, 12, 27, 12, 0, tzinfo=UTC),
                watermark=_wm(),
            )
            assert r_one_clean["status"].request_count == 120
            one_clean_sqls = [s for s in c_one_clean.calls if "FROM request_aggregates_1h_v2 " in s]
            assert one_clean_sqls
            for sql in one_clean_sqls:
                assert "WITH _clean_pairs AS (" not in sql
                assert "arrayJoin" not in sql
                assert f"bucket_start = toDateTime({h10}, 'UTC') AND generation = toUInt64(2)" in sql

            # Zero clean hours omits request_aggregates_1h_v2 completely.
            c_none_clean = _RealChdbClient()
            r_none_clean = aq.query_clickhouse_aggregates_batch(
                c_none_clean,
                service_id="svc-1",
                domain="request",
                dimensions=["status", "url"],
                start=datetime(2026, 12, 27, 11, 0, tzinfo=UTC),
                end=datetime(2026, 12, 27, 13, 0, tzinfo=UTC),
                watermark=_wm(),
            )
            assert r_none_clean["status"].request_count == 70
            assert not any("FROM request_aggregates_1h_v2 " in s for s in c_none_clean.calls)

            # Verify ClickHouse prunes request_aggregates to the dirty span only.
            explain = str(
                db.query(
                    "EXPLAIN indexes = 1 SELECT value, sum(request_count) FROM request_aggregates "
                    f"WHERE service_id='svc-1' AND dimension='status' AND {expected_live_pred} GROUP BY value"
                )
            )
            assert "binary search" in explain

            # Marker query failure falls back to CTE; timeout on hourly query does NOT fall back to minute scans.
            class _MarkerFailClient(_RealChdbClient):
                def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
                    if "AS hour_ts, max_generation" in sql:
                        raise ClickHouseError("bad", query_id="q-m", ch_code=60)
                    return super().execute(sql, params)

            c_mfail = _MarkerFailClient()
            r_mfail = aq.query_clickhouse_aggregates_batch(
                c_mfail,
                service_id="svc-1",
                domain="request",
                dimensions=["status", "url"],
                start=t0,
                end=t_end,
                watermark=_wm(),
            )
            assert r_mfail["status"].request_count == 870
            assert any("toStartOfHour(bucket_start) NOT IN" in s for s in c_mfail.calls)

            class _TimeoutClient:
                enable_hourly_rollups = True

                def __init__(self) -> None:
                    self._http = SimpleNamespace(_transport=SimpleNamespace())
                    self.calls: list[str] = []

                def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
                    del params
                    self.calls.append(sql)
                    if "AS hour_ts, max_generation" in sql:
                        return [{"hour_ts": h10, "max_generation": 2}]
                    raise ClickHouseError("timeout", query_id="q-to", ch_code=159)

            c_to = _TimeoutClient()
            with pytest.raises(ValueError, match="timeout"):
                aq.query_clickhouse_aggregates_batch(
                    c_to,
                    service_id="svc-1",
                    domain="request",
                    dimensions=["status", "url"],
                    start=t0,
                    end=t_end,
                    watermark=_wm(),
                )
            assert not any("UNION ALL" in s and "src.dimension=" in s for s in c_to.calls)
        finally:
            db.query("USE default")
            db.query(f"DROP DATABASE IF EXISTS {db_name}")


@pytest.mark.no_postgres
@pytest.mark.parametrize("enable_analyzer", [0, 1])
def test_hourly_rollup_plan_inline_predicate_and_fallback_chdb_parity(enable_analyzer: int) -> None:
    import json as _json
    import re as _re
    import uuid as _uuid

    from chdb.session import Session

    db = Session()
    db_name = f"r17_clean_pairs_{_uuid.uuid4().hex[:10]}"
    db.query(f"CREATE DATABASE {db_name}")
    db.query(f"USE {db_name}")
    try:
        db.query(f"SET enable_analyzer = {enable_analyzer}")
        db.query(
            "CREATE TABLE request_aggregates_1h_v2 ("
            "service_id LowCardinality(String), bucket_start DateTime('UTC'), "
            "dimension LowCardinality(String), value String, "
            "request_count UInt64, generation UInt64, w_request_count Float64 DEFAULT 0"
            ") ENGINE = MergeTree() ORDER BY (service_id, dimension, bucket_start, generation, value)"
        )
        base = datetime(2026, 12, 27, 0, 0, tzinfo=UTC)
        hours = [int((base + timedelta(hours=h)).timestamp()) for h in range(49)]
        # Hours 0..48 carry gen 10; hours 0..32 also carry distinct gen 100+h (plus stale gen 11 on hour 0
        # and a stray :30:00 sub-hour row that must never match).
        values_sql: list[str] = [
            "('svc-1', '2026-12-27 00:00:00', 'pop', 'h0_stale', 900, 11, 900.0)",
            "('svc-1', '2026-12-27 00:30:00', 'pop', 'sub_hour', 700, 10, 700.0)",
        ]
        for h in range(49):
            ts = (base + timedelta(hours=h)).strftime("%Y-%m-%d %H:%M:%S")
            values_sql.append(f"('svc-1', '{ts}', 'pop', 'h{h}', {(h + 1) * 10}, 10, {float((h + 1) * 10)})")
            if h < 33:
                values_sql.append(f"('svc-1', '{ts}', 'pop', 'h{h}_g', {1000 + h}, {100 + h}, {float(1000 + h)})")
        db.query("INSERT INTO request_aggregates_1h_v2 VALUES " + ", ".join(values_sql))

        def _run_plan(
            pairs: tuple[tuple[int, int], ...], h_start: datetime, h_end: datetime
        ) -> tuple[str, dict[str, int]]:
            plan = aq._HourlyRollupPlan(clean_pairs=pairs, dirty_spans=())
            cte_prefix = aq._hourly_rollup_plan_cte(plan)
            # Match dashboard.py's exact calling convention (passing _CLEAN_PAIRS_REF).
            union_sql = aq._hourly_rollup_v2_sql(
                select="value, sum(request_count) AS n",
                where="dimension='pop'",
                group_by="value",
                plan=plan,
                clean_pairs_sql=aq._CLEAN_PAIRS_REF if plan.clean_pairs else None,
            )
            sql = f"{cte_prefix}SELECT value, sum(n) AS total FROM ({union_sql}) GROUP BY value ORDER BY value"
            rendered = sql
            for key, val in {"service_id": "svc-1", **aq.hourly_rollup_params(h_start, h_end)}.items():
                lit = (
                    f"toDateTime64('{val.astimezone(UTC).strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]}', 3, 'UTC')"
                    if isinstance(val, datetime)
                    else "'" + str(val).replace("'", "\\'") + "'"
                )
                rendered = _re.sub(rf"\{{{key}:[^}}]+\}}", lit, rendered)
            rows = list(_json.loads(str(db.query(rendered, "JSON")))["data"])
            return sql, {str(r["value"]): int(r["total"]) for r in rows}

        # Single generation, contiguous hours (0, 1, 2).
        sql_contig, got_contig = _run_plan(
            ((hours[0], 10), (hours[1], 10), (hours[2], 10)), base, base + timedelta(hours=3)
        )
        assert "WITH _clean_pairs AS (" not in sql_contig
        assert "arrayJoin" not in sql_contig
        assert "bucket_start >= toDateTime(" in sql_contig
        assert "toStartOfHour(bucket_start) = bucket_start" in sql_contig
        assert "generation = toUInt64(10)" in sql_contig
        assert got_contig == {"h0": 10, "h1": 20, "h2": 30}

        # Single generation, non-contiguous hours (0, 2, 5) — gap hours 1/3/4 and :30:00 excluded.
        sql_noncontig, got_noncontig = _run_plan(
            ((hours[0], 10), (hours[2], 10), (hours[5], 10)), base, base + timedelta(hours=6)
        )
        assert "WITH _clean_pairs AS (" not in sql_noncontig
        assert "arrayJoin" not in sql_noncontig
        assert got_noncontig == {"h0": 10, "h2": 30, "h5": 60}

        # 20 distinct generations across 21 hourly buckets -> inline OR predicate, no CTE.
        pairs_20g = tuple((hours[h], 100 + h) for h in range(19)) + ((hours[19], 10), (hours[20], 10))
        sql_20g, got_20g = _run_plan(pairs_20g, base, base + timedelta(hours=21))
        assert "WITH _clean_pairs AS (" not in sql_20g
        assert "arrayJoin" not in sql_20g
        assert " OR " in sql_20g
        assert got_20g == {**{f"h{h}_g": 1000 + h for h in range(19)}, "h19": 200, "h20": 210}

        # 32 distinct generations (boundary) -> inline OR predicate, no CTE.
        pairs_32g = tuple((hours[h], 100 + h) for h in range(32))
        sql_32g, got_32g = _run_plan(pairs_32g, base, base + timedelta(hours=32))
        assert "WITH _clean_pairs AS (" not in sql_32g
        assert "arrayJoin" not in sql_32g
        assert got_32g == {f"h{h}_g": 1000 + h for h in range(32)}

        # 33 distinct generations (> 32) -> falls back to _clean_pairs CTE cleanly.
        pairs_33g = tuple((hours[h], 100 + h) for h in range(33))
        sql_33g, got_33g = _run_plan(pairs_33g, base, base + timedelta(hours=33))
        assert sql_33g.startswith("WITH _clean_pairs AS (")
        assert "arrayJoin" in sql_33g
        assert got_33g == {f"h{h}_g": 1000 + h for h in range(33)}

        # 48 pairs sharing 1 generation -> single coalesced range predicate, no CTE.
        pairs_48 = tuple((hours[h], 10) for h in range(48))
        sql_48, got_48 = _run_plan(pairs_48, base, base + timedelta(hours=48))
        assert "WITH _clean_pairs AS (" not in sql_48
        assert "arrayJoin" not in sql_48
        assert "bucket_start >= toDateTime(" in sql_48
        assert got_48 == {f"h{h}": (h + 1) * 10 for h in range(48)}

        # 49 contiguous pairs sharing 1 generation -> still coalesces to 1 range, no CTE.
        pairs_49 = tuple((hours[h], 10) for h in range(49))
        sql_49, got_49 = _run_plan(pairs_49, base, base + timedelta(hours=49))
        assert "WITH _clean_pairs AS (" not in sql_49
        assert "arrayJoin" not in sql_49
        assert "bucket_start >= toDateTime(" in sql_49
        assert got_49 == {f"h{h}": (h + 1) * 10 for h in range(49)}

        # 49 fragmented non-contiguous ranges (> 48) -> falls back to _clean_pairs CTE cleanly.
        pairs_49_frag = tuple((hours[0] + h * 2 * 3600, 10) for h in range(49))
        sql_49_frag, got_49_frag = _run_plan(pairs_49_frag, base, base + timedelta(hours=98))
        assert sql_49_frag.startswith("WITH _clean_pairs AS (")
        assert "arrayJoin" in sql_49_frag
        assert got_49_frag == {f"h{h}": (h + 1) * 10 for h in range(0, 49, 2)}

        assert aq._hourly_rollup_plan_cte(aq._HourlyRollupPlan(clean_pairs=(), dirty_spans=())) == ""
    finally:
        db.query("USE default")
        db.query(f"DROP DATABASE IF EXISTS {db_name}")
