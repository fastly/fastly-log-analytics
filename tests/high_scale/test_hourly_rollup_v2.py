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


def _make_dual_write_batch(*, rows: tuple[dict[str, Any], ...] | None = None, before_visible=None) -> HighScaleBatch:
    bucket = datetime.now(UTC).replace(minute=10, second=0, microsecond=0).isoformat()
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
    fresh = datetime.now(UTC).replace(minute=10, second=0, microsecond=0).isoformat()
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
