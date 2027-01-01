from __future__ import annotations

import itertools
import json
import os
import random
import re
import subprocess
import uuid
from collections.abc import Callable, Iterator
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import httpx
import pytest

from backend.config import ClickHouseConfig
from backend.core.catalog import LOG_FIELD_CATALOG
from backend.core.clickhouse import ClickHouseClient
from backend.high_scale._common import (
    visible_fact_clauses,
    visible_publication_fence_sql,
    visible_rollup_publication_fence_sql,
)
from backend.high_scale.archive.clickhouse_batch import _extract_custom_fields
from backend.high_scale.capture import capture_masks
from backend.high_scale.insights import rollup_backfill
from backend.high_scale.insights.rollup import (
    ROLLUP_BASE_TABLE,
    ROLLUP_DETECTIONS,
    ROLLUP_INSERT_COLUMNS,
    ROLLUP_REPAIR_MARKER_TABLE,
    ROLLUP_REPAIR_TABLE,
    ROLLUP_SHAPES,
    ROLLUP_TABLE,
    covered_span,
    error_spikes_mixed_window_sql,
    hour_totals,
    rollup_base_sql,
    rollup_problems,
    rollup_select_sql,
)
from backend.high_scale.insights.sql_queries import DETECTIONS, Detection, _base_sql, split_visible_fact_clauses
from tests.gates import container_label_args, gate
from tests.high_scale._clickhouse_image import CLICKHOUSE_TEST_IMAGE
from tests.high_scale.conftest import (
    clickhouse_single_node_ddl,
    free_loopback_port,
    stop_clickhouse_container,
    wait_for_clickhouse_ready,
)

SCHEMA = Path("backend/high_scale/sql/request_schema.sql")

pytestmark = pytest.mark.no_postgres


def _squash(sql: str) -> str:
    return re.sub(r"\s*\)", ")", re.sub(r"\(\s*", "(", re.sub(r"\s+", " ", sql))).strip()


def test_schema_creates_rollup_tables_and_effective_view_without_sync_mv() -> None:
    text = SCHEMA.read_text()
    table = re.search(r"CREATE TABLE IF NOT EXISTS request_insight_hourly_v2\s*\((.*?)\)\s*ENGINE", text, re.S)
    assert table, "rollup table must be created with IF NOT EXISTS"
    columns = [line.strip().split()[0] for line in table.group(1).strip().splitlines()]
    assert ", ".join(columns) == ROLLUP_INSERT_COLUMNS
    assert "request_insight_hourly_v2_mv" not in text
    assert "CREATE MATERIALIZED VIEW" not in text
    assert "CREATE TABLE IF NOT EXISTS request_insight_hourly_v2_repair" in text
    assert "CREATE TABLE IF NOT EXISTS request_insight_hourly_v2_repair_marker" in text
    assert "CREATE VIEW IF NOT EXISTS request_insight_hourly_v2_effective" in text
    # Concurrent pod start-ups run this file at once: nothing may drop, rewrite or populate existing data.
    assert "POPULATE" not in text and not re.search(r"(DROP|ALTER) TABLE\s+request_insight_hourly", text)


def test_seal_recent_hours_batches_reads_and_respects_open_hour_fallback() -> None:
    client = _backfill_client()
    now = _HOUR + timedelta(hours=2, minutes=40)
    open_hour = _HOUR + timedelta(hours=1)
    client.raw[open_hour] = {_A: 9}
    # Open/unsealed hours fall back to request_facts when covered_span sees no matching rollup totals.
    assert covered_span(open_hour, open_hour + timedelta(hours=1), {int(open_hour.timestamp()): (9, 123)}, {}) is None

    gens = itertools.count(1)
    report = rollup_backfill.seal_recent_hours(
        client,
        "svc-1",
        days=1,
        skip_recent_hours=2,
        max_hours=24,
        now=now,
        repair_generation_factory=gens.__next__,
    )
    assert report.rewritten == 1
    assert report.scanned == 22
    assert report.skipped_clean == 21
    # Batched planning uses 4-hour chunks (6 chunks × 2 aggregate reads for 22 hours), plus one count-only read for
    # the hour whose rollup rows carry no stored checksum.
    range_reads = [sql for sql in client.calls if "range_start" in sql or "GROUP BY hour, batch_id" in sql]
    assert len(range_reads) == 13
    assert open_hour not in {p.hour for p in report.plans}
    assert any("request_insight_hourly_v2_repair_marker" in sql for sql, _ in client.writes)

    # Second run is a clean no-op with zero writes.
    client.writes.clear()
    second = rollup_backfill.seal_recent_hours(
        client,
        "svc-1",
        days=1,
        skip_recent_hours=2,
        max_hours=24,
        now=now,
        repair_generation_factory=gens.__next__,
    )
    assert second.rewritten == 0
    assert client.writes == []


def test_seal_recent_hours_skips_clean_settled_hours_and_empty_settled_hours() -> None:
    clean_settled = _HOUR
    empty_settled = _HOUR - timedelta(hours=1)
    dirty_settled = _HOUR - timedelta(hours=2)
    unsettled = _HOUR - timedelta(hours=3)
    dirty_empty = _HOUR - timedelta(hours=4)
    now = _HOUR + timedelta(hours=2, minutes=40)

    class _SettledAwareClient:
        def __init__(self) -> None:
            self.calls: list[str] = []
            self.writes: list[tuple[str, dict]] = []
            self.planned_hours: list[datetime] = []

        def execute(self, sql: str, params: dict | None = None, *, settings=None) -> list[dict]:  # noqa: ARG002
            self.calls.append(sql)
            if "request_insight_hourly_settled_v1_marker" in sql and "request_insight_hourly_settled_v1_dirty" in sql:
                return [
                    {"hour": int(clean_settled.timestamp()), "source_rows": 100, "built_at": 500, "dirty_at": 400},
                    {"hour": int(empty_settled.timestamp()), "source_rows": 0, "built_at": 500, "dirty_at": 0},
                    {"hour": int(dirty_empty.timestamp()), "source_rows": 0, "built_at": 500, "dirty_at": 400},
                ]
            if "request_insight_hourly_v2_repair_marker" in sql and "request_aggregates_1h_v2_dirty" in sql:
                return [
                    {"hour": int(clean_settled.timestamp()), "built_at": 300, "dirty_at": 200},
                    {"hour": int(dirty_settled.timestamp()), "built_at": 300, "dirty_at": 350},
                ]
            if "FROM request_aggregates_1h_v2_dirty" in sql and "GROUP BY" in sql:
                return [
                    {"hour": int(dirty_empty.timestamp()), "dirty_at": 600},
                ]
            raise AssertionError(f"unexpected SQL: {sql}")

        def insert_rows(self, table: str, columns: list[str], rows: list[tuple]) -> None:  # noqa: ARG002
            self.writes.append((table, {"rows": rows}))

    client = _SettledAwareClient()
    seen_plan_hours: list[datetime] = []
    compact_hours: list[datetime] = []

    def _fake_plan_hours(_client, _sid, hours, **_kw):
        seen_plan_hours.extend(hours)
        return [rollup_backfill.HourPlan(hour=h) for h in hours]

    def _fake_compact(_client, _sid, hour, **_kw):
        compact_hours.append(hour)
        return SimpleNamespace(status="clean")

    orig_plan = rollup_backfill.plan_hours
    orig_compact = rollup_backfill.compact_settled_hour
    rollup_backfill.plan_hours = _fake_plan_hours  # type: ignore[assignment]
    rollup_backfill.compact_settled_hour = _fake_compact  # type: ignore[assignment]
    try:
        report = rollup_backfill.seal_recent_hours(
            client,
            "svc-1",
            days=1,
            skip_recent_hours=2,
            max_hours=24,
            max_settled_hours=4,
            now=now,
            repair_generation_factory=lambda: 1,
        )
    finally:
        rollup_backfill.plan_hours = orig_plan  # type: ignore[assignment]
        rollup_backfill.compact_settled_hour = orig_compact  # type: ignore[assignment]

    assert clean_settled not in seen_plan_hours
    assert empty_settled not in seen_plan_hours
    assert dirty_settled in seen_plan_hours
    assert unsettled in seen_plan_hours
    assert dirty_empty in seen_plan_hours
    assert clean_settled not in compact_hours
    assert empty_settled not in compact_hours
    assert report.skipped_clean == 22
    assert report.scanned == 20


@pytest.mark.parametrize("insight_id", sorted(ROLLUP_DETECTIONS))
def test_converted_detections_read_baseline_hours_from_the_rollup(insight_id: str) -> None:
    shape = ROLLUP_DETECTIONS[insight_id]
    assert rollup_problems(DETECTIONS[insight_id], shape) == []
    sql = rollup_base_sql(DETECTIONS[insight_id], insight_id, shape)
    if insight_id == "new_probe_urls":
        assert sql.startswith("/* insight:new_probe_urls */ WITH probe_w_urls AS (")
        assert ", base AS (" in sql
        expected_fact_scans = 2
    elif insight_id == "error_spikes":
        assert sql.startswith("/* insight:error_spikes */ WITH err_w_urls AS (")
        assert ", base AS (" in sql
        expected_fact_scans = 2
    else:
        assert sql.startswith(f"/* insight:{insight_id} */ WITH base AS (")
        expected_fact_scans = 1
    assert sql.count("FROM request_facts") == expected_fact_scans
    assert "request_insight_hourly_v2_effective" not in sql
    assert f"FROM {ROLLUP_BASE_TABLE} AS b PREWHERE " in sql
    assert f"FROM {ROLLUP_REPAIR_TABLE} FINAL PREWHERE " in sql
    assert f"FROM {ROLLUP_REPAIR_MARKER_TABLE} PREWHERE " in sql
    assert f"FROM {ROLLUP_REPAIR_MARKER_TABLE} FINAL" not in sql
    assert f"shape = '{shape}'" in sql
    # Every table scan applies the same publication fence, so a rollup row is visible exactly when its batch is.
    # Base keeps the full fence while v2_repair scopes it to batch_id IN latest_markers instead of hoisting unscoped.
    fence = " AND ".join(visible_fact_clauses("request"))
    pk_scope, batch_fence = split_visible_fact_clauses("request")
    non_pk_fence = " AND ".join(c for c in visible_fact_clauses("request") if c != "service_id={service_id:String}")
    scoped_repair_fence = batch_fence.replace(
        "GROUP BY",
        "AND batch_id IN (SELECT batch_id FROM latest_markers) GROUP BY",
        1,
    )
    if insight_id == "error_spikes":
        # Both raw scans split pk_scope into PREWHERE and keep batch_fence in WHERE; base keeps batch_fence, repair scopes it.
        assert sql.count(pk_scope) == expected_fact_scans
        assert sql.count(batch_fence) == expected_fact_scans + 1
        assert sql.count(scoped_repair_fence) == 1
        assert sql.count("publication_state='visible'") == expected_fact_scans + 2
    else:
        assert sql.count(fence) == expected_fact_scans
        assert sql.count(non_pk_fence) == expected_fact_scans + 1
        assert sql.count(scoped_repair_fence) == 1
    assert "event_timestamp < {rollup_start:DateTime64(3)} OR event_timestamp >= {rollup_end:DateTime64(3)}" in sql
    assert sql.count("bucket_start >= {rollup_start:DateTime64(3)} AND bucket_start < {rollup_end:DateTime64(3)}") == 3
    assert sql.count("PREWHERE service_id={service_id:String} AND shape = ") == 2
    rollup_branch = sql.split("UNION ALL", 1)[1]
    assert "custom_fields" not in rollup_branch and "event_timestamp" not in rollup_branch
    assert not re.search(r"\bcount(If)?\(", sql)


@pytest.mark.parametrize(
    ("sample_prob", "fires"),
    [(None, False), (0.5, True)],
)
def test_mixed_rollup_raw_window_rows_apply_sampling_weight_near_threshold(
    sample_prob: float | None, fires: bool
) -> None:
    sql = rollup_base_sql(DETECTIONS["error_spikes"], "error_spikes", ROLLUP_DETECTIONS["error_spikes"])
    raw = sql.split("UNION ALL", 1)[0]
    canonical = "toFloat64OrNull(custom_fields['sample_prob'])"
    assert canonical in raw
    assert f"1.0 / {canonical}" in raw
    observed_rows = 99
    probability = sample_prob or 1.0
    assert (observed_rows / probability >= 100) is fires


def test_every_other_detection_is_rejected_by_every_shape() -> None:
    for insight_id, detection in DETECTIONS.items():
        if insight_id in ROLLUP_DETECTIONS:
            continue
        for shape in ROLLUP_SHAPES:
            assert rollup_problems(detection, shape), (insight_id, shape)
    with pytest.raises(ValueError, match="latency_regression cannot use"):
        rollup_base_sql(DETECTIONS["latency_regression"], "latency_regression", "url_status")


@pytest.mark.parametrize(
    "sql",
    [
        "SELECT url, uniqExact(url) AS u FROM base GROUP BY url",
        "SELECT url, sumIf(is_b, 1) AS b FROM base GROUP BY url",
        "SELECT url, avgIf(status, is_b) AS a FROM base GROUP BY url",
        "SELECT url, count(DISTINCT status) AS c FROM base GROUP BY url",
        "SELECT url, max(status) AS m FROM base GROUP BY url",
    ],
)
def test_rollup_rejects_anything_but_request_counts(sql: str) -> None:
    assert rollup_problems(Detection(("url", "status"), sql), "url_status")


def test_rollup_rejects_fields_outside_the_shape() -> None:
    problems = rollup_problems(Detection(("url", "cache"), "SELECT url, count() FROM base GROUP BY url"), "url_status")
    assert problems == ["fields ['cache'] are not in shape url_status"]


def _hour(base: datetime, offset: int) -> int:
    return int((base + timedelta(hours=offset)).timestamp())


def test_covered_span_takes_the_longest_matching_run_of_whole_baseline_hours() -> None:
    day = datetime(2026, 11, 5, tzinfo=UTC)
    baseline_start, window_start = day.replace(hour=10, minute=17), day.replace(hour=16, minute=23)
    raw = {_hour(day, h): (10 + h, 1000 + h) for h in range(10, 17)}
    rollup = {hour: totals for hour, totals in raw.items() if hour != _hour(day, 12)}
    assert covered_span(baseline_start, window_start, raw, raw) == (day.replace(hour=11), day.replace(hour=16))
    assert covered_span(baseline_start, window_start, raw, rollup) == (day.replace(hour=13), day.replace(hour=16))
    same_count_other_batch = {**raw, _hour(day, 14): (24, 1)}
    assert covered_span(baseline_start, window_start, raw, same_count_other_batch) == (
        day.replace(hour=11),
        day.replace(hour=14),
    )
    sparse = {_hour(day, 13): (5, 7)}
    assert covered_span(baseline_start, window_start, sparse, sparse) == (day.replace(hour=11), day.replace(hour=16))
    assert covered_span(baseline_start, window_start, {}, {}) is None
    assert covered_span(baseline_start, baseline_start + timedelta(minutes=30), raw, raw) is None


def test_hour_totals_accepts_quoted_64_bit_integers() -> None:
    assert hour_totals([("1700000000", "3", "18446744073709551615")]) == {1700000000: (3, 18446744073709551615)}


_HOUR = datetime(2026, 11, 5, 9, tzinfo=UTC)
_A, _B, _C, _D = (str(uuid.UUID(int=i)) for i in range(1, 5))


class _BackfillClient:
    def __init__(self, raw: dict[datetime, dict[str, int]], rolled: dict[datetime, dict[str, dict[str, int]]]) -> None:
        self.raw, self.rolled = raw, rolled
        self.calls: list[str] = []
        self.call_params: list[dict] = []
        self.writes: list[tuple[str, dict]] = []
        self.write_settings: list[dict[str, str] | None] = []
        self.pending_repairs: dict[tuple[datetime, str, int], dict[str, int]] = {}
        self.dirty_at: dict[datetime, int] = {}
        self.built_at: dict[datetime, int] = {}
        self.checksummed_hours: set[datetime] = set()
        self.on_dirty_read: Callable[[int], None] | None = None
        self._dirty_reads = 0

    def execute(
        self,
        sql: str,
        params: dict | None = None,
        *,
        settings: dict[str, str] | None = None,
    ) -> list[dict]:
        params = params or {}
        self.calls.append(sql)
        self.call_params.append(dict(params))
        assert params["service_id"] == "svc-1" and "svc-1" not in sql
        if "FROM request_aggregates_1h_v2_dirty" in sql:
            self._dirty_reads += 1
            if self.on_dirty_read is not None:
                self.on_dirty_read(self._dirty_reads)
            if "dirty_start" in params:
                start, end = params["dirty_start"], params["dirty_end"]
                return [
                    {"hour": hour.isoformat(), "dirty_at": value}
                    for hour, value in self.dirty_at.items()
                    if start <= hour < end
                ]
            hour = params["h_start"]
            return [{"dirty_at": self.dirty_at.get(hour, 0)}]
        if "range_start" in params or "range_start_0" in params:
            if "range_start" in params:
                intervals = [(params["range_start"], params["range_end"])]
            else:
                intervals = []
                idx = 0
                while f"range_start_{idx}" in params:
                    intervals.append((params[f"range_start_{idx}"], params[f"range_end_{idx}"]))
                    idx += 1
            if "FROM request_facts" in sql:
                include_checksum = "sipHash64" in sql
                return [
                    {
                        "hour": hour.isoformat(),
                        "batch_id": batch_id,
                        "row_count": str(count),
                        **({"source_checksum": f"rows:{count}"} if include_checksum else {}),
                    }
                    for hour, batches in self.raw.items()
                    if any(start <= hour < end for start, end in intervals)
                    for batch_id, count in batches.items()
                ]
            start, end = intervals[0]
            return [
                {
                    "hour": hour.isoformat(),
                    "batch_id": batch_id,
                    "shape": shape,
                    "row_count": count,
                    "source_checksum": f"rows:{max(shapes.values())}" if hour in self.checksummed_hours else "",
                    "built_at": self.built_at.get(hour, 0),
                }
                for hour, batches in self.rolled.items()
                if start <= hour < end
                for batch_id, shapes in batches.items()
                for shape, count in shapes.items()
            ]
        assert params["hour_end"] - params["hour_start"] == timedelta(hours=1)
        batch_ids = [
            str(params[key])
            for key in sorted(
                (k for k in params if k == "batch_id" or k.startswith("batch_id_")),
                key=lambda k: -1 if k == "batch_id" else int(k.removeprefix("batch_id_")),
            )
        ]
        if sql.startswith("INSERT"):
            self.writes.append((sql, params))
            self.write_settings.append(settings)
            hour = params["hour_start"]
            generation = int(params["repair_generation"])
            if "repair_marker" in sql:
                for batch_id in batch_ids:
                    replacement = self.pending_repairs.get((hour, batch_id, generation))
                    if replacement is None:
                        self.rolled.setdefault(hour, {}).pop(batch_id, None)
                    else:
                        self.rolled.setdefault(hour, {})[batch_id] = replacement
            else:
                for batch_id in batch_ids:
                    count = self.raw.get(hour, {}).get(batch_id, 0)
                    self.pending_repairs[(hour, batch_id, generation)] = _full(count)
            return []
        hour = params["hour_start"]
        if "FROM request_facts" in sql:
            targets = set(batch_ids)
            id_key = "batch_id_str" if "AS batch_id_str" in sql else "batch_id"
            return [
                {id_key: b, "row_count": str(n), "source_checksum": f"rows:{n}"}
                for b, n in self.raw.get(hour, {}).items()
                if not targets or b in targets
            ]
        assert "FROM request_insight_hourly_v2" in sql and "request_insight_hourly_v2_effective" not in sql
        return [
            {"batch_id": b, "shape": shape, "row_count": n}
            for b, shapes in self.rolled.get(hour, {}).items()
            for shape, n in shapes.items()
        ]


def _full(count: int) -> dict[str, int]:
    return dict.fromkeys(ROLLUP_SHAPES, count)


def _backfill_client() -> _BackfillClient:
    older = _HOUR - timedelta(hours=1)
    return _BackfillClient(
        raw={_HOUR: {_A: 5, _B: 7, _C: 2}, older: {_A: 3}},
        rolled={
            _HOUR: {_A: _full(5), _B: {**_full(7), "geo": 6}, _D: _full(4)},
            older: {_A: _full(3)},
        },
    )


def _run_backfill(client: _BackfillClient, **kwargs: Any) -> tuple[list[rollup_backfill.HourPlan], list[str]]:
    lines: list[str] = []
    kwargs = {"days": 1, "now": _HOUR + timedelta(hours=2, minutes=40), **kwargs}
    if kwargs.get("apply"):
        kwargs["repair_generation_factory"] = lambda: 1
    plans = rollup_backfill.run(client, "svc-1", emit=lines.append, **kwargs)
    return plans, lines


def test_backfill_dry_run_classifies_batches_and_writes_nothing() -> None:
    client = _backfill_client()
    plans, lines = _run_backfill(client, apply=False)
    plan = plans[0]
    assert plan.hour == _HOUR and len(plans) == 22
    assert (plan.ok, plan.mismatched, plan.missing, plan.orphan) == ([_A], [_B], [_C], [_D])
    assert plans[1].ok == [_A] and not plans[1].to_insert and not plans[1].to_delete
    assert client.writes == []
    assert lines[0] == "2026-11-05T09:00Z rows=14 ok=1 missing=1 mismatched=1 orphan=1"
    assert lines[-1] == "would rewrite 1 hour(s) (dry run; add --apply)"


def test_backfill_replaces_repaired_batch_when_source_checksum_changes_without_count_change() -> None:
    raw = [{"batch_id": _A, "row_count": 5, "source_checksum": "new"}]
    rolled = [{"batch_id": _A, "shape": shape, "row_count": 5, "source_checksum": "old"} for shape in ROLLUP_SHAPES]
    plan = rollup_backfill._plan_from_rows(_HOUR, raw, rolled)
    assert plan.mismatched == [_A]
    assert plan.ok == []


def test_backfill_apply_replaces_only_batches_that_disagree_in_bounded_statements() -> None:
    client = _backfill_client()
    _run_backfill(client, apply=True, batch_size=1)
    statements = [sql for sql, _ in client.writes]
    assert len(statements) == 5
    assert sum("request_insight_hourly_v2_repair_marker" in sql for sql in statements) == 3
    repairs = [sql for sql in statements if "request_insight_hourly_v2_repair (" in sql]
    assert len(repairs) == 2
    assert all("batch_id = toUUID({batch_id:String})" in sql for sql in repairs)
    assert all("event_timestamp >= {hour_start:DateTime64(3)}" in sql for sql in repairs)
    assert all(params["hour_start"] == _HOUR for _, params in client.writes)


def test_source_checksum_sql_uses_direct_siphash64_versioned() -> None:
    sql = rollup_backfill._source_checksum_sql()
    assert "sipHash64(" in sql
    assert "cityHash64" not in sql
    assert "toString(tuple(" not in sql
    assert sql.startswith("concat('v2:',")


def test_apply_hour_chunks_batches_and_sets_built_at_only_on_final_chunk() -> None:
    batch_ids = [str(uuid.UUID(int=i)) for i in range(1, 6)]
    client = _BackfillClient(raw={_HOUR: dict.fromkeys(batch_ids, 3)}, rolled={})
    client.dirty_at[_HOUR] = 5000
    fixed_now = datetime.fromtimestamp(4.0, tz=UTC)
    plan = rollup_backfill.HourPlan(
        hour=_HOUR,
        missing=batch_ids,
        source_checksums={bid: f"v2:3:{idx}:1" for idx, bid in enumerate(batch_ids, start=1)},
    )
    rollup_backfill.apply_hour(client, "svc-1", plan, batch_size=2, repair_generation=9, now=fixed_now)
    repairs = [(sql, params) for sql, params in client.writes if "request_insight_hourly_v2_repair (" in sql]
    markers = [(sql, params) for sql, params in client.writes if "request_insight_hourly_v2_repair_marker" in sql]
    assert len(repairs) == 3
    assert len(markers) == 3
    assert "batch_id IN (" in repairs[0][0]
    assert "batch_id IN (" in repairs[1][0]
    assert "batch_id = toUUID({batch_id:String})" in repairs[2][0]
    assert markers[0][1]["built_at"] == 0
    assert markers[1][1]["built_at"] == 0
    # max(now_ms=4000, initial_dirty_at + 1=5001) == 5001
    assert markers[2][1]["built_at"] == 5001


def test_apply_hour_leaves_built_at_zero_when_dirty_at_advances_during_repair() -> None:
    batch_ids = [str(uuid.UUID(int=1)), str(uuid.UUID(int=2))]
    client = _BackfillClient(raw={_HOUR: dict.fromkeys(batch_ids, 4)}, rolled={})
    client.dirty_at[_HOUR] = 1000

    def bump_dirty(call_num: int) -> None:
        if call_num == 2:
            client.dirty_at[_HOUR] = 2000

    client.on_dirty_read = bump_dirty
    plan = rollup_backfill.HourPlan(
        hour=_HOUR,
        missing=batch_ids,
        source_checksums={bid: f"v2:4:{idx}:1" for idx, bid in enumerate(batch_ids, start=1)},
    )
    rollup_backfill.apply_hour(
        client,
        "svc-1",
        plan,
        batch_size=10,
        repair_generation=3,
        now=datetime.fromtimestamp(5.0, tz=UTC),
    )
    markers = [params for sql, params in client.writes if "request_insight_hourly_v2_repair_marker" in sql]
    assert len(markers) == 1
    assert markers[0]["built_at"] == 0


def test_seal_recent_hours_batches_source_checksum_verification() -> None:
    batch_ids = [str(uuid.UUID(int=i)) for i in range(1, 5)]
    client = _BackfillClient(raw={_HOUR: dict.fromkeys(batch_ids, 2)}, rolled={})
    report = rollup_backfill.seal_recent_hours(
        client,
        "svc-1",
        days=1,
        skip_recent_hours=2,
        batch_size=10,
        max_hours=24,
        now=_HOUR + timedelta(hours=2, minutes=40),
        repair_generation_factory=lambda: 7,
    )
    assert report.rewritten == 1
    verify_reads = [
        sql
        for sql in client.calls
        if sql.startswith("SELECT ") and "FROM request_facts" in sql and "batch_id IN (" in sql
    ]
    assert len(verify_reads) == 2
    assert len(client.writes) == 2


def _covered_hours(params: dict[str, Any]) -> set[datetime]:
    if "range_start" in params:
        intervals = [(params["range_start"], params["range_end"])]
    else:
        intervals = []
        idx = 0
        while f"range_start_{idx}" in params:
            intervals.append((params[f"range_start_{idx}"], params[f"range_end_{idx}"]))
            idx += 1
    covered: set[datetime] = set()
    for start, end in intervals:
        cur = start
        while cur < end:
            covered.add(cur)
            cur += timedelta(hours=1)
    return covered


def _stage_hours(client: _BackfillClient) -> tuple[set[datetime], set[datetime]]:
    count_only: set[datetime] = set()
    checksummed: set[datetime] = set()
    for sql, params in zip(client.calls, client.call_params, strict=True):
        if "FROM request_facts" not in sql:
            continue
        (checksummed if "sipHash64" in sql else count_only).update(_covered_hours(params))
    return count_only, checksummed


def test_plan_hours_clean_fast_path_skips_siphash64_only_when_clean() -> None:
    clean_h = _HOUR
    dirty_h = _HOUR - timedelta(hours=1)
    unmarked_h = _HOUR - timedelta(hours=2)
    mismatch_h = _HOUR - timedelta(hours=3)
    missing_h = _HOUR - timedelta(hours=4)
    orphan_h = _HOUR - timedelta(hours=5)

    client = _BackfillClient(
        raw={
            clean_h: {_A: 5},
            dirty_h: {_A: 5},
            unmarked_h: {_A: 5},
            mismatch_h: {_A: 5},
            missing_h: {_A: 5, _B: 2},
            orphan_h: {_A: 5},
        },
        rolled={
            clean_h: {_A: _full(5)},
            dirty_h: {_A: _full(5)},
            unmarked_h: {_A: _full(5)},
            mismatch_h: {_A: {**_full(5), "geo": 4}},
            missing_h: {_A: _full(5)},
            orphan_h: {_A: _full(5), _D: _full(1)},
        },
    )
    client.built_at = {clean_h: 5000, dirty_h: 5000, mismatch_h: 5000, missing_h: 5000, orphan_h: 5000}
    client.dirty_at = {clean_h: 4999, dirty_h: 5000, mismatch_h: 100, missing_h: 100, orphan_h: 100}

    hours = [clean_h, dirty_h, unmarked_h, mismatch_h, missing_h, orphan_h]
    client.checksummed_hours = set(hours)
    plans = {p.hour: p for p in rollup_backfill.plan_hours(client, "svc-1", hours)}

    stage1_hours, stage2_hours = _stage_hours(client)
    assert stage1_hours == {clean_h, mismatch_h, missing_h, orphan_h}
    assert stage2_hours == {dirty_h, unmarked_h, mismatch_h, missing_h, orphan_h}
    assert plans[clean_h].ok == [_A] and not plans[clean_h].to_insert and not plans[clean_h].to_delete
    assert plans[mismatch_h].mismatched == [_A]
    assert plans[missing_h].missing == [_B]
    assert plans[orphan_h].orphan == [_D]
    assert plans[dirty_h].ok == [_A]
    assert plans[unmarked_h].ok == [_A]


def test_plan_hours_without_a_stored_checksum_needs_only_row_counts() -> None:
    match_h, dirty_h, mismatch_h, missing_h, orphan_h, unrolled_h, empty_h = (
        _HOUR - timedelta(hours=offset) for offset in range(7)
    )
    hours = [match_h, dirty_h, mismatch_h, missing_h, orphan_h, unrolled_h, empty_h]
    raw = {hour: {_A: 5} for hour in hours if hour != empty_h}
    raw[missing_h] = {_A: 5, _B: 2}
    client = _BackfillClient(
        raw=raw,
        rolled={
            match_h: {_A: _full(5)},
            dirty_h: {_A: _full(5)},
            mismatch_h: {_A: {**_full(5), "geo": 4}},
            missing_h: {_A: _full(5)},
            orphan_h: {_A: _full(5), _D: _full(1)},
        },
    )
    client.dirty_at = {dirty_h: 5000}

    plans = {p.hour: p for p in rollup_backfill.plan_hours(client, "svc-1", hours, chunk_hours=1)}

    count_only, checksummed = _stage_hours(client)
    assert count_only == {match_h, dirty_h, mismatch_h, missing_h, orphan_h}
    assert checksummed == {mismatch_h, missing_h, orphan_h, unrolled_h, empty_h}
    for hour in (match_h, dirty_h):
        assert plans[hour].ok == [_A] and plans[hour].raw_rows == 5
        assert not plans[hour].to_insert and not plans[hour].to_delete
    assert plans[mismatch_h].mismatched == [_A]
    assert plans[missing_h].missing == [_B]
    assert plans[orphan_h].orphan == [_D]
    assert plans[unrolled_h].missing == [_A]
    assert plans[empty_h] == rollup_backfill.HourPlan(hour=empty_h)


def test_plan_hours_dirty_hour_with_one_stored_checksum_is_still_hashed() -> None:
    client = _BackfillClient(raw={_HOUR: {_A: 5, _B: 7}}, rolled={_HOUR: {_A: _full(5), _B: _full(7)}})
    read = client.execute

    def execute(sql: str, params: dict | None = None, *, settings: dict[str, str] | None = None) -> list[dict]:
        rows = read(sql, params, settings=settings)
        for row in rows:
            if row.get("shape") and row["batch_id"] == _B:
                row["source_checksum"] = "rows:changed"
        return rows

    client.execute = execute  # type: ignore[method-assign]
    [plan] = rollup_backfill.plan_hours(client, "svc-1", [_HOUR])
    assert plan.ok == [_A] and plan.mismatched == [_B]
    assert _stage_hours(client) == (set(), {_HOUR})


def test_plan_hours_all_clean_skips_siphash64_completely() -> None:
    h1, h2 = _HOUR, _HOUR - timedelta(hours=1)
    client = _BackfillClient(
        raw={h1: {_A: 5}, h2: {_B: 8}},
        rolled={h1: {_A: _full(5)}, h2: {_B: _full(8)}},
    )
    client.built_at = {h1: 9000, h2: 9000}
    client.dirty_at = {h1: 8999}
    plans = rollup_backfill.plan_hours(client, "svc-1", [h1, h2])
    assert [p.ok for p in plans] == [[_A], [_B]]
    assert not any("sipHash64" in sql for sql in client.calls)


def test_plan_hours_non_contiguous_chunk_uses_exact_hour_ranges() -> None:
    h0 = _HOUR
    h1 = _HOUR + timedelta(hours=10)
    client = _BackfillClient(raw={h0: {_A: 2}, h1: {_B: 3}}, rolled={h0: {_A: _full(2)}, h1: {_B: _full(3)}})
    plans = rollup_backfill.plan_hours(client, "svc-1", [h0, h1], chunk_hours=4)
    assert [p.hour for p in plans] == [h0, h1]
    eff_sql = next(sql for sql in client.calls if "WITH latest_markers AS (" in sql)
    assert "range_start_0" in eff_sql and "range_start_1" in eff_sql
    assert "{range_start:DateTime64(3)}" not in eff_sql
    assert eff_sql.count("range_start_0") == 3
    assert eff_sql.count("range_start_1") == 3


def test_plan_hours_chunks_46h_and_repair_insert_sets_max_execution_time() -> None:
    client_46 = _BackfillClient(raw={_HOUR: {_A: 5}}, rolled={_HOUR: {_A: _full(5)}})
    hours_46 = rollup_backfill.hours_to_check(_HOUR + timedelta(hours=2, minutes=40), days=2, skip_recent_hours=2)
    assert len(hours_46) == 46
    plans_46 = rollup_backfill.plan_hours(client_46, "svc-1", hours_46)
    assert [p.hour for p in plans_46] == hours_46
    range_reads_46 = [sql for sql in client_46.calls if "range_start" in sql or "GROUP BY hour, batch_id" in sql]
    # 12 chunks × 2 aggregate reads, plus the count-only read that settles the one rolled-up hour.
    assert len(range_reads_46) == 25

    client_22 = _BackfillClient(raw={_HOUR: {_A: 5}}, rolled={_HOUR: {_A: _full(5)}})
    hours_22 = rollup_backfill.hours_to_check(_HOUR + timedelta(hours=2, minutes=40), days=1, skip_recent_hours=2)
    assert len(hours_22) == 22
    rollup_backfill.plan_hours(client_22, "svc-1", hours_22)
    range_reads_22 = [sql for sql in client_22.calls if "range_start" in sql or "GROUP BY hour, batch_id" in sql]
    assert len(range_reads_22) == 13

    with pytest.raises(ValueError, match="chunk_hours"):
        rollup_backfill.plan_hours(client_22, "svc-1", hours_22, chunk_hours=0)

    repair_client = _BackfillClient(raw={_HOUR: {_A: 3}}, rolled={})
    plan = rollup_backfill.HourPlan(hour=_HOUR, missing=[_A], source_checksums={_A: "v2:3:1:1"})
    rollup_backfill.apply_hour(repair_client, "svc-1", plan, batch_size=10, repair_generation=5)
    assert len(repair_client.writes) == 2
    repair_settings, marker_settings = repair_client.write_settings
    assert repair_settings is not None
    assert repair_settings["max_execution_time"] == "120"
    assert "insert_deduplication_token" in repair_settings
    assert marker_settings is not None
    assert "max_execution_time" not in marker_settings
    assert "insert_deduplication_token" in marker_settings


def test_plan_and_checksum_queries_set_max_execution_time_when_supported() -> None:
    seen: list[tuple[str, dict[str, str] | None]] = []

    class _SettingsClient:
        def execute(
            self, sql: str, params: dict | None = None, *, settings: dict[str, str] | None = None
        ) -> list[dict]:
            del params
            seen.append((sql, settings))
            if "AS built_at" in sql:
                return [
                    {"hour": _HOUR.isoformat(), "batch_id": _A, "shape": s, "row_count": 1, "built_at": 5}
                    for s in ROLLUP_SHAPES
                ]
            if "FROM request_aggregates_1h_v2_dirty" in sql:
                return [{"hour": _HOUR.isoformat(), "dirty_at": 1}]
            return []

    c = _SettingsClient()
    rollup_backfill.plan_hour(c, "svc-1", _HOUR)
    rollup_backfill.plan_hours(c, "svc-1", [_HOUR])
    rollup_backfill.source_batch_checksum(c, "svc-1", _HOUR, _A)
    rollup_backfill.source_batch_checksums(c, "svc-1", _HOUR, [_A, "00000000-0000-0000-0000-000000000002"])
    plan_queries = [(sql, st) for sql, st in seen if "FROM request_aggregates_1h_v2_dirty" not in sql]
    assert len(plan_queries) == 7
    assert all(st == {"max_execution_time": "120"} for _, st in plan_queries)


def test_effective_rollup_query_avoids_effective_view_and_matches_chdb_semantics() -> None:
    chunk_sql = rollup_backfill._effective_rollup_query_sql(
        "range_start", "range_end", include_hour=True, include_built_at=True
    )
    hour_sql = rollup_backfill._effective_rollup_query_sql(
        "hour_start", "hour_end", include_hour=False, include_built_at=False
    )
    shapes_sql = ", ".join(f"'{shape}'" for shape in ROLLUP_SHAPES)
    for sql, start_p, end_p in (
        (chunk_sql, "range_start", "range_end"),
        (hour_sql, "hour_start", "hour_end"),
    ):
        assert "request_insight_hourly_v2_effective" not in sql
        assert sql.count("WITH latest_markers AS (") == 1
        assert sql.count("request_insight_hourly_v2_repair_marker") == 1
        assert "request_insight_hourly_v2_repair_marker FINAL" not in sql
        assert (
            "PREWHERE service_id={service_id:String} "
            f"AND bucket_start >= {{{start_p}:DateTime64(3)}} "
            f"AND bucket_start < {{{end_p}:DateTime64(3)}}" in sql
        )
        assert (
            f"FROM {ROLLUP_BASE_TABLE} AS b "
            f"PREWHERE b.service_id={{service_id:String}} AND b.shape IN ({shapes_sql}) "
            f"AND b.bucket_start >= {{{start_p}:DateTime64(3)}} "
            f"AND b.bucket_start < {{{end_p}:DateTime64(3)}} "
            "WHERE (b.bucket_start, b.batch_id) NOT IN (" in sql
        )
        assert (
            f"FROM {ROLLUP_REPAIR_TABLE} FINAL "
            f"PREWHERE service_id={{service_id:String}} AND shape IN ({shapes_sql}) "
            f"AND bucket_start >= {{{start_p}:DateTime64(3)}} "
            f"AND bucket_start < {{{end_p}:DateTime64(3)}} "
            "AND (bucket_start, batch_id) IN ("
            "SELECT bucket_start, batch_id FROM latest_markers"
            ") "
            "GROUP BY bucket_start, batch_id, shape, repair_generation" in sql
        )
        assert "argMax(source_checksum, repair_generation) AS source_checksum" in sql
    assert "argMax(built_at, repair_generation) AS built_at" in chunk_sql
    assert "built_at" not in hour_sql

    script = r"""
import json
from datetime import UTC, datetime, timedelta
from uuid import UUID

import chdb

from backend.high_scale.insights import rollup_backfill
from tests.high_scale.conftest import clickhouse_single_node_ddl

session = chdb.session.Session()
session.query("CREATE DATABASE IF NOT EXISTS fla_r64_eff")
session.query("USE fla_r64_eff")
for stmt in clickhouse_single_node_ddl():
    session.query(stmt)
for _alter in (
    "ALTER TABLE request_aggregates ADD COLUMN IF NOT EXISTS w_request_count Float64 DEFAULT 0",
    "ALTER TABLE request_aggregates_v2 ADD COLUMN IF NOT EXISTS w_request_count Float64 DEFAULT 0",
    "ALTER TABLE request_aggregates_1h_v2 ADD COLUMN IF NOT EXISTS w_request_count Float64 DEFAULT 0",
    "ALTER TABLE request_aggregates_1h_v2_marker ADD COLUMN IF NOT EXISTS source_w_requests Float64 DEFAULT 0",
):
    session.query(_alter)

b_base = str(UUID(int=1))
b_rep = str(UUID(int=2))
b_gen0 = str(UUID(int=3))
b_orphan = str(UUID(int=4))

session.query(
    "INSERT INTO request_insight_hourly_v2 "
    "(service_id, bucket_start, shape, batch_id, publication_state, url, country, request_count, row_count) VALUES "
    f"('svc-1', '2026-11-05 09:00:00', 'url_status', '{b_base}', 'visible', '/', 'US', 5.0, 5), "
    f"('svc-1', '2026-11-05 09:00:00', 'url_status', '{b_rep}', 'visible', '/', 'US', 10.0, 10), "
    f"('svc-1', '2026-11-05 09:00:00', 'url_status', '{b_gen0}', 'visible', '/', 'US', 3.0, 3), "
    f"('svc-1', '2026-11-05 09:00:00', 'url_status', '{b_orphan}', 'visible', '/', 'US', 4.0, 4), "
    f"('svc-1', '2026-11-05 09:00:00', 'legacy_unused_shape', '{b_base}', 'visible', '/', 'US', 77.0, 77), "
    f"('svc-1', '2026-11-05 08:00:00', 'url_status', '{b_base}', 'visible', '/', 'US', 99.0, 99), "
    f"('svc-other', '2026-11-05 09:00:00', 'url_status', '{b_base}', 'visible', '/', 'US', 88.0, 88)"
)
session.query(
    "INSERT INTO request_insight_hourly_v2_repair "
    "(service_id, bucket_start, shape, batch_id, publication_state, url, country, request_count, row_count, repair_generation, source_checksum) VALUES "
    f"('svc-1', '2026-11-05 09:00:00', 'url_status', '{b_rep}', 'visible', '/', 'US', 99.0, 99, 1, 'v2:stale'), "
    f"('svc-1', '2026-11-05 09:00:00', 'url_status', '{b_rep}', 'visible', '/', 'US', 7.0, 7, 2, 'v2:new'), "
    f"('svc-1', '2026-11-05 09:00:00', 'url_status', '{b_rep}', 'visible', '/', 'US', 7.0, 7, 2, 'v2:new'), "
    f"('svc-1', '2026-11-05 09:00:00', 'url_status', '{b_gen0}', 'visible', '/', 'US', 6.0, 6, 0, 'v2:g0'), "
    f"('svc-1', '2026-11-05 09:00:00', 'url_status', '{b_gen0}', 'visible', '/', 'US', 6.0, 6, 0, 'v2:g0')"
)
session.query(
    "INSERT INTO request_insight_hourly_v2_repair_marker "
    "(service_id, bucket_start, batch_id, repair_generation, source_checksum, built_at) VALUES "
    f"('svc-1', '2026-11-05 09:00:00', '{b_rep}', 1, 'v2:stale', 100), "
    f"('svc-1', '2026-11-05 09:00:00', '{b_rep}', 2, 'v2:new', 5000), "
    f"('svc-1', '2026-11-05 09:00:00', '{b_gen0}', 0, 'v2:g0', 0), "
    f"('svc-1', '2026-11-05 09:00:00', '{b_orphan}', 3, 'absent', 0), "
    f"('svc-1', '2026-11-05 08:00:00', '{b_base}', 9, 'v2:out', 9999), "
    f"('svc-other', '2026-11-05 09:00:00', '{b_base}', 9, 'v2:other', 9999)"
)

def _bind(sql: str, start_p: str, end_p: str) -> str:
    return (
        sql.replace("{service_id:String}", "'svc-1'")
        .replace(f"{{{start_p}:DateTime64(3)}}", "toDateTime64('2026-11-05 09:00:00', 3, 'UTC')")
        .replace(f"{{{end_p}:DateTime64(3)}}", "toDateTime64('2026-11-05 10:00:00', 3, 'UTC')")
    )

def _norm(rows: list[dict], *, with_built_at: bool) -> list[tuple]:
    return sorted(
        (
            str(r["batch_id"]),
            str(r["shape"]),
            int(str(r["row_count"])),
            str(r.get("source_checksum") or ""),
            *( [int(str(r.get("built_at") or 0))] if with_built_at else [] ),
        )
        for r in rows
    )

old_chunk_sql = _bind(
    "SELECT r.bucket_start AS hour, toString(r.batch_id) AS batch_id, r.shape, "
    "sum(r.row_count) AS row_count, any(m.source_checksum) AS source_checksum, "
    "max(ifNull(m.built_at, 0)) AS built_at "
    "FROM request_insight_hourly_v2_effective AS r "
    "LEFT JOIN (SELECT service_id, bucket_start, batch_id, source_checksum, built_at "
    "FROM request_insight_hourly_v2_repair_marker FINAL) AS m "
    "ON r.service_id=m.service_id AND r.bucket_start=m.bucket_start AND r.batch_id=m.batch_id "
    "WHERE r.service_id={service_id:String} "
    "AND r.shape IN (" + ", ".join(f"'{s}'" for s in rollup_backfill.ROLLUP_SHAPES) + ") "
    "AND r.bucket_start >= {range_start:DateTime64(3)} AND r.bucket_start < {range_end:DateTime64(3)} "
    "GROUP BY hour, batch_id, shape",
    "range_start",
    "range_end",
)
new_chunk_sql = _bind(
    rollup_backfill._effective_rollup_query_sql("range_start", "range_end", include_hour=True, include_built_at=True),
    "range_start",
    "range_end",
)
new_hour_sql = _bind(
    rollup_backfill._effective_rollup_query_sql("hour_start", "hour_end", include_hour=False, include_built_at=False),
    "hour_start",
    "hour_end",
)

def _run(sql: str, analyzer: int) -> list[dict]:
    res = session.query(f"{sql} SETTINGS enable_analyzer = {analyzer}", "JSONEachRow")
    return [json.loads(line) for line in str(res).splitlines() if line.strip()]

expected_chunk = _norm(_run(old_chunk_sql, 1), with_built_at=True)
assert expected_chunk == [
    (b_base, "url_status", 5, "", 0),
    (b_rep, "url_status", 7, "v2:new", 5000),
    (b_gen0, "url_status", 6, "v2:g0", 0),
], expected_chunk
expected_hour = [row[:4] for row in expected_chunk]
for analyzer in (0, 1):
    assert _norm(_run(new_chunk_sql, analyzer), with_built_at=True) == expected_chunk, analyzer
    assert _norm(_run(new_hour_sql, analyzer), with_built_at=False) == expected_hour, analyzer
explain_txt = str(session.query(f"EXPLAIN indexes=1 {new_chunk_sql} SETTINGS enable_analyzer = 1", "TabSeparated"))
assert explain_txt.lower().count("(shape in 8-element set)") == 2, explain_txt
prewhere_lines = [line for line in explain_txt.splitlines() if "Prewhere filter column:" in line]
assert len(prewhere_lines) == 3, explain_txt
assert all("not in" not in line.lower() for line in prewhere_lines), explain_txt
assert any("Filter column:" in line and "not in" in line.lower() for line in explain_txt.splitlines()), explain_txt
assert any(
    "tuple(bucket_start, batch_id)" in line.lower() and "prewhere filter column:" in line.lower()
    for line in explain_txt.splitlines()
), explain_txt

# Empty latest_markers: returns base rows only, excludes unmarked repair rows, and matches old SQL.
session.query("TRUNCATE TABLE request_insight_hourly_v2_repair_marker")
expected_empty = _norm(_run(old_chunk_sql, 1), with_built_at=True)
assert expected_empty == [
    (b_base, "url_status", 5, "", 0),
    (b_rep, "url_status", 10, "", 0),
    (b_gen0, "url_status", 3, "", 0),
    (b_orphan, "url_status", 4, "", 0),
], expected_empty
expected_empty_hour = [row[:4] for row in expected_empty]
for analyzer in (0, 1):
    assert _norm(_run(new_chunk_sql, analyzer), with_built_at=True) == expected_empty, analyzer
    assert _norm(_run(new_hour_sql, analyzer), with_built_at=False) == expected_empty_hour, analyzer
print("CHDB_R64_EFFECTIVE_PARITY_OK")
"""
    _run_chdb_script(script, marker="CHDB_R64_EFFECTIVE_PARITY_OK")


def test_migration_repair_hours_chunks_1h_and_batches_source_checksums() -> None:
    from backend.high_scale.insights.rollup_migration import (
        MIGRATION_ID,
        MigrationConfig,
        MigrationLease,
        MigrationState,
        RollupMigrationWorker,
        SettledWatermark,
        _LeaseGuard,
    )

    now = datetime(2026, 12, 1, 12, tzinfo=UTC)
    hours = [now - timedelta(hours=offset) for offset in range(12, 2, -1)]
    target_hour = hours[0]
    raw = {target_hour: {_A: 5, _B: 7, _C: 2}}
    client = _BackfillClient(raw=raw, rolled={})

    class _MinimalStore:
        def __init__(self) -> None:
            self.gen = 0
            self.wm = SettledWatermark("svc-1", "request", now, 1)

        def claim(self, *_a: Any, **_kw: Any) -> None:
            return None

        def renew(self, lease: MigrationLease, **_kw: Any) -> MigrationLease:
            return lease

        def save(self, *_a: Any, **_kw: Any) -> None:
            return None

        def fail(self, *_a: Any, **_kw: Any) -> None:
            return None

        def status(self, *_a: Any, **_kw: Any) -> None:
            return None

        def configured_membership(self, *_a: Any, **_kw: Any) -> None:
            return None

        def next_repair_generation(self) -> int:
            self.gen += 1
            return self.gen

        def settled_watermark(self, *_a: Any, **_kw: Any) -> SettledWatermark:
            return self.wm

    store = _MinimalStore()
    state = MigrationState(
        service_id="svc-1",
        migration_id=MIGRATION_ID,
        status="running",
        cursor_hour=hours[0],
        audit_hour=hours[0],
        next_run_at=now,
    )
    lease = MigrationLease(state=state, owner="pod-a", generation=1)
    guard = _LeaseGuard(store, lease, lease_seconds=300, clock=lambda: now)
    worker = RollupMigrationWorker(
        client,
        store,
        ["svc-1"],
        owner="pod-a",
        config=MigrationConfig(retention_days=1, immutable_delay_hours=2, max_hours_per_run=24),
        clock=lambda: now,
    )
    changed = worker._repair_hours("svc-1", hours, guard, store.wm)
    assert changed == 1

    # 10 hours chunked into 1h slices + 1 post-repair Stage 1 verification chunk read.
    chunk_spans = [
        (params["range_end"] - params["range_start"]) // timedelta(hours=1)
        for sql, params in zip(client.calls, client.call_params, strict=True)
        if "range_start" in params and "FROM request_insight_hourly_v2" in sql
    ]
    assert chunk_spans == [1] * 11
    last_marker_idx = max(
        i for i, sql in enumerate(client.calls) if "INSERT INTO request_insight_hourly_v2_repair_marker" in sql
    )
    assert all("sipHash64" not in sql for sql in client.calls[last_marker_idx + 1 :])

    # Batched source_batch_checksums uses IN (...) twice (before insert + before marker), never singular batch_id=.
    batched_checksum_reads = [
        sql
        for sql in client.calls
        if sql.startswith("SELECT ") and "FROM request_facts" in sql and "batch_id IN (" in sql
    ]
    singular_checksum_reads = [
        sql for sql in client.calls if "FROM request_facts" in sql and "batch_id=toUUID({batch_id:String})" in sql
    ]
    assert len(batched_checksum_reads) == 2
    assert singular_checksum_reads == []

    # Post-apply verification uses plan_hours Stage 1 fast path without the effective view or sipHash64.
    verify_reads = [
        sql
        for sql, params in zip(
            client.calls[last_marker_idx + 1 :],
            client.call_params[last_marker_idx + 1 :],
            strict=True,
        )
        if "range_start" in params and "FROM request_insight_hourly_v2" in sql
    ]
    assert len(verify_reads) == 1
    assert "request_insight_hourly_v2_effective" not in verify_reads[0]


def test_apply_hour_works_with_real_clickhouse_client_and_extends_http_timeout() -> None:
    observed: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        observed.append(request)
        if "request_aggregates_1h_v2_dirty" in request.content.decode("utf-8", errors="ignore"):
            return httpx.Response(200, json={"data": [{"dirty_at": 0}]})
        return httpx.Response(200, content=b"")

    cfg = ClickHouseConfig(
        host="localhost",
        port=8123,
        database="analytics",
        user="default",
        password="",
        secure=False,
        connect_timeout_s=2,
        query_timeout_s=30,
        pool_timeout_s=1,
    )
    client = ClickHouseClient(cfg, transport=httpx.MockTransport(handler))
    try:
        plan = rollup_backfill.HourPlan(hour=_HOUR, missing=[_A], source_checksums={_A: "v2:3:1:1"})
        rollup_backfill.apply_hour(client, "svc-1", plan, batch_size=10, repair_generation=5)
    finally:
        client.close()

    assert len(observed) == 4
    repair_req = observed[1]
    marker_req = observed[3]
    assert repair_req.url.params["max_execution_time"] == "120"
    assert repair_req.extensions["timeout"] == {"connect": 2, "pool": 1, "read": 125.0, "write": 125.0}
    assert float(marker_req.url.params["max_execution_time"]) == 30.0
    assert marker_req.extensions["timeout"] == {"connect": 2, "pool": 1, "read": 30.0, "write": 30.0}


def test_apply_hour_chdb_multibatch_repair_and_siphash64() -> None:
    script = r"""
import json
from datetime import UTC, datetime, timedelta
from uuid import UUID

import chdb

from backend.core.clickhouse.params import _date_value
from backend.high_scale.insights import rollup_backfill
from tests.high_scale.conftest import clickhouse_single_node_ddl

session = chdb.session.Session()
session.query("CREATE DATABASE IF NOT EXISTS fla_r37_apply")
session.query("USE fla_r37_apply")
for stmt in clickhouse_single_node_ddl():
    session.query(stmt)
for _alter in (
    "ALTER TABLE request_aggregates ADD COLUMN IF NOT EXISTS w_request_count Float64 DEFAULT 0",
    "ALTER TABLE request_aggregates_v2 ADD COLUMN IF NOT EXISTS w_request_count Float64 DEFAULT 0",
    "ALTER TABLE request_aggregates_1h_v2 ADD COLUMN IF NOT EXISTS w_request_count Float64 DEFAULT 0",
    "ALTER TABLE request_aggregates_1h_v2_marker ADD COLUMN IF NOT EXISTS source_w_requests Float64 DEFAULT 0",
):
    session.query(_alter)

hour = datetime.now(UTC).replace(minute=0, second=0, microsecond=0) - timedelta(hours=4)
b1, b2, b3 = (str(UUID(int=i)) for i in (1, 2, 3))
def _ts(minutes: int) -> str:
    return (hour + timedelta(minutes=minutes)).strftime("%Y-%m-%d %H:%M:%S")
session.query(
    "INSERT INTO request_facts "
    "(service_id, event_id, event_timestamp, ingest_timestamp, source_object_key, source_object_version, "
    "line_ordinal, transform_version, batch_id, publication_state, country, client_ip, url, custom_fields, `_cf_status`) VALUES "
    f"('svc-1', '{UUID(int=11)}', '{_ts(5)}', '{_ts(5)}', 'k1', 'v1', 1, 't', '{b1}', 'visible', 'US', '1.1.1.1', '/a', map('status', '200'), '200'), "
    f"('svc-1', '{UUID(int=12)}', '{_ts(6)}', '{_ts(6)}', 'k1', 'v1', 2, 't', '{b1}', 'visible', 'US', '1.1.1.1', '/b', map('status', '404'), '404'), "
    f"('svc-1', '{UUID(int=13)}', '{_ts(15)}', '{_ts(15)}', 'k2', 'v1', 1, 't', '{b2}', 'visible', 'GB', '2.2.2.2', '/c', map('status', '500'), '500'), "
    f"('svc-1', '{UUID(int=14)}', '{_ts(25)}', '{_ts(25)}', 'k3', 'v1', 1, 't', '{b3}', 'visible', 'DE', '3.3.3.3', '/d', map('status', '200'), '200')"
)
session.query(
    "INSERT INTO request_aggregates_1h_v2_dirty (service_id, bucket_start, dirty_at) VALUES "
    f"('svc-1', '{_ts(0)}', 5000)"
)

class _ChdbClient:
    def execute(self, sql, params=None, *, settings=None):
        del settings
        bound = {}
        for k, v in (params or {}).items():
            if isinstance(v, datetime):
                ts = v.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S")
                if f"{{{k}:DateTime64(3)}}" in sql:
                    sql = sql.replace(f"{{{k}:DateTime64(3)}}", f"toDateTime64('{ts}', 3, 'UTC')")
                else:
                    bound[k] = _date_value(v)
            else:
                bound[k] = str(v)
        res = session.query(sql, "JSON", params=bound) if not sql.lstrip().startswith("INSERT") else session.query(sql, params=bound)
        if sql.lstrip().startswith("INSERT"):
            return []
        return json.loads(str(res))["data"]

client = _ChdbClient()
plan = rollup_backfill.plan_hour(client, "svc-1", hour)
assert sorted(plan.missing) == [b1, b2, b3], plan
assert all(cs.startswith("v2:") for cs in plan.source_checksums.values()), plan.source_checksums

rollup_backfill.apply_hour(
    client,
    "svc-1",
    plan,
    batch_size=2,
    repair_generation=1,
    now=datetime.fromtimestamp(4.0, tz=UTC),
)

markers = client.execute(
    "SELECT toString(batch_id) AS batch_id, source_checksum, built_at "
    "FROM request_insight_hourly_v2_repair_marker FINAL ORDER BY batch_id"
)
assert len(markers) == 3, markers
by_batch = {r["batch_id"]: r for r in markers}
assert by_batch[b1]["built_at"] == 0
assert by_batch[b2]["built_at"] == 0
assert by_batch[b3]["built_at"] == 5001
assert {k: v["source_checksum"] for k, v in by_batch.items()} == plan.source_checksums

eff = client.execute(
    "SELECT toString(batch_id) AS batch_id, toUInt64(sum(row_count)) AS rows "
    "FROM request_insight_hourly_v2_effective WHERE shape = 'misc' GROUP BY batch_id ORDER BY batch_id"
)
assert [(r["batch_id"], int(r["rows"])) for r in eff] == [(b1, 2), (b2, 1), (b3, 1)], eff
repaired_cs = client.execute(
    "SELECT toString(batch_id) AS batch_id, any(source_checksum) AS cs "
    "FROM request_insight_hourly_v2_repair FINAL GROUP BY batch_id ORDER BY batch_id"
)
assert {r["batch_id"]: r["cs"] for r in repaired_cs} == plan.source_checksums

verified = rollup_backfill.plan_hour(client, "svc-1", hour)
assert verified.ok == [b1, b2, b3] and not verified.to_insert and not verified.to_delete
print("CHDB_APPLY_HOUR_OK")
"""
    _run_chdb_script(script, marker="CHDB_APPLY_HOUR_OK")


def test_backfill_is_resumable_and_bounded() -> None:
    done = _BackfillClient(raw={_HOUR: {_A: 5}}, rolled={_HOUR: {_A: _full(5)}})
    _run_backfill(done, apply=True)
    assert done.writes == []
    client = _backfill_client()
    _, lines = _run_backfill(client, apply=True, max_hours=0)
    assert client.writes == [] and lines[0].startswith("stopping after 0 rewritten hour(s)")
    for bad in (
        {"days": 31},
        {"batch_size": 0},
        {"batch_size": 501},
        {"skip_recent_hours": 0},
        {"skip_recent_hours": 1},
    ):
        with pytest.raises(ValueError):
            _run_backfill(_backfill_client(), apply=False, **bad)
    with pytest.raises(ValueError, match="service id"):
        rollup_backfill.run(_backfill_client(), "svc'; DROP", apply=False)
    with pytest.raises(ValueError):
        rollup_backfill.apply_hour(client, "svc-1", rollup_backfill.HourPlan(hour=_HOUR, missing=["x') OR 1=1 --"]), 10)


def test_backfill_fences_immediately_before_every_delete_and_insert() -> None:
    client = _backfill_client()
    fenced: list[str] = []
    plan = rollup_backfill.HourPlan(
        hour=_HOUR,
        mismatched=[str(uuid.UUID(int=1)), str(uuid.UUID(int=2))],
    )
    rollup_backfill.apply_hour(
        client,
        "svc-1",
        plan,
        batch_size=1,
        before_mutation=lambda: fenced.append("fenced"),
    )
    assert fenced == ["fenced", "fenced", "fenced", "fenced"]


class _ReplacementRaceClient:
    def __init__(self) -> None:
        self.repairs: dict[tuple[str, int], int] = {}
        self.markers: dict[str, int] = {}
        self.counts = {"old": 5, "new": 7}
        self.tokens: list[str] = []
        self.before_execute: Any = None

    def execute(
        self,
        sql: str,
        params: dict[str, Any] | None = None,
        *,
        settings: dict[str, str] | None = None,
    ) -> list[dict[str, Any]]:
        params = params or {}
        if "FROM request_aggregates_1h_v2_dirty" in sql:
            return [{"dirty_at": 0}]
        if settings:
            self.tokens.append(settings["insert_deduplication_token"])
        if self.before_execute is not None:
            callback, self.before_execute = self.before_execute, None
            callback(sql, params)
        batch_id = str(params["batch_id"])
        generation = int(params["repair_generation"])
        if "request_insight_hourly_v2_repair_marker" in sql:
            self.markers[batch_id] = max(generation, self.markers.get(batch_id, 0))
        elif "request_insight_hourly_v2_repair" in sql:
            self.repairs[(batch_id, generation)] = self.counts[str(params["source_checksum"])]
        return []

    def effective_count(self, batch_id: str) -> int:
        generation = self.markers[batch_id]
        return self.repairs[(batch_id, generation)]


def _replacement_plan(checksum: str) -> rollup_backfill.HourPlan:
    batch_id = str(uuid.UUID(int=1))
    return rollup_backfill.HourPlan(
        hour=_HOUR,
        mismatched=[batch_id],
        source_checksums={batch_id: checksum},
    )


def test_repair_takeover_after_final_fence_cannot_double_count_or_restore_stale_content() -> None:
    client = _ReplacementRaceClient()
    stale_plan = _replacement_plan("old")
    current_plan = _replacement_plan("new")
    triggered = False

    def fence() -> None:
        nonlocal triggered
        if triggered:
            return
        triggered = True
        rollup_backfill.apply_hour(
            client,
            "svc-1",
            current_plan,
            batch_size=100,
            repair_generation=2,
        )

    rollup_backfill.apply_hour(
        client,
        "svc-1",
        stale_plan,
        batch_size=100,
        repair_generation=1,
        before_mutation=fence,
    )
    batch_id = stale_plan.mismatched[0]
    assert client.effective_count(batch_id) == 7
    assert client.markers[batch_id] == 2
    assert len(client.tokens) == len(set(client.tokens))


def test_repair_takeover_during_clickhouse_execute_keeps_newer_generation_authoritative() -> None:
    client = _ReplacementRaceClient()
    stale_plan = _replacement_plan("old")
    current_plan = _replacement_plan("new")

    def takeover(sql: str, params: dict[str, Any]) -> None:
        if "request_insight_hourly_v2_repair" not in sql or "repair_marker" in sql:
            return
        rollup_backfill.apply_hour(
            client,
            "svc-1",
            current_plan,
            batch_size=100,
            repair_generation=2,
        )

    client.before_execute = takeover
    rollup_backfill.apply_hour(
        client,
        "svc-1",
        stale_plan,
        batch_size=100,
        repair_generation=1,
    )
    batch_id = stale_plan.mismatched[0]
    assert client.effective_count(batch_id) == 7
    assert client.markers[batch_id] == 2


def test_repair_retry_uses_identical_deduplication_tokens_and_counts_once() -> None:
    client = _ReplacementRaceClient()
    plan = _replacement_plan("old")
    rollup_backfill.apply_hour(client, "svc-1", plan, batch_size=100, repair_generation=11)
    first_tokens = tuple(client.tokens)
    rollup_backfill.apply_hour(client, "svc-1", plan, batch_size=100, repair_generation=11)
    assert tuple(client.tokens[2:]) == first_tokens
    assert client.effective_count(plan.mismatched[0]) == 5


def test_late_arrival_between_repair_insert_and_marker_stays_invisible() -> None:
    client = _ReplacementRaceClient()
    plan = _replacement_plan("old")
    batch_id = plan.mismatched[0]

    def late_arrival(sql: str, params: dict[str, Any]) -> None:
        if "request_insight_hourly_v2_repair " in sql:
            plan.source_checksums[batch_id] = "new"

    client.before_execute = late_arrival
    with pytest.raises(RuntimeError, match="source snapshot changed"):
        rollup_backfill.apply_hour(
            client,
            "svc-1",
            plan,
            batch_size=100,
            repair_generation=12,
            source_checksum_reader=lambda current_batch_id: plan.source_checksums[current_batch_id],
        )
    assert batch_id not in client.markers


_CH_GATE = gate("RUN_HS_READERS_CLICKHOUSE_INTEGRATION")
IMAGE = CLICKHOUSE_TEST_IMAGE
DB = "fla_rollup_it"
SERVICE = "svc-rollup"
OTHER_SERVICE = "svc-other"
END = (datetime.now(UTC) - timedelta(hours=3)).replace(minute=37, second=0, microsecond=0)
WINDOW_START = END - timedelta(hours=6)
BASELINE_START = END - timedelta(hours=54)
LEGACY = str(uuid.uuid5(uuid.NAMESPACE_URL, "legacy"))
PENDING = str(uuid.uuid5(uuid.NAMESPACE_URL, "pending"))
UNPUBLISHED = str(uuid.uuid5(uuid.NAMESPACE_URL, "unpublished"))
OTHER = str(uuid.uuid5(uuid.NAMESPACE_URL, "other"))


def _pick(rng: random.Random, weighted: dict[Any, float]) -> Any:
    return rng.choices(list(weighted), weights=list(weighted.values()))[0]


def _request(rng: random.Random, when: datetime, batch: str, service: str = SERVICE) -> dict[str, Any]:
    w = when >= WINDOW_START
    urls = {"/": 30, "/api": 20, "/img/logo.png": 20, "/cart": 15, "/admin": 3, "/static/app.js": 12}
    if w:
        urls |= {"/wp-login.php": 3, "/.env": 2}
    url = _pick(rng, urls)
    places = {
        ("US", "Ashburn", "VA"): 30,
        ("US", "San Jose", "CA"): 25,
        ("DE", "Berlin", "BE"): 15,
        ("NG", "Lagos", "LA"): 20 if w else 2,
        ("GB", "London", "ENG"): 15 if w else 20,
        ("FR", "", ""): 5 if w else 8,
    }
    if w:
        places |= {("KP", "Pyongyang", "PY"): 3, ("IR", "Tehran", "TH"): 2, ("US", "Atlantis", "XX"): 5}
    country, city, region = _pick(rng, places)
    if url == "/api" and w:
        status = _pick(rng, {"500": 0.4, "200": 0.6})
    elif city == "Berlin" and w:
        status = _pick(rng, {"503": 0.3, "200": 0.7})
    else:
        status = _pick(rng, {"404": 0.05, "500": 0.01, "200": 0.94})
    if url == "/img/logo.png":
        cache = _pick(rng, {"HIT": 0.2, "MISS": 0.8} if w else {"HIT": 0.9, "MISS": 0.1})
    elif url == "/cart":
        cache = _pick(rng, {"PASS": 0.8, "MISS": 0.2} if w else {"PASS": 0.1, "MISS": 0.9})
    else:
        cache = _pick(
            rng,
            {"HIT": 0.35, "HIT-STALE": 0.05, "MISS": 0.5, "PASS": 0.1} if w else {"HIT": 0.7, "MISS": 0.2, "PASS": 0.1},
        )
    ost = ""
    if cache in ("MISS", "PASS"):
        ost = _pick(rng, {"503": 0.08, "200": 0.92} if w else {"500": 0.01, "200": 0.99})
    asn = _pick(
        rng,
        {"7922": 0.25, "3320": 0.1, "16509": 0.3, "14061": 0.15, "99999": 0.1, "": 0.1}
        if w
        else {"7922": 0.5, "3320": 0.2, "16509": 0.05, "14061": 0.1, "": 0.15},
    )
    if asn == "14061":
        p_type = _pick(rng, {"hosting": 0.6, "residential": 0.4} if w else {"hosting": 0.05, "residential": 0.95})
    else:
        p_type = _pick(
            rng,
            {"": 0.55, "hosting": 0.3, "vpn": 0.1, "residential": 0.05}
            if w
            else {"": 0.9, "hosting": 0.05, "vpn": 0.03, "residential": 0.02},
        )
    c_type, c_speed = _pick(
        rng,
        {("cable", "broadband"): 0.4, ("wifi", "broadband"): 0.2, ("mobile", "3g"): 0.4}
        if w
        else {("cable", "broadband"): 0.7, ("wifi", "broadband"): 0.25, ("mobile", "3g"): 0.05},
    )
    browsers = {f"Mozilla/5.0 Browser{i}": 1.0 for i in range(5)}
    fields = {
        "status": status,
        "cache": cache,
        "transport": _pick(rng, {"quic": 0.2, "tcp": 0.75, "": 0.05} if w else {"quic": 0.6, "tcp": 0.35, "": 0.05}),
        "ost": ost,
        "p_type": p_type,
        "method": _pick(
            rng,
            {"GET": 0.6, "POST": 0.3, "PUT": 0.05, "HEAD": 0.05} if w else {"GET": 0.9, "POST": 0.05, "HEAD": 0.05},
        ),
        "c_type": c_type,
        "c_speed": c_speed,
        "city": city,
        "region": region,
        "asn": asn,
        "ua": _pick(rng, {"python-requests/2.31": 4.0, **browsers} if w else {**browsers, "": 0.2}),
        "referer": _pick(
            rng,
            {"": 0.4, "https://spam.example": 0.35, "https://google.com": 0.2, "https://news.example": 0.05}
            if w
            else {"": 0.6, "https://google.com": 0.3, "https://news.example": 0.1},
        ),
        "waf_sig": _pick(
            rng,
            {"": 0.7, "SQLI, XSS": 0.15, "BOT-ANALYSIS, TRAVERSAL": 0.1, "XSS": 0.05}
            if w
            else {"": 0.97, "BOT-ANALYSIS": 0.02, "SQLI": 0.01},
        ),
        "elapsed": str(rng.randint(1000, 90000)),
    }
    row: dict[str, Any] = {
        "service_id": service,
        "event_id": str(uuid.UUID(int=rng.getrandbits(128))),
        "event_timestamp": when.isoformat(),
        "ingest_timestamp": when.isoformat(),
        "source_object_key": "raw/fixture.gz",
        "source_object_version": "v1",
        "line_ordinal": 0,
        "transform_version": "t1",
        "batch_id": batch,
        "publication_state": "visible",
        "country": country,
        "client_ip": f"203.0.113.{rng.randint(1, 250)}",
        "url": url,
        "custom_fields": fields,
        "cmcd": {},
    }
    masks = capture_masks(row)
    row["capture_v1"] = masks[0]
    row["custom_fields"] = _extract_custom_fields({"custom_fields": fields}, masks=masks)
    return row


def _batches() -> dict[str, list[dict[str, Any]]]:
    """Rows grouped by batch: one visible batch per hour plus legacy, pending, unpublished and other-service rows."""
    rng = random.Random(20261105)
    batches: dict[str, list[dict[str, Any]]] = {}
    first_hour = BASELINE_START.replace(minute=0)
    hour = first_hour - timedelta(hours=1)
    while hour <= END:
        rate = 400 if hour >= WINDOW_START - timedelta(hours=1) else 60
        batch = str(uuid.uuid5(uuid.NAMESPACE_URL, f"hour-{hour.isoformat()}"))
        for _ in range(rate):
            when = hour + timedelta(seconds=rng.randrange(3600))
            if when <= END + timedelta(minutes=30):
                batches.setdefault(batch, []).append(_request(rng, when, batch))
        if hour.hour % 7 == 0:
            for extra, count in ((PENDING, 40), (UNPUBLISHED, 30), (OTHER, 50)):
                service = OTHER_SERVICE if extra == OTHER else SERVICE
                batches.setdefault(extra, []).extend(
                    _request(rng, hour + timedelta(seconds=rng.randrange(3600)), extra, service) for _ in range(count)
                )
        hour += timedelta(hours=1)
    for offset in range(20, 23):
        legacy_hour = first_hour + timedelta(hours=offset)
        batches.setdefault(LEGACY, []).extend(
            _request(rng, legacy_hour + timedelta(seconds=rng.randrange(3600)), LEGACY) for _ in range(80)
        )
    return batches


class _Server:
    def __init__(self, port: int, container: str = "") -> None:
        self.base = f"http://127.0.0.1:{port}/"
        self.port = port
        self.container = container

    def sql(self, sql: str, body: str | None = None) -> str:
        import time

        params = {"database": DB, "date_time_input_format": "best_effort"}
        if body is not None:
            params["query"] = sql
        payload = body if body is not None else sql
        for attempt in range(3):
            try:
                response = httpx.post(self.base, params=params, content=payload, auth=("admin", "adminpw"), timeout=120)
                break
            except (httpx.RemoteProtocolError, httpx.ConnectError) as exc:
                if attempt == 2:
                    tail = ""
                    if self.container:
                        logs = subprocess.run(
                            ["docker", "logs", "--tail", "40", self.container],
                            check=False,
                            capture_output=True,
                            text=True,
                        )
                        tail = f"\ncontainer logs:\n{logs.stdout}{logs.stderr}"
                    raise RuntimeError(f"{sql[:80]} -> {type(exc).__name__}: {exc}{tail}") from exc
                time.sleep(0.5 * (attempt + 1))
        if response.status_code != 200:
            raise RuntimeError(f"{sql[:80]} -> {response.text[:400]}")
        return response.text

    def insert(self, table: str, rows: list[dict[str, Any]]) -> None:
        if table == "request_facts" and rows:
            from backend.core.clickhouse.constants import PROMOTED_CF_KEYS

            promoted = set(PROMOTED_CF_KEYS)
            rows = [
                {
                    **r,
                    **{f"_cf_{k}": str(v) for k, v in (r.get("custom_fields") or {}).items() if k in promoted},
                }
                for r in rows
            ]
        self.sql(f"INSERT INTO {table} FORMAT JSONEachRow", "\n".join(json.dumps(r) for r in rows))

    def publish(self, batch: str, state: str, version: int) -> None:
        service = OTHER_SERVICE if batch == OTHER else SERVICE
        self.insert(
            "high_scale_batch_publications",
            [
                {
                    "batch_id": batch,
                    "service_id": service,
                    "domain": "request",
                    "generation": "1",
                    "batch_digest": "fixture",
                    "expected_rows": 1,
                    "visible_rows": 1,
                    "quorum_acked": 1,
                    "publication_state": state,
                    "manifest_version": version,
                    "updated_at": datetime.now(UTC).isoformat(),
                }
            ],
        )

    def client(self) -> ClickHouseClient:
        client = ClickHouseClient(
            ClickHouseConfig(
                host="127.0.0.1", port=self.port, database=DB, user="admin", password="adminpw", secure=False
            )
        )
        client._enable_cf_rewrite_in_tests = True  # type: ignore[attr-defined]
        return client


@pytest.fixture(scope="module")
def server() -> Iterator[_Server]:
    port = free_loopback_port()
    name = f"fla-insights-rollup-it-{uuid.uuid4().hex[:8]}"
    subprocess.run(
        [
            "docker", "run", "-d", *container_label_args(), "--name", name, "-p", f"127.0.0.1:{port}:8123",
            "-e", "CLICKHOUSE_USER=admin", "-e", "CLICKHOUSE_PASSWORD=adminpw",
            "-e", "CLICKHOUSE_DEFAULT_ACCESS_MANAGEMENT=1", IMAGE,
        ],
        check=True,
        capture_output=True,
    )  # fmt: skip
    srv = _Server(port, name)
    try:
        wait_for_clickhouse_ready(srv.base)
        httpx.post(srv.base, content=f"CREATE DATABASE {DB}", auth=("admin", "adminpw")).raise_for_status()
        statements = clickhouse_single_node_ddl()
        for statement in statements:
            srv.sql(statement)
        batches = _batches()
        srv.insert("request_facts", batches.pop(LEGACY))
        for batch, rows in batches.items():
            for start in range(0, len(rows), 500):
                srv.insert("request_facts", rows[start : start + 500])
        legacy_exclude = f"batch_id != toUUID('{LEGACY}')"
        srv.sql(f"INSERT INTO {ROLLUP_BASE_TABLE} ({ROLLUP_INSERT_COLUMNS}) {rollup_select_sql(legacy_exclude)}")
        for version, batch in enumerate([LEGACY, *(b for b in batches if b not in (PENDING, UNPUBLISHED))]):
            srv.publish(batch, "visible", version + 1)
        srv.publish(PENDING, "pending", 1)
        yield srv
    finally:
        stop_clickhouse_container(name)


def _params(**extra: Any) -> dict[str, Any]:
    from backend.repositories.insights.shaping import AUTH_REGEX, BOT_UA_REGEX, COMPRESSIBLE_REGEX, PROBE_REGEX

    return {
        "service_id": SERVICE,
        "baseline_start": BASELINE_START,
        "window_start": WINDOW_START,
        "window_end": END,
        "window_hours": 6.0,
        "baseline_hours": 48.0,
        "probe_regex": PROBE_REGEX,
        "compress_regex": COMPRESSIBLE_REGEX,
        "auth_regex": AUTH_REGEX,
        "bot_ua_regex": BOT_UA_REGEX,
        **extra,
    }


def _rows(client: ClickHouseClient, sql: str, params: dict[str, Any]) -> list[str]:
    return sorted(json.dumps(row, sort_keys=True) for row in client.execute(sql, params))


def _assert_equivalent(
    client: ClickHouseClient,
    span: tuple[datetime, datetime],
    *,
    rollup_spans: list[tuple[datetime, datetime]] | tuple[tuple[datetime, datetime], ...] | None = None,
) -> int:
    fired = 0
    params = _params(rollup_start=span[0], rollup_end=span[1])
    for insight_id, shape in sorted(ROLLUP_DETECTIONS.items()):
        detection = DETECTIONS[insight_id]
        raw = _rows(client, _base_sql(detection, insight_id), params)
        rolled = _rows(
            client,
            rollup_base_sql(detection, insight_id, shape, rollup_span=span, rollup_spans=rollup_spans),
            params,
        )
        assert rolled == raw, insight_id
        fired += bool(raw)
    return fired


def _plan_changes(client: ClickHouseClient) -> list[rollup_backfill.HourPlan]:
    plans = rollup_backfill.run(client, SERVICE, apply=False, days=3, emit=lambda _: None)
    return [plan for plan in plans if plan.to_insert or plan.to_delete]


@_CH_GATE
@pytest.mark.no_postgres
@pytest.mark.timeout(180)
def test_real_clickhouse_receipt_predicates_fence_serving_and_hourly_rows(server: _Server) -> None:
    service_id = f"publication-fence-{uuid.uuid4()}"
    visible = str(uuid.uuid4())
    pending = str(uuid.uuid4())
    invisible = str(uuid.uuid4())
    now = datetime.now(UTC).replace(minute=0, second=0, microsecond=0)
    rng = random.Random(8675309)

    fact_rows = []
    for batch in (visible, pending):
        fact = _request(rng, now, batch, service=service_id)
        fact_rows.append(fact)
    server.insert("request_facts", fact_rows)
    server.insert(
        "high_scale_batch_publications",
        [
            {
                "batch_id": batch,
                "service_id": service_id,
                "domain": "request",
                "generation": "1",
                "batch_digest": f"digest-{state}",
                "expected_rows": 1,
                "visible_rows": 1 if state == "visible" else 0,
                "quorum_acked": int(state == "visible"),
                "publication_state": state,
                "manifest_version": 2 if state == "visible" else 1,
                "updated_at": now.isoformat(),
            }
            for batch, state in ((visible, "visible"), (pending, "pending"))
        ],
    )
    fact_fence = visible_publication_fence_sql("request")
    fact_count = server.sql(
        "SELECT count() AS row_count FROM request_facts "
        f"WHERE service_id='{service_id}' AND "
        f"{fact_fence.replace('{service_id:String}', repr(service_id))} FORMAT JSON"
    )
    assert json.loads(fact_count)["data"] == [{"row_count": 1}]

    server.insert(
        "request_aggregates",
        [
            {
                "service_id": service_id,
                "bucket_start": now.isoformat(),
                "dimension": "country",
                "value": marker,
                "request_count": 1,
                "batch_id": batch,
                "publication_state": "visible",
            }
            for marker, batch in (
                ("nil-batch", "00000000-0000-0000-0000-000000000000"),
                ("visible", visible),
                ("no-receipt", invisible),
            )
        ],
    )
    server.insert(
        "high_scale_batch_publications",
        [
            {
                "batch_id": visible,
                "service_id": service_id,
                "domain": "request_aggregate",
                "generation": "1",
                "batch_digest": "rollup-visible",
                "expected_rows": 1,
                "visible_rows": 1,
                "quorum_acked": 1,
                "publication_state": "visible",
                "manifest_version": 2,
                "updated_at": now.isoformat(),
            }
        ],
    )
    rollup_fence = visible_rollup_publication_fence_sql("request_aggregate")
    rows = server.sql(
        "SELECT value FROM request_aggregates "
        f"WHERE service_id='{service_id}' AND dimension='country' AND "
        f"{rollup_fence.replace('{service_id:String}', repr(service_id))} ORDER BY value FORMAT JSON"
    )
    assert json.loads(rows)["data"] == [{"value": "visible"}]


@_CH_GATE
@pytest.mark.no_postgres
@pytest.mark.timeout(180)
def test_real_clickhouse_sample_weight_is_plain_float64_so_empty_sums_are_zero(server: _Server) -> None:
    from backend.high_scale.sampling import clickhouse_sample_weight_sql

    weight = clickhouse_sample_weight_sql()
    out = server.sql(
        f"SELECT toTypeName({weight}) AS t, sumIf({weight}, 0) AS empty "
        "FROM (SELECT map('sample_prob', arrayJoin(['0.25', '', 'x', '2'])) AS custom_fields) FORMAT JSON"
    )
    assert json.loads(out)["data"] == [{"t": "Float64", "empty": 0}]
    weights = server.sql(
        f"SELECT {weight} AS w FROM (SELECT map('sample_prob', arrayJoin(['0.25', '', 'x', '2'])) AS custom_fields) "
        "FORMAT JSON"
    )
    assert [row["w"] for row in json.loads(weights)["data"]] == [4, 1, 1, 1]


@_CH_GATE
@pytest.mark.no_postgres
@pytest.mark.timeout(180)
def test_real_clickhouse_slo_burn_counts_only_published_batches_and_follows_batch_deletes(server: _Server) -> None:
    from backend.high_scale.alerts import evaluate_slo_burn_alert

    service_id = f"slo-fence-{uuid.uuid4()}"
    visible, pending = str(uuid.uuid4()), str(uuid.uuid4())
    now = datetime.now(UTC) - timedelta(minutes=1)
    bkt = now.replace(second=0, microsecond=0).isoformat()
    server.insert(
        "request_aggregates",
        [
            {
                "service_id": service_id,
                "bucket_start": bkt,
                "dimension": "status",
                "value": status,
                "request_count": 200,
                "batch_id": batch,
                "publication_state": state,
            }
            for batch, state, status in ((visible, "visible", "200"), (pending, "pending", "500"))
        ],
    )
    server.insert(
        "high_scale_batch_publications",
        [
            {
                "batch_id": batch,
                "service_id": service_id,
                "domain": "request_aggregate",
                "generation": "1",
                "batch_digest": f"slo-{state}",
                "expected_rows": 200,
                "visible_rows": 200 if state == "visible" else 0,
                "quorum_acked": int(state == "visible"),
                "publication_state": state,
                "manifest_version": 2 if state == "visible" else 1,
                "updated_at": now.isoformat(),
            }
            for batch, state in ((visible, "visible"), (pending, "pending"))
        ],
    )
    client = server.client()
    alert = {"slo_objective": 0.999, "min_requests": 100}

    fired, *_ = evaluate_slo_burn_alert(service_id, alert, client, "src")
    assert fired is False

    def _agg_rows() -> int:
        out = server.sql(
            f"SELECT sum(request_count) AS n FROM request_aggregates WHERE service_id = '{service_id}' FORMAT JSON"
        )
        return int(json.loads(out)["data"][0]["n"])

    assert _agg_rows() == 400
    client.delete_batch_rows("request_aggregates", pending)
    assert _agg_rows() == 200


def _explained(client: ClickHouseClient, containing: str = "") -> list[str]:
    """Collects ClickHouse's plan for each query ``client`` runs from here on that contains ``containing``."""
    plans: list[str] = []
    real_execute = client.execute

    def execute(sql: str, params: dict[str, Any] | None = None, **kwargs: Any) -> list[dict[str, Any]]:
        if containing in sql:
            plans.append("\n".join(row["explain"] for row in real_execute(f"EXPLAIN actions = 1 {sql}", params)))
        return real_execute(sql, params, **kwargs)

    client.execute = execute  # type: ignore[method-assign]
    return plans


@_CH_GATE
@pytest.mark.no_postgres
@pytest.mark.timeout(180)
def test_real_clickhouse_header_extents_count_only_published_rows_even_at_the_edges(server: _Server) -> None:
    from backend.high_scale.dashboard import _query_all_source_extents
    from backend.high_scale.ingest_controller.service import _watermark

    service_id = f"extent-fence-{uuid.uuid4()}"
    visible, pending = str(uuid.uuid4()), str(uuid.uuid4())
    base = datetime(2026, 11, 2, 12, 0, tzinfo=UTC)
    rng = random.Random(4242)

    def _row(minute: int, batch: str, state: str = "visible") -> dict[str, Any]:
        row = _request(rng, base, batch, service=service_id)
        return {**row, "event_timestamp": (base + timedelta(minutes=minute)).isoformat(), "publication_state": state}

    server.insert(
        "request_facts",
        [
            _row(0, pending),
            _row(10, visible),
            _row(20, visible),
            _row(25, visible, "pending"),
            _row(30, visible),
            _row(40, pending),
        ],
    )
    server.insert(
        "high_scale_batch_publications",
        [
            {
                "batch_id": batch,
                "service_id": service_id,
                "domain": "request",
                "generation": "1",
                "batch_digest": f"extent-{state}",
                "expected_rows": 3,
                "visible_rows": 3 if state == "visible" else 0,
                "quorum_acked": int(state == "visible"),
                "publication_state": state,
                "manifest_version": 2 if state == "visible" else 1,
                "updated_at": base.isoformat(),
            }
            for batch, state in ((visible, "visible"), (pending, "pending"))
        ],
    )

    extents = _query_all_source_extents(server.client(), service_id)
    client = server.client()
    plan = _explained(client, "UNION ALL")
    watermark = _watermark(client, service_id, "request", owner_epoch=1)

    assert watermark.coverage_start == base + timedelta(minutes=10)
    assert watermark.coverage_end == base + timedelta(minutes=30)
    assert "Read type: InOrder" in plan[0] and "Read type: InReverseOrder" in plan[0]
    empty = _watermark(client, f"{service_id}-other", "request", owner_epoch=1)
    assert (empty.coverage_start, empty.coverage_end, empty.last_visible_event_id) == (None, None, None)

    total, earliest, latest = extents["request"]
    assert total == 3
    assert earliest is not None and datetime.fromisoformat(earliest) == base + timedelta(minutes=10)
    assert latest is not None and datetime.fromisoformat(latest) == base + timedelta(minutes=30)
    assert extents["rum_vitals"] == (0, None, None)
    assert extents["rum_errors"] == (0, None, None)


@_CH_GATE
@pytest.mark.no_postgres
@pytest.mark.timeout(180)
def test_real_clickhouse_header_extents_of_a_service_idle_at_both_ends_of_a_shared_table(server: _Server) -> None:
    from backend.high_scale.dashboard import _query_all_source_extents

    base, rng = datetime(2026, 11, 2, 12, 0, tzinfo=UTC), random.Random(77)
    busy, idle = (f"extent-shared-{name}-{uuid.uuid4()}" for name in ("busy", "idle"))
    for service_id, hours in ((busy, range(-30, 31, 10)), (idle, (-2, 0, 3))):
        batch = str(uuid.uuid4())
        rows = [_request(rng, base, batch, service=service_id) for _ in hours]
        server.insert(
            "request_facts",
            [
                {**row, "event_timestamp": (base + timedelta(hours=hour)).isoformat(), "publication_state": "visible"}
                for row, hour in zip(rows, hours, strict=True)
            ],
        )
    client = server.client()
    executed: list[str] = []
    real_execute = client.execute

    def _capture(sql: str, params: dict[str, Any] | None = None, **kwargs: Any) -> list[dict[str, Any]]:
        executed.append(sql)
        return real_execute(sql, params, **kwargs)

    client.execute = _capture  # type: ignore[method-assign]
    for service_id, first, last, count in ((busy, -30, 30, 7), (idle, -2, 3, 3)):
        total, earliest, latest = _query_all_source_extents(client, service_id)["request"]
        assert total == count
        assert earliest is not None and datetime.fromisoformat(earliest) == base + timedelta(hours=first)
        assert latest is not None and datetime.fromisoformat(latest) == base + timedelta(hours=last)
    assert all(" AS edge FROM request_facts" not in sql for sql in executed)
    edge_subqueries = re.findall(
        r"\((SELECT event_timestamp FROM request_facts WHERE service_id=\{service_id:String\} "
        r"ORDER BY toStartOfHour\(event_timestamp\) (?:ASC|DESC), event_timestamp (?:ASC|DESC) LIMIT 1)\) "
        r"AS (?:earliest|latest)_log_at",
        executed[-1],
    )
    assert len(edge_subqueries) == 2
    plans = [
        "\n".join(row["explain"] for row in real_execute(f"EXPLAIN actions = 1 {subq}", {"service_id": idle}))
        for subq in edge_subqueries
    ]
    assert "Read type: InOrder" in plans[0] and "Read type: InReverseOrder" in plans[1]
    before_refresh = len(executed)
    assert _query_all_source_extents(client, idle)["request"] == (total, earliest, latest)
    assert all(" AS edge FROM request_facts" not in sql for sql in executed[before_refresh:])


@_CH_GATE
@pytest.mark.no_postgres
@pytest.mark.timeout(180)
def test_real_clickhouse_retry_after_a_cut_off_cleanup_counts_each_request_once(
    server: _Server, monkeypatch: pytest.MonkeyPatch
) -> None:
    from backend.core.clickhouse import ClickHouseError
    from backend.high_scale.archive import HighScaleBatch
    from backend.high_scale.ingest_controller import AggregateBatchAdapter

    monkeypatch.setenv("HIGH_SCALE_AGG_V2_DUAL_WRITE", "1")
    service_id, hour = f"retry-{uuid.uuid4()}", datetime.now(UTC).replace(minute=0, second=0, microsecond=0)
    rows = tuple(
        {"bucket_start": hour.isoformat(), "dimension": dimension, "value": "v", "count": 40}
        for dimension in ("url", "cache", "status")
    )
    client = server.client()
    adapter, batch = AggregateBatchAdapter(client), HighScaleBatch("retry", service_id, "request_aggregate", "1", rows)
    real_delete = client._delete_batch_from

    def _cut_off(target: str, batch_id: str) -> None:
        if target != "request_aggregates":
            raise ClickHouseError("timed out", query_id="")
        real_delete(target, batch_id)

    def _totals(table: str) -> dict[str, int]:
        out = server.sql(
            f"SELECT dimension, sum(request_count) AS n FROM {table} WHERE service_id = '{service_id}' "
            "GROUP BY dimension FORMAT JSON"
        )
        return {row["dimension"]: int(row["n"]) for row in json.loads(out)["data"]}

    def _interrupt(*_a: Any, **_k: Any) -> None:
        raise ClickHouseError("interrupted", query_id="")

    with monkeypatch.context() as patched:
        patched.setattr(adapter, "_run_before_visible", _interrupt)
        with pytest.raises(ClickHouseError):
            adapter.insert(batch)
    assert _totals("request_aggregates") == {"url": 40, "cache": 40, "status": 40}
    assert _totals("request_aggregates_v2") == {"url": 40, "cache": 40, "status": 40}

    with monkeypatch.context() as patched:
        patched.setattr(client, "_delete_batch_from", _cut_off)
        patched.setattr(adapter, "_count_rows", lambda *_a, **_k: 1)
        with pytest.raises(ClickHouseError):
            adapter.insert(batch)

    assert _totals("request_aggregates") == {}
    assert _totals("request_aggregates_v2") == {"url": 40, "cache": 40, "status": 40}
    assert adapter.insert(batch).rows_inserted == 3
    assert _totals("request_aggregates") == {"url": 40, "cache": 40, "status": 40}
    assert _totals("request_aggregates_v2") == {"url": 40, "cache": 40, "status": 40}


@_CH_GATE
@pytest.mark.no_postgres
@pytest.mark.timeout(180)
def test_real_clickhouse_publication_lookup_returns_the_newest_unmerged_version(server: _Server) -> None:
    from backend.high_scale.archive import ClickHouseBatchAdapter, HighScaleBatch

    batch_id, service_id = str(uuid.uuid4()), f"publication-lookup-{uuid.uuid4()}"
    adapter = ClickHouseBatchAdapter(server.client())
    batch = HighScaleBatch("lookup", service_id, "request", "1", ())
    assert adapter._existing_publication(batch, batch_id) is None
    for version, state in ((1, "pending"), (3, "visible"), (2, "pending")):
        adapter._insert_publication(batch, batch_id, version=version, state=state, visible_rows=version)
    found = adapter._existing_publication(batch, batch_id)
    assert found is not None
    assert (found["publication_state"], int(found["manifest_version"]), int(found["visible_rows"])) == ("visible", 3, 3)
    other = HighScaleBatch("lookup", service_id, "request_aggregate", "1", ())
    assert adapter._existing_publication(other, batch_id) is None


@_CH_GATE
# Full module run executes ~660 ClickHouse queries + 4 synchronous DELETE mutations (~15s idle call), exceeding 60s under CI contention.
@pytest.mark.timeout(180)
def test_rollup_matches_raw_facts_for_every_converted_detection(server: _Server) -> None:
    client = server.client()
    stale = _plan_changes(client)
    assert {plan.hour for plan in stale} == {
        BASELINE_START.replace(minute=0) + timedelta(hours=h) for h in range(20, 23)
    }
    assert all(plan.missing == [LEGACY] and not plan.mismatched and not plan.orphan for plan in stale)
    spans = _evaluated_spans(client)
    assert set(spans) == set(ROLLUP_DETECTIONS)
    first_hour = BASELINE_START.replace(minute=0)
    expected_before = (
        (first_hour + timedelta(hours=1), first_hour + timedelta(hours=20)),
        (first_hour + timedelta(hours=23), WINDOW_START.replace(minute=0)),
    )
    assert set(spans.values()) == {expected_before}
    outer_before = (expected_before[0][0], expected_before[-1][1])
    assert _assert_equivalent(client, outer_before, rollup_spans=expected_before) >= 16

    rollup_backfill.run(
        client,
        SERVICE,
        apply=True,
        days=3,
        batch_size=2,
        repair_generation_factory=itertools.count(1).__next__,
        emit=lambda _: None,
    )
    assert _plan_changes(client) == []
    full = (first_hour + timedelta(hours=1), WINDOW_START.replace(minute=0))
    assert set(_evaluated_spans(client).values()) == {(full,)}
    assert _assert_equivalent(client, full) >= 16

    server.publish(PENDING, "visible", 10_000)
    client._pub_fence_cache.clear()  # type: ignore[attr-defined]
    assert _assert_equivalent(client, full) >= 16

    victim = str(
        uuid.uuid5(uuid.NAMESPACE_URL, f"hour-{(BASELINE_START.replace(minute=0) + timedelta(hours=30)).isoformat()}")
    )
    client.delete_batch_rows("request_facts", victim)
    remaining = server.sql(f"SELECT count() FROM {ROLLUP_TABLE} WHERE batch_id = '{victim}'").strip()
    assert remaining == "0"
    assert _assert_equivalent(client, full) >= 16


_BASELINE_BUCKET_SPAN_CLAUSE_RE = re.compile(
    r"bucket_start < \{rollup_end:DateTime64\(3\)\} AND "
    r"\((\(bucket_start >= toDateTime\(\d+, 'UTC'\) AND bucket_start < toDateTime\(\d+, 'UTC'\)\)"
    r"(?: OR \(bucket_start >= toDateTime\(\d+, 'UTC'\) AND bucket_start < toDateTime\(\d+, 'UTC'\)\))*)\)"
)
_BUCKET_SPAN_RE = re.compile(
    r"\(bucket_start >= toDateTime\((\d+), 'UTC'\) AND bucket_start < toDateTime\((\d+), 'UTC'\)\)"
)
_RAW_EXCLUDE_SPAN_RE = re.compile(
    r"AND NOT \(\((\(event_timestamp >= toDateTime\(\d+, 'UTC'\) AND event_timestamp < toDateTime\(\d+, 'UTC'\)\)"
    r"(?: OR \(event_timestamp >= toDateTime\(\d+, 'UTC'\) AND event_timestamp < toDateTime\(\d+, 'UTC'\)\))*)\)\)"
)
_EVENT_SPAN_RE = re.compile(
    r"\(event_timestamp >= toDateTime\((\d+), 'UTC'\) AND event_timestamp < toDateTime\((\d+), 'UTC'\)\)"
)


def _evaluated_spans(client: ClickHouseClient) -> dict[str, tuple[tuple[datetime, datetime], ...]]:
    from backend.high_scale.insights import evaluator
    from backend.high_scale.insights.batches import DETECTION_BATCHES

    members = {
        key: batch.member_ids
        for batch in DETECTION_BATCHES
        for key in (f"batch_{batch.name}", f"batch_{batch.name}_baseline")
    }
    seen: dict[str, tuple[tuple[datetime, datetime], ...]] = {}

    class Spy:
        def execute(self, sql: str, params: dict | None = None) -> list[dict]:
            marker = re.match(r"/\* insight:(\w+) \*/", sql)
            if (
                marker
                and marker.group(1)
                not in (
                    "error_spikes_window",
                    "error_spikes_window_qual",
                    "batch_url_cache_window",
                    "batch_geo_window",
                )
                and "FROM request_insight_hourly" in sql
                and params
                and "rollup_start" in params
            ):
                if clause := _BASELINE_BUCKET_SPAN_CLAUSE_RE.search(sql):
                    parsed = tuple(
                        (datetime.fromtimestamp(int(lo), UTC), datetime.fromtimestamp(int(hi), UTC))
                        for lo, hi in _BUCKET_SPAN_RE.findall(clause.group(1))
                    )
                    assert parsed, sql
                    raw_match = _RAW_EXCLUDE_SPAN_RE.search(sql)
                    assert raw_match is not None, sql
                    raw_parsed = tuple(
                        (datetime.fromtimestamp(int(lo), UTC), datetime.fromtimestamp(int(hi), UTC))
                        for lo, hi in _EVENT_SPAN_RE.findall(raw_match.group(1))
                    )
                    assert raw_parsed == parsed, (raw_parsed, parsed)
                else:
                    parsed = ((params["rollup_start"], params["rollup_end"]),)
                for insight_id in members.get(marker.group(1), (marker.group(1),)):
                    seen[insight_id] = parsed
            return client.execute(sql, params)

    service = SimpleNamespace(service_id=SERVICE, client=Spy())
    payload, partial = evaluator._evaluate(
        service,  # type: ignore[arg-type]
        6.0,
        48.0,
        None,
        END.isoformat(),
        False,
        "",
        {},
        frozenset([*(f["id"] for f in LOG_FIELD_CATALOG), "edge_sid"]),
    )
    assert not partial and payload["insights"]
    return seen


@_CH_GATE
@pytest.mark.timeout(180)
def test_evaluator_cards_are_identical_with_and_without_the_rollup(
    server: _Server, monkeypatch: pytest.MonkeyPatch
) -> None:
    from backend.high_scale.insights import evaluator

    client = server.client()

    def cards() -> list[dict[str, Any]]:
        payload, partial = evaluator._evaluate(
            SimpleNamespace(service_id=SERVICE, client=client),  # type: ignore[arg-type]
            6.0,
            48.0,
            None,
            END.isoformat(),
            False,
            "",
            {},
            frozenset([*(f["id"] for f in LOG_FIELD_CATALOG), "edge_sid"]),
        )
        assert not partial
        return [
            {**card, "items": sorted(json.dumps(item, sort_keys=True) for item in card.get("items") or [])}
            for card in payload["insights"]
        ]

    with_rollup = cards()
    monkeypatch.setattr(evaluator, "ROLLUP_DETECTIONS", {})
    assert cards() == with_rollup
    assert sum(card["severity"] != "clean" for card in with_rollup if card["id"] in ROLLUP_DETECTIONS) >= 12


_CHDB_COVERAGE_SCRIPT = r"""
import json
import sys
from datetime import UTC, datetime, timedelta

import chdb

from backend.high_scale.insights import evaluator
from backend.high_scale.insights.rollup import ROLLUP_SHAPES, coverage_sql
from tests.high_scale.conftest import clickhouse_single_node_ddl

session = chdb.session.Session()
session.query("CREATE DATABASE IF NOT EXISTS fla_cov_test")
session.query("USE fla_cov_test")
for stmt in clickhouse_single_node_ddl():
    session.query(stmt)
for _alter in (
    "ALTER TABLE request_aggregates ADD COLUMN IF NOT EXISTS w_request_count Float64 DEFAULT 0",
    "ALTER TABLE request_aggregates_v2 ADD COLUMN IF NOT EXISTS w_request_count Float64 DEFAULT 0",
    "ALTER TABLE request_aggregates_1h_v2 ADD COLUMN IF NOT EXISTS w_request_count Float64 DEFAULT 0",
    "ALTER TABLE request_aggregates_1h_v2_marker ADD COLUMN IF NOT EXISTS source_w_requests Float64 DEFAULT 0",
):
    session.query(_alter)

batch = "00000000-0000-0000-0000-000000000101"
session.query(
    "INSERT INTO high_scale_batch_publications "
    "(batch_id, service_id, domain, generation, batch_digest, expected_rows, visible_rows, quorum_acked, publication_state, manifest_version) "
    f"VALUES ('{batch}', 'svc-cov', 'request', 1, 'd', 5, 5, 1, 'visible', 2)"
)
for shape in ROLLUP_SHAPES:
    session.query(
        "INSERT INTO request_insight_hourly_v2 "
        "(service_id, bucket_start, shape, batch_id, publication_state, url, country, request_count, row_count) "
        f"VALUES ('svc-cov', '2026-11-25 10:00:00', '{shape}', '{batch}', 'visible', '/', 'US', 5.0, 5)"
    )

cov_sql = coverage_sql()
cov_sql = cov_sql.replace("{service_id:String}", "'svc-cov'")
cov_sql = cov_sql.replace("{coverage_start:DateTime64(3)}", "toDateTime64('2026-11-25 10:00:00', 3, 'UTC')")
cov_sql = cov_sql.replace("{coverage_end:DateTime64(3)}", "toDateTime64('2026-11-25 11:00:00', 3, 'UTC')")

rows_by_analyzer = {}
for analyzer in (0, 1):
    res = session.query(f"{cov_sql} SETTINGS enable_analyzer = {analyzer}", "JSONEachRow")
    lines = [line for line in str(res).splitlines() if line.strip()]
    rows = [json.loads(line) for line in lines]
    assert len(rows) == len(ROLLUP_SHAPES), (analyzer, rows)
    rows_by_analyzer[analyzer] = rows

    hour_epoch = int(datetime(2026, 11, 25, 10, 0, tzinfo=UTC).timestamp())
    checksum = rows[0]["batch_checksum"]
    history = {"hours": [hour_epoch], "hour_rows": [5], "hour_checksums": [checksum]}
    spans = evaluator._rollup_spans(
        history,
        rows,
        datetime(2026, 11, 25, 10, 0, tzinfo=UTC),
        datetime(2026, 11, 25, 11, 0, tzinfo=UTC),
    )
    assert set(spans) == set(ROLLUP_SHAPES)
    assert all(
        span == (datetime(2026, 11, 25, 10, 0, tzinfo=UTC), datetime(2026, 11, 25, 11, 0, tzinfo=UTC))
        for span in spans.values()
    )

assert rows_by_analyzer[0] == rows_by_analyzer[1]
print("CHDB_COVERAGE_OK")
"""


def _run_chdb_script(script: str, *, marker: str) -> None:
    import shutil
    import site

    repo_root = str(Path(__file__).resolve().parents[2])
    try:
        import chdb as _chdb  # noqa: F401

        exec(script, {})
        return
    except ImportError:
        pass

    uv_bin = shutil.which("uv")
    if uv_bin is None:
        pytest.skip("chdb and uv unavailable offline")
    env = {k: v for k, v in os.environ.items() if k != "VIRTUAL_ENV"}
    env["PYTHONPATH"] = os.pathsep.join([repo_root, *site.getsitepackages()])
    probe = subprocess.run(
        [uv_bin, "run", "--offline", "--no-project", "--with", "chdb", "python", "-c", "import chdb"],
        cwd=repo_root,
        env=env,
        capture_output=True,
        text=True,
    )
    if probe.returncode != 0:
        pytest.skip("chdb not in offline uv cache on this runner")
    run_res = subprocess.run(
        [
            uv_bin,
            "run",
            "--offline",
            "--no-project",
            "--with",
            "chdb",
            "python",
            "-c",
            script,
        ],
        cwd=repo_root,
        env=env,
        capture_output=True,
        text=True,
    )
    assert run_res.returncode == 0, f"{marker} failed:\nSTDOUT:\n{run_res.stdout}\nSTDERR:\n{run_res.stderr}"
    assert marker in run_res.stdout


def test_coverage_sql_executes_in_chdb_without_alias_shadowing() -> None:
    from backend.high_scale.insights import evaluator
    from backend.high_scale.insights.rollup import coverage_sql as _coverage_sql

    cov_sql = _coverage_sql()
    assert "sum(row_count) AS covered_rows" in cov_sql
    assert "sum(cityHash64(batch_id) * row_count) AS batch_checksum" in cov_sql
    assert "AS row_count" not in cov_sql

    hour_epoch = int(datetime(2026, 11, 25, 10, 0, tzinfo=UTC).timestamp())
    spans = evaluator._rollup_spans(
        {"hours": [hour_epoch], "hour_rows": [5], "hour_checksums": ["42"]},
        [
            {"shape": shape, "hour": str(hour_epoch), "covered_rows": "5", "batch_checksum": "42"}
            for shape in ROLLUP_SHAPES
        ],
        datetime(2026, 11, 25, 10, 0, tzinfo=UTC),
        datetime(2026, 11, 25, 11, 0, tzinfo=UTC),
    )
    assert set(spans) == set(ROLLUP_SHAPES)
    _run_chdb_script(_CHDB_COVERAGE_SCRIPT, marker="CHDB_COVERAGE_OK")


_CHDB_FLOAT64_WEIGHT_SCRIPT = r"""
import json
from datetime import UTC, datetime, timedelta

import chdb

from backend.core.catalog import LOG_FIELD_CATALOG
from backend.high_scale.insights.batches import DETECTION_BATCHES
from backend.high_scale.insights.rollup import ROLLUP_DETECTIONS, ROLLUP_SHAPES, rollup_base_sql
from backend.high_scale.insights.sql_queries import DETECTIONS
from tests.high_scale.conftest import clickhouse_single_node_ddl

session = chdb.session.Session()
session.query("CREATE DATABASE IF NOT EXISTS fla_var_test")
session.query("USE fla_var_test")
for stmt in clickhouse_single_node_ddl():
    session.query(stmt)
for _alter in (
    "ALTER TABLE request_aggregates ADD COLUMN IF NOT EXISTS w_request_count Float64 DEFAULT 0",
    "ALTER TABLE request_aggregates_v2 ADD COLUMN IF NOT EXISTS w_request_count Float64 DEFAULT 0",
    "ALTER TABLE request_aggregates_1h_v2 ADD COLUMN IF NOT EXISTS w_request_count Float64 DEFAULT 0",
    "ALTER TABLE request_aggregates_1h_v2_marker ADD COLUMN IF NOT EXISTS source_w_requests Float64 DEFAULT 0",
):
    session.query(_alter)

batch = "00000000-0000-0000-0000-000000000202"
session.query(
    "INSERT INTO high_scale_batch_publications "
    "(batch_id, service_id, domain, generation, batch_digest, expected_rows, visible_rows, quorum_acked, publication_state, manifest_version) "
    f"VALUES ('{batch}', 'svc-var', 'request', 1, 'd', 1, 1, 1, 'visible', 2)"
)
session.query(
    "INSERT INTO request_facts "
    "(service_id, event_id, event_timestamp, ingest_timestamp, source_object_key, source_object_version, line_ordinal, transform_version, batch_id, publication_state, country, client_ip, url, custom_fields) "
    f"VALUES ('svc-var', '00000000-0000-0000-0000-000000000303', '2026-11-27 11:30:00.000', '2026-11-27 11:31:00.000', 'k', 'v1', 1, '1', '{batch}', 'visible', 'US', '1.2.3.4', '/err', {{'status': '500', 'referer': 'https://a.example', 'waf_sig': 'SQLI', 'cache': 'HIT', 'ua': 'Mozilla/5.0', 'asn': '13335', 'p_type': 'proxy', 'method': 'GET', 'c_type': 'wifi', 'c_speed': 'fast', 'city': 'Denver', 'region': 'CO', 'transport': 'quic', 'ost': '500', 'sample_prob': '1'}})"
)
for shape in ROLLUP_SHAPES:
    session.query(
        "INSERT INTO request_insight_hourly_v2 "
        "(service_id, bucket_start, shape, batch_id, publication_state, url, country, cf_status, cf_cache, cf_transport, cf_ost, cf_p_type, cf_method, cf_c_type, cf_c_speed, cf_city, cf_region, cf_asn, cf_ua, cf_referer, cf_waf_sig, request_count, row_count) "
        f"VALUES ('svc-var', '2026-11-25 10:00:00', '{shape}', '{batch}', 'visible', '/err', 'US', '500', 'HIT', 'quic', '500', 'proxy', 'GET', 'wifi', 'fast', 'Denver', 'CO', '13335', 'Mozilla/5.0', 'https://a.example', 'SQLI', 5.0, 5)"
    )

has_variant_setting = bool(
    str(session.query("SELECT 1 FROM system.settings WHERE name = 'use_variant_as_common_type'", "TabSeparated")).strip()
)
settings_clause = (
    "SETTINGS enable_analyzer = 1, use_variant_as_common_type = 1"
    if has_variant_setting
    else "SETTINGS enable_analyzer = 1"
)

now = datetime(2026, 11, 27, 12, 0, tzinfo=UTC)
w_start = now - timedelta(hours=24)
b_start = w_start - timedelta(hours=168)
present = {*(f["id"] for f in LOG_FIELD_CATALOG), "edge_sid"}


def _bind(sql: str, rollup_span: tuple[datetime, datetime]) -> str:
    r_start, r_end = rollup_span
    repl = {
        "{service_id:String}": "'svc-var'",
        "{window_start:DateTime64(3)}": f"toDateTime64('{w_start.strftime('%Y-%m-%d %H:%M:%S')}', 3, 'UTC')",
        "{window_end:DateTime64(3)}": f"toDateTime64('{now.strftime('%Y-%m-%d %H:%M:%S')}', 3, 'UTC')",
        "{baseline_start:DateTime64(3)}": f"toDateTime64('{b_start.strftime('%Y-%m-%d %H:%M:%S')}', 3, 'UTC')",
        "{rollup_start:DateTime64(3)}": f"toDateTime64('{r_start.strftime('%Y-%m-%d %H:%M:%S')}', 3, 'UTC')",
        "{rollup_end:DateTime64(3)}": f"toDateTime64('{r_end.strftime('%Y-%m-%d %H:%M:%S')}', 3, 'UTC')",
        "{baseline_hours:Float64}": "168.0",
        "{window_hours:Float64}": "24.0",
        "{probe_regex:String}": "'(?i)(/\\.env|/wp-login\\.php)'",
    }
    for k, v in repl.items():
        sql = sql.replace(k, v)
    return sql


for span_hours in (168, 167):
    r_end = w_start
    r_start = r_end - timedelta(hours=span_hours)
    span = (r_start, r_end)

    for insight_id, shape in ROLLUP_DETECTIONS.items():
        sql = _bind(rollup_base_sql(DETECTIONS[insight_id], insight_id, shape), span)
        session.query(f"{sql} {settings_clause}", "JSONEachRow")

    # Verify the unioned weight column type in `base` itself stays Float64 (never Variant).
    referer_sql = _bind(rollup_base_sql(DETECTIONS["referer_monoculture"], "referer_monoculture", "referer"), span)
    with_prefix = referer_sql[: referer_sql.index(", grp AS")] if ", grp AS" in referer_sql else referer_sql[: referer_sql.rindex(")") + 1]
    type_res = json.loads(str(session.query(f"{with_prefix} SELECT DISTINCT toTypeName(n) AS t FROM base {settings_clause}", "JSONEachRow")).splitlines()[0])
    assert type_res["t"] == "Float64", (span_hours, type_res)

    for batch_def in DETECTION_BATCHES:
        if batch_def.rollup_shape is None:
            continue
        import inspect

        build_params = inspect.signature(batch_def.build_sql).parameters
        b_kwargs = {
            "present": present,
            "rollup_span": span,
            "filter_clause": "",
            **{
                k: v
                for k, v in (
                    ("baseline_hours", 168.0),
                    ("window_hours", 24.0),
                    ("baseline_start", b_start),
                    ("window_start", w_start),
                    ("window_end", now),
                )
                if k in build_params
            },
        }
        batch_sql, source = batch_def.build_sql(set(batch_def.member_ids), **b_kwargs)
        assert source == "mixed", (batch_def.name, source)
        session.query(f"{_bind(batch_sql, span)} {settings_clause}", "JSONEachRow")

print("CHDB_FLOAT64_WEIGHT_OK")
"""


def test_rollup_union_queries_preserve_float64_weight_across_branches() -> None:
    import inspect

    from backend.high_scale.insights.batches import DETECTION_BATCHES
    from backend.high_scale.insights.rollup import ROLLUP_DETECTIONS, rollup_base_sql
    from backend.high_scale.insights.sql_queries import DETECTIONS

    t0 = datetime(2026, 11, 20, 0, 0, tzinfo=UTC)
    now = t0 + timedelta(hours=192)
    w_start = t0 + timedelta(hours=168)
    present = {
        "url",
        "country",
        "status",
        "cache",
        "transport",
        "ost",
        "p_type",
        "method",
        "c_type",
        "c_speed",
        "city",
        "region",
        "asn",
    }
    for hours in (168, 167):
        span = (w_start - timedelta(hours=hours), w_start)
        for insight_id, shape in ROLLUP_DETECTIONS.items():
            sql = rollup_base_sql(DETECTIONS[insight_id], insight_id, shape)
            rollup_branch = sql.split("UNION ALL", 1)[1].split(" FROM ", 1)[0]
            assert "toUInt64(" not in rollup_branch, (insight_id, hours, rollup_branch)
        for batch_def in DETECTION_BATCHES:
            if batch_def.rollup_shape is None:
                continue
            build_params = inspect.signature(batch_def.build_sql).parameters
            b_kwargs = {
                "present": present,
                "rollup_span": span,
                "filter_clause": "",
                **{
                    k: v
                    for k, v in (
                        ("baseline_hours", 168.0),
                        ("window_hours", 24.0),
                        ("baseline_start", t0),
                        ("window_start", w_start),
                        ("window_end", now),
                    )
                    if k in build_params
                },
            }
            batch_sql, source = batch_def.build_sql(set(batch_def.member_ids), **b_kwargs)
            assert source == "mixed"
            assert "toUInt64(" not in batch_sql.split("UNION ALL", 1)[1].split(" FROM ", 1)[0]

    _run_chdb_script(_CHDB_FLOAT64_WEIGHT_SCRIPT, marker="CHDB_FLOAT64_WEIGHT_OK")


def test_coverage_sql_for_spans_repair_marker_fast_path_and_fallback() -> None:
    from backend.high_scale.capture import ALL_CAPTURED, insight_capture_mask
    from backend.high_scale.insights import evaluator
    from backend.high_scale.insights.rollup import (
        coverage_sql_for_spans,
        repair_marker_exists_sql,
        repair_marker_hours_sql,
    )

    marker_sql = repair_marker_exists_sql()
    assert "FINAL" not in marker_sql
    assert "FROM request_insight_hourly_v2_repair_marker" in marker_sql
    assert (
        "WHERE service_id={service_id:String} "
        "AND bucket_start >= {min_span:DateTime64(3)} "
        "AND bucket_start < {max_span:DateTime64(3)} LIMIT 1" in marker_sql
    )
    marker_hours_sql = repair_marker_hours_sql()
    assert "FINAL" not in marker_hours_sql
    assert "SELECT DISTINCT toUInt32(toUnixTimestamp(bucket_start)) AS hour" in marker_hours_sql
    assert (
        "FROM request_insight_hourly_v2_repair_marker "
        "PREWHERE service_id={service_id:String} "
        "AND bucket_start >= {min_span:DateTime64(3)} "
        "AND bucket_start < {max_span:DateTime64(3)}" in marker_hours_sql
    )
    marker_hours_spanned_sql = repair_marker_hours_sql([(1000, 4600), (8200, 11800)])
    assert (
        "((bucket_start >= toDateTime(1000, 'UTC') AND bucket_start < toDateTime(4600, 'UTC')) "
        "OR (bucket_start >= toDateTime(8200, 'UTC') AND bucket_start < toDateTime(11800, 'UTC')))"
        in marker_hours_spanned_sql
    )
    shapes_sql = ", ".join(f"'{shape}'" for shape in ROLLUP_SHAPES)
    expected_pk_prewhere = (
        f"PREWHERE service_id={{service_id:String}} AND shape IN ({shapes_sql}) "
        "AND bucket_start >= {coverage_start:DateTime64(3)} "
        "AND bucket_start < {coverage_end:DateTime64(3)}"
    )
    single_span_sql = coverage_sql_for_spans([(1000, 4600)])
    assert f"FROM {ROLLUP_TABLE} WHERE " in single_span_sql
    assert f"AND shape IN ({shapes_sql}) " in single_span_sql
    assert "PREWHERE " not in single_span_sql
    assert "toDateTime(" in single_span_sql
    multi_span_sql = coverage_sql_for_spans([(1000, 4600), (8200, 11800)])
    assert "bucket_start >= toDateTime(1000, 'UTC') AND bucket_start < toDateTime(4600, 'UTC')" in multi_span_sql
    base_single_sql = coverage_sql_for_spans([(1000, 4600)], table=ROLLUP_BASE_TABLE)
    assert (
        f"FROM {ROLLUP_BASE_TABLE} {expected_pk_prewhere} AND ((bucket_start >= toDateTime(1000, 'UTC') AND bucket_start < toDateTime(4600, 'UTC'))) WHERE "
        in base_single_sql
    )
    assert f"FROM {ROLLUP_TABLE} WHERE " in coverage_sql_for_spans([(1000, 4600)], table=ROLLUP_TABLE)
    scoped_sql = coverage_sql_for_spans([(1000, 4600), (8200, 11800)], table=ROLLUP_TABLE, scoped_effective=True)
    assert "WITH latest_markers AS (" in scoped_sql
    assert scoped_sql.count("latest_markers") == 6
    assert "LEFT JOIN" not in scoped_sql
    assert "has_marker" not in scoped_sql
    assert "b.bucket_start NOT IN (SELECT DISTINCT bucket_start FROM latest_markers)" in scoped_sql
    assert "b.bucket_start IN (SELECT DISTINCT bucket_start FROM latest_markers)" in scoped_sql
    assert "(bucket_start, batch_id) IN (SELECT bucket_start, batch_id FROM latest_markers)" in scoped_sql
    assert "NOT IN (" in scoped_sql
    assert "INNER JOIN latest_markers AS m" in scoped_sql
    assert "FROM request_insight_hourly_v2_repair_marker FINAL" not in scoped_sql
    assert (
        "SELECT service_id, bucket_start, batch_id, max(repair_generation) AS repair_generation "
        "FROM request_insight_hourly_v2_repair_marker PREWHERE service_id={service_id:String}" in scoped_sql
    )
    assert "GROUP BY service_id, bucket_start, batch_id" in scoped_sql
    assert (
        f"FROM {ROLLUP_BASE_TABLE} AS b {expected_pk_prewhere} AND ((bucket_start >= toDateTime(1000, 'UTC') AND bucket_start < toDateTime(4600, 'UTC')) OR (bucket_start >= toDateTime(8200, 'UTC') AND bucket_start < toDateTime(11800, 'UTC')))"
        in scoped_sql
    )
    assert (
        f"FROM request_insight_hourly_v2_repair FINAL {expected_pk_prewhere} AND ((bucket_start >= toDateTime(1000, 'UTC') AND bucket_start < toDateTime(4600, 'UTC')) OR (bucket_start >= toDateTime(8200, 'UTC') AND bucket_start < toDateTime(11800, 'UTC'))) "
        "AND (bucket_start, batch_id) IN (SELECT bucket_start, batch_id FROM latest_markers)" in scoped_sql
    )
    assert scoped_sql.count("toDateTime(1000, 'UTC')") == 4
    with pytest.raises(ValueError, match="Unsupported rollup coverage table"):
        coverage_sql_for_spans([(1000, 4600)], table="request_facts")

    end = datetime(2026, 11, 25, 13, 0, tzinfo=UTC)
    w_start = end - timedelta(hours=1)
    b_start = w_start - timedelta(hours=2)
    cov_hours = [int((b_start + timedelta(hours=i)).timestamp()) for i in range(2)]
    all_hours = [*cov_hours, int(w_start.timestamp())]

    for mode, expected_table in (
        ("clean", ROLLUP_BASE_TABLE),
        ("all_marked", ROLLUP_TABLE),
        ("mixed", "mixed"),
        ("malformed_marker", ROLLUP_TABLE),
        ("marker_error", ROLLUP_TABLE),
    ):
        calls: list[tuple[str, dict[str, Any]]] = []

        class _FakeClient:
            def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
                q_params = params or {}
                calls.append((sql, q_params))
                if "/* insight:history */" in sql:
                    return [
                        {
                            "earliest": b_start,
                            "window_total": 100,
                            "window_invalid_status": 0,
                            "baseline_invalid_status": 0,
                            "captured": ALL_CAPTURED,
                            "insight_mask": insight_capture_mask({"url", "status"}),
                            "hours": all_hours,
                            "hour_rows": [5] * len(all_hours),
                            "hour_checksums": [str(h * 7) for h in all_hours],
                        }
                    ]
                if "/* insight:rollup_repair_markers */" in sql:
                    if mode == "marker_error":
                        raise RuntimeError("marker check unavailable")
                    if mode == "all_marked":
                        return [{"hour": str(h)} for h in cov_hours]
                    if mode == "mixed":
                        return [{"hour": str(cov_hours[0])}]
                    if mode == "malformed_marker":
                        return [{"1": 1}]
                    return []
                if "/* insight:rollup_coverage */" in sql:
                    s_ts = int(q_params["coverage_start"].timestamp())
                    e_ts = int(q_params["coverage_end"].timestamp())
                    return [
                        {"shape": shape, "hour": str(h), "covered_rows": "5", "batch_checksum": str(h * 7)}
                        for shape in ROLLUP_SHAPES
                        for h in cov_hours
                        if s_ts <= h < e_ts
                    ]
                if "/* insight:error_spikes_window */" in sql or "/* insight:error_spikes_window_qual */" in sql:
                    return [{"url": "/err"}]
                return []

        service = SimpleNamespace(
            service_id=f"svc-cov-mode-{mode}",
            client=_FakeClient(),
            cursor_secret=b"hs-cov-secret-32-bytes-long!!",
            request_watermark=lambda: end,
        )
        try:
            evaluator._evaluate(
                service,  # type: ignore[arg-type]
                1.0,
                2.0,
                None,
                end.isoformat(),
                False,
                "",
                {},
                frozenset({"url", "status", "timestamp"}),
                bypass_history_cache=True,
            )
        finally:
            evaluator._INSIGHTS_HISTORY_CACHE.clear()
            evaluator._INSIGHTS_HOUR_HISTORY_CACHE.clear()
            evaluator._INSIGHTS_COVERAGE_CACHE.clear()
            evaluator._INSIGHTS_HOUR_COVERAGE_CACHE.clear()

        marker_sql_seen, marker_params = next((q, p) for q, p in calls if "/* insight:rollup_repair_markers */" in q)
        assert "FINAL" not in marker_sql_seen
        assert "SELECT DISTINCT toUInt32(toUnixTimestamp(bucket_start)) AS hour" in marker_sql_seen
        assert "PREWHERE service_id={service_id:String}" in marker_sql_seen
        assert marker_params == {
            "service_id": f"svc-cov-mode-{mode}",
            "min_span": b_start,
            "max_span": w_start,
        }
        cov_calls = [(q, p) for q, p in calls if "/* insight:rollup_coverage */" in q]
        if mode == "mixed":
            assert len(cov_calls) == 2
            base_sql, base_p = next(
                (q, p) for q, p in cov_calls if "latest_markers" not in q and f"FROM {ROLLUP_BASE_TABLE} " in q
            )
            eff_sql, eff_p = next((q, p) for q, p in cov_calls if "WITH latest_markers AS (" in q)
            assert f"FROM {ROLLUP_BASE_TABLE} {expected_pk_prewhere}" in base_sql
            assert "repair FINAL" not in base_sql
            assert (int(base_p["coverage_start"].timestamp()), int(base_p["coverage_end"].timestamp())) == (
                cov_hours[1],
                cov_hours[1] + 3600,
            )
            assert eff_sql.count("latest_markers") == 6
            assert f"FROM request_insight_hourly_v2_repair FINAL {expected_pk_prewhere}" in eff_sql
            assert "AND (bucket_start, batch_id) IN (SELECT bucket_start, batch_id FROM latest_markers)" in eff_sql
            assert "FROM request_insight_hourly_v2_repair_marker FINAL" not in eff_sql
            assert (int(eff_p["coverage_start"].timestamp()), int(eff_p["coverage_end"].timestamp())) == (
                cov_hours[0],
                cov_hours[0] + 3600,
            )
        elif mode in ("all_marked", "malformed_marker"):
            assert len(cov_calls) == 1
            cov_sql_seen = cov_calls[0][0]
            assert "WITH latest_markers AS (" in cov_sql_seen
            assert cov_sql_seen.count("latest_markers") == 6
            assert "LEFT JOIN" not in cov_sql_seen
            assert "INNER JOIN latest_markers AS m" in cov_sql_seen
            assert f"FROM request_insight_hourly_v2_repair FINAL {expected_pk_prewhere}" in cov_sql_seen
            assert "AND (bucket_start, batch_id) IN (SELECT bucket_start, batch_id FROM latest_markers)" in cov_sql_seen
            assert "FROM request_insight_hourly_v2_repair_marker FINAL" not in cov_sql_seen
            assert "max(repair_generation) AS repair_generation" in cov_sql_seen
            assert "GROUP BY service_id, bucket_start, batch_id" in cov_sql_seen
            assert f"FROM {ROLLUP_BASE_TABLE} AS b {expected_pk_prewhere}" in cov_sql_seen
        elif expected_table == ROLLUP_BASE_TABLE:
            assert len(cov_calls) == 1
            cov_sql_seen = cov_calls[0][0]
            assert f"FROM {ROLLUP_BASE_TABLE} {expected_pk_prewhere}" in cov_sql_seen
            assert "WHERE " in cov_sql_seen
        else:
            assert len(cov_calls) == 1
            cov_sql_seen = cov_calls[0][0]
            assert f"FROM {expected_table} WHERE " in cov_sql_seen
            assert f"AND shape IN ({shapes_sql}) " in cov_sql_seen
        err_params = next(p for q, p in calls if "/* insight:error_spikes */" in q)
        assert (err_params["rollup_start"], err_params["rollup_end"]) == (b_start, w_start)


_CHDB_COVERAGE_REPAIR_FAST_PATH_SCRIPT = r"""
import json
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace

import chdb

from backend.high_scale.capture import ALL_CAPTURED, insight_capture_mask
from backend.high_scale.insights import evaluator
from backend.high_scale.insights.rollup import (
    ROLLUP_BASE_TABLE,
    ROLLUP_SHAPES,
    ROLLUP_TABLE,
    coverage_sql_for_spans,
)
from tests.high_scale.conftest import clickhouse_single_node_ddl

session = chdb.session.Session()
session.query("CREATE DATABASE IF NOT EXISTS fla_cov_fast_path")
session.query("USE fla_cov_fast_path")
for stmt in clickhouse_single_node_ddl():
    session.query(stmt)
for _alter in (
    "ALTER TABLE request_aggregates ADD COLUMN IF NOT EXISTS w_request_count Float64 DEFAULT 0",
    "ALTER TABLE request_aggregates_v2 ADD COLUMN IF NOT EXISTS w_request_count Float64 DEFAULT 0",
    "ALTER TABLE request_aggregates_1h_v2 ADD COLUMN IF NOT EXISTS w_request_count Float64 DEFAULT 0",
    "ALTER TABLE request_aggregates_1h_v2_marker ADD COLUMN IF NOT EXISTS source_w_requests Float64 DEFAULT 0",
):
    session.query(_alter)

b_ok = "00000000-0000-0000-0000-000000000401"
b_rep = "00000000-0000-0000-0000-000000000402"
b_pending = "00000000-0000-0000-0000-000000000403"
for bid, state in ((b_ok, "visible"), (b_rep, "visible"), (b_pending, "pending")):
    session.query(
        "INSERT INTO high_scale_batch_publications "
        "(batch_id, service_id, domain, generation, batch_digest, expected_rows, visible_rows, quorum_acked, publication_state, manifest_version) "
        f"VALUES ('{bid}', 'svc-cov', 'request', 1, 'd', 5, {5 if state == 'visible' else 0}, 1, '{state}', 2)"
    )

for shape in ROLLUP_SHAPES:
    session.query(
        "INSERT INTO request_insight_hourly_v2 "
        "(service_id, bucket_start, shape, batch_id, publication_state, url, country, request_count, row_count) VALUES "
        f"('svc-cov', '2026-11-25 10:00:00', '{shape}', '{b_ok}', 'visible', '/', 'US', 5.0, 5), "
        f"('svc-cov', '2026-11-25 10:00:00', '{shape}', '{b_pending}', 'pending', '/', 'US', 99.0, 99), "
        f"('svc-cov', '2026-11-25 11:00:00', '{shape}', '{b_rep}', 'visible', '/', 'US', 5.0, 5)"
    )

# Markers outside [10:00, 12:00) or for another service must NOT trigger fallback.
session.query(
    "INSERT INTO request_insight_hourly_v2_repair_marker "
    "(service_id, bucket_start, batch_id, repair_generation, source_checksum) VALUES "
    f"('svc-cov', '2026-11-25 09:00:00', '{b_ok}', 1, 'c0'), "
    f"('svc-cov', '2026-11-25 12:00:00', '{b_ok}', 1, 'c2'), "
    f"('svc-other', '2026-11-25 10:00:00', '{b_ok}', 1, 'co')"
)


def _bind(sql: str, params: dict) -> str:
    bound = sql
    for key, val in params.items():
        if isinstance(val, datetime):
            ts = val.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S")
            bound = bound.replace(f"{{{key}:DateTime64(3)}}", f"toDateTime64('{ts}', 3, 'UTC')")
        else:
            escaped = str(val).replace("\\", "\\\\").replace("'", "\\'")
            bound = bound.replace(f"{{{key}:String}}", f"'{escaped}'")
    return bound


def _query_rows(sql: str, params: dict, analyzer: int = 1, *, join_use_nulls: int = 0) -> list[dict]:
    res = session.query(
        f"{_bind(sql, params)} SETTINGS enable_analyzer = {analyzer}, join_use_nulls = {join_use_nulls}",
        "JSONEachRow",
    )
    return [json.loads(line) for line in str(res).splitlines() if line.strip()]


def _batch_checksum(batch_id: str, row_count: int) -> str:
    return str(
        session.query(
            f"SELECT cityHash64(toUUID('{batch_id}')) * toUInt64({row_count})",
            "TabSeparated",
        )
    ).strip()


def _sorted_cov(rows: list[dict]) -> list[tuple[str, int, int, int]]:
    return sorted(
        (str(r["shape"]), int(str(r["hour"])), int(str(r["covered_rows"])), int(str(r["batch_checksum"])))
        for r in rows
    )


b_start = datetime(2026, 11, 25, 10, 0, tzinfo=UTC)
w_start = datetime(2026, 11, 25, 12, 0, tzinfo=UTC)
end = datetime(2026, 11, 25, 13, 0, tzinfo=UTC)
h10 = int(b_start.timestamp())
h11 = int((b_start + timedelta(hours=1)).timestamp())
cs_ok_5 = _batch_checksum(b_ok, 5)
cs_rep_5 = _batch_checksum(b_rep, 5)
cs_rep_7 = _batch_checksum(b_rep, 7)
cov_params = {"service_id": "svc-cov", "coverage_start": b_start, "coverage_end": w_start}
spans = [(h10, int(w_start.timestamp()))]

# (a) Repair-marker-free range: base table matches _effective identically under analyzer 0 and 1.
for analyzer in (0, 1):
    base_rows = _sorted_cov(_query_rows(coverage_sql_for_spans(spans, table=ROLLUP_BASE_TABLE), cov_params, analyzer))
    eff_rows = _sorted_cov(_query_rows(coverage_sql_for_spans(spans, table=ROLLUP_TABLE), cov_params, analyzer))
    assert base_rows == eff_rows and len(base_rows) == 2 * len(ROLLUP_SHAPES), (analyzer, base_rows, eff_rows)
    assert all(r[2] == 5 for r in base_rows)


def _eval_with_chdb(
    *,
    hour_rows: list[int],
    hour_checksums: list[str],
    eval_window_hours: float,
    eval_baseline_hours: float,
    eval_end: datetime,
) -> list[tuple[str, dict]]:
    calls: list[tuple[str, dict]] = []
    eval_w_start = eval_end - timedelta(hours=eval_window_hours)
    eval_b_start = eval_w_start - timedelta(hours=eval_baseline_hours)
    eval_hours = [int((eval_b_start + timedelta(hours=i)).timestamp()) for i in range(int(eval_baseline_hours + eval_window_hours))]

    class _ChdbEvalClient:
        def execute(self, sql: str, params: dict | None = None) -> list[dict]:
            q_params = params or {}
            calls.append((sql, q_params))
            if "/* insight:history */" in sql:
                return [
                    {
                        "earliest": eval_b_start,
                        "window_total": 100,
                        "window_invalid_status": 0,
                        "baseline_invalid_status": 0,
                        "captured": ALL_CAPTURED,
                        "insight_mask": insight_capture_mask({"url", "status"}),
                        "hours": eval_hours,
                        "hour_rows": hour_rows,
                        "hour_checksums": hour_checksums,
                    }
                ]
            if "/* insight:rollup_repair_markers */" in sql or "/* insight:rollup_coverage */" in sql:
                return _query_rows(sql, q_params, analyzer=1)
            if "/* insight:error_spikes_window */" in sql or "/* insight:error_spikes_window_qual */" in sql:
                return [{"url": "/err"}]
            return []

    svc = SimpleNamespace(
        service_id="svc-cov",
        client=_ChdbEvalClient(),
        cursor_secret=b"hs-cov-secret-32-bytes-long!!",
        request_watermark=lambda: eval_end,
    )
    try:
        evaluator._evaluate(
            svc,
            eval_window_hours,
            eval_baseline_hours,
            None,
            eval_end.isoformat(),
            False,
            "",
            {},
            frozenset({"url", "status", "timestamp"}),
            bypass_history_cache=True,
        )
    finally:
        evaluator._INSIGHTS_HISTORY_CACHE.clear()
        evaluator._INSIGHTS_HOUR_HISTORY_CACHE.clear()
        evaluator._INSIGHTS_COVERAGE_CACHE.clear()
        evaluator._INSIGHTS_HOUR_COVERAGE_CACHE.clear()
    return calls


clean_calls = _eval_with_chdb(
    hour_rows=[5, 5, 5],
    hour_checksums=[cs_ok_5, cs_rep_5, cs_ok_5],
    eval_window_hours=1.0,
    eval_baseline_hours=2.0,
    eval_end=end,
)
clean_marker_sql = next(q for q, _ in clean_calls if "/* insight:rollup_repair_markers */" in q)
assert "FINAL" not in clean_marker_sql
clean_cov_sql = next(q for q, _ in clean_calls if "/* insight:rollup_coverage */" in q)
assert f"FROM {ROLLUP_BASE_TABLE} PREWHERE service_id={{service_id:String}} AND shape IN (" in clean_cov_sql
clean_err_params = next(p for q, p in clean_calls if "/* insight:error_spikes */" in q)
assert (clean_err_params["rollup_start"], clean_err_params["rollup_end"]) == (b_start, w_start)

# (b) Add two repair generations at 11:00 (gen 1 stale=99, gen 2 latest=7 duplicated twice vs base=5).
for shape in ROLLUP_SHAPES:
    session.query(
        "INSERT INTO request_insight_hourly_v2_repair "
        "(service_id, bucket_start, shape, batch_id, publication_state, url, country, request_count, row_count, repair_generation, source_checksum) VALUES "
        f"('svc-cov', '2026-11-25 11:00:00', '{shape}', '{b_rep}', 'visible', '/', 'US', 99.0, 99, 1, 'r1'), "
        f"('svc-cov', '2026-11-25 11:00:00', '{shape}', '{b_rep}', 'visible', '/', 'US', 7.0, 7, 2, 'r2'), "
        f"('svc-cov', '2026-11-25 11:00:00', '{shape}', '{b_rep}', 'visible', '/', 'US', 7.0, 7, 2, 'r2')"
    )
session.query(
    "INSERT INTO request_insight_hourly_v2_repair_marker "
    "(service_id, bucket_start, batch_id, repair_generation, source_checksum) VALUES "
    f"('svc-cov', '2026-11-25 11:00:00', '{b_rep}', 1, 'r1'), "
    f"('svc-cov', '2026-11-25 11:00:00', '{b_rep}', 2, 'r2'), "
    f"('svc-cov', '2026-11-25 11:00:00', '{b_rep}', 2, 'r2')"
)

repaired_calls = _eval_with_chdb(
    hour_rows=[5, 7, 5],
    hour_checksums=[cs_ok_5, cs_rep_7, cs_ok_5],
    eval_window_hours=1.0,
    eval_baseline_hours=2.0,
    eval_end=end,
)
repaired_marker_sql = next(q for q, _ in repaired_calls if "/* insight:rollup_repair_markers */" in q)
assert "FINAL" not in repaired_marker_sql
assert "SELECT DISTINCT toUInt32(toUnixTimestamp(bucket_start)) AS hour" in repaired_marker_sql
assert "PREWHERE service_id={service_id:String}" in repaired_marker_sql
repaired_cov_calls = [(q, p) for q, p in repaired_calls if "/* insight:rollup_coverage */" in q]
assert len(repaired_cov_calls) == 2
clean_leg_sql, clean_leg_params = next(
    (q, p) for q, p in repaired_cov_calls if "latest_markers" not in q
)
repaired_cov_sql, repaired_leg_params = next(
    (q, p) for q, p in repaired_cov_calls if "WITH latest_markers AS (" in q
)
assert f"FROM {ROLLUP_BASE_TABLE} PREWHERE service_id={{service_id:String}} AND shape IN (" in clean_leg_sql
assert "repair FINAL" not in clean_leg_sql
assert (clean_leg_params["coverage_start"], clean_leg_params["coverage_end"]) == (
    b_start,
    datetime(2026, 11, 25, 11, 0, tzinfo=UTC),
)
assert repaired_cov_sql.count("latest_markers") == 6
assert "LEFT JOIN" not in repaired_cov_sql
assert "INNER JOIN latest_markers AS m" in repaired_cov_sql
assert "b.bucket_start NOT IN (SELECT DISTINCT bucket_start FROM latest_markers)" in repaired_cov_sql
assert "AND (bucket_start, batch_id) IN (SELECT bucket_start, batch_id FROM latest_markers)" in repaired_cov_sql
assert "FROM request_insight_hourly_v2_repair FINAL PREWHERE service_id={service_id:String} AND shape IN (" in repaired_cov_sql
assert "FROM request_insight_hourly_v2_repair_marker FINAL" not in repaired_cov_sql
assert "max(repair_generation) AS repair_generation" in repaired_cov_sql
assert "GROUP BY service_id, bucket_start, batch_id" in repaired_cov_sql
assert (repaired_leg_params["coverage_start"], repaired_leg_params["coverage_end"]) == (
    datetime(2026, 11, 25, 11, 0, tzinfo=UTC),
    w_start,
)
repaired_err_params = next(p for q, p in repaired_calls if "/* insight:error_spikes */" in q)
assert (repaired_err_params["rollup_start"], repaired_err_params["rollup_end"]) == (b_start, w_start)

# Direct _effective and scoped parity across analyzer 0 and 1 sees repaired count 7 at 11:00 (not base 5 or stale 99).
for analyzer in (0, 1):
    base_rows = _sorted_cov(_query_rows(coverage_sql_for_spans(spans, table=ROLLUP_BASE_TABLE), cov_params, analyzer))
    eff_rows = _sorted_cov(_query_rows(coverage_sql_for_spans(spans, table=ROLLUP_TABLE), cov_params, analyzer))
    scoped_rows = _sorted_cov(
        _query_rows(coverage_sql_for_spans(spans, table=ROLLUP_TABLE, scoped_effective=True), cov_params, analyzer)
    )
    assert base_rows != eff_rows
    assert scoped_rows == eff_rows
    h10_rows = [r for r in eff_rows if r[1] == h10]
    h11_rows = [r for r in eff_rows if r[1] == h11]
    assert len(h10_rows) == len(ROLLUP_SHAPES) and all(r[2] == 5 for r in h10_rows)
    assert len(h11_rows) == len(ROLLUP_SHAPES) and all(r[2] == 7 for r in h11_rows)

# Single-hour range [10:00, 11:00) excludes the 11:00 repair marker and still uses the base table.
h10_calls = _eval_with_chdb(
    hour_rows=[5, 7],
    hour_checksums=[cs_ok_5, cs_rep_7],
    eval_window_hours=1.0,
    eval_baseline_hours=1.0,
    eval_end=w_start,
)
h10_cov_sql = next(q for q, _ in h10_calls if "/* insight:rollup_coverage */" in q)
assert f"FROM {ROLLUP_BASE_TABLE} PREWHERE service_id={{service_id:String}} AND shape IN (" in h10_cov_sql
h10_err_params = next(p for q, p in h10_calls if "/* insight:error_spikes */" in q)
assert (h10_err_params["rollup_start"], h10_err_params["rollup_end"]) == (b_start, datetime(2026, 11, 25, 11, 0, tzinfo=UTC))

# (c) Verify unknown shape exclusion, orphan repair exclusion, generation-0 marker handling,
# and join_use_nulls=1 parity across analyzer 0 and 1.
b_gen0 = "00000000-0000-0000-0000-000000000404"
b_orphan = "00000000-0000-0000-0000-000000000405"
for bid in (b_gen0, b_orphan):
    session.query(
        "INSERT INTO high_scale_batch_publications "
        "(batch_id, service_id, domain, generation, batch_digest, expected_rows, visible_rows, quorum_acked, publication_state, manifest_version) "
        f"VALUES ('{bid}', 'svc-cov', 'request', 1, 'd', 4, 4, 1, 'visible', 2)"
    )
session.query(
    "INSERT INTO request_insight_hourly_v2 "
    "(service_id, bucket_start, shape, batch_id, publication_state, url, country, request_count, row_count) VALUES "
    f"('svc-cov', '2026-11-25 10:00:00', 'legacy_unused_shape', '{b_ok}', 'visible', '/', 'US', 99.0, 99), "
    f"('svc-cov', '2026-11-25 11:00:00', 'url_status', '{b_gen0}', 'visible', '/', 'US', 3.0, 3), "
    f"('svc-cov', '2026-11-25 11:00:00', 'url_status', '{b_orphan}', 'visible', '/', 'US', 2.0, 2)"
)
session.query(
    "INSERT INTO request_insight_hourly_v2_repair "
    "(service_id, bucket_start, shape, batch_id, publication_state, url, country, request_count, row_count, repair_generation, source_checksum) VALUES "
    f"('svc-cov', '2026-11-25 11:00:00', 'url_status', '{b_gen0}', 'visible', '/', 'US', 4.0, 4, 0, 'g0'), "
    f"('svc-cov', '2026-11-25 11:00:00', 'url_status', '{b_gen0}', 'visible', '/', 'US', 4.0, 4, 0, 'g0'), "
    f"('svc-cov', '2026-11-25 11:00:00', 'url_status', '{b_orphan}', 'visible', '/', 'US', 88.0, 88, 1, 'orph')"
)
session.query(
    "INSERT INTO request_insight_hourly_v2_repair_marker "
    "(service_id, bucket_start, batch_id, repair_generation, source_checksum) VALUES "
    f"('svc-cov', '2026-11-25 11:00:00', '{b_gen0}', 0, 'g0')"
)
for analyzer in (0, 1):
    for nulls in (0, 1):
        eff_c = _sorted_cov(
            _query_rows(coverage_sql_for_spans(spans, table=ROLLUP_TABLE), cov_params, analyzer, join_use_nulls=nulls)
        )
        scoped_c = _sorted_cov(
            _query_rows(
                coverage_sql_for_spans(spans, table=ROLLUP_TABLE, scoped_effective=True),
                cov_params,
                analyzer,
                join_use_nulls=nulls,
            )
        )
        assert scoped_c == eff_c, (analyzer, nulls, scoped_c, eff_c)
        assert all(r[0] in ROLLUP_SHAPES for r in scoped_c)
        # h11 url_status has b_rep=7 (repaired gen 2 deduped) + b_gen0=4 (repaired gen 0 deduped) + b_orphan=2 (base).
        h11_url_status = [r for r in scoped_c if r[1] == h11 and r[0] == "url_status"]
        assert len(h11_url_status) == 1 and h11_url_status[0][2] == 13, h11_url_status
        assert len([r for r in scoped_c if r[1] == h10]) == len(ROLLUP_SHAPES)

print("CHDB_COVERAGE_REPAIR_FAST_PATH_OK")
"""


def test_coverage_sql_repair_marker_fast_path_chdb_parity() -> None:
    _run_chdb_script(_CHDB_COVERAGE_REPAIR_FAST_PATH_SCRIPT, marker="CHDB_COVERAGE_REPAIR_FAST_PATH_OK")


def test_insights_evaluate_passes_query_aggregates_true(monkeypatch: pytest.MonkeyPatch) -> None:
    from backend.high_scale import network as hs_network
    from backend.high_scale.insights import evaluator as hs_eval

    seen: list[bool] = []

    def _fake_est(
        _client: Any,
        _sid: str,
        _start: datetime | None,
        _end: datetime | None,
        *,
        query_aggregates: bool = False,
    ) -> float | None:
        seen.append(query_aggregates)
        return 100.0

    class _FakeRealClient:
        _http = SimpleNamespace(_transport=object())

        def execute(self, _sql: str, _params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            return []

    monkeypatch.setattr(hs_network, "_hs_estimated_window_rows", _fake_est)
    monkeypatch.setattr("backend.config.load_config", lambda _sid: None)
    monkeypatch.setattr(hs_eval, "plan_execution", lambda *_a, **_kw: ([], []))
    hs_eval._INSIGHTS_HISTORY_CACHE.clear()
    svc = SimpleNamespace(service_id="svc-ins-qagg", client=_FakeRealClient())
    hs_eval._evaluate(
        svc,  # type: ignore[arg-type]
        window_hours=1.0,
        baseline_hours=1.0,
        clamp_start="2026-12-20T10:00:00Z",
        clamp_end="2026-12-20T12:00:00Z",
        mask_ips=False,
        filter_clause="",
        filter_params={},
        enabled_fields=frozenset({"timestamp", "url", "country", "ip"}),
        bypass_history_cache=True,
    )
    assert seen == [True]


def test_cache_collapse_detail_uses_url_cache_rollup_with_chdb_parity() -> None:
    from chdb.session import Session

    from backend.core.clickhouse.client import batch_delete_generation
    from backend.high_scale.insights import evaluator as hs_eval
    from backend.models.analytics import CacheCollapseDetailRequest
    from backend.repositories.utils.response_cache import client_cache_token

    hs_eval._INSIGHTS_HOUR_HISTORY_CACHE.clear()
    hs_eval._INSIGHTS_HOUR_COVERAGE_CACHE.clear()

    class _ChdbRealClient:
        enable_hourly_rollups = True

        def __init__(self, db: Any) -> None:
            self._db = db
            self.calls: list[tuple[str, dict[str, Any]]] = []
            self._http = SimpleNamespace(_transport=object())

        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            bound = dict(params or {})
            self.calls.append((sql, bound))
            rendered = sql
            for key, val in bound.items():
                if isinstance(val, datetime):
                    lit = f"toDateTime64('{val.astimezone(UTC).strftime('%Y-%m-%d %H:%M:%S.%f')}', 3, 'UTC')"
                    rendered = rendered.replace(f"{{{key}:DateTime64(3)}}", lit)
                else:
                    rendered = rendered.replace(f"{{{key}:String}}", f"'{val}'")
            raw = str(self._db.query(rendered, "JSONEachRow")).strip()
            return [json.loads(line) for line in raw.splitlines() if line]

    batch = "00000000-0000-0000-0000-000000000011"
    agg_batch = "00000000-0000-0000-0000-000000000012"
    try:
        with Session() as db:
            db.query(
                "CREATE TABLE high_scale_batch_publications "
                "(service_id String, domain String, generation String, batch_id UUID, "
                "publication_state String, manifest_version UInt64) "
                "ENGINE=ReplacingMergeTree(manifest_version) ORDER BY (service_id, domain, generation, batch_id)"
            )
            db.query(
                "CREATE TABLE request_facts "
                "(service_id String, publication_state String, batch_id UUID, "
                "event_timestamp DateTime64(3, 'UTC'), custom_fields Map(String, String), "
                "url String, client_ip String) ENGINE=MergeTree ORDER BY (service_id, event_timestamp)"
            )
            db.query(
                "CREATE TABLE request_insight_hourly_v2 "
                "(service_id String, bucket_start DateTime('UTC'), shape String, batch_id UUID, "
                "publication_state String, url String, cf_cache String, request_count Float64, row_count UInt64) "
                "ENGINE=MergeTree ORDER BY (service_id, shape, bucket_start, batch_id, publication_state, url, cf_cache)"
            )
            db.query(
                "CREATE TABLE request_insight_hourly_v2_repair "
                "(service_id String, bucket_start DateTime('UTC'), shape String, batch_id UUID, "
                "publication_state String, url String, cf_cache String, request_count Float64, row_count UInt64, "
                "repair_generation UInt64, source_checksum String) "
                "ENGINE=ReplacingMergeTree(repair_generation) "
                "ORDER BY (service_id, shape, bucket_start, batch_id, publication_state, url, cf_cache)"
            )
            db.query(
                "CREATE TABLE request_insight_hourly_v2_repair_marker "
                "(service_id String, bucket_start DateTime('UTC'), batch_id UUID, "
                "repair_generation UInt64, source_checksum String, built_at UInt64 DEFAULT 0) "
                "ENGINE=ReplacingMergeTree(repair_generation) ORDER BY (service_id, bucket_start, batch_id)"
            )
            db.query(
                "CREATE TABLE request_aggregates "
                "(service_id String, bucket_start DateTime('UTC'), dimension String, value String, "
                "request_count UInt64, w_request_count Float64 DEFAULT 0, batch_id UUID, publication_state String) "
                "ENGINE=MergeTree ORDER BY (service_id, bucket_start)"
            )
            db.query(
                "CREATE TABLE request_aggregates_1h_v2 "
                "(service_id String, bucket_start DateTime('UTC'), dimension String, value String, "
                "request_count UInt64, w_request_count Float64 DEFAULT 0, generation UInt64) "
                "ENGINE=MergeTree ORDER BY (service_id, dimension, bucket_start)"
            )
            db.query(
                "CREATE TABLE request_aggregates_1h_v2_marker "
                "(service_id String, bucket_start DateTime('UTC'), generation UInt64, built_at UInt64, "
                "source_w_requests Float64 DEFAULT 0) "
                "ENGINE=MergeTree ORDER BY (service_id, bucket_start)"
            )
            db.query(
                "CREATE TABLE request_aggregates_1h_v2_dirty "
                "(service_id String, bucket_start DateTime('UTC'), dirty_at UInt64) "
                "ENGINE=MergeTree ORDER BY (service_id, bucket_start)"
            )
            db.query(
                f"INSERT INTO high_scale_batch_publications VALUES "
                f"('svc-cc','request','1','{batch}','visible',1),"
                f"('svc-cc','request_aggregate','1','{agg_batch}','visible',1)"
            )
            # 3 whole hours: 10:00 (baseline, covered), 11:00 (baseline, uncovered), 12:00 (window, covered).
            # request_count matches unsampled weight (1.0 per row) so rollup and raw share one exact unit.
            db.query(
                f"INSERT INTO request_facts VALUES "
                f"('svc-cc','visible','{batch}','2026-12-20 10:05:00',map('cache','HIT','pop','SJC','status','200'),'/hot','198.51.100.1'),"
                f"('svc-cc','visible','{batch}','2026-12-20 10:15:00',map('cache','HIT','pop','SJC','status','200'),'/hot','198.51.100.1'),"
                f"('svc-cc','visible','{batch}','2026-12-20 11:05:00',map('cache','MISS','pop','SJC','status','200'),'/hot','198.51.100.2'),"
                f"('svc-cc','visible','{batch}','2026-12-20 12:05:00',map('cache','MISS','pop','SJC','status','500'),'/hot','198.51.100.3'),"
                f"('svc-cc','visible','{batch}','2026-12-20 12:15:00',map('cache','PASS','pop','SJC','status','200'),'/hot','198.51.100.4')"
            )
            db.query(
                f"INSERT INTO request_insight_hourly_v2 VALUES "
                f"('svc-cc','2026-12-20 10:00:00','url_cache','{batch}','visible','/hot','HIT',2.0,2),"
                f"('svc-cc','2026-12-20 12:00:00','url_cache','{batch}','visible','/hot','MISS',1.0,1),"
                f"('svc-cc','2026-12-20 12:00:00','url_cache','{batch}','visible','/hot','PASS',1.0,1)"
            )
            db.query(
                f"INSERT INTO request_aggregates "
                f"(service_id, bucket_start, dimension, value, request_count, batch_id, publication_state) VALUES "
                f"('svc-cc','2026-12-20 10:00:00','cache','HIT',2,'{agg_batch}','visible'),"
                f"('svc-cc','2026-12-20 11:00:00','cache','MISS',1,'{agg_batch}','visible'),"
                f"('svc-cc','2026-12-20 12:00:00','cache','MISS',2,'{agg_batch}','visible')"
            )
            client = _ChdbRealClient(db)
            svc = SimpleNamespace(service_id="svc-cc", client=client)
            req_long = CacheCollapseDetailRequest(url="/hot", window_size_hrs=1.0, baseline_hours=48.0)
            req_short = CacheCollapseDetailRequest(url="/hot", window_size_hrs=1.0, baseline_hours=2.0)

            # Baseline (cold caches): reads purely from request_facts.
            cold_short = hs_eval.cache_collapse_detail_endpoint(
                svc,
                req_short,
                "2026-12-20T10:00:00Z",
                "2026-12-20T13:00:00Z",  # type: ignore[arg-type]
            ).model_dump(by_alias=True)
            assert all("request_insight_hourly_v2" not in sql for sql, _ in client.calls)
            client.calls.clear()

            # Compute exact checksum for batch via chdb so caches match real evaluation.
            cs_1 = int(
                json.loads(str(db.query(f"SELECT toString(cityHash64(toUUID('{batch}'))) AS c", "JSONEachRow")))["c"]
            )
            del_gen = batch_delete_generation()
            tok = client_cache_token(client)
            for h_dt, cnt in (
                (datetime(2026, 12, 20, 10, 0, tzinfo=UTC), 2),
                (datetime(2026, 12, 20, 12, 0, tzinfo=UTC), 2),
            ):
                h_ts = int(h_dt.timestamp())
                raw_cs = str(cs_1 * cnt)
                hs_eval._INSIGHTS_HOUR_HISTORY_CACHE[("svc-cc", tok, del_gen, h_ts)] = {
                    "row_count": cnt,
                    "batch_checksum": raw_cs,
                    "requests": cnt,
                }
                hs_eval._INSIGHTS_HOUR_COVERAGE_CACHE[("svc-cc", tok, del_gen, h_ts, cnt, raw_cs)] = [
                    {"shape": "url_cache", "covered_rows": cnt, "batch_checksum": raw_cs}
                ]

            # Short window (<= 48h): rates uses rollup for covered hours + raw only for 11:00; timeline stays raw.
            warm_short = hs_eval.cache_collapse_detail_endpoint(
                svc,
                req_short,
                "2026-12-20T10:00:00Z",
                "2026-12-20T13:00:00Z",  # type: ignore[arg-type]
            ).model_dump(by_alias=True)
            assert warm_short == cold_short
            rates_sql = next(sql for sql, _ in client.calls if "cache_collapse_rates" in sql)
            tl_sql = next(sql for sql, _ in client.calls if "cache_collapse_timeline" in sql)
            assert ROLLUP_TABLE not in rates_sql
            assert "request_insight_hourly_v2" in rates_sql
            assert "request_insight_hourly_v2_repair" in rates_sql
            assert "request_insight_hourly_v2_repair_marker" in rates_sql
            assert "PREWHERE" in rates_sql
            assert "shape = 'url_cache'" in rates_sql
            assert "sumIf(request_count" in rates_sql
            assert "row_count" not in rates_sql
            rollup_rates_part, raw_rates_part = rates_sql.split(") AS eff", 1)
            assert "url = {url:String}" not in rollup_rates_part
            assert "WHERE url = {url:String}" in raw_rates_part
            assert "toDateTime(1797760800, 'UTC')" in rollup_rates_part
            assert "toDateTime(1797768000, 'UTC')" in rollup_rates_part
            assert "toDateTime(1797764400, 'UTC')" in raw_rates_part  # 2026-12-20 11:00:00 UTC uncovered hour only
            assert "request_insight_hourly_v2" not in tl_sql
            client.calls.clear()

            # Long window (> 48h, hourly timeline): both rates and timeline use rollup for covered hours.
            long_res = hs_eval.cache_collapse_detail_endpoint(
                svc,
                req_long,
                "2026-12-20T10:00:00Z",
                "2026-12-20T13:00:00Z",  # type: ignore[arg-type]
            ).model_dump(by_alias=True)
            long_tl_sql = next(sql for sql, _ in client.calls if "cache_collapse_timeline" in sql)
            assert ROLLUP_TABLE not in long_tl_sql
            assert "request_insight_hourly_v2" in long_tl_sql
            assert "PREWHERE" in long_tl_sql
            assert "shape = 'url_cache'" in long_tl_sql
            assert "sum(request_count)" in long_tl_sql
            assert "row_count" not in long_tl_sql
            assert long_res["breakdown"] == cold_short["breakdown"]
            assert [(p["bucket"], p["total_requests"], p["real_hits"], p["misses"]) for p in long_res["timeline"]] == [
                ("2026-12-20T10:00:00.000Z", 2, 2, 0),
                ("2026-12-20T11:00:00.000Z", 1, 0, 1),
                ("2026-12-20T12:00:00.000Z", 2, 0, 1),
            ]
            # Verify all-covered hours skip request_facts completely in rates and timeline.
            h11_ts = int(datetime(2026, 12, 20, 11, 0, tzinfo=UTC).timestamp())
            db.query(
                f"INSERT INTO request_insight_hourly_v2 VALUES "
                f"('svc-cc','2026-12-20 11:00:00','url_cache','{batch}','visible','/hot','MISS',1.0,1)"
            )
            h11_cs = str(cs_1)
            hs_eval._INSIGHTS_HOUR_HISTORY_CACHE[("svc-cc", tok, del_gen, h11_ts)] = {
                "row_count": 1,
                "batch_checksum": h11_cs,
                "requests": 1,
            }
            hs_eval._INSIGHTS_HOUR_COVERAGE_CACHE[("svc-cc", tok, del_gen, h11_ts, 1, h11_cs)] = [
                {"shape": "url_cache", "covered_rows": 1, "batch_checksum": h11_cs}
            ]
            client.calls.clear()
            all_cov_res = hs_eval.cache_collapse_detail_endpoint(
                svc,
                req_long,
                "2026-12-20T10:00:00Z",
                "2026-12-20T13:00:00Z",  # type: ignore[arg-type]
            ).model_dump(by_alias=True)
            assert all_cov_res["breakdown"] == cold_short["breakdown"]
            all_rates_sql = next(sql for sql, _ in client.calls if "cache_collapse_rates" in sql)
            all_tl_sql = next(sql for sql, _ in client.calls if "cache_collapse_timeline" in sql)
            assert "request_facts" not in all_rates_sql
            assert "request_facts" not in all_tl_sql
            assert ROLLUP_TABLE not in all_rates_sql and ROLLUP_TABLE not in all_tl_sql
            assert "row_count" not in all_rates_sql and "row_count" not in all_tl_sql
            assert "request_count" in all_rates_sql and "request_count" in all_tl_sql
            assert any(
                "cache_collapse_misses" in sql and "request_facts" in sql and "LIMIT 50" in sql
                for sql, _ in client.calls
            )
            assert len(long_res["recent_misses"]) == 2
            client.calls.clear()

            # Stale cached hour request count forces fallback to request_facts.
            h10 = int(datetime(2026, 12, 20, 10, 0, tzinfo=UTC).timestamp())
            hs_eval._INSIGHTS_HOUR_HISTORY_CACHE[("svc-cc", tok, del_gen, h10)]["requests"] = 99
            stale_res = hs_eval.cache_collapse_detail_endpoint(
                svc,
                req_long,
                "2026-12-20T10:00:00Z",
                "2026-12-20T13:00:00Z",  # type: ignore[arg-type]
            ).model_dump(by_alias=True)
            assert stale_res["breakdown"] == cold_short["breakdown"]
            stale_tl_sql, stale_tl_params = next(
                (sql, params) for sql, params in client.calls if "cache_collapse_timeline" in sql
            )
            rollup_tl_part, raw_tl_part = stale_tl_sql.split(") AS eff", 1)
            assert "1797760800" not in rollup_tl_part
            assert "toDateTime(1797760800, 'UTC')" in raw_tl_part
            assert stale_tl_params["tl_rollup_start"] == datetime(2026, 12, 20, 11, 0, tzinfo=UTC)
            assert stale_tl_params["tl_rollup_end"] == datetime(2026, 12, 20, 13, 0, tzinfo=UTC)
    finally:
        hs_eval._INSIGHTS_HOUR_HISTORY_CACHE.clear()
        hs_eval._INSIGHTS_HOUR_COVERAGE_CACHE.clear()


def test_insights_hour_history_pg_cache_roundtrip_guards_and_fallback(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    import logging
    from contextlib import contextmanager

    from backend.core.clickhouse import client as ch_client_mod
    from backend.high_scale.capture import ALL_CAPTURED, insight_capture_mask
    from backend.high_scale.insights import evaluator as hs_eval
    from backend.high_scale.postgres_control import SCHEMA_DDL, insights_hour_cache
    from backend.repositories.utils.response_cache import client_cache_token
    from tests.high_scale._ch_test_helpers import ALL_FIELDS

    assert "CREATE TABLE IF NOT EXISTS high_scale_insights_hour_history" in SCHEMA_DDL
    assert "PRIMARY KEY (service_id, del_gen, table_name, hour_epoch)" in SCHEMA_DDL

    class _FakePgCursor:
        def __init__(self, store: dict[tuple[str, int, str, int], dict[str, Any]]) -> None:
            self._store = store

        def __enter__(self) -> _FakePgCursor:
            return self

        def __exit__(self, *_exc: object) -> None:
            return None

        def executemany(self, _sql: str, rows: list[tuple[Any, ...]]) -> None:
            for (
                sid,
                dg,
                tbl,
                h_ep,
                empty,
                row_count,
                batch_checksum,
                earliest,
                hour_total,
                min_sample_prob,
                invalid_status,
                captured,
                insight_mask,
                requests,
            ) in rows:
                self._store[(sid, dg, tbl, h_ep)] = {
                    "hour_epoch": h_ep,
                    "empty": empty,
                    "row_count": row_count,
                    "batch_checksum": batch_checksum,
                    "earliest": earliest,
                    "hour_total": hour_total,
                    "min_sample_prob": min_sample_prob,
                    "invalid_status": invalid_status,
                    "captured": captured,
                    "insight_mask": insight_mask,
                    "requests": requests,
                }

    class _FakePgResult:
        def __init__(self, rows: list[dict[str, Any]], rowcount: int = 0) -> None:
            self._rows = rows
            self.rowcount = rowcount

        def fetchall(self) -> list[dict[str, Any]]:
            return self._rows

    class _FakePgConn:
        def __init__(
            self,
            store: dict[tuple[str, int, str, int], dict[str, Any]],
            *,
            fail_reads: bool = False,
            fail_writes: bool = False,
        ) -> None:
            self._store = store
            self._fail_reads = fail_reads
            self._fail_writes = fail_writes

        @contextmanager
        def transaction(self) -> Iterator[None]:
            yield

        def cursor(self) -> _FakePgCursor:
            if self._fail_writes:

                class _FailWriteCursor(_FakePgCursor):
                    def executemany(self, _sql: str, _rows: list[tuple[Any, ...]]) -> None:
                        raise RuntimeError("pg write blip")

                return _FailWriteCursor(self._store)
            return _FakePgCursor(self._store)

        def execute(self, sql: str, params: tuple[Any, ...] = ()) -> _FakePgResult:
            if sql.startswith("DELETE FROM high_scale_insights_hour_history"):
                if self._fail_writes:
                    raise RuntimeError("pg delete blip")
                if "WHERE service_id = %s" in sql:
                    (sid,) = params
                    keys = [k for k in self._store if k[0] == sid]
                else:
                    keys = list(self._store)
                for key in keys:
                    del self._store[key]
                return _FakePgResult([], rowcount=len(keys))
            if self._fail_reads:
                raise RuntimeError("pg read blip")
            assert "hour_epoch = ANY(%s)" in sql
            sid, dg, tbl, hours = params
            return _FakePgResult([self._store[(sid, dg, tbl, h)] for h in hours if (sid, dg, tbl, h) in self._store])

    class _FakePgPool:
        def __init__(self) -> None:
            self.store: dict[tuple[str, int, str, int], dict[str, Any]] = {}
            self.fail_reads = False
            self.fail_writes = False
            self.calls = 0

        @contextmanager
        def connection(self, *, timeout: float | None = None) -> Iterator[_FakePgConn]:
            assert timeout is not None and timeout > 0
            self.calls += 1
            yield _FakePgConn(self.store, fail_reads=self.fail_reads, fail_writes=self.fail_writes)

    from backend.core.metadata import pg_pool as pg_pool_mod
    from backend.repositories.utils.response_cache import invalidate_service_cache

    pool = _FakePgPool()
    pool_before = pg_pool_mod._pool
    monkeypatch.setenv("METADATA_DSN", "postgresql://fake/test")
    monkeypatch.setattr(insights_hour_cache, "get_pg_pool", lambda: pool)
    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr("backend.config.list_configs", lambda: [])
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: list(ALL_FIELDS))
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "false")
    hs_eval._INSIGHTS_HISTORY_CACHE.clear()
    hs_eval._INSIGHTS_HOUR_HISTORY_CACHE.clear()
    hs_eval._INSIGHTS_COVERAGE_CACHE.clear()
    hs_eval._INSIGHTS_HOUR_COVERAGE_CACHE.clear()

    # Exact hour-aligned window/baseline starts with a 30m partial tail so cached completed hours prune cleanly.
    now = datetime(2026, 12, 26, 12, 30, tzinfo=UTC)
    h1 = int(datetime(2026, 12, 26, 9, 0, tzinfo=UTC).timestamp())
    h2 = int(datetime(2026, 12, 26, 10, 0, tzinfo=UTC).timestamp())
    h3 = int(datetime(2026, 12, 26, 11, 0, tzinfo=UTC).timestamp())
    big_cs = "18446744073709551615"
    state: dict[str, Any] = {
        "req_counts": {h1: 10, h2: 0, h3: 5},
        "req_fail": False,
        "history_sqls": [],
    }

    class _FakeCH:
        def __init__(self) -> None:
            self._http = SimpleNamespace(_transport=object())

        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            del params
            if "/* insight:hour_requests */" in sql:
                if state["req_fail"]:
                    raise RuntimeError("totals down")
                return [{"hour": h, "requests": cnt} for h, cnt in state["req_counts"].items() if cnt]
            if "/* insight:history */" in sql:
                state["history_sqls"].append(sql)
                if "toDateTime(" not in sql:
                    populated = [h1, h3]
                elif "{baseline_start:DateTime64(3)}" in sql:
                    populated = [h1]
                else:
                    populated = []
                return [
                    {
                        "earliest": datetime.fromtimestamp(h1, UTC) if populated else now - timedelta(minutes=10),
                        "window_total": float(sum(state["req_counts"][h] for h in populated if h >= h2)),
                        "min_sample_prob": 1.0,
                        "window_invalid_status": 0,
                        "baseline_invalid_status": 0,
                        "captured": ALL_CAPTURED,
                        "window_captured": ALL_CAPTURED,
                        "insight_mask": insight_capture_mask(ALL_FIELDS),
                        "window_mask": insight_capture_mask(ALL_FIELDS),
                        "hours": populated,
                        "hour_rows": [state["req_counts"][h] for h in populated],
                        "hour_checksums": [big_cs if h == h1 else "42" for h in populated],
                        "hour_earliest": [datetime.fromtimestamp(h, UTC).isoformat() for h in populated],
                        "hour_totals": [float(state["req_counts"][h]) for h in populated],
                        "hour_min_probs": [1.0 for _ in populated],
                        "hour_invalid_status": [0 for _ in populated],
                        "hour_captured": [ALL_CAPTURED for _ in populated],
                        "hour_masks": [insight_capture_mask(ALL_FIELDS) for _ in populated],
                    }
                ]
            return []

    sid = "svc-pg-hour-cache"
    client = _FakeCH()
    tok = client_cache_token(client)
    svc = SimpleNamespace(service_id=sid, client=client)
    del_gen = ch_client_mod.batch_delete_generation()

    # 1. Cold run writes through to PG (populated + empty hours, preserving UInt64 checksum).
    hs_eval._evaluate(svc, 2.5, 1.0, None, now.isoformat(), False, "", {}, frozenset(ALL_FIELDS))  # type: ignore[arg-type]
    assert pool.store[(sid, del_gen, "request_facts", h1)]["batch_checksum"] == big_cs
    assert pool.store[(sid, del_gen, "request_facts", h1)]["earliest"] == datetime.fromtimestamp(h1, UTC)
    assert pool.store[(sid, del_gen, "request_facts", h2)]["empty"] is True
    assert pool.store[(sid, del_gen, "request_facts", h2)]["requests"] == 0
    assert pool.store[(sid, del_gen, "request_facts", h3)]["requests"] == 5

    # 2. Clear in-memory caches (simulates pod restart); PG read-through skips raw scan for matched hours.
    hs_eval._INSIGHTS_HISTORY_CACHE.clear()
    hs_eval._INSIGHTS_HOUR_HISTORY_CACHE.clear()
    calls_before = pool.calls
    hs_eval._evaluate(svc, 2.5, 1.0, None, now.isoformat(), False, "", {}, frozenset(ALL_FIELDS))  # type: ignore[arg-type]
    assert pool.calls == calls_before + 1
    assert hs_eval._INSIGHTS_HOUR_HISTORY_CACHE[(sid, tok, del_gen, h1)]["batch_checksum"] == big_cs
    assert hs_eval._INSIGHTS_HOUR_HISTORY_CACHE[(sid, tok, del_gen, h2)] == {"empty": True, "requests": 0}
    assert f"event_timestamp >= toDateTime({h3 + 3600}, 'UTC')" in state["history_sqls"][-1]
    assert "{baseline_start:DateTime64(3)}" not in state["history_sqls"][-1]

    # 3. requests mismatch in PG forces raw re-scan for that hour and overwrites PG via upsert.
    pool.store[(sid, del_gen, "request_facts", h1)]["requests"] = 999
    hs_eval._INSIGHTS_HISTORY_CACHE.clear()
    hs_eval._INSIGHTS_HOUR_HISTORY_CACHE.clear()
    hs_eval._evaluate(svc, 2.5, 1.0, None, now.isoformat(), False, "", {}, frozenset(ALL_FIELDS))  # type: ignore[arg-type]
    mismatch_sql = state["history_sqls"][-1]
    assert "{baseline_start:DateTime64(3)}" in mismatch_sql
    assert f"event_timestamp < toDateTime({h1 + 3600}, 'UTC')" in mismatch_sql
    assert f"event_timestamp >= toDateTime({h3 + 3600}, 'UTC')" in mismatch_sql
    assert pool.store[(sid, del_gen, "request_facts", h1)]["requests"] == 10

    # 4. hour_requests is None never trusts PG entries.
    state["req_fail"] = True
    hs_eval._INSIGHTS_HISTORY_CACHE.clear()
    hs_eval._INSIGHTS_HOUR_HISTORY_CACHE.clear()
    calls_before = pool.calls
    hs_eval._evaluate(svc, 2.5, 1.0, None, now.isoformat(), False, "", {}, frozenset(ALL_FIELDS))  # type: ignore[arg-type]
    assert pool.calls == calls_before
    state["req_fail"] = False

    # 5. bypass_history_cache=True ignores PG reads and only writes fresh results back.
    hs_eval._INSIGHTS_HISTORY_CACHE.clear()
    hs_eval._INSIGHTS_HOUR_HISTORY_CACHE.clear()
    calls_before = pool.calls
    hs_eval._evaluate(
        svc,  # type: ignore[arg-type]
        2.5,
        1.0,
        None,
        now.isoformat(),
        False,
        "",
        {},
        frozenset(ALL_FIELDS),
        bypass_history_cache=True,
    )
    assert pool.calls == calls_before + 1

    # 6. del_gen and table_name isolation.
    assert insights_hour_cache.load_insights_hour_history(sid, del_gen + 1, "request_facts", [h1]) == {}
    assert insights_hour_cache.load_insights_hour_history(sid, del_gen, "request_facts_v2", [h1]) == {}
    assert h1 in insights_hour_cache.load_insights_hour_history(sid, del_gen, "request_facts", [h1])

    # 7. PG read/write blips log warnings and never break evaluation.
    pool.fail_reads = True
    hs_eval._INSIGHTS_HISTORY_CACHE.clear()
    hs_eval._INSIGHTS_HOUR_HISTORY_CACHE.clear()
    with caplog.at_level(logging.WARNING):
        hs_eval._evaluate(svc, 2.5, 1.0, None, now.isoformat(), False, "", {}, frozenset(ALL_FIELDS))  # type: ignore[arg-type]
    assert "pg read failed" in caplog.text
    pool.fail_reads = False

    caplog.clear()
    pool.fail_writes = True
    hs_eval._INSIGHTS_HISTORY_CACHE.clear()
    hs_eval._INSIGHTS_HOUR_HISTORY_CACHE.clear()
    with caplog.at_level(logging.WARNING):
        hs_eval._evaluate(
            svc,  # type: ignore[arg-type]
            2.5,
            1.0,
            None,
            now.isoformat(),
            False,
            "",
            {},
            frozenset(ALL_FIELDS),
            bypass_history_cache=True,
        )
    assert "pg write failed" in caplog.text
    pool.fail_writes = False

    # 8. scope="ingest" keeps PG rows; scope="all" deletes only that service's rows.
    other_sid = "svc-other-pg-hour"
    insights_hour_cache.store_insights_hour_history(
        other_sid, del_gen, "request_facts", {h1: {"empty": True, "requests": 0}}
    )
    invalidate_service_cache(sid, scope="ingest")
    assert h1 in insights_hour_cache.load_insights_hour_history(sid, del_gen, "request_facts", [h1])
    invalidate_service_cache(sid)
    assert insights_hour_cache.load_insights_hour_history(sid, del_gen, "request_facts", [h1, h2, h3]) == {}
    assert h1 in insights_hour_cache.load_insights_hour_history(other_sid, del_gen, "request_facts", [h1])

    # 9. METADATA_DSN unset skips PG completely.
    monkeypatch.delenv("METADATA_DSN", raising=False)
    calls_before = pool.calls
    assert insights_hour_cache.load_insights_hour_history(sid, del_gen, "request_facts", [h1]) == {}
    insights_hour_cache.store_insights_hour_history(sid, del_gen, "request_facts", {h1: {"empty": True, "requests": 0}})
    assert insights_hour_cache.delete_insights_hour_history(other_sid) == 0
    assert pool.calls == calls_before
    assert pg_pool_mod._pool is pool_before


_CHDB_SOURCE_BATCH_CHECKSUMS_NO_ALIAS_SHADOW_SCRIPT = r"""
import json
import re
from datetime import UTC, datetime
import chdb.session
from backend.high_scale.insights import rollup_backfill

def _subst(sql, params):
    for key, val in params.items():
        if isinstance(val, datetime):
            lit = f"toDateTime64('{val.strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]}', 3, 'UTC')"
            sql = sql.replace(f"{{{key}:DateTime64(3)}}", lit)
        else:
            esc = str(val).replace("'", "''")
            sql = sql.replace(f"{{{key}:String}}", f"'{esc}'")
    return sql

session = chdb.session.Session()
session.query("CREATE DATABASE IF NOT EXISTS t_cs")
session.query("USE t_cs")
session.query(
    "CREATE TABLE request_facts ("
    "service_id String, "
    "event_timestamp DateTime64(3, 'UTC'), "
    "batch_id UUID, "
    "publication_state Enum8('pending' = 1, 'visible' = 2), "
    "url String, "
    "country LowCardinality(String), "
    "custom_fields Map(String, String)"
    ") ENGINE = MergeTree() ORDER BY (service_id, event_timestamp)"
)
b1 = "005c1111-2222-3333-4444-555555555555"
b2 = "005c6666-7777-8888-9999-aaaaaaaaaaaa"
b_missing = "005c9999-0000-0000-0000-bbbbbbbbbbbb"
session.query(
    "INSERT INTO request_facts VALUES "
    f"('svc-cs', '2026-12-27 00:10:00.000', '{b1}', 'visible', '/a', 'US', {{'status': '200', 'cache': 'HIT'}}), "
    f"('svc-cs', '2026-12-27 00:20:00.000', '{b2}', 'visible', '/b', 'CA', {{'status': '500', 'cache': 'MISS'}})"
)

class _Client:
    def __init__(self, analyzer):
        self.analyzer = analyzer
        self.queries = []
    def execute(self, sql, params=None, *, settings=None):
        bound = _subst(sql, params or {})
        self.queries.append(bound)
        session.query(f"SET enable_analyzer = {self.analyzer}")
        raw = session.query(bound, "JSONEachRow").bytes().decode().strip()
        return [json.loads(line) for line in raw.splitlines() if line]

hour = datetime(2026, 12, 27, 0, 0, tzinfo=UTC)
for analyzer in (0, 1):
    client = _Client(analyzer)
    result = rollup_backfill.source_batch_checksums(client, "svc-cs", hour, [b1, b2, b_missing], table="request_facts")
    assert result[b1].startswith("v2:1:"), (analyzer, result)
    assert result[b2].startswith("v2:1:"), (analyzer, result)
    assert result[b_missing] == "absent", (analyzer, result)
    assert "AS batch_id_str" in client.queries[0]
    explain = session.query("EXPLAIN actions=1 " + client.queries[0], "TSV").bytes().decode()
    assert "toString(batch_id) IN (" not in explain, (analyzer, explain)
    assert "batch_id IN (" in explain, (analyzer, explain)

print("CHDB_SOURCE_BATCH_CHECKSUMS_OK")
"""


def test_source_batch_checksums_no_alias_shadow_chdb() -> None:
    _run_chdb_script(_CHDB_SOURCE_BATCH_CHECKSUMS_NO_ALIAS_SHADOW_SCRIPT, marker="CHDB_SOURCE_BATCH_CHECKSUMS_OK")


_CHDB_SCOPED_EFFECTIVE_ROLLUP_SCRIPT = r"""
import json
from datetime import UTC, datetime, timedelta
import chdb.session
from backend.high_scale.insights.batches import _base_cte
from backend.high_scale.insights.rollup import ROLLUP_EFFECTIVE_COLUMNS, ROLLUP_TABLE, rollup_base_sql, scoped_effective_rollup_from_sql
from backend.high_scale.insights.sql_queries import DETECTIONS
from tests.high_scale.conftest import clickhouse_single_node_ddl

session = chdb.session.Session()
session.query("CREATE DATABASE IF NOT EXISTS t_eff")
session.query("USE t_eff")
for stmt in clickhouse_single_node_ddl():
    session.query(stmt)
for _alter in (
    "ALTER TABLE request_aggregates ADD COLUMN IF NOT EXISTS w_request_count Float64 DEFAULT 0",
    "ALTER TABLE request_aggregates_v2 ADD COLUMN IF NOT EXISTS w_request_count Float64 DEFAULT 0",
    "ALTER TABLE request_aggregates_1h_v2 ADD COLUMN IF NOT EXISTS w_request_count Float64 DEFAULT 0",
    "ALTER TABLE request_aggregates_1h_v2_marker ADD COLUMN IF NOT EXISTS source_w_requests Float64 DEFAULT 0",
):
    session.query(_alter)

b_clean = "00000000-0000-0000-0000-000000000001"
b_rep = "00000000-0000-0000-0000-000000000002"
b_tomb = "00000000-0000-0000-0000-000000000003"
b_orph = "00000000-0000-0000-0000-000000000004"
b_pend = "00000000-0000-0000-0000-000000000005"
b_gen0 = "00000000-0000-0000-0000-000000000006"
for i, bid in enumerate((b_clean, b_rep, b_tomb, b_orph, b_gen0), 1):
    session.query(
        "INSERT INTO high_scale_batch_publications "
        "(batch_id, service_id, domain, generation, batch_digest, expected_rows, visible_rows, quorum_acked, publication_state, manifest_version) "
        f"VALUES ('{bid}', 'svc1', 'request', 1, 'd', 1, 1, 1, 'visible', {i})"
    )
session.query(
    "INSERT INTO high_scale_batch_publications "
    "(batch_id, service_id, domain, generation, batch_digest, expected_rows, visible_rows, quorum_acked, publication_state, manifest_version) "
    f"VALUES ('{b_pend}', 'svc1', 'request', 1, 'd', 1, 1, 1, 'pending', 1), "
    f"('{b_clean}', 'svc2', 'request', 1, 'd', 1, 1, 1, 'visible', 1)"
)
cols = "service_id, bucket_start, shape, batch_id, publication_state, url, country, cf_status, request_count, row_count"
session.query(
    f"INSERT INTO request_insight_hourly_v2 ({cols}) VALUES "
    f"('svc1', '2026-12-27 09:00:00', 'url_status', '{b_clean}', 'visible', '/clean_h09', 'US', '200', 15.0, 15), "
    f"('svc1', '2026-12-27 10:00:00', 'url_status', '{b_clean}', 'visible', '/clean', 'US', '200', 10.0, 10), "
    f"('svc1', '2026-12-27 10:00:00', 'url_status', '{b_rep}', 'visible', '/old', 'US', '500', 5.0, 5), "
    f"('svc1', '2026-12-27 10:00:00', 'url_status', '{b_tomb}', 'visible', '/dead', 'US', '404', 9.0, 9), "
    f"('svc1', '2026-12-27 10:00:00', 'url_status', '{b_orph}', 'visible', '/orph', 'US', '200', 2.0, 2), "
    f"('svc1', '2026-12-27 10:00:00', 'url_status', '{b_pend}', 'visible', '/pend', 'US', '200', 7.0, 7), "
    f"('svc1', '2026-12-27 10:00:00', 'url_status', '{b_gen0}', 'visible', '/g0old', 'US', '200', 3.0, 3), "
    f"('svc1', '2026-12-27 11:00:00', 'url_status', '{b_clean}', 'visible', '/out_h11', 'US', '200', 4.0, 4), "
    f"('svc1', '2026-12-27 10:00:00', 'geo', '{b_clean}', 'visible', '/geo', 'US', '200', 8.0, 8), "
    f"('svc2', '2026-12-27 10:00:00', 'url_status', '{b_clean}', 'visible', '/svc2', 'US', '200', 6.0, 6)"
)
rcols = cols + ", repair_generation, source_checksum"
session.query(
    f"INSERT INTO request_insight_hourly_v2_repair ({rcols}) VALUES "
    f"('svc1', '2026-12-27 10:00:00', 'url_status', '{b_rep}', 'visible', '/gen1', 'US', '500', 11.0, 11, 1, 'cs1'), "
    f"('svc1', '2026-12-27 10:00:00', 'url_status', '{b_rep}', 'visible', '/gen2', 'US', '502', 12.0, 12, 2, 'cs2'), "
    f"('svc1', '2026-12-27 10:00:00', 'url_status', '{b_rep}', 'visible', '/gen2', 'US', '502', 12.0, 12, 2, 'cs2'), "
    f"('svc1', '2026-12-27 10:00:00', 'url_status', '{b_tomb}', 'visible', '/tomb', 'US', '404', 99.0, 99, 1, 'cs1'), "
    f"('svc1', '2026-12-27 10:00:00', 'url_status', '{b_orph}', 'visible', '/bad', 'US', '200', 88.0, 88, 1, 'cs1'), "
    f"('svc1', '2026-12-27 10:00:00', 'url_status', '{b_gen0}', 'visible', '/g0', 'US', '200', 13.0, 13, 0, 'cs0'), "
    f"('svc1', '2026-12-27 10:00:00', 'url_status', '{b_gen0}', 'visible', '/g0', 'US', '200', 13.0, 13, 0, 'cs0')"
)
session.query(
    "INSERT INTO request_insight_hourly_v2_repair_marker "
    "(service_id, bucket_start, batch_id, repair_generation, source_checksum) VALUES "
    f"('svc1', '2026-12-27 10:00:00', '{b_rep}', 1, 'cs1'), "
    f"('svc1', '2026-12-27 10:00:00', '{b_rep}', 2, 'cs2'), "
    f"('svc1', '2026-12-27 10:00:00', '{b_tomb}', 1, 'cs1'), "
    f"('svc1', '2026-12-27 10:00:00', '{b_tomb}', 2, 'absent'), "
    f"('svc1', '2026-12-27 10:00:00', '{b_gen0}', 0, 'cs0')"
)

b_start = datetime(2026, 12, 27, 9, 0, tzinfo=UTC)
w_start = datetime(2026, 12, 27, 11, 0, tzinfo=UTC)
w_end = datetime(2026, 12, 27, 12, 0, tzinfo=UTC)
repl = {
    "{service_id:String}": "'svc1'",
    "{baseline_start:DateTime64(3)}": "toDateTime64('2026-12-27 09:00:00.000', 3, 'UTC')",
    "{rollup_start:DateTime64(3)}": "toDateTime64('2026-12-27 09:00:00.000', 3, 'UTC')",
    "{rollup_end:DateTime64(3)}": "toDateTime64('2026-12-27 11:00:00.000', 3, 'UTC')",
    "{window_start:DateTime64(3)}": "toDateTime64('2026-12-27 11:00:00.000', 3, 'UTC')",
    "{window_end:DateTime64(3)}": "toDateTime64('2026-12-27 12:00:00.000', 3, 'UTC')",
    "{baseline_hours:Float64}": "2.0",
    "{window_hours:Float64}": "1.0",
    "{probe_regex:String}": "'(?i)(/\\.env|/wp-login\\.php)'",
}
def _bind(sql):
    for k, v in repl.items():
        sql = sql.replace(k, v)
    return sql

def _rows(sql, analyzer, join_use_nulls):
    session.query(f"SET enable_analyzer = {analyzer}")
    session.query(f"SET join_use_nulls = {join_use_nulls}")
    raw = session.query(_bind(sql), "JSONEachRow").bytes().decode().strip()
    return [json.loads(line) for line in raw.splitlines() if line]

all_cols = ", ".join(ROLLUP_EFFECTIVE_COLUMNS)
fence = (
    "service_id={service_id:String} AND publication_state='visible' AND batch_id IN "
    "(SELECT batch_id FROM high_scale_batch_publications WHERE service_id={service_id:String} "
    "AND domain='request' GROUP BY generation, batch_id HAVING argMax(publication_state, manifest_version) = 'visible')"
)
view_sql = (
    f"SELECT {all_cols} FROM {ROLLUP_TABLE} "
    f"WHERE {fence} AND shape = 'url_status' "
    "AND bucket_start >= {rollup_start:DateTime64(3)} AND bucket_start < {rollup_end:DateTime64(3)} "
    "ORDER BY bucket_start, url, batch_id"
)
scoped_sql = (
    f"SELECT {all_cols} FROM {scoped_effective_rollup_from_sql('url_status', 'rollup_start', 'rollup_end')} "
    "ORDER BY bucket_start, url, batch_id"
)

# Empty repair_marker check: b.bucket_start NOT IN (empty set) must return every visible row.
session.query("TRUNCATE TABLE request_insight_hourly_v2_repair_marker")
for analyzer in (0, 1):
    for nulls in (0, 1):
        expected_empty = _rows(view_sql, analyzer, nulls)
        actual_empty = _rows(scoped_sql, analyzer, nulls)
        assert actual_empty == expected_empty, (analyzer, nulls, actual_empty, expected_empty)
        assert [r["url"] for r in actual_empty] == ["/clean_h09", "/clean", "/dead", "/g0old", "/old", "/orph"], actual_empty
session.query(
    "INSERT INTO request_insight_hourly_v2_repair_marker "
    "(service_id, bucket_start, batch_id, repair_generation, source_checksum) VALUES "
    f"('svc1', '2026-12-27 10:00:00', '{b_rep}', 1, 'cs1'), "
    f"('svc1', '2026-12-27 10:00:00', '{b_rep}', 2, 'cs2'), "
    f"('svc1', '2026-12-27 10:00:00', '{b_tomb}', 1, 'cs1'), "
    f"('svc1', '2026-12-27 10:00:00', '{b_tomb}', 2, 'absent'), "
    f"('svc1', '2026-12-27 10:00:00', '{b_gen0}', 0, 'cs0')"
)

# Also verify clean-hour and repaired-hour parity plus rollup_base_sql and _base_cte execution.
session.query(
    "INSERT INTO request_facts "
    "(service_id, event_id, event_timestamp, ingest_timestamp, source_object_key, source_object_version, line_ordinal, transform_version, batch_id, publication_state, country, client_ip, url, custom_fields) VALUES "
    f"('svc1', '00000000-0000-0000-0000-000000000901', '2026-12-27 11:10:00.000', '2026-12-27 11:11:00.000', 'k', 'v1', 1, '1', '{b_clean}', 'visible', 'US', '1.2.3.4', '/gen2', {{'status': '502', 'sample_prob': '1'}}), "
    f"('svc1', '00000000-0000-0000-0000-000000000902', '2026-12-27 11:20:00.000', '2026-12-27 11:21:00.000', 'k', 'v1', 2, '1', '{b_clean}', 'visible', 'US', '1.2.3.4', '/.env', {{'status': '404', 'sample_prob': '1'}})"
)
cte_sql, cte_src = _base_cte(
    "test_scoped",
    [("url", "url"), ("status", "custom_fields['status']")],
    rollup_shape="url_status",
    rollup_span=(b_start, w_start),
    baseline_hours=2.0,
    baseline_start=b_start,
    window_start=w_start,
    window_end=w_end,
)
assert cte_src == "mixed"

for analyzer in (0, 1):
    for nulls in (0, 1):
        expected = _rows(view_sql, analyzer, nulls)
        actual = _rows(scoped_sql, analyzer, nulls)
        assert actual == expected, (analyzer, nulls, actual, expected)
        urls = [r["url"] for r in actual]
        assert urls == ["/clean_h09", "/clean", "/g0", "/gen2", "/orph"], urls
        # Verify outer WITH CTEs (err_w_urls, probe_w_urls, base) compose without CTE collision.
        for iid in ("error_spikes", "new_probe_urls"):
            q = rollup_base_sql(DETECTIONS[iid], iid, "url_status", window_start=w_start, window_end=w_end)
            _rows(q, analyzer, nulls)
        cte_rows = _rows(f"{cte_sql} SELECT url, sum(n) AS total FROM base WHERE is_b = 1 GROUP BY url ORDER BY url", analyzer, nulls)
        assert [(r["url"], r["total"]) for r in cte_rows] == [
            ("/clean", 10),
            ("/clean_h09", 15),
            ("/g0", 13),
            ("/gen2", 12),
            ("/orph", 2),
        ], cte_rows

for analyzer in (0, 1):
    session.query(f"SET enable_analyzer = {analyzer}", "TSV")
    plan = session.query("EXPLAIN actions=1 " + _bind(scoped_sql), "TSV").bytes().decode()
    assert "request_insight_hourly_v2_repair)" in plan and "FINAL: 1" in plan, (analyzer, plan)
    assert plan.count("Prewhere filter column:") == 3, (analyzer, plan)
    assert "tuple(bucket_start, batch_id) IN" in plan, (analyzer, plan)
    repair_section = plan.split("request_insight_hourly_v2_repair)", 1)[1]
    repair_prewhere = repair_section.split("Prewhere filter column:", 1)[1].splitlines()[0]
    assert "tuple(bucket_start, batch_id) IN" in repair_prewhere, (analyzer, repair_prewhere)
    assert "batch_id IN subquery" not in repair_prewhere, (analyzer, repair_prewhere)
    assert plan.count("shape = \\'url_status\\'") >= 2 or plan.count("shape = 'url_status'") >= 2, (analyzer, plan)
    assert plan.count("service_id = \\'svc1\\'") >= 3 or plan.count("service_id = 'svc1'") >= 3, (analyzer, plan)
    assert "bucket_start >=" in plan and "bucket_start <" in plan, (analyzer, plan)
assert "AND batch_id IN (SELECT batch_id FROM latest_markers) GROUP BY" in scoped_sql
assert "(b.bucket_start, b.batch_id) NOT IN (SELECT bucket_start, batch_id FROM latest_markers)" in scoped_sql
assert len(_rows(f"SELECT request_count FROM {scoped_effective_rollup_from_sql('url_status', 'rollup_start', 'rollup_end', columns=('request_count',))}", 1, 0)) == 5

print("CHDB_SCOPED_EFFECTIVE_ROLLUP_OK")
"""


def test_scoped_effective_rollup_chdb_parity_and_prewhere() -> None:
    _run_chdb_script(_CHDB_SCOPED_EFFECTIVE_ROLLUP_SCRIPT, marker="CHDB_SCOPED_EFFECTIVE_ROLLUP_OK")


_CHDB_CACHE_COLLAPSE_SCOPED_ROLLUP_SCRIPT = r"""
import json
from datetime import UTC, datetime
from types import SimpleNamespace
import chdb.session
from backend.core.clickhouse.client import batch_delete_generation
from backend.high_scale.insights import evaluator as hs_eval
from backend.models.analytics import CacheCollapseDetailRequest
from backend.repositories.utils.response_cache import client_cache_token
from tests.high_scale.conftest import clickhouse_single_node_ddl

session = chdb.session.Session()
session.query("CREATE DATABASE IF NOT EXISTS t_cc_scoped")
session.query("USE t_cc_scoped")
for stmt in clickhouse_single_node_ddl():
    session.query(stmt)
for _alter in (
    "ALTER TABLE request_aggregates ADD COLUMN IF NOT EXISTS w_request_count Float64 DEFAULT 0",
    "ALTER TABLE request_aggregates_v2 ADD COLUMN IF NOT EXISTS w_request_count Float64 DEFAULT 0",
    "ALTER TABLE request_aggregates_1h_v2 ADD COLUMN IF NOT EXISTS w_request_count Float64 DEFAULT 0",
    "ALTER TABLE request_aggregates_1h_v2_marker ADD COLUMN IF NOT EXISTS source_w_requests Float64 DEFAULT 0",
):
    session.query(_alter)

b_clean = "00000000-0000-0000-0000-000000000101"
b_rep = "00000000-0000-0000-0000-000000000102"
b_tomb = "00000000-0000-0000-0000-000000000103"
b_pend = "00000000-0000-0000-0000-000000000104"
agg_batch = "00000000-0000-0000-0000-000000000105"

for i, bid in enumerate((b_clean, b_rep, b_tomb), 1):
    session.query(
        "INSERT INTO high_scale_batch_publications "
        "(batch_id, service_id, domain, generation, batch_digest, expected_rows, visible_rows, quorum_acked, publication_state, manifest_version) "
        f"VALUES ('{bid}', 'svc-cc-s', 'request', 1, 'd', 1, 1, 1, 'visible', {i})"
    )
session.query(
    "INSERT INTO high_scale_batch_publications "
    "(batch_id, service_id, domain, generation, batch_digest, expected_rows, visible_rows, quorum_acked, publication_state, manifest_version) "
    f"VALUES ('{b_pend}', 'svc-cc-s', 'request', 1, 'd', 1, 1, 1, 'pending', 1), "
    f"('{agg_batch}', 'svc-cc-s', 'request_aggregate', 1, 'd', 1, 1, 1, 'visible', 1)"
)

# 4 whole hours (dated in the past so clamp_insight_window honours clamp_end):
# - 09:00 (baseline, covered): clean batch (2 HITs)
# - 10:00 (baseline, covered): clean (1 HIT) + repaired (gen1 stale HIT, gen2 duplicate 1 MISS) + tombstoned (absent) + pending (ignored)
# - 11:00 (baseline, uncovered): raw only (1 MISS) -> forces disjoint spans [09:00,11:00) and [12:00,13:00)
# - 12:00 (window, covered): clean (1 MISS, 1 PASS)
session.query(
    "INSERT INTO request_facts "
    "(service_id, event_id, event_timestamp, ingest_timestamp, source_object_key, source_object_version, line_ordinal, transform_version, batch_id, publication_state, country, client_ip, url, custom_fields) VALUES "
    f"('svc-cc-s','00000000-0000-0000-0000-000000001001','2026-12-20 09:05:00.000','2026-12-20 09:06:00.000','k','v1',1,'1','{b_clean}','visible','US','198.51.100.1','/hot',map('cache','HIT','pop','SJC','status','200')),"
    f"('svc-cc-s','00000000-0000-0000-0000-000000001002','2026-12-20 09:15:00.000','2026-12-20 09:16:00.000','k','v1',2,'1','{b_clean}','visible','US','198.51.100.1','/hot',map('cache','HIT','pop','SJC','status','200')),"
    f"('svc-cc-s','00000000-0000-0000-0000-000000001003','2026-12-20 10:05:00.000','2026-12-20 10:06:00.000','k','v1',1,'1','{b_clean}','visible','US','198.51.100.1','/hot',map('cache','HIT','pop','SJC','status','200')),"
    f"('svc-cc-s','00000000-0000-0000-0000-000000001004','2026-12-20 10:15:00.000','2026-12-20 10:16:00.000','k','v1',2,'1','{b_rep}','visible','US','198.51.100.2','/hot',map('cache','MISS','pop','SJC','status','502')),"
    f"('svc-cc-s','00000000-0000-0000-0000-000000001005','2026-12-20 11:05:00.000','2026-12-20 11:06:00.000','k','v1',1,'1','{b_clean}','visible','US','198.51.100.3','/hot',map('cache','MISS','pop','SJC','status','500')),"
    f"('svc-cc-s','00000000-0000-0000-0000-000000001006','2026-12-20 12:05:00.000','2026-12-20 12:06:00.000','k','v1',1,'1','{b_clean}','visible','US','198.51.100.4','/hot',map('cache','MISS','pop','SJC','status','500')),"
    f"('svc-cc-s','00000000-0000-0000-0000-000000001007','2026-12-20 12:15:00.000','2026-12-20 12:16:00.000','k','v1',2,'1','{b_clean}','visible','US','198.51.100.5','/hot',map('cache','PASS','pop','SJC','status','200'))"
)
base_cols = "service_id, bucket_start, shape, batch_id, publication_state, url, cf_cache, request_count, row_count"
session.query(
    f"INSERT INTO request_insight_hourly_v2 ({base_cols}) VALUES "
    f"('svc-cc-s','2026-12-20 09:00:00','url_cache','{b_clean}','visible','/hot','HIT',2.0,2),"
    f"('svc-cc-s','2026-12-20 10:00:00','url_cache','{b_clean}','visible','/hot','HIT',1.0,1),"
    f"('svc-cc-s','2026-12-20 10:00:00','url_cache','{b_rep}','visible','/hot','PASS',5.0,5),"
    f"('svc-cc-s','2026-12-20 10:00:00','url_cache','{b_tomb}','visible','/hot','MISS',9.0,9),"
    f"('svc-cc-s','2026-12-20 10:00:00','url_cache','{b_pend}','visible','/hot','HIT',7.0,7),"
    f"('svc-cc-s','2026-12-20 10:00:00','url_status','{b_clean}','visible','/hot','HIT',3.0,3),"
    f"('svc-cc-s','2026-12-20 12:00:00','url_cache','{b_clean}','visible','/hot','MISS',1.0,1),"
    f"('svc-cc-s','2026-12-20 12:00:00','url_cache','{b_clean}','visible','/hot','PASS',1.0,1),"
    f"('svc-cc-s','2026-12-20 09:00:00','url_cache','{b_clean}','visible','/other','HIT',4.0,4)"
)
rep_cols = base_cols + ", repair_generation, source_checksum"
session.query(
    f"INSERT INTO request_insight_hourly_v2_repair ({rep_cols}) VALUES "
    f"('svc-cc-s','2026-12-20 10:00:00','url_cache','{b_rep}','visible','/hot','HIT',4.0,4,1,'cs1'),"
    f"('svc-cc-s','2026-12-20 10:00:00','url_cache','{b_rep}','visible','/hot','MISS',1.0,1,2,'cs2'),"
    f"('svc-cc-s','2026-12-20 10:00:00','url_cache','{b_rep}','visible','/hot','MISS',1.0,1,2,'cs2'),"
    f"('svc-cc-s','2026-12-20 10:00:00','url_cache','{b_tomb}','visible','/hot','MISS',99.0,99,1,'cs1')"
)
session.query(
    "INSERT INTO request_insight_hourly_v2_repair_marker "
    "(service_id, bucket_start, batch_id, repair_generation, source_checksum) VALUES "
    f"('svc-cc-s','2026-12-20 10:00:00','{b_rep}',1,'cs1'),"
    f"('svc-cc-s','2026-12-20 10:00:00','{b_rep}',2,'cs2'),"
    f"('svc-cc-s','2026-12-20 10:00:00','{b_tomb}',1,'cs1'),"
    f"('svc-cc-s','2026-12-20 10:00:00','{b_tomb}',2,'absent')"
)
session.query(
    "INSERT INTO request_aggregates "
    "(service_id, bucket_start, dimension, value, request_count, batch_id, publication_state) VALUES "
    f"('svc-cc-s','2026-12-20 09:00:00','cache','HIT',2,'{agg_batch}','visible'),"
    f"('svc-cc-s','2026-12-20 10:00:00','cache','HIT',2,'{agg_batch}','visible'),"
    f"('svc-cc-s','2026-12-20 11:00:00','cache','MISS',1,'{agg_batch}','visible'),"
    f"('svc-cc-s','2026-12-20 12:00:00','cache','MISS',2,'{agg_batch}','visible')"
)

def _bind(sql, params):
    rendered = sql
    for key, val in params.items():
        if isinstance(val, datetime):
            lit = f"toDateTime64('{val.astimezone(UTC).strftime('%Y-%m-%d %H:%M:%S.%f')}', 3, 'UTC')"
            rendered = rendered.replace(f"{{{key}:DateTime64(3)}}", lit)
        else:
            rendered = rendered.replace(f"{{{key}:String}}", f"'{val}'")
    return rendered

class _ChdbRealClient:
    enable_hourly_rollups = True

    def __init__(self, db):
        self._db = db
        self.calls = []
        self._http = SimpleNamespace(_transport=object())

    def execute(self, sql, params=None):
        bound = dict(params or {})
        self.calls.append((sql, bound))
        raw = str(self._db.query(_bind(sql, bound), "JSONEachRow")).strip()
        return [json.loads(line) for line in raw.splitlines() if line]

def _cs(bid):
    return int(json.loads(str(session.query(f"SELECT toString(cityHash64(toUUID('{bid}'))) AS c", "JSONEachRow")))["c"])

hs_eval._INSIGHTS_HOUR_HISTORY_CACHE.clear()
hs_eval._INSIGHTS_HOUR_COVERAGE_CACHE.clear()
try:
    client = _ChdbRealClient(session)
    svc = SimpleNamespace(service_id="svc-cc-s", client=client)
    req_long = CacheCollapseDetailRequest(url="/hot", window_size_hrs=1.0, baseline_hours=48.0)
    cold = hs_eval.cache_collapse_detail_endpoint(
        svc, req_long, "2026-12-20T09:00:00Z", "2026-12-20T13:00:00Z"
    ).model_dump(by_alias=True)
    assert all("request_insight_hourly_v2" not in sql for sql, _ in client.calls)
    assert cold["breakdown"] == {"hits": 0, "misses": 1, "passes": 1, "other": 0}
    assert [(p["bucket"], p["total_requests"], p["real_hits"], p["misses"]) for p in cold["timeline"]] == [
        ("2026-12-20T09:00:00.000Z", 2, 2, 0),
        ("2026-12-20T10:00:00.000Z", 2, 1, 1),
        ("2026-12-20T11:00:00.000Z", 1, 0, 1),
        ("2026-12-20T12:00:00.000Z", 2, 0, 1),
    ]

    del_gen = batch_delete_generation()
    tok = client_cache_token(client)
    cs_clean, cs_rep = _cs(b_clean), _cs(b_rep)
    hour_specs = (
        (datetime(2026, 12, 20, 9, 0, tzinfo=UTC), 2, str(cs_clean * 2)),
        (datetime(2026, 12, 20, 10, 0, tzinfo=UTC), 2, str(cs_clean + cs_rep)),
        (datetime(2026, 12, 20, 12, 0, tzinfo=UTC), 2, str(cs_clean * 2)),
    )
    for h_dt, cnt, raw_cs in hour_specs:
        h_ts = int(h_dt.timestamp())
        hs_eval._INSIGHTS_HOUR_HISTORY_CACHE[("svc-cc-s", tok, del_gen, h_ts)] = {
            "row_count": cnt,
            "batch_checksum": raw_cs,
            "requests": cnt,
        }
        hs_eval._INSIGHTS_HOUR_COVERAGE_CACHE[("svc-cc-s", tok, del_gen, h_ts, cnt, raw_cs)] = [
            {"shape": "url_cache", "covered_rows": cnt, "batch_checksum": raw_cs}
        ]

    for analyzer in (0, 1):
        for nulls in (0, 1):
            session.query(f"SET enable_analyzer = {analyzer}")
            session.query(f"SET join_use_nulls = {nulls}")
            client.calls.clear()
            warm = hs_eval.cache_collapse_detail_endpoint(
                svc, req_long, "2026-12-20T09:00:00Z", "2026-12-20T13:00:00Z"
            ).model_dump(by_alias=True)
            assert warm == cold, (analyzer, nulls, warm, cold)

    rates_sql, rates_params = next((s, p) for s, p in client.calls if "cache_collapse_rates" in s)
    tl_sql, tl_params = next((s, p) for s, p in client.calls if "cache_collapse_timeline" in s)
    assert "request_insight_hourly_v2" in rates_sql and "request_insight_hourly_v2" in tl_sql
    assert "request_insight_hourly_v2_effective" not in rates_sql
    assert "request_insight_hourly_v2_effective" not in tl_sql
    session.query("SET enable_analyzer = 1")
    for label, sql, params in (("rates", rates_sql, rates_params), ("timeline", tl_sql, tl_params)):
        plan = session.query("EXPLAIN actions=1 " + _bind(sql, params), "TSV").bytes().decode()
        assert "request_insight_hourly_v2_repair)" in plan and "FINAL: 1" in plan, (label, plan)
        assert "Prewhere filter" in plan, (label, plan)
        assert plan.count("service_id = \\'svc-cc-s\\'") >= 3 or plan.count("service_id = 'svc-cc-s'") >= 3, (label, plan)
        assert plan.count("shape = \\'url_cache\\'") >= 2 or plan.count("shape = 'url_cache'") >= 2, (label, plan)
        assert "bucket_start >=" in plan and "bucket_start <" in plan, (label, plan)
finally:
    hs_eval._INSIGHTS_HOUR_HISTORY_CACHE.clear()
    hs_eval._INSIGHTS_HOUR_COVERAGE_CACHE.clear()

print("CHDB_CACHE_COLLAPSE_SCOPED_ROLLUP_OK")
"""


def test_cache_collapse_detail_scoped_rollup_repair_tombstone_and_prewhere() -> None:
    _run_chdb_script(
        _CHDB_CACHE_COLLAPSE_SCOPED_ROLLUP_SCRIPT,
        marker="CHDB_CACHE_COLLAPSE_SCOPED_ROLLUP_OK",
    )


def test_scoped_effective_rollup_ts_type_option() -> None:
    from backend.high_scale.insights.rollup import scoped_effective_rollup_from_sql

    default_sql = scoped_effective_rollup_from_sql("misc", "start", "end")
    assert "{start:DateTime64(3)}" in default_sql and "{end:DateTime64(3)}" in default_sql
    utc6_sql = scoped_effective_rollup_from_sql("misc", "start", "end", ts_type="DateTime64(6, 'UTC')")
    assert "{start:DateTime64(6, 'UTC')}" in utc6_sql and "{end:DateTime64(6, 'UTC')}" in utc6_sql
    with pytest.raises(ValueError, match="Unsupported timestamp parameter type"):
        scoped_effective_rollup_from_sql("misc", "start", "end", ts_type="DateTime64(9)")


@pytest.mark.no_postgres
@pytest.mark.parametrize("run_fails", [False, True])
def test_rollup_backfill_main_closes_pg_pool(monkeypatch: pytest.MonkeyPatch, run_fails: bool) -> None:
    from backend.core.metadata import pg_pool
    from backend.high_scale.insights import rollup_backfill
    from tests._helpers.pg_pool_fakes import install_fake_pg_pool

    opened = install_fake_pg_pool(monkeypatch)
    monkeypatch.setattr("backend.core.clickhouse.get_clickhouse_client", lambda: object())

    def _fake_run(*_args: Any, **_kwargs: Any) -> list[Any]:
        pg_pool.get_pg_pool()
        if run_fails:
            raise RuntimeError("boom")
        return []

    monkeypatch.setattr(rollup_backfill, "run", _fake_run)
    if run_fails:
        with pytest.raises(RuntimeError, match="boom"):
            rollup_backfill.main(["--service-id", "svc-1"])
    else:
        assert rollup_backfill.main(["--service-id", "svc-1"]) == 0
    assert len(opened) == 1 and opened[0].closed
    assert pg_pool._pool is None


def test_cleanup_stale_repair_generations_default_cap_and_sql_size() -> None:
    assert rollup_backfill.MAX_CLEANUP_BATCHES == 500
    assert rollup_backfill.MAX_CLEANUP_CHUNKS == 10
    now = datetime(2026, 12, 29, 10, 0, tzinfo=UTC)
    old_ms = int(now.timestamp() * 1000) - 15 * 60 * 1000
    base_hour_ts = int(datetime(2026, 12, 29, 9, 0, tzinfo=UTC).timestamp())
    count = rollup_backfill.MAX_CLEANUP_BATCHES + 5
    marker_rows = sorted(
        [
            {
                "hour_ts": base_hour_ts - (i % 24) * 3600,
                "batch_id": str(uuid.UUID(int=i + 1)),
                "min_gen": 1,
                "max_gen": 2 + (i // 24),
                "latest_built_at": old_ms,
            }
            for i in range(count)
        ],
        key=lambda r: (r["hour_ts"], r["batch_id"]),
    )

    seen_limits: list[int] = []
    alter_statements: list[tuple[str, dict[str, Any]]] = []

    class _FakeCleanupClient:
        def execute(
            self,
            sql: str,
            params: dict[str, Any] | None = None,
            *,
            settings: dict[str, str] | None = None,
        ) -> list[dict[str, Any]]:
            del settings
            p = dict(params or {})
            if sql.startswith("ALTER TABLE "):
                alter_statements.append((sql, p))
                return []
            if "LIMIT {limit:UInt64}" in sql:
                limit = int(p["limit"])
                seen_limits.append(limit)
                rows = marker_rows
                if "cursor_ts" in p:
                    cursor_key = (int(p["cursor_ts"]), str(p["cursor_batch"]))
                    rows = [r for r in rows if (int(r["hour_ts"]), str(r["batch_id"])) > cursor_key]
                return [
                    {"hour_ts": r["hour_ts"], "batch_id": r["batch_id"], "max_gen": r["max_gen"]} for r in rows[:limit]
                ]
            return marker_rows

    report = rollup_backfill.cleanup_stale_repair_generations(_FakeCleanupClient(), "svc-1", now=now)
    assert seen_limits == [500, 500]
    assert report == rollup_backfill.RepairCleanupReport(
        service_id="svc-1",
        eligible_batches=count,
        repair_batches_pruned=count,
        marker_batches_pruned=count,
    )
    assert len(alter_statements) == 4
    for sql, _params in alter_statements:
        assert len(sql.encode("utf-8")) < 65_536

    worst_case_targets = [
        (base_hour_ts - i * 3600, str(uuid.UUID(int=i + 1)), i + 2) for i in range(rollup_backfill.MAX_CLEANUP_BATCHES)
    ]
    worst_sql, worst_params = rollup_backfill._stale_delete_sql(
        rollup_backfill.ROLLUP_REPAIR_TABLE, "svc-1", worst_case_targets
    )
    assert len(worst_sql.encode("utf-8")) < 65_536
    assert len(worst_params) == 1 + 3 * rollup_backfill.MAX_CLEANUP_BATCHES

    # Explicit max_chunks=1 stops after one bounded chunk.
    seen_limits.clear()
    alter_statements.clear()
    capped = rollup_backfill.cleanup_stale_repair_generations(_FakeCleanupClient(), "svc-1", max_chunks=1, now=now)
    assert seen_limits == [500]
    assert capped == rollup_backfill.RepairCleanupReport(
        service_id="svc-1",
        eligible_batches=count,
        repair_batches_pruned=500,
        marker_batches_pruned=500,
    )
    assert len(alter_statements) == 2


_CHDB_ERROR_SPIKES_PREWHERE_SCRIPT = r"""
import json
import re
from datetime import UTC, datetime
import chdb.session
from backend.high_scale.insights.rollup import error_spikes_mixed_window_sql, rollup_base_sql
from backend.high_scale.insights.sql_queries import DETECTIONS, _base_sql
from tests.high_scale.conftest import clickhouse_single_node_ddl

session = chdb.session.Session()
session.query("CREATE DATABASE IF NOT EXISTS t_err_pre")
session.query("USE t_err_pre")
for stmt in clickhouse_single_node_ddl():
    session.query(stmt)

b_vis = "00000000-0000-0000-0000-000000000101"
b_pend = "00000000-0000-0000-0000-000000000102"
session.query(
    "INSERT INTO high_scale_batch_publications "
    "(batch_id, service_id, domain, generation, batch_digest, expected_rows, visible_rows, quorum_acked, publication_state, manifest_version) VALUES "
    f"('{b_vis}', 'svc1', 'request', 1, 'd1', 1, 1, 1, 'visible', 1), "
    f"('{b_pend}', 'svc1', 'request', 1, 'd2', 1, 1, 1, 'pending', 1)"
)

fact_rows = []
for i in range(12):
    fact_rows.append(
        f"('svc1', '00000000-0000-0000-0000-00000001{i:04d}', '2026-12-27 08:{i:02d}:00.000', '2026-12-27 08:59:00.000', 'k', 'v1', {i}, '1', '{b_vis}', 'visible', 'US', '/spike', map('status', '200', 'sample_prob', '1'))"
    )
for i in range(8):
    fact_rows.append(
        f"('svc1', '00000000-0000-0000-0000-00000002{i:04d}', '2026-12-27 09:{i:02d}:00.000', '2026-12-27 09:59:00.000', 'k', 'v1', {i}, '1', '{b_vis}', 'visible', 'US', '/spike', map('status', '500', 'sample_prob', '1'))"
    )
for i in range(6):
    fact_rows.append(
        f"('svc1', '00000000-0000-0000-0000-00000003{i:04d}', '2026-12-27 10:{i:02d}:00.000', '2026-12-27 10:59:00.000', 'k', 'v1', {i}, '1', '{b_vis}', 'visible', 'US', '/spike', map('status', '500', 'sample_prob', '1'))"
    )
for i in range(5):
    fact_rows.append(
        f"('svc1', '00000000-0000-0000-0000-00000004{i:04d}', '2026-12-27 10:{10 + i:02d}:00.000', '2026-12-27 10:59:00.000', 'k', 'v1', {i}, '1', '{b_vis}', 'visible', 'US', '/ok', map('status', '200', 'sample_prob', '1'))"
    )
fact_rows.extend([
    f"('svc1', '00000000-0000-0000-0000-000000050001', '2026-12-27 10:20:00.000', '2026-12-27 10:59:00.000', 'k', 'v1', 1, '1', '{b_pend}', 'visible', 'US', '/pend', map('status', '500', 'sample_prob', '1'))",
    f"('svc2', '00000000-0000-0000-0000-000000060001', '2026-12-27 10:21:00.000', '2026-12-27 10:59:00.000', 'k', 'v1', 1, '1', '{b_vis}', 'visible', 'US', '/other', map('status', '500', 'sample_prob', '1'))",
])
session.query(
    "INSERT INTO request_facts "
    "(service_id, event_id, event_timestamp, ingest_timestamp, source_object_key, source_object_version, line_ordinal, transform_version, batch_id, publication_state, country, url, custom_fields) VALUES "
    + ", ".join(fact_rows)
)
session.query(
    "INSERT INTO request_insight_hourly_v2 "
    "(service_id, bucket_start, shape, batch_id, publication_state, url, cf_status, request_count, row_count) VALUES "
    f"('svc1', '2026-12-27 08:00:00', 'url_status', '{b_vis}', 'visible', '/spike', '200', 12.0, 12), "
    f"('svc1', '2026-12-27 09:00:00', 'url_status', '{b_vis}', 'visible', '/spike', '500', 8.0, 8), "
    f"('svc1', '2026-12-27 09:00:00', 'url_status', '{b_pend}', 'visible', '/pend', '500', 3.0, 3)"
)

b_start = datetime(2026, 12, 27, 8, 0, tzinfo=UTC)
w_start = datetime(2026, 12, 27, 9, 0, tzinfo=UTC)
w_mid = datetime(2026, 12, 27, 10, 0, tzinfo=UTC)
w_end = datetime(2026, 12, 27, 11, 0, tzinfo=UTC)
params = {
    "service_id": "svc1",
    "baseline_start": b_start,
    "window_start": w_start,
    "window_end": w_end,
    "rollup_start": b_start,
    "rollup_end": w_start,
    "w_rollup_start": w_start,
    "w_rollup_end": w_mid,
    "baseline_hours": 1.0,
    "window_hours": 2.0,
}

def _bind(sql: str) -> str:
    def _sub(m: re.Match[str]) -> str:
        val = params[m.group(1)]
        if isinstance(val, datetime):
            return f"toDateTime64('{val.strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]}', 3, 'UTC')"
        if m.group(2) == "Float64":
            return repr(float(val))
        return f"'{val}'"
    return re.sub(r"\{([A-Za-z0-9_]+):([^}]+)\}", _sub, sql)

def _rows(sql: str, analyzer: int, nulls: int) -> list[dict[str, object]]:
    session.query(f"SET enable_analyzer = {analyzer}")
    session.query(f"SET join_use_nulls = {nulls}")
    raw = session.query(_bind(sql), "JSONEachRow").bytes().decode().strip()
    return [json.loads(line) for line in raw.splitlines() if line.strip()]

det = DETECTIONS["error_spikes"]
raw_sql = _base_sql(det, "error_spikes", baseline_hours=1.0, window_hours=2.0, baseline_start=b_start, window_start=w_start, window_end=w_end)
roll_raw_win = rollup_base_sql(det, "error_spikes", "url_status", rollup_span=(b_start, w_start), window_start=w_start, window_end=w_end)
roll_mixed_win = rollup_base_sql(det, "error_spikes", "url_status", rollup_span=(b_start, w_start), window_rollup_span=(w_start, w_mid), window_start=w_start, window_end=w_end)
roll_multi_span = rollup_base_sql(
    det,
    "error_spikes",
    "url_status",
    rollup_spans=[(b_start, b_start), (b_start, w_start)],
    window_rollup_spans=[(w_start, w_start), (w_start, w_mid)],
    window_start=w_start,
    window_end=w_end,
)
win_sql = error_spikes_mixed_window_sql("url_status", window_start=w_start, window_end=w_end, window_rollup_span=(w_start, w_mid))
win_multi_sql = error_spikes_mixed_window_sql("url_status", window_start=w_start, window_end=w_end, window_rollup_spans=[(w_start, w_start), (w_start, w_mid)])
phase2_inline = roll_mixed_win.split(", base AS (", 1)[1]
phase2_inline = f"/* insight:error_spikes */ WITH base AS ({phase2_inline}".replace("url IN (SELECT url FROM err_w_urls)", "url IN ('/spike')")
phase2_json = roll_mixed_win.split(", base AS (", 1)[1]
phase2_json = f"/* insight:error_spikes */ WITH base AS ({phase2_json}".replace("url IN (SELECT url FROM err_w_urls)", "url IN JSONExtract('[\"/spike\"]', 'Array(String)')")

for analyzer in (0, 1):
    for nulls in (0, 1):
        expected = _rows(raw_sql, analyzer, nulls)
        assert expected, "expected seeded /spike rows"
        for label, q in (
            ("roll_raw_win", roll_raw_win),
            ("roll_mixed_win", roll_mixed_win),
            ("roll_multi_span", roll_multi_span),
            ("phase2_inline", phase2_inline),
            ("phase2_json", phase2_json),
        ):
            actual = _rows(q, analyzer, nulls)
            assert actual == expected, (analyzer, nulls, label, actual, expected)
        for label, q in (("win_sql", win_sql), ("win_multi_sql", win_multi_sql)):
            urls = sorted(r["url"] for r in _rows(q, analyzer, nulls))
            assert urls == ["/spike"], (analyzer, nulls, label, urls)

session.query("SET enable_analyzer = 1")
session.query("SET join_use_nulls = 0")
plan = session.query("EXPLAIN actions=1 " + _bind(roll_raw_win), "TSV").bytes().decode().replace("\\'", "'")
pre_lines = [line.strip() for line in plan.splitlines() if "Prewhere filter column:" in line]
filter_lines = [line.strip() for line in plan.splitlines() if "Filter column:" in line]
assert any("service_id = 'svc1'" in line and "event_timestamp >=" in line and "url IN" in line for line in pre_lines), plan
assert all("batch_id" not in line for line in pre_lines if "domain = 'request'" not in line), pre_lines
assert any("batch_id IN" in line for line in filter_lines), filter_lines

win_plan = session.query("EXPLAIN actions=1 " + _bind(win_sql), "TSV").bytes().decode().replace("\\'", "'")
win_pre_lines = [line.strip() for line in win_plan.splitlines() if "Prewhere filter column:" in line]
win_filter_lines = [line.strip() for line in win_plan.splitlines() if "Filter column:" in line]
assert any("service_id = 'svc1'" in line and "event_timestamp >=" in line and ">= 500" in line for line in win_pre_lines), win_plan
assert all("batch_id" not in line for line in win_pre_lines if "domain = 'request'" not in line), win_pre_lines
assert any("domain = 'request' AND batch_id IN" in line for line in win_pre_lines), win_pre_lines
assert any("batch_id IN" in line for line in win_filter_lines), win_filter_lines

print("CHDB_ERROR_SPIKES_PREWHERE_OK")
"""


def test_error_spikes_rollup_pk_first_prewhere_and_chdb_parity() -> None:
    b_start = datetime(2026, 12, 27, 8, 0, tzinfo=UTC)
    w_start = datetime(2026, 12, 27, 9, 0, tzinfo=UTC)
    w_mid = datetime(2026, 12, 27, 10, 0, tzinfo=UTC)
    w_end = datetime(2026, 12, 27, 11, 0, tzinfo=UTC)
    det = DETECTIONS["error_spikes"]

    for table, expect_pub in (("request_facts", True), ("request_facts_v2", False)):
        pk_scope, batch_fence = split_visible_fact_clauses("request", table=table)
        status_cond = (
            "toInt32(`_cf_status`) >= 500"
            if table == "request_facts_v2"
            else "toInt32OrNull(custom_fields['status']) >= 500"
        )

        for win_sql in (
            error_spikes_mixed_window_sql(
                "url_status",
                table=table,
                window_start=w_start,
                window_end=w_end,
                window_rollup_span=(w_start, w_mid),
            ),
            error_spikes_mixed_window_sql(
                "url_status",
                table=table,
                row_sample_stride=4,
                window_start=w_start,
                window_end=w_end,
                window_rollup_spans=[(w_start, w_start), (w_start, w_mid)],
            ),
        ):
            raw_branch = win_sql.split("UNION ALL", 1)[0]
            assert raw_branch.count("PREWHERE ") == 1
            pre, where = raw_branch.split(" PREWHERE ", 1)[1].split(" WHERE ", 1)
            assert pre.startswith(pk_scope)
            assert ("publication_state='visible'" in pre) is expect_pub
            assert "batch_id" not in pre and "high_scale_batch_publications" not in pre
            assert batch_fence in where
            assert (
                pre.index("service_id={service_id:String}")
                < pre.index("event_timestamp >= {window_start:DateTime64(3)}")
                < pre.index("event_timestamp < {window_end:DateTime64(3)}")
                < pre.index(status_cond)
            )

        for sql in (
            rollup_base_sql(det, "error_spikes", "url_status", table=table, window_start=w_start, window_end=w_end),
            rollup_base_sql(
                det,
                "error_spikes",
                "url_status",
                table=table,
                rollup_spans=[(b_start, b_start), (b_start, w_start)],
                window_rollup_spans=[(w_start, w_start), (w_start, w_mid)],
                window_start=w_start,
                window_end=w_end,
            ),
        ):
            cte_part, base_part = sql.split(", base AS (", 1)
            err_raw = cte_part.split("UNION ALL", 1)[0]
            assert err_raw.count("PREWHERE ") == 1
            err_pre, err_where = err_raw.split(" PREWHERE ", 1)[1].split(" WHERE ", 1)
            assert err_pre.startswith(pk_scope)
            assert "batch_id" not in err_pre and "high_scale_batch_publications" not in err_pre
            assert batch_fence in err_where
            assert (
                err_pre.index("service_id={service_id:String}")
                < err_pre.index("event_timestamp >= {window_start:DateTime64(3)}")
                < err_pre.index("event_timestamp < {window_end:DateTime64(3)}")
                < err_pre.index(status_cond)
            )

            base_raw = base_part.split("UNION ALL", 1)[0]
            assert base_raw.count("PREWHERE ") == 1
            base_pre, base_where = base_raw.split(" PREWHERE ", 1)[1].split(" WHERE ", 1)
            assert base_pre.startswith(pk_scope)
            assert "batch_id" not in base_pre and "high_scale_batch_publications" not in base_pre
            assert batch_fence in base_where
            assert (
                base_pre.index("service_id={service_id:String}")
                < base_pre.index("event_timestamp >= {baseline_start:DateTime64(3)}")
                < base_pre.index("event_timestamp < {window_end:DateTime64(3)}")
                < base_pre.index("url IN (SELECT url FROM err_w_urls)")
            )

    # Synthetic Detection with both prewhere and row_filter composes without double PREWHERE.
    composed = Detection(
        det.columns, det.sql, row_filter="url != ''", prewhere="toInt32OrZero(custom_fields['status']) >= 400"
    )
    composed_sql = rollup_base_sql(composed, "error_spikes", "url_status", table="request_facts")
    comp_raw = composed_sql.split(", base AS (", 1)[1].split("UNION ALL", 1)[0]
    assert comp_raw.count("PREWHERE ") == 1
    comp_pre, comp_where = comp_raw.split(" PREWHERE ", 1)[1].split(" WHERE ", 1)
    assert (
        comp_pre.index("event_timestamp < {window_end:DateTime64(3)}")
        < comp_pre.index("(toInt32OrZero(custom_fields['status']) >= 400)")
        < comp_pre.index("url IN (SELECT url FROM err_w_urls)")
    )
    assert "(url != '')" in comp_where

    # Non-error_spikes detection keeps its existing raw branch shape.
    ua_raw = rollup_base_sql(DETECTIONS["ua_monoculture"], "ua_monoculture", "ua").split("UNION ALL", 1)[0]
    assert "PREWHERE" not in ua_raw.split("base AS (", 1)[1]

    _run_chdb_script(_CHDB_ERROR_SPIKES_PREWHERE_SCRIPT, marker="CHDB_ERROR_SPIKES_PREWHERE_OK")
