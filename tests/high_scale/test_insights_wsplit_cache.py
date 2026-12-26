from __future__ import annotations

import hashlib
import json
import logging
import re
import uuid
from collections.abc import Iterator, Mapping
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest

from backend.core.clickhouse import client as ch_client_mod
from backend.high_scale.capture import ALL_CAPTURED, insight_capture_mask
from backend.high_scale.ingest_controller import HighScaleService
from backend.high_scale.insights import evaluator
from backend.high_scale.postgres_control import SCHEMA_DDL, insights_hour_cache
from backend.repositories.utils.response_cache import client_cache_token
from tests.high_scale._ch_test_helpers import ALL_FIELDS, EmbeddedInsightClient, make_ch_test_service
from tests.high_scale.test_schema import SERVICE, _Fixture

pytestmark = pytest.mark.no_postgres

_BOUND = r"(?:\{[^}]+\}|toDateTime\(\d+, 'UTC'\))"
_UINT64_MASK = (1 << 64) - 1


def _batch_hash(batch_id: str) -> int:
    return int.from_bytes(hashlib.blake2b(batch_id.encode("utf-8"), digest_size=8).digest(), "little")


def _clear_insight_caches() -> None:
    evaluator._INSIGHTS_CACHE.clear()
    evaluator._INSIGHTS_TELEMETRY_CACHE.clear()
    evaluator._INSIGHTS_PARTIAL_CACHE.clear()
    evaluator._INSIGHTS_HISTORY_CACHE.clear()
    evaluator._INSIGHTS_HOUR_HISTORY_CACHE.clear()
    evaluator._INSIGHTS_COVERAGE_CACHE.clear()
    evaluator._INSIGHTS_HOUR_COVERAGE_CACHE.clear()


def _parse_spans(sql: str, params: Mapping[str, Any]) -> list[tuple[datetime, datetime]]:
    def _bound_dt(expr: str) -> datetime:
        if match := re.search(r"toDateTime\((\d+)", expr):
            return datetime.fromtimestamp(int(match[1]), UTC)
        key = expr[1 : expr.index(":")]
        value = params[key]
        if isinstance(value, datetime):
            return value.astimezone(UTC) if value.tzinfo else value.replace(tzinfo=UTC)
        return datetime.fromisoformat(str(value).replace("Z", "+00:00")).astimezone(UTC)

    pairs = re.findall(rf"event_timestamp >= ({_BOUND}) AND event_timestamp < ({_BOUND})", sql)
    return [(_bound_dt(lo), _bound_dt(hi)) for lo, hi in pairs]


class _RowCHClient:
    """In-memory ClickHouse double evaluating history and minute-slice SQL over raw request rows."""

    def __init__(self, rows: list[dict[str, Any]], *, is_real: bool = True) -> None:
        self.rows = rows
        self.calls: list[tuple[str, str]] = []
        self.fail_minute_slices = False
        self.corrupt_minute_slices_checksum = False
        self.minute_slices_calls = 0
        if is_real:
            self._http = SimpleNamespace(_transport=object())

    def execute(
        self,
        sql: str,
        params: dict[str, Any] | None = None,
        *,
        settings: Mapping[str, str] | None = None,
    ) -> list[dict[str, Any]]:
        del settings
        q_params = params or {}
        if "/* insight:hour_requests */" in sql:
            self.calls.append(("hour_requests", sql))
            b_dt = q_params["h_start"]
            e_dt = q_params["h_end"]
            if not isinstance(b_dt, datetime):
                b_dt = datetime.fromisoformat(str(b_dt).replace("Z", "+00:00")).astimezone(UTC)
            if not isinstance(e_dt, datetime):
                e_dt = datetime.fromisoformat(str(e_dt).replace("Z", "+00:00")).astimezone(UTC)
            by_hour: dict[int, int] = {}
            for r in self.rows:
                ts: datetime = r["ts"]
                if b_dt <= ts < e_dt:
                    h = int(ts.timestamp()) // 3600 * 3600
                    by_hour[h] = by_hour.get(h, 0) + 1
            return [{"hour": h, "requests": cnt} for h, cnt in sorted(by_hour.items())]

        if "/* insight:history_minute_slices */" in sql:
            self.calls.append(("minute_slices", sql))
            self.minute_slices_calls += 1
            if self.fail_minute_slices:
                raise RuntimeError("minute slices query failed")
            spans = _parse_spans(sql, q_params)
            assert len(spans) == 1
            lo, hi = spans[0]
            by_minute: dict[int, list[dict[str, Any]]] = {}
            for r in self.rows:
                ts = r["ts"]
                if lo <= ts < hi:
                    m = int(ts.timestamp()) // 60 * 60
                    by_minute.setdefault(m, []).append(r)
            out: list[dict[str, Any]] = []
            for m, items in sorted(by_minute.items()):
                cs = 0
                cap = items[0]["captured"]
                msk = items[0]["insight_mask"]
                for item in items:
                    cs = (cs + _batch_hash(item["batch_id"])) & _UINT64_MASK
                    cap &= item["captured"]
                    msk &= item["insight_mask"]
                if self.corrupt_minute_slices_checksum:
                    cs = (cs + 1) & _UINT64_MASK
                out.append(
                    {
                        "minute": m,
                        "m_earliest": min(item["ts"] for item in items).isoformat(),
                        "m_total": sum(
                            1.0 if item["sample_prob"] == 1.0 else 1.0 / item["sample_prob"] for item in items
                        ),
                        "m_min_prob": min(item["sample_prob"] for item in items),
                        "m_rows": len(items),
                        "m_checksum": str(cs),
                        "m_invalid_status": sum(item["status"] <= 0 for item in items),
                        "m_captured": cap,
                        "m_mask": msk,
                    }
                )
            return out

        if "/* insight:history */" in sql:
            self.calls.append(("history", sql))
            spans = _parse_spans(sql, q_params)
            w_dt: datetime = q_params["window_start"]
            if not isinstance(w_dt, datetime):
                w_dt = datetime.fromisoformat(str(w_dt).replace("Z", "+00:00")).astimezone(UTC)
            selected = [r for r in self.rows if any(lo <= r["ts"] < hi for lo, hi in spans)]
            by_hour_rows: dict[int, list[dict[str, Any]]] = {}
            for r in selected:
                h = int(r["ts"].timestamp()) // 3600 * 3600
                by_hour_rows.setdefault(h, []).append(r)

            def _bit_and(items: list[dict[str, Any]], key: str) -> int:
                if not items:
                    return 0
                acc = items[0][key]
                for item in items[1:]:
                    acc &= item[key]
                return acc

            win_selected = [r for r in selected if r["ts"] >= w_dt]
            sorted_hours = sorted(by_hour_rows)
            hour_rows: list[int] = []
            hour_checksums: list[str] = []
            hour_earliest: list[str] = []
            hour_totals: list[float] = []
            hour_min_probs: list[float] = []
            hour_invalid: list[int] = []
            hour_captured: list[int] = []
            hour_masks: list[int] = []
            for h in sorted_hours:
                items = by_hour_rows[h]
                cs = 0
                for item in items:
                    cs = (cs + _batch_hash(item["batch_id"])) & _UINT64_MASK
                hour_rows.append(len(items))
                hour_checksums.append(str(cs))
                hour_earliest.append(min(item["ts"] for item in items).isoformat())
                hour_totals.append(
                    sum(1.0 if item["sample_prob"] == 1.0 else 1.0 / item["sample_prob"] for item in items)
                )
                hour_min_probs.append(min(item["sample_prob"] for item in items))
                hour_invalid.append(sum(item["status"] <= 0 for item in items))
                hour_captured.append(_bit_and(items, "captured"))
                hour_masks.append(_bit_and(items, "insight_mask"))

            return [
                {
                    "earliest": min((r["ts"] for r in selected), default=None),
                    "has_prior": 1,
                    "window_total": sum(
                        1.0 if r["sample_prob"] == 1.0 else 1.0 / r["sample_prob"] for r in win_selected
                    ),
                    "min_sample_prob": min((r["sample_prob"] for r in selected), default=0.0),
                    "captured": _bit_and(selected, "captured"),
                    "hour_captured": hour_captured,
                    "window_captured": _bit_and(win_selected, "captured"),
                    "insight_mask": _bit_and(selected, "insight_mask"),
                    "hour_masks": hour_masks,
                    "window_mask": _bit_and(win_selected, "insight_mask"),
                    "window_invalid_status": sum(r["status"] <= 0 for r in win_selected),
                    "baseline_invalid_status": sum(r["ts"] < w_dt and r["status"] <= 0 for r in selected),
                    "hours": sorted_hours,
                    "hour_rows": hour_rows,
                    "hour_checksums": hour_checksums,
                    "hour_earliest": hour_earliest,
                    "hour_totals": hour_totals,
                    "hour_min_probs": hour_min_probs,
                    "hour_invalid_status": hour_invalid,
                }
            ]

        if "/* insight:fields */" in sql:
            return [{"fields": ALL_FIELDS}]
        return []


class _FakePgCursor:
    def __init__(self, store: dict[tuple[str, int, str, int], dict[str, Any]]) -> None:
        self._store = store

    def __enter__(self) -> _FakePgCursor:
        return self

    def __exit__(self, *_exc: object) -> None:
        return None

    def executemany(self, sql: str, rows: list[tuple[Any, ...]]) -> None:
        if sql.startswith("INSERT INTO high_scale_insights_hour_history"):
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
                key = (sid, dg, tbl, h_ep)
                prev = self._store.get(key)
                keep_slices = (
                    prev is not None
                    and prev["empty"] == empty
                    and prev["requests"] == requests
                    and prev["row_count"] == row_count
                    and prev["batch_checksum"] == batch_checksum
                )
                self._store[key] = {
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
                    "minute_slices": prev["minute_slices"] if keep_slices and prev is not None else None,
                }
            return
        if sql.startswith("UPDATE high_scale_insights_hour_history"):
            for raw_json, sid, dg, tbl, h_ep, requests, row_count, batch_checksum in rows:
                key = (sid, dg, tbl, h_ep)
                existing = self._store.get(key)
                if (
                    existing is not None
                    and not existing["empty"]
                    and existing["requests"] == requests
                    and existing["row_count"] == row_count
                    and existing["batch_checksum"] == batch_checksum
                ):
                    existing["minute_slices"] = json.loads(raw_json)
            return
        raise AssertionError(f"unexpected SQL: {sql}")


class _FakePgResult:
    def __init__(self, rows: list[dict[str, Any]]) -> None:
        self._rows = rows

    def fetchall(self) -> list[dict[str, Any]]:
        return self._rows


class _FakePgConn:
    def __init__(self, store: dict[tuple[str, int, str, int], dict[str, Any]]) -> None:
        self._store = store

    @contextmanager
    def transaction(self) -> Iterator[None]:
        yield

    def cursor(self) -> _FakePgCursor:
        return _FakePgCursor(self._store)

    def execute(self, sql: str, params: tuple[Any, ...] = ()) -> _FakePgResult:
        assert "minute_slices" in sql
        sid, dg, tbl, hours = params
        return _FakePgResult([dict(self._store[(sid, dg, tbl, h)]) for h in hours if (sid, dg, tbl, h) in self._store])


class _FakePgPool:
    def __init__(self) -> None:
        self.store: dict[tuple[str, int, str, int], dict[str, Any]] = {}
        self.reads = 0

    @contextmanager
    def connection(self, *, timeout: float | None = None) -> Iterator[_FakePgConn]:
        assert timeout is not None and timeout > 0
        self.reads += 1
        yield _FakePgConn(self.store)


def _normalize_history(row: Mapping[str, Any]) -> dict[str, Any]:
    by_hour = sorted(
        zip(
            (int(h) for h in row["hours"]),
            (int(c) for c in row["hour_rows"]),
            (str(cs) for cs in row["hour_checksums"]),
            strict=True,
        )
    )
    return {
        "earliest": row["earliest"].isoformat() if isinstance(row["earliest"], datetime) else row["earliest"],
        "window_total": float(row["window_total"]),
        "min_sample_prob": float(row["min_sample_prob"]),
        "window_invalid_status": row["window_invalid_status"],
        "baseline_invalid_status": row["baseline_invalid_status"],
        "captured": int(row["captured"]),
        "window_captured": int(row["window_captured"]),
        "insight_mask": int(row["insight_mask"]),
        "window_mask": int(row["window_mask"]),
        "by_hour": by_hour,
    }


def _row(
    ts: datetime,
    *,
    batch_id: str,
    status: int = 200,
    sample_prob: float = 1.0,
    captured: int = ALL_CAPTURED,
    mask: int | None = None,
) -> dict[str, Any]:
    return {
        "ts": ts,
        "batch_id": batch_id,
        "status": status,
        "sample_prob": sample_prob,
        "captured": captured,
        "insight_mask": insight_capture_mask(ALL_FIELDS) if mask is None else mask,
    }


def _eval_history(
    svc: HighScaleService,
    *,
    window_hours: float,
    baseline_hours: float,
    now: datetime,
    bypass_history_cache: bool = False,
) -> dict[str, Any]:
    evaluator._INSIGHTS_HISTORY_CACHE.clear()
    evaluator._evaluate(
        svc,
        window_hours,
        baseline_hours,
        None,
        now.isoformat(),
        False,
        "",
        {},
        frozenset(ALL_FIELDS),
        bypass_history_cache=bypass_history_cache,
    )
    ((history,),) = evaluator._INSIGHTS_HISTORY_CACHE.values()
    return history


def test_schema_ddl_adds_nullable_minute_slices_column() -> None:
    assert "CREATE TABLE IF NOT EXISTS high_scale_insights_hour_history" in SCHEMA_DDL
    assert "minute_slices JSONB" in SCHEMA_DDL
    assert "ALTER TABLE high_scale_insights_hour_history ADD COLUMN IF NOT EXISTS minute_slices JSONB" in SCHEMA_DDL


def test_wsplit_minute_slices_match_raw_history_across_boundaries(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: list(ALL_FIELDS))
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "false")
    _clear_insight_caches()

    full_mask = insight_capture_mask(ALL_FIELDS)
    base_hour = datetime(2026, 12, 26, 9, 0, tzinfo=UTC)
    split_hour = datetime(2026, 12, 26, 10, 0, tzinfo=UTC)
    live_hour = datetime(2026, 12, 26, 11, 0, tzinfo=UTC)
    h10 = int(split_hour.timestamp())
    rows = [
        _row(base_hour + timedelta(minutes=10), batch_id="b0", status=200, captured=ALL_CAPTURED, mask=full_mask),
        # Inside split_hour: empty minutes between 00..04, 06..14, 16..29, 31..44, 46..59.
        _row(
            split_hour + timedelta(minutes=5, seconds=12),
            batch_id="b1",
            status=0,
            sample_prob=0.5,
            captured=ALL_CAPTURED ^ 0x04,
            mask=full_mask ^ 0x02,
        ),
        _row(
            split_hour + timedelta(minutes=15, seconds=40),
            batch_id="b2",
            status=200,
            sample_prob=0.25,
            captured=ALL_CAPTURED ^ 0x08,
            mask=full_mask ^ 0x04,
        ),
        _row(
            split_hour + timedelta(minutes=30, seconds=0),
            batch_id="b1",
            status=0,
            sample_prob=1.0,
            captured=ALL_CAPTURED ^ 0x10,
            mask=full_mask ^ 0x08,
        ),
        _row(
            split_hour + timedelta(minutes=40, seconds=59),
            batch_id="b3",
            status=0,
            sample_prob=0.5,
            captured=ALL_CAPTURED ^ 0x20,
            mask=full_mask ^ 0x10,
        ),
        _row(
            live_hour + timedelta(minutes=5),
            batch_id="b4",
            status=200,
            sample_prob=1.0,
            captured=ALL_CAPTURED ^ 0x40,
            mask=full_mask ^ 0x20,
        ),
    ]
    client = _RowCHClient(rows, is_real=False)
    svc = HighScaleService(
        service_id="svc-wsplit-exact",
        client=client,  # type: ignore[arg-type]
        cursor_secret=b"test-wsplit-secret-32-bytes-pad!",
        request_watermark=lambda: live_hour + timedelta(minutes=30),
    )

    now = live_hour + timedelta(minutes=30)
    raw = _eval_history(svc, window_hours=1.0, baseline_hours=1.5, now=now, bypass_history_cache=True)
    assert client.minute_slices_calls == 1

    # Slide window_start across 10:15, 10:30, 10:45 (where 10:45 has zero window rows in h10).
    for window_hours, baseline_hours in ((1.25, 1.25), (1.0, 1.5), (0.75, 1.75)):
        client.calls.clear()
        slices_before = client.minute_slices_calls
        warm = _eval_history(svc, window_hours=window_hours, baseline_hours=baseline_hours, now=now)
        warm_history_sql = next(sql for kind, sql in client.calls if kind == "history")
        assert client.minute_slices_calls == slices_before
        assert f"event_timestamp < toDateTime({h10}, 'UTC')" not in warm_history_sql
        assert f"event_timestamp >= toDateTime({h10 + 3600}, 'UTC')" in warm_history_sql
        expected = _eval_history(
            svc, window_hours=window_hours, baseline_hours=baseline_hours, now=now, bypass_history_cache=True
        )
        assert _normalize_history(warm) == _normalize_history(expected)

    # Verify reconstruction with empty live hour too, including has_w_rows=False (all split_hour rows < window_start).
    rows.pop()
    raw_empty_live_before = _eval_history(
        svc, window_hours=0.75, baseline_hours=1.75, now=now, bypass_history_cache=True
    )
    client.calls.clear()
    warm_empty_live_before = _eval_history(svc, window_hours=0.75, baseline_hours=1.75, now=now)
    assert not any(kind == "minute_slices" for kind, _ in client.calls)
    assert _normalize_history(warm_empty_live_before) == _normalize_history(raw_empty_live_before)
    assert warm_empty_live_before["window_total"] == 0.0
    assert warm_empty_live_before["window_captured"] == 0
    assert warm_empty_live_before["window_mask"] == 0
    assert warm_empty_live_before["baseline_invalid_status"] == 3
    assert warm_empty_live_before["window_invalid_status"] == 0

    raw_empty_live_split = _eval_history(svc, window_hours=1.0, baseline_hours=1.5, now=now, bypass_history_cache=True)
    warm_empty_live_split = _eval_history(svc, window_hours=1.0, baseline_hours=1.5, now=now)
    assert _normalize_history(warm_empty_live_split) == _normalize_history(raw_empty_live_split)
    assert raw["hours"] == [int(base_hour.timestamp()), h10, int(live_hour.timestamp())]


@pytest.mark.parametrize(
    ("now", "expected_window_total", "expected_base_inv", "expected_win_inv"),
    [
        (datetime(2026, 12, 26, 11, 30, 15, tzinfo=UTC), 1.0, 1, 0),
        (datetime(2026, 12, 26, 11, 30, 0, 500000, tzinfo=UTC), 2.0, 0, 1),
    ],
)
def test_wsplit_subminute_window_start_bypasses_minute_slices(
    monkeypatch: pytest.MonkeyPatch,
    now: datetime,
    expected_window_total: float,
    expected_base_inv: int,
    expected_win_inv: int,
) -> None:
    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: list(ALL_FIELDS))
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "false")
    _clear_insight_caches()

    split_hour = datetime(2026, 12, 26, 10, 0, tzinfo=UTC)
    h10 = int(split_hour.timestamp())
    rows = [
        _row(split_hour + timedelta(minutes=30, seconds=10), batch_id="b1", status=0),
        _row(split_hour + timedelta(minutes=30, seconds=20), batch_id="b1", status=200),
    ]
    client = _RowCHClient(rows, is_real=False)
    svc = HighScaleService(
        service_id="svc-wsplit-submin",
        client=client,  # type: ignore[arg-type]
        cursor_secret=b"test-wsplit-secret-32-bytes-pad!",
        request_watermark=lambda: now,
    )
    tok = client_cache_token(client)
    del_gen = ch_client_mod.batch_delete_generation()
    evaluator._INSIGHTS_HOUR_HISTORY_CACHE[(svc.service_id, tok, del_gen, h10)] = {
        "empty": False,
        "row_count": 2,
        "batch_checksum": str((2 * _batch_hash("b1")) & _UINT64_MASK),
        "earliest": rows[0]["ts"],
        "hour_total": 2.0,
        "min_sample_prob": 1.0,
        "invalid_status": 1,
        "captured": ALL_CAPTURED,
        "insight_mask": insight_capture_mask(ALL_FIELDS),
        "requests": 2,
        "minute_slices": [
            {
                "minute": int((split_hour + timedelta(minutes=30)).timestamp()),
                "row_count": 2,
                "total": 2.0,
                "min_sample_prob": 1.0,
                "invalid_status": 1,
                "captured": ALL_CAPTURED,
                "insight_mask": insight_capture_mask(ALL_FIELDS),
                "earliest": rows[0]["ts"].isoformat(),
            }
        ],
    }

    result = _eval_history(svc, window_hours=1.0, baseline_hours=1.5, now=now)
    assert any(kind == "hour_requests" for kind, _ in client.calls)
    assert client.minute_slices_calls == 0
    history_sql = next(sql for kind, sql in client.calls if kind == "history")
    assert f"event_timestamp >= toDateTime({h10 + 3600}, 'UTC')" not in history_sql
    assert result["window_total"] == expected_window_total
    assert result["baseline_invalid_status"] == expected_base_inv
    assert result["window_invalid_status"] == expected_win_inv


def test_wsplit_pg_roundtrip_legacy_null_and_late_batch_invalidation(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    pool = _FakePgPool()
    monkeypatch.setenv("METADATA_DSN", "postgresql://fake/test")
    monkeypatch.setattr(insights_hour_cache, "get_pg_pool", lambda: pool)
    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: list(ALL_FIELDS))
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "false")
    _clear_insight_caches()

    split_hour = datetime(2026, 12, 26, 10, 0, tzinfo=UTC)
    now = datetime(2026, 12, 26, 11, 30, tzinfo=UTC)
    h10 = int(split_hour.timestamp())
    rows = [
        _row(split_hour + timedelta(minutes=10), batch_id="b1", status=0),
        _row(split_hour + timedelta(minutes=40), batch_id="b1", status=200),
        _row(datetime(2026, 12, 26, 11, 5, tzinfo=UTC), batch_id="b2", status=200),
    ]
    client = _RowCHClient(rows, is_real=True)
    svc = HighScaleService(
        service_id="svc-wsplit-pg",
        client=client,  # type: ignore[arg-type]
        cursor_secret=b"test-wsplit-secret-32-bytes-pad!",
        request_watermark=lambda: now,
    )
    del_gen = ch_client_mod.batch_delete_generation()
    pg_key = (svc.service_id, del_gen, "request_facts", h10)

    # 1. Cold run populates PG row + minute_slices.
    cold = _eval_history(svc, window_hours=1.0, baseline_hours=1.5, now=now)
    assert pool.store[pg_key]["requests"] == 2
    assert isinstance(pool.store[pg_key]["minute_slices"], list)
    assert len(pool.store[pg_key]["minute_slices"]) == 2

    # 2. Pod restart (clear memory caches): PG serves w_split_h without scanning h10 or minute_slices.
    _clear_insight_caches()
    client.calls.clear()
    warm = _eval_history(svc, window_hours=1.0, baseline_hours=1.5, now=now)
    assert _normalize_history(warm) == _normalize_history(cold)
    assert not any(kind == "minute_slices" for kind, _ in client.calls)
    warm_sql = next(sql for kind, sql in client.calls if kind == "history")
    assert f"event_timestamp >= toDateTime({h10 + 3600}, 'UTC')" in warm_sql

    # 3. Legacy PG row with minute_slices=None misses cleanly and refills.
    pool.store[pg_key]["minute_slices"] = None
    _clear_insight_caches()
    client.calls.clear()
    refilled = _eval_history(svc, window_hours=1.0, baseline_hours=1.5, now=now)
    assert _normalize_history(refilled) == _normalize_history(cold)
    assert any(kind == "minute_slices" for kind, _ in client.calls)
    assert isinstance(pool.store[pg_key]["minute_slices"], list)
    _clear_insight_caches()
    client.calls.clear()
    warm_after_refill = _eval_history(svc, window_hours=1.0, baseline_hours=1.5, now=now)
    assert _normalize_history(warm_after_refill) == _normalize_history(cold)
    assert not any(kind == "minute_slices" for kind, _ in client.calls)
    assert f"event_timestamp >= toDateTime({h10 + 3600}, 'UTC')" in next(
        sql for kind, sql in client.calls if kind == "history"
    )

    # 4. Late batch changes hour_requests[h10] and invalidates both whole-hour and minute_slices.
    rows.append(_row(split_hour + timedelta(minutes=50), batch_id="b3", status=0))
    _clear_insight_caches()
    client.calls.clear()
    after_late = _eval_history(svc, window_hours=1.0, baseline_hours=1.5, now=now)
    assert pool.store[pg_key]["requests"] == 3
    assert pool.store[pg_key]["row_count"] == 3
    assert len(pool.store[pg_key]["minute_slices"]) == 3
    assert any(kind == "minute_slices" for kind, _ in client.calls)
    assert after_late["window_total"] == 3.0
    assert after_late["window_invalid_status"] == 1
    assert after_late["baseline_invalid_status"] == 1

    # 5. Late batch where minute_slices fails wipes old minute_slices to NULL in PG instead of keeping stale slices.
    rows.append(_row(split_hour + timedelta(minutes=55), batch_id="b4", status=200))
    client.fail_minute_slices = True
    _clear_insight_caches()
    with caplog.at_level(logging.WARNING):
        failed_slice_eval = _eval_history(svc, window_hours=1.0, baseline_hours=1.5, now=now)
    assert "minute slices unavailable" in caplog.text
    assert pool.store[pg_key]["requests"] == 4
    assert pool.store[pg_key]["minute_slices"] is None
    assert failed_slice_eval["window_total"] == 4.0
    client.fail_minute_slices = False

    # 6. Checksum mismatch on minute_slices refuses to cache them.
    client.corrupt_minute_slices_checksum = True
    _clear_insight_caches()
    caplog.clear()
    with caplog.at_level(logging.WARNING):
        _eval_history(svc, window_hours=1.0, baseline_hours=1.5, now=now)
    assert "minute slices mismatch" in caplog.text
    assert pool.store[pg_key]["minute_slices"] is None


def test_wsplit_pg_cache_not_touched_for_non_real_ch(monkeypatch: pytest.MonkeyPatch) -> None:
    calls = 0

    def _boom(*_args: Any, **_kwargs: Any) -> Any:
        nonlocal calls
        calls += 1
        raise AssertionError("PG cache must not be called for non-real CH clients")

    monkeypatch.setenv("METADATA_DSN", "postgresql://fake/test")
    monkeypatch.setattr(insights_hour_cache, "load_insights_hour_history", _boom)
    monkeypatch.setattr(insights_hour_cache, "store_insights_hour_history", _boom)
    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: list(ALL_FIELDS))
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "false")
    _clear_insight_caches()

    split_hour = datetime(2026, 12, 26, 10, 0, tzinfo=UTC)
    svc = HighScaleService(
        service_id="svc-wsplit-fake",
        client=_RowCHClient([_row(split_hour + timedelta(minutes=20), batch_id="b1")], is_real=False),  # type: ignore[arg-type]
        cursor_secret=b"test-wsplit-secret-32-bytes-pad!",
        request_watermark=lambda: datetime(2026, 12, 26, 11, 30, tzinfo=UTC),
    )
    _eval_history(svc, window_hours=1.0, baseline_hours=1.5, now=datetime(2026, 12, 26, 11, 30, tzinfo=UTC))
    assert calls == 0


def test_wsplit_empty_split_hour_skips_minute_slices_query(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: list(ALL_FIELDS))
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "false")
    _clear_insight_caches()

    split_hour = datetime(2026, 12, 26, 10, 0, tzinfo=UTC)
    now = datetime(2026, 12, 26, 11, 30, tzinfo=UTC)
    h10 = int(split_hour.timestamp())
    client = _RowCHClient([_row(datetime(2026, 12, 26, 11, 10, tzinfo=UTC), batch_id="b1")], is_real=False)
    svc = HighScaleService(
        service_id="svc-wsplit-empty",
        client=client,  # type: ignore[arg-type]
        cursor_secret=b"test-wsplit-secret-32-bytes-pad!",
        request_watermark=lambda: now,
    )
    _eval_history(svc, window_hours=1.0, baseline_hours=1.5, now=now)
    assert client.minute_slices_calls == 0
    tok = client_cache_token(client)
    del_gen = ch_client_mod.batch_delete_generation()
    assert evaluator._INSIGHTS_HOUR_HISTORY_CACHE[(svc.service_id, tok, del_gen, h10)] == {
        "empty": True,
        "requests": 0,
    }
    client.calls.clear()
    _eval_history(svc, window_hours=1.0, baseline_hours=1.5, now=now)
    assert client.minute_slices_calls == 0
    assert f"event_timestamp >= toDateTime({h10 + 3600}, 'UTC')" in next(
        sql for kind, sql in client.calls if kind == "history"
    )


def test_wsplit_exact_hour_now_with_cached_wsplit_does_not_double_count(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: list(ALL_FIELDS))
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "false")
    _clear_insight_caches()

    h9 = datetime(2026, 12, 26, 9, 0, tzinfo=UTC)
    h10 = datetime(2026, 12, 26, 10, 0, tzinfo=UTC)
    h11 = datetime(2026, 12, 26, 11, 0, tzinfo=UTC)
    now = datetime(2026, 12, 26, 12, 0, tzinfo=UTC)
    rows = [
        _row(h9 + timedelta(minutes=15), batch_id="b1", status=0),
        _row(h10 + timedelta(minutes=10), batch_id="b1", status=0),
        _row(h10 + timedelta(minutes=45), batch_id="b2", status=0),
        _row(h11 + timedelta(minutes=5), batch_id="b2", status=200),
    ]
    svc = HighScaleService(
        service_id="svc-wsplit-exact-now",
        client=_RowCHClient(rows, is_real=False),  # type: ignore[arg-type]
        cursor_secret=b"test-wsplit-secret-32-bytes-pad!",
        request_watermark=lambda: now,
    )
    raw = _eval_history(svc, window_hours=1.5, baseline_hours=1.5, now=now, bypass_history_cache=True)
    warm = _eval_history(svc, window_hours=1.5, baseline_hours=1.5, now=now)
    assert _normalize_history(warm) == _normalize_history(raw)
    assert warm["window_total"] == 2.0
    assert warm["window_invalid_status"] == 1
    assert warm["baseline_invalid_status"] == 2


def test_wsplit_valid_minute_slices_rejects_corrupt_entries() -> None:
    h = int(datetime(2026, 12, 26, 10, 0, tzinfo=UTC).timestamp())
    valid_slice = {
        "minute": h + 60,
        "row_count": 2,
        "total": 2.0,
        "min_sample_prob": 1.0,
        "invalid_status": 1,
        "captured": ALL_CAPTURED,
        "insight_mask": 7,
        "earliest": datetime.fromtimestamp(h + 60, UTC).isoformat(),
    }
    base_entry = {"row_count": 2, "invalid_status": 1}
    assert evaluator._valid_minute_slices({**base_entry, "minute_slices": [valid_slice]}, h) is not None
    assert evaluator._valid_minute_slices({**base_entry, "minute_slices": []}, h) is None
    assert (
        evaluator._valid_minute_slices({**base_entry, "minute_slices": [{**valid_slice, "minute": h + 61}]}, h) is None
    )
    assert (
        evaluator._valid_minute_slices({**base_entry, "minute_slices": [{**valid_slice, "minute": h + 3600}]}, h)
        is None
    )
    assert (
        evaluator._valid_minute_slices(
            {"row_count": 4, "invalid_status": 2, "minute_slices": [valid_slice, valid_slice]}, h
        )
        is None
    )
    assert evaluator._valid_minute_slices({**base_entry, "minute_slices": [{**valid_slice, "row_count": 0}]}, h) is None
    assert evaluator._valid_minute_slices({**base_entry, "minute_slices": [{**valid_slice, "row_count": 3}]}, h) is None
    assert (
        evaluator._valid_minute_slices({**base_entry, "minute_slices": [{**valid_slice, "invalid_status": -1}]}, h)
        is None
    )
    assert (
        evaluator._valid_minute_slices({**base_entry, "minute_slices": [{**valid_slice, "invalid_status": 0}]}, h)
        is None
    )


def test_wsplit_real_chdb_sql_matches_uncached_history(monkeypatch: pytest.MonkeyPatch) -> None:
    from chdb.session import Session

    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "false")
    _clear_insight_caches()

    end = datetime(2025, 1, 9, 12, 30, tzinfo=UTC)
    split_hour = datetime(2025, 1, 9, 10, 0, tzinfo=UTC)
    fields = frozenset({"timestamp", "url", "status"})

    def _seed() -> str:
        fx = _Fixture()
        b1 = str(uuid.UUID(int=1))
        b2 = str(uuid.UUID(int=2))
        b3 = str(uuid.UUID(int=3))
        recs = [
            {
                **fx.request(datetime(2025, 1, 9, 9, 10, tzinfo=UTC), status=200),
                "batch_id": b1,
                "publication_state": "visible",
                "capture_v1": 0b1111,
                "custom_fields": {"status": "200", "sample_prob": "1.0", "_fla_insight_capture_v1": "7"},
            },
            {
                **fx.request(split_hour + timedelta(minutes=10), status=0),
                "batch_id": b1,
                "publication_state": "visible",
                "capture_v1": 0b1011,
                "custom_fields": {"status": "0", "sample_prob": "0.5", "_fla_insight_capture_v1": "3"},
            },
            {
                **fx.request(split_hour + timedelta(minutes=40), status=200),
                "batch_id": b2,
                "publication_state": "visible",
                "capture_v1": 0b1101,
                "custom_fields": {"status": "200", "sample_prob": "0.25", "_fla_insight_capture_v1": "5"},
            },
            {
                **fx.request(split_hour + timedelta(minutes=50), status=0),
                "batch_id": b2,
                "publication_state": "visible",
                "capture_v1": 0b1111,
                "custom_fields": {"status": "0", "sample_prob": "1.0", "_fla_insight_capture_v1": "7"},
            },
            {
                **fx.request(datetime(2025, 1, 9, 12, 5, tzinfo=UTC), status=200),
                "batch_id": b3,
                "publication_state": "visible",
                "capture_v1": 0b1110,
                "custom_fields": {"status": "200", "sample_prob": "1.0", "_fla_insight_capture_v1": "6"},
            },
        ]
        fx.insert("request_facts", "request", recs)
        agg_rows = [
            {
                "service_id": SERVICE,
                "dimension": "cache",
                "value": "HIT",
                "request_count": 1,
                "batch_id": r["batch_id"],
                "publication_state": "visible",
                "bucket_start": r["event_timestamp"],
            }
            for r in recs
        ]
        fx.insert("request_aggregates", "request_aggregate", agg_rows)
        return fx.seed

    with Session() as db:
        db.query("SET session_timezone='UTC'; SET date_time_input_format='best_effort'; SET max_threads=1")
        db.query(_seed())
        recorded_sqls: list[str] = []

        class _RecordingEmbedded(EmbeddedInsightClient):
            def execute(
                self, sql: str, params: dict[str, Any], *, settings: Mapping[str, str] | None = None
            ) -> list[dict[str, Any]]:
                recorded_sqls.append(sql)
                return super().execute(sql, params, settings=settings)

        svc = make_ch_test_service(_RecordingEmbedded(db), SERVICE, b"")

        def _run(*, bypass: bool) -> dict[str, Any]:
            evaluator._INSIGHTS_HISTORY_CACHE.clear()
            evaluator._evaluate(
                svc, 2.0, 2.0, None, end.isoformat(), False, "", {}, fields, max_workers=1, bypass_history_cache=bypass
            )
            ((history,),) = evaluator._INSIGHTS_HISTORY_CACHE.values()
            return history

        raw = _run(bypass=True)
        recorded_sqls.clear()
        warm = _run(bypass=False)
        warm_history_sql = next(sql for sql in recorded_sqls if "/* insight:history */" in sql)
        h10 = int(split_hour.timestamp())
        assert f"event_timestamp >= toDateTime({h10 + 7200}, 'UTC')" in warm_history_sql
        assert f"event_timestamp < toDateTime({h10}, 'UTC')" not in warm_history_sql
        assert not any("/* insight:history_minute_slices */" in sql for sql in recorded_sqls)
        assert _normalize_history(warm) == _normalize_history(raw)
        assert warm["window_total"] == 6.0  # 1/0.25 + 1.0 + 1.0
        assert warm["window_invalid_status"] == 1
        assert warm["baseline_invalid_status"] == 1
        assert warm["captured"] == (0b1111 & 0b1011 & 0b1101 & 0b1110)
        assert warm["window_captured"] == (0b1101 & 0b1111 & 0b1110)
        assert warm["insight_mask"] == (7 & 3 & 5 & 6)
        assert warm["window_mask"] == (5 & 7 & 6)
