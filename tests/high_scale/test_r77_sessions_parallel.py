"""Concurrency, deadlock-freedom, suffix-widening, and parity tests for R77 High-Scale sessions parallelization."""

from __future__ import annotations

import threading
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import patch

import pytest

from backend.core.request_telemetry.tracker import current_clickhouse_scope
from backend.high_scale import session_settled_rollup, sessions
from backend.high_scale.archive.manifests import ServingWatermark
from backend.high_scale.ingest_controller.service import HighScaleService
from backend.models.analytics import SessionsRequest
from tests.high_scale.test_r14_sessions_suffix_and_joins import (
    _SERVICE_ID,
    _ChdbClient,
    _clear_caches,
    _isolated_chdb,
)
from tests.high_scale.test_session_rollup import _seed_batch

pytestmark = pytest.mark.no_postgres


def _make_watermark(service_id: str = _SERVICE_ID) -> ServingWatermark:
    return ServingWatermark(
        service_id=service_id,
        domain="request",
        owner_epoch="1",
        coverage_start=datetime(2026, 12, 1, tzinfo=UTC),
        coverage_end=datetime(2026, 12, 31, tzinfo=UTC),
        last_accepted_cursor="c1",
        last_archived_event_id="e1",
        last_visible_event_id="e1",
        exact=True,
    )


def _make_svc(client: Any, service_id: str = _SERVICE_ID) -> HighScaleService:
    return HighScaleService(
        service_id=service_id,
        client=client,
        cursor_secret=b"test-secret",
        request_watermark=_make_watermark(service_id),
    )


def test_r77_meta_phase_runs_coverage_joins_and_ja4_in_parallel(monkeypatch: pytest.MonkeyPatch) -> None:
    start_dt = datetime(2026, 12, 26, 0, 0, tzinfo=UTC)
    end_dt = start_dt + timedelta(hours=24)
    barrier = threading.Barrier(3, timeout=5.0)
    scopes: dict[str, dict[str, Any]] = {}
    ja4_calls = 0
    lock = threading.Lock()

    class _ParallelMetaClient:
        def execute(
            self,
            sql: str,
            params: dict[str, Any] | None = None,  # noqa: ARG002
            *,
            settings: dict[str, str] | None = None,  # noqa: ARG002
        ) -> list[dict[str, Any]]:
            nonlocal ja4_calls
            if "/* sessions:rollup_coverage */" in sql:
                scopes["rollup_coverage"] = current_clickhouse_scope()
                barrier.wait()
                return [
                    {
                        "sess_reqs": 100,
                        "covered_buckets": 48,
                        "orphan_buckets": 0,
                        "uncovered_buckets": 0,
                        "short_buckets": 0,
                        "gap_count": 0,
                        "gap_buckets": [],
                        "s_w_rows": 0,
                        "s_u_rows": 10,
                        "s_unfenced": 0,
                    }
                ]
            if "/* sessions:bucket_joins */" in sql:
                scopes["settled_joins"] = current_clickhouse_scope()
                barrier.wait()
                return [
                    {
                        "bucket": int((start_dt + timedelta(minutes=30 * i)).timestamp()),
                        "cur_gen": 10,
                        "prev_gen": 10 if i > 0 else 0,
                        "bucket_rows": 2,
                        "prev_continued_sessions": 0,
                        "built_at": 10,
                    }
                    for i in range(48)
                ]
            if "sessions:ja4_dict" in sql:
                with lock:
                    ja4_calls += 1
                    scopes["ja4_dict"] = current_clickhouse_scope()
                barrier.wait()
                return [{"ja4": "j1", "has_ipv6": 0, "ipv6_observed": 1}]
            if "/* sessions:page */" in sql:
                return [
                    {
                        "ip": "198.51.100.1",
                        "ja4": "j1",
                        "session_start": end_dt - timedelta(minutes=5),
                        "session_end": end_dt - timedelta(minutes=2),
                        "req_count": 3,
                        "reqs_4xx": 0,
                        "reqs_5xx": 0,
                        "total_bytes": 100,
                        "edge_count": 3,
                        "shield_count": 0,
                        "streaming_reqs": 0,
                        "flagged": 0,
                        "is_streaming": 0,
                        "total_sessions": 0,
                    }
                ]
            return []

        def rewrite_publication_fence(self, sql: str, _params: Any = None, **_kw: Any) -> str:
            return sql

    settled_map = {
        int((start_dt + timedelta(minutes=30 * i)).timestamp()): session_settled_rollup.SettledSessionBucketMarker(
            generation=10,
            source_rows=2,
            source_requests=2,
            batch_checksum=1,
            source_digest="sha256-v2:ok",
            built_at=10,
        )
        for i in range(48)
    }
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
    monkeypatch.setenv("HIGH_SCALE_SESSION_ROLLUP_READ", "1")
    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: ["ja4", "status"])
    monkeypatch.setattr(sessions, "is_real_clickhouse_client", lambda _c: True)
    monkeypatch.setattr(sessions, "read_settled_session_buckets", lambda *_a, **_k: settled_map)
    monkeypatch.setattr(sessions, "_enrich_paginated_sessions", lambda *_a, **_k: None)
    monkeypatch.setattr(sessions, "_keyed_sessions_page", lambda *_a, **_k: None)
    _clear_caches()

    svc = _make_svc(_ParallelMetaClient())
    res = sessions.sessions_endpoint(
        svc,
        SessionsRequest(sort_by="session_start", sort_dir="desc", page=1, limit=1),
        start_dt.isoformat(),
        end_dt.isoformat(),
    )
    assert res["total"] == 96
    assert len(res["sessions"]) == 1
    assert ja4_calls == 1
    assert scopes["rollup_coverage"]["component"] == "sessions"
    assert scopes["rollup_coverage"]["section"] == "sessions.rollup_coverage"
    assert scopes["settled_joins"]["component"] == "sessions"
    assert scopes["settled_joins"]["section"] == "sessions.settled_joins"
    assert scopes["ja4_dict"]["component"] == "sessions"
    assert scopes["ja4_dict"]["section"] == "sessions.ja4_dict"

    # Exception in rollup_coverage propagates strictly without hanging.
    class _BoomCovClient(_ParallelMetaClient):
        def execute(
            self,
            sql: str,
            params: dict[str, Any] | None = None,
            *,
            settings: dict[str, str] | None = None,
        ) -> list[dict[str, Any]]:
            if "/* sessions:rollup_coverage */" in sql:
                raise RuntimeError("cov boom")
            if "/* sessions:bucket_joins */" in sql:
                return []
            if "sessions:ja4_dict" in sql:
                return []
            return super().execute(sql, params, settings=settings)

    _clear_caches()
    with pytest.raises(RuntimeError, match="cov boom"):
        sessions.sessions_endpoint(
            _make_svc(_BoomCovClient()),
            SessionsRequest(sort_by="session_start", sort_dir="desc", page=1, limit=1),
            start_dt.isoformat(),
            end_dt.isoformat(),
        )

    # Exception in ja4_dict propagates strictly without hanging.
    class _BoomJa4Client(_ParallelMetaClient):
        def execute(
            self,
            sql: str,
            params: dict[str, Any] | None = None,
            *,
            settings: dict[str, str] | None = None,
        ) -> list[dict[str, Any]]:
            if "sessions:ja4_dict" in sql:
                raise RuntimeError("ja4 boom")
            if "/* sessions:rollup_coverage */" in sql:
                return [
                    {
                        "sess_reqs": 100,
                        "covered_buckets": 48,
                        "orphan_buckets": 0,
                        "uncovered_buckets": 0,
                        "short_buckets": 0,
                        "gap_count": 0,
                        "gap_buckets": [],
                        "s_w_rows": 0,
                        "s_u_rows": 10,
                        "s_unfenced": 0,
                    }
                ]
            if "/* sessions:bucket_joins */" in sql:
                return []
            return super().execute(sql, params, settings=settings)

    _clear_caches()
    with pytest.raises(RuntimeError, match="ja4 boom"):
        sessions.sessions_endpoint(
            _make_svc(_BoomJa4Client()),
            SessionsRequest(sort_by="session_start", sort_dir="desc", page=1, limit=1),
            start_dt.isoformat(),
            end_dt.isoformat(),
        )


def test_r77_boundary_totals_concurrent_with_enrich_two_requests_no_deadlock(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    # Two distinct requests enter Semaphore(2) simultaneously; each runs boundary_totals || enrich.
    start_dt = datetime(2026, 12, 26, 0, 0, tzinfo=UTC)
    end_dt = start_dt + timedelta(hours=3)
    barrier = threading.Barrier(4, timeout=5.0)
    scopes_lock = threading.Lock()
    observed_sections: list[str] = []

    class _ConcurrentClient:
        def execute(
            self,
            sql: str,
            params: dict[str, Any] | None = None,  # noqa: ARG002
            *,
            settings: dict[str, str] | None = None,  # noqa: ARG002
        ) -> list[dict[str, Any]]:
            if "/* sessions:rollup_coverage */" in sql:
                return [
                    {
                        "sess_reqs": 12,
                        "covered_buckets": 6,
                        "orphan_buckets": 0,
                        "uncovered_buckets": 0,
                        "short_buckets": 0,
                        "gap_count": 0,
                        "gap_buckets": [],
                        "s_w_rows": 0,
                        "s_u_rows": 6,
                        "s_unfenced": 0,
                    }
                ]
            if "/* sessions:bucket_joins */" in sql:
                return [
                    {
                        "bucket": int((start_dt + timedelta(minutes=30 * i)).timestamp()),
                        "cur_gen": 5,
                        "prev_gen": 5 if i > 0 else 0,
                        "bucket_rows": 2,
                        "prev_continued_sessions": 0,
                        "built_at": 5,
                    }
                    for i in range(5)  # last bucket missing join -> triggers boundary_totals query
                ]
            if "sessions:ja4_dict" in sql:
                return [{"ja4": "j1", "has_ipv6": 0, "ipv6_observed": 1}]
            if "/* sessions:page */" in sql:
                return [
                    {
                        "ip": "198.51.100.7",
                        "ja4": "j1",
                        "session_start": end_dt - timedelta(minutes=5),
                        "session_end": end_dt - timedelta(minutes=1),
                        "req_count": 3,
                        "reqs_4xx": 0,
                        "reqs_5xx": 0,
                        "total_bytes": 300,
                        "edge_count": 3,
                        "shield_count": 0,
                        "streaming_reqs": 0,
                        "flagged": 0,
                        "is_streaming": 0,
                        "total_sessions": 0,
                    }
                ]
            if "/* sessions:boundary_totals */" in sql:
                with scopes_lock:
                    observed_sections.append(str(current_clickhouse_scope()["section"]))
                barrier.wait()
                return [{"delta": 7}]
            if "/* sessions:enrich */" in sql:
                with scopes_lock:
                    observed_sections.append(str(current_clickhouse_scope()["section"]))
                barrier.wait()
                return [
                    {
                        "row_idx": 0,
                        "en_req_count": 3,
                        "en_asn": 54113,
                        "en_country": "US",
                        "en_unique_urls": 2,
                        "en_ua": "TestAgent/1.0",
                        "en_median_rtt_ms": 12.5,
                        "en_edge_sid": "s1",
                        "en_reqs_4xx": 0,
                        "en_reqs_5xx": 0,
                        "en_status_known": 3,
                        "en_total_bytes": 300,
                        "en_edge_count": 3,
                        "en_shield_count": 0,
                        "en_streaming_reqs": 0,
                    }
                ]
            return []

        def rewrite_publication_fence(self, sql: str, _params: Any = None, **_kw: Any) -> str:
            return sql

    settled_map = {
        int((start_dt + timedelta(minutes=30 * i)).timestamp()): session_settled_rollup.SettledSessionBucketMarker(
            generation=5,
            source_rows=2,
            source_requests=2,
            batch_checksum=1,
            source_digest="sha256-v2:ok",
            built_at=5,
        )
        for i in range(6)
    }
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
    monkeypatch.setenv("HIGH_SCALE_SESSION_ROLLUP_READ", "1")
    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: ["ja4", "status", "tcp_rtt"])
    monkeypatch.setattr(sessions, "is_real_clickhouse_client", lambda _c: True)
    monkeypatch.setattr(sessions, "read_settled_session_buckets", lambda *_a, **_k: settled_map)
    monkeypatch.setattr(sessions, "_keyed_sessions_page", lambda *_a, **_k: None)
    _clear_caches()

    svc = _make_svc(_ConcurrentClient())
    with ThreadPoolExecutor(max_workers=2) as pool:
        f1 = pool.submit(
            sessions.sessions_endpoint,
            svc,
            SessionsRequest(sort_by="session_start", sort_dir="desc", page=1, limit=1),
            start_dt.isoformat(),
            end_dt.isoformat(),
        )
        f2 = pool.submit(
            sessions.sessions_endpoint,
            svc,
            SessionsRequest(sort_by="session_start", sort_dir="desc", page=1, limit=2),
            start_dt.isoformat(),
            end_dt.isoformat(),
        )
        r1, r2 = f1.result(), f2.result()

    assert r1["total"] == 17 and r2["total"] == 17  # 5 * 2 from joins + 7 from boundary_totals
    for res in (r1, r2):
        assert res["sessions"][0]["country"] == "US"
        assert res["sessions"][0]["asn"] == 54113
        assert res["sessions"][0]["unique_urls"] == 2
        assert res["sessions"][0]["ua"] == "TestAgent/1.0"
        assert res["sessions"][0]["edge_sid"] == "s1"
    assert sorted(observed_sections) == [
        "sessions.boundary_totals",
        "sessions.boundary_totals",
        "sessions.enrich",
        "sessions.enrich",
    ]

    # Exception in boundary_totals propagates strictly after pool shutdown.
    class _BoomTotalClient(_ConcurrentClient):
        def execute(
            self,
            sql: str,
            params: dict[str, Any] | None = None,
            *,
            settings: dict[str, str] | None = None,
        ) -> list[dict[str, Any]]:
            if "/* sessions:boundary_totals */" in sql:
                raise RuntimeError("total boom")
            if "/* sessions:enrich */" in sql:
                return []
            return super().execute(sql, params, settings=settings)

    _clear_caches()
    with pytest.raises(RuntimeError, match="total boom"):
        sessions.sessions_endpoint(
            _make_svc(_BoomTotalClient()),
            SessionsRequest(sort_by="session_start", sort_dir="desc", page=1, limit=1),
            start_dt.isoformat(),
            end_dt.isoformat(),
        )


def test_r77_suffix_widening_large_vs_small_windows(monkeypatch: pytest.MonkeyPatch) -> None:
    base = datetime(2026, 12, 26, 0, 0, tzinfo=UTC)

    def _make_slots(n_full: int, *, with_edges: bool = False) -> tuple[sessions._SessionSlot, ...]:
        items: list[sessions._SessionSlot] = []
        if with_edges:
            items.append(sessions._SessionSlot(base - timedelta(minutes=5), base, "raw"))
        for i in range(n_full):
            s = base + timedelta(minutes=30 * i)
            items.append(sessions._SessionSlot(s, s + timedelta(minutes=30), "settled", generation=1))
        if with_edges:
            end_full = base + timedelta(minutes=30 * n_full)
            items.append(sessions._SessionSlot(end_full, end_full + timedelta(minutes=5), "raw"))
        return tuple(items)

    def _run_widening(
        slots: tuple[sessions._SessionSlot, ...], *, succeed_on_call: int | None
    ) -> tuple[list[int], list[dict[str, Any]] | None]:
        seen_tail_lens: list[int] = []

        def _fake_sources(
            _svc: Any, tail_slots: tuple[sessions._SessionSlot, ...], **_k: Any
        ) -> tuple[sessions._SessionPageSources, dict[str, Any]]:
            seen_tail_lens.append(len(tail_slots))
            return (
                sessions._SessionPageSources(table="request_facts_v2", arms=(), settled_rollup_filter_sql="1=1"),
                {},
            )

        def _fake_keyed(*_a: Any, **_k: Any) -> list[dict[str, Any]]:
            if succeed_on_call is not None and len(seen_tail_lens) == succeed_on_call:
                return [
                    {"ip": "198.51.100.1", "ja4": "j1", "session_start": slots[-1].end_dt - timedelta(minutes=1)}
                    for _ in range(2)
                ]
            return [{"ip": "198.51.100.1", "ja4": "j1", "session_start": slots[-1].end_dt - timedelta(minutes=1)}]

        monkeypatch.setattr(sessions, "_sources_for_slots", _fake_sources)
        monkeypatch.setattr(sessions, "_keyed_sessions_page", _fake_keyed)
        rows = sessions._try_suffix_sessions_page_rows(
            object(),  # type: ignore[arg-type]
            slots,
            table="request_facts_v2",
            req_ts_sql="event_timestamp",
            is_real_ch=True,
            params={"service_id": _SERVICE_ID},
            offset=0,
            limit=2,
            sort_by="session_start",
            sort_dir="desc",
            end_dt=slots[-1].end_dt,
            rollup_outer_select="",
            use_rollup_ja4=False,
        )
        return seen_tail_lens, rows

    # 1h (2 slots): immediate fallback, zero tail queries.
    lens_1h, rows_1h = _run_widening(_make_slots(2), succeed_on_call=None)
    assert lens_1h == [] and rows_1h is None

    # 2h (4 slots): starts at 2, no redundant widening.
    lens_2h, rows_2h = _run_widening(_make_slots(4), succeed_on_call=None)
    assert lens_2h == [2] and rows_2h is None

    # 6h (12 slots): starts at 2, widens to 4 (preserves small-window efficiency).
    lens_6h, rows_6h = _run_widening(_make_slots(12), succeed_on_call=None)
    assert lens_6h == [2, 4] and rows_6h is None

    # 15h (30 slots): starts at 8, skips >50% (16/30) retry.
    lens_15h, rows_15h = _run_widening(_make_slots(30), succeed_on_call=None)
    assert lens_15h == [8] and rows_15h is None

    # 24h aligned (48 slots): starts at 8 (1 pass when sufficient), max 2 passes (8 -> 16 -> None).
    lens_24h_ok, rows_24h_ok = _run_widening(_make_slots(48), succeed_on_call=1)
    assert lens_24h_ok == [8] and rows_24h_ok is not None and len(rows_24h_ok) == 2

    lens_24h_miss, rows_24h_miss = _run_widening(_make_slots(48), succeed_on_call=None)
    assert lens_24h_miss == [8, 16] and rows_24h_miss is None

    # 24h rolling with clipped edges (50 slots): starts at 9 (8 full + trailing edge), caps retry at 16.
    lens_24h_edges, rows_24h_edges = _run_widening(_make_slots(48, with_edges=True), succeed_on_call=None)
    assert lens_24h_edges == [9, 16] and rows_24h_edges is None


def test_r77_suffix_extend_chunks_run_in_parallel_with_exact_parity() -> None:
    base = datetime(2026, 12, 26, 20, 0, tzinfo=UTC)
    # Include an earlier terminator slot with no hit so extension completes cleanly instead of returning False.
    slots = (
        sessions._SessionSlot(base - timedelta(minutes=30), base, "settled", generation=1),
        sessions._SessionSlot(base, base + timedelta(minutes=30), "settled", generation=1),
        sessions._SessionSlot(base + timedelta(minutes=30), base + timedelta(minutes=60), "settled", generation=1),
    )
    barrier = threading.Barrier(2, timeout=5.0)
    call_order: list[str] = []
    lock = threading.Lock()

    class _ExtendClient:
        def execute(
            self,
            sql: str,
            params: dict[str, Any] | None = None,  # noqa: ARG002
            *,
            settings: dict[str, str] | None = None,  # noqa: ARG002
        ) -> list[dict[str, Any]]:
            if "/* sessions:suffix_extend */" in sql:
                with lock:
                    call_order.append("lookback")
                barrier.wait()
                ip = "198.51.100.1" if "198.51.100.1" in sql else "198.51.100.2"
                b_ms = int((base + timedelta(minutes=25)).timestamp() * 1000)
                return [
                    {
                        "kind_code": 0,
                        "bucket_key": int(base.timestamp()),
                        "has_ip": 1,
                        "ip_v6": f"::ffff:{ip}",
                        "ja4": "j1",
                        "b_min_ms": b_ms,
                        "b_max_ms": b_ms,
                        "b_reqs": 2.0,
                    }
                ]
            if "/* sessions:suffix_extend_reqs */" in sql:
                with lock:
                    call_order.append("tail")
                ip = "198.51.100.1" if "198.51.100.1" in sql else "198.51.100.2"
                b_ms = int((base + timedelta(minutes=35)).timestamp() * 1000)
                return [
                    {
                        "kind_code": 0,
                        "bucket_key": int((base + timedelta(minutes=30)).timestamp()),
                        "has_ip": 1,
                        "ip_v6": f"::ffff:{ip}",
                        "ja4": "j1",
                        "b_min_ms": b_ms,
                        "b_max_ms": b_ms,
                        "b_reqs": 3.0,
                    }
                ]
            return []

    rows = [
        {
            "ip": "198.51.100.1",
            "ja4": "j1",
            "session_start": base + timedelta(minutes=35),
            "session_end": base + timedelta(minutes=35),
            "req_count": 3,
        },
        {
            "ip": "198.51.100.2",
            "ja4": "j1",
            "session_start": base + timedelta(minutes=35),
            "session_end": base + timedelta(minutes=35),
            "req_count": 3,
        },
    ]
    with patch.object(sessions, "_SUFFIX_EXTEND_KEY_CHUNK_SIZE", 1):
        ok = sessions._extend_session_end_suspects(
            _make_svc(_ExtendClient()),
            rows,
            slots,
            2,
            [0, 1],
            table="request_facts_v2",
            req_ts_sql="event_timestamp",
            is_real_ch=True,
        )
    assert ok is True
    assert call_order == ["lookback", "lookback", "tail", "tail"]
    for row in rows:
        assert row["session_start"] == base + timedelta(minutes=25)
        assert row["req_count"] == 5


def test_r77_sessions_full_parity_24h_mixed_with_enrich_and_total(monkeypatch: pytest.MonkeyPatch) -> None:
    now = datetime(2026, 12, 27, 12, 0, tzinfo=UTC)
    b0 = datetime(2026, 12, 26, 0, 0, tzinfo=UTC)
    win_start = b0 - timedelta(minutes=5)
    win_end = b0 + timedelta(hours=24, minutes=5)

    with _isolated_chdb() as (db, _):
        _seed_batch(
            db,
            _SERVICE_ID,
            "r77-e0",
            [{"ts": b0 - timedelta(minutes=2), "client_ip": "198.51.100.1", "ja4": "e0"}],
        )
        # Populate 48 half-hour slots; long session spans slots 38..47 so suffix_extend runs on session_end DESC.
        seeded: list[dict[str, Any]] = []
        for i in range(48):
            slot_dt = b0 + timedelta(minutes=30 * i)
            seeded.append({"ts": slot_dt + timedelta(minutes=10), "client_ip": f"198.51.100.{2 + i}", "ja4": "j1"})
            if i >= 38:
                seeded.append({"ts": slot_dt + timedelta(minutes=20), "client_ip": "2001:db8::99", "ja4": "long"})
        _seed_batch(db, _SERVICE_ID, "r77-main", seeded)
        _seed_batch(
            db,
            _SERVICE_ID,
            "r77-e1",
            [{"ts": b0 + timedelta(hours=24, minutes=2), "client_ip": "198.51.100.200", "ja4": "e1"}],
        )

        client = _ChdbClient(db)
        svc = _make_svc(client)
        for i in range(46):
            res = session_settled_rollup.compact_settled_session_bucket(
                client, _SERVICE_ID, b0 + timedelta(minutes=30 * i), now=now
            )
            assert res.status == "compacted"

        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
        monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
        monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: ["ja4", "status"])
        monkeypatch.setattr(sessions, "is_real_clickhouse_client", lambda _c: True)

        orig_sources_for_slots = sessions._sources_for_slots
        seen_tail_lens: list[int] = []

        def _spy_sources_for_slots(
            s: HighScaleService,
            tail_slots: tuple[sessions._SessionSlot, ...],
            **kw: Any,
        ) -> tuple[sessions._SessionPageSources, dict[str, Any]]:
            seen_tail_lens.append(len(tail_slots))
            return orig_sources_for_slots(s, tail_slots, **kw)

        monkeypatch.setattr(sessions, "_sources_for_slots", _spy_sources_for_slots)

        for sort_by in ("session_start", "session_end"):
            req = SessionsRequest(sort_by=sort_by, sort_dir="desc", page=1, limit=5)
            monkeypatch.setenv("HIGH_SCALE_SESSION_ROLLUP_READ", "0")
            _clear_caches()
            expected = sessions.sessions_endpoint(svc, req, win_start.isoformat(), win_end.isoformat())

            monkeypatch.setenv("HIGH_SCALE_SESSION_ROLLUP_READ", "1")
            _clear_caches()
            client.calls.clear()
            seen_tail_lens.clear()
            actual = sessions.sessions_endpoint(svc, req, win_start.isoformat(), win_end.isoformat())
            assert actual == expected, sort_by
            # 1 pass: 8 full 30m buckets + 1 trailing clipped edge (zero widening retries).
            assert seen_tail_lens == [9], (sort_by, seen_tail_lens)
            assert any("/* sessions:enrich */" in q for q in client.calls), sort_by
            assert any("/* sessions:boundary_totals */" in q for q in client.calls), sort_by
