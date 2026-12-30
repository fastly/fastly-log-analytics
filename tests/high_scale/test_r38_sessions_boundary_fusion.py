"""Parity and query-fusion tests for R38 High-Scale /sessions boundary totals."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any
from uuid import uuid4

import pytest

from backend.core.clickhouse.constants import SESSION_GAP_BUCKETS_TABLE
from backend.high_scale import session_settled_rollup, sessions
from backend.high_scale.archive.manifests import ServingWatermark
from backend.high_scale.ingest_controller.service import HighScaleService
from tests.high_scale.test_r14_sessions_suffix_and_joins import (
    _SERVICE_ID,
    _clear_caches,
    _isolated_chdb,
)
from tests.high_scale.test_r31_sessions_boundary import _old_window_boundary_total_sessions
from tests.high_scale.test_r36_rollup_discovery_and_boundary import _StatsChdbClient
from tests.high_scale.test_session_rollup import _seed_batch

pytestmark = pytest.mark.no_postgres

_GAP_S = sessions._GAP_BUCKET_SECONDS


def _make_svc(client: _StatsChdbClient) -> HighScaleService:
    return HighScaleService(
        service_id=_SERVICE_ID,
        client=client,  # type: ignore[arg-type]
        cursor_secret=b"test-secret",
        request_watermark=ServingWatermark(
            service_id=_SERVICE_ID,
            domain="request",
            owner_epoch="1",
            coverage_start=datetime(2026, 12, 1, tzinfo=UTC),
            coverage_end=datetime(2026, 12, 31, tzinfo=UTC),
            last_accepted_cursor="c1",
            last_archived_event_id="e1",
            last_visible_event_id="e1",
            exact=True,
        ),
    )


def _insert_settled_row(
    db: Any,
    bucket: datetime,
    gen: int,
    *,
    has_ip: int,
    client_ip: str,
    ja4: str,
    b_min_ms: int,
    b_max_ms: int,
) -> None:
    b_str = bucket.strftime("%Y-%m-%d %H:%M:%S")
    db.query(
        f"INSERT INTO {sessions.SESSION_GAP_BUCKETS_SETTLED_TABLE} "
        "(service_id, gap_bucket, has_ip, client_ip, ja4, generation, b_min_ms, b_max_ms, b_reqs, w_b_reqs) "
        f"VALUES ('{_SERVICE_ID}', '{b_str}', {has_ip}, toIPv6('{client_ip}'), '{ja4}', "
        f"{gen}, {b_min_ms}, {b_max_ms}, 1, 1.0)"
    )


def test_r38_fuses_four_isolated_triples_and_trims_neighbor_bounds() -> None:
    now = datetime(2026, 12, 27, 12, 0, tzinfo=UTC)
    base = datetime(2026, 12, 26, 0, 0, tzinfo=UTC)
    fence_sql = sessions.visible_rollup_publication_fence_sql("session_gap_buckets")

    def _slot(i: int) -> datetime:
        return base + timedelta(minutes=30 * i)

    with _isolated_chdb() as (db, _):
        rows: list[dict[str, Any]] = []

        # Leading partial raw edge before slot 0 (s0 is settled) and trailing partial raw edge after slot 14.
        rows.append({"ts": _slot(0) - timedelta(minutes=2), "client_ip": "198.51.100.1", "ja4": "lead"})
        rows.append({"ts": _slot(14) + timedelta(minutes=2), "client_ip": "198.51.100.9", "ja4": "trail"})

        # Shared-neighbor layout: s0, l1, s2, l3, s4, l5, s6, l7, s8 (s2/s4/s6 act as both c and p).
        for p_i, l_i, c_i in ((0, 1, 2), (2, 3, 4), (4, 5, 6), (6, 7, 8)):
            rows.append({"ts": _slot(p_i) + timedelta(minutes=28), "client_ip": f"198.51.100.{10 + l_i}", "ja4": "pl"})
            rows.append({"ts": _slot(l_i) + timedelta(minutes=1), "client_ip": f"198.51.100.{10 + l_i}", "ja4": "pl"})
            rows.append({"ts": _slot(l_i) + timedelta(minutes=28), "client_ip": f"198.51.100.{20 + l_i}", "ja4": "lc"})
            rows.append({"ts": _slot(c_i) + timedelta(minutes=1), "client_ip": f"198.51.100.{20 + l_i}", "ja4": "lc"})
            rows.append({"ts": _slot(l_i) + timedelta(minutes=12), "client_ip": f"198.51.100.{40 + l_i}", "ja4": "u"})

        # Exact 1800s vs 1801s millisecond boundary checks around l1 (and NULL IP vs '::').
        rows.extend(
            [
                {"ts": _slot(0) + timedelta(seconds=0, milliseconds=0), "client_ip": "198.51.100.70", "ja4": "p_eq"},
                {"ts": _slot(1) + timedelta(seconds=0, milliseconds=999), "client_ip": "198.51.100.70", "ja4": "p_eq"},
                {
                    "ts": _slot(1) + timedelta(minutes=29, seconds=59, milliseconds=999),
                    "client_ip": "198.51.100.71",
                    "ja4": "c_eq",
                },
                {
                    "ts": _slot(2) + timedelta(minutes=29, seconds=59, milliseconds=999),
                    "client_ip": "198.51.100.71",
                    "ja4": "c_eq",
                },
                {"ts": _slot(0) + timedelta(minutes=10), "client_ip": None, "ja4": ""},
                {"ts": _slot(1) + timedelta(minutes=10), "client_ip": None, "ja4": ""},
                {"ts": _slot(0) + timedelta(minutes=11), "client_ip": "::", "ja4": ""},
                {"ts": _slot(1) + timedelta(minutes=11), "client_ip": "::", "ja4": ""},
                # Exact out-of-bucket and exact-boundary matching rows for l1 and l10.
                {"ts": _slot(1), "client_ip": "198.51.100.72", "ja4": "p_trim"},
                {"ts": _slot(1), "client_ip": "198.51.100.76", "ja4": "p_keep"},
                {
                    "ts": _slot(10) + timedelta(minutes=29, seconds=59, milliseconds=999),
                    "client_ip": "198.51.100.73",
                    "ja4": "c_trim",
                },
                {
                    "ts": _slot(10) + timedelta(minutes=29, seconds=59, milliseconds=999),
                    "client_ip": "198.51.100.77",
                    "ja4": "c_keep",
                },
                # Matching rows in l3 and l1 for asymmetric shared-bucket rows in s2.
                {"ts": _slot(3), "client_ip": "198.51.100.74", "ja4": "s2_p_ok"},
                {
                    "ts": _slot(1) + timedelta(minutes=29, seconds=59, milliseconds=999),
                    "client_ip": "198.51.100.75",
                    "ja4": "s2_c_ok",
                },
            ]
        )

        # Disjoint layout: s9, l10, s11 | (gap) | s12, l13, s14 (plus s15 empty -> l16 -> s17 empty).
        for p_i, l_i, c_i in ((9, 10, 11), (12, 13, 14)):
            rows.append({"ts": _slot(p_i) + timedelta(minutes=25), "client_ip": f"2001:db8::{l_i}", "ja4": "dp"})
            rows.append({"ts": _slot(l_i) + timedelta(minutes=2), "client_ip": f"2001:db8::{l_i}", "ja4": "dp"})
            rows.append({"ts": _slot(l_i) + timedelta(minutes=27), "client_ip": f"2001:db8::{l_i + 20}", "ja4": "dc"})
            rows.append({"ts": _slot(c_i) + timedelta(minutes=3), "client_ip": f"2001:db8::{l_i + 20}", "ja4": "dc"})
        rows.append({"ts": _slot(16) + timedelta(minutes=5), "client_ip": "198.51.100.88", "ja4": "iso_empty"})

        # Mixed adjacent live run: s18, l19, l20, s21.
        rows.extend(
            [
                {"ts": _slot(18) + timedelta(minutes=29), "client_ip": "198.51.100.90", "ja4": "adj"},
                {"ts": _slot(19) + timedelta(minutes=2), "client_ip": "198.51.100.90", "ja4": "adj"},
                {"ts": _slot(19) + timedelta(minutes=28), "client_ip": "198.51.100.90", "ja4": "adj"},
                {"ts": _slot(20) + timedelta(minutes=1), "client_ip": "198.51.100.90", "ja4": "adj"},
                {"ts": _slot(20) + timedelta(minutes=29), "client_ip": "198.51.100.90", "ja4": "adj"},
                {"ts": _slot(21) + timedelta(minutes=1), "client_ip": "198.51.100.90", "ja4": "adj"},
            ]
        )

        # Raw partial leading edge into isolated live slot l22 flanked by s23.
        rows.extend(
            [
                {"ts": _slot(22) - timedelta(minutes=1), "client_ip": "198.51.100.95", "ja4": "rl"},
                {"ts": _slot(22) + timedelta(minutes=1), "client_ip": "198.51.100.95", "ja4": "rl"},
                {"ts": _slot(22) + timedelta(minutes=28), "client_ip": "198.51.100.96", "ja4": "ls"},
                {"ts": _slot(23) + timedelta(minutes=2), "client_ip": "198.51.100.96", "ja4": "ls"},
            ]
        )

        _seed_batch(db, _SERVICE_ID, "r38-seed", rows)

        client = _StatsChdbClient(db)
        svc = _make_svc(client)

        settled_idxs = (0, 2, 4, 6, 8, 9, 11, 12, 14, 18, 21, 23)
        markers: dict[int, Any] = {}
        for i in settled_idxs:
            m = session_settled_rollup.compact_settled_session_bucket(client, _SERVICE_ID, _slot(i), now=now)
            assert m.status == "compacted"
            markers[i] = m

        # Snapshot totals before injecting synthetic out-of-bucket / exact-boundary rows.
        def _s(i: int, kind: str) -> sessions._SessionSlot:
            gen = markers[i].generation if kind == "settled" else 0
            return sessions._SessionSlot(_slot(i), _slot(i + 1), kind, generation=gen)

        joins = session_settled_rollup.read_settled_session_bucket_joins(client, _SERVICE_ID, _slot(0), _slot(24)) or {}
        rows_known = {(b, g) for b, g, _pg in joins}
        assert all((int(_slot(i).timestamp()), markers[i].generation) in rows_known for i in settled_idxs)

        pre_shared = sessions._compute_boundary_total_sessions(
            svc,
            (
                _s(0, "settled"),
                _s(1, "live"),
                _s(2, "settled"),
                _s(3, "live"),
                _s(4, "settled"),
                _s(5, "live"),
                _s(6, "settled"),
                _s(7, "live"),
                _s(8, "settled"),
            ),
            joins,
            table="request_facts_v2",
            req_ts_sql="event_timestamp",
            is_real_ch=True,
        )
        pre_disjoint = sessions._compute_boundary_total_sessions(
            svc,
            (
                _s(0, "settled"),
                _s(1, "live"),
                _s(2, "settled"),
                _s(4, "settled"),
                _s(5, "live"),
                _s(6, "settled"),
                _s(9, "settled"),
                _s(10, "live"),
                _s(11, "settled"),
                _s(12, "settled"),
                _s(13, "live"),
                _s(14, "settled"),
            ),
            joins,
            table="request_facts_v2",
            req_ts_sql="event_timestamp",
            is_real_ch=True,
        )

        # Inject synthetic out-of-bucket and exact-boundary rows directly into settled buckets:
        # - in s0: p_trim (1801s gap, trimmed) vs p_keep (1800s gap, kept -> -1)
        # - in s2: s2_c_ok (kept for c of l1 -> -1, trimmed for p of l3) and s2_p_ok (kept for p of l3 -> -1, trimmed for c of l1)
        # - in s11: c_trim (1801s gap, trimmed) vs c_keep (1800s gap, kept -> -1)
        l1_ms = int(_slot(1).timestamp()) * 1000
        s2_ms = int(_slot(2).timestamp()) * 1000
        l10_ms = int(_slot(10).timestamp()) * 1000
        _insert_settled_row(
            db,
            _slot(0),
            markers[0].generation,
            has_ip=1,
            client_ip="::ffff:198.51.100.72",
            ja4="p_trim",
            b_min_ms=l1_ms - _GAP_S * 1000 - 1000,
            b_max_ms=l1_ms - _GAP_S * 1000 - 1,
        )
        _insert_settled_row(
            db,
            _slot(0),
            markers[0].generation,
            has_ip=1,
            client_ip="::ffff:198.51.100.76",
            ja4="p_keep",
            b_min_ms=l1_ms - _GAP_S * 1000,
            b_max_ms=l1_ms - _GAP_S * 1000,
        )
        _insert_settled_row(
            db,
            _slot(2),
            markers[2].generation,
            has_ip=1,
            client_ip="::ffff:198.51.100.75",
            ja4="s2_c_ok",
            b_min_ms=s2_ms - 10,
            b_max_ms=s2_ms - 1,
        )
        _insert_settled_row(
            db,
            _slot(2),
            markers[2].generation,
            has_ip=1,
            client_ip="::ffff:198.51.100.74",
            ja4="s2_p_ok",
            b_min_ms=s2_ms + _GAP_S * 1000,
            b_max_ms=s2_ms + _GAP_S * 1000 + 10,
        )
        _insert_settled_row(
            db,
            _slot(11),
            markers[11].generation,
            has_ip=1,
            client_ip="::ffff:198.51.100.73",
            ja4="c_trim",
            b_min_ms=l10_ms + 2 * _GAP_S * 1000,
            b_max_ms=l10_ms + 2 * _GAP_S * 1000 + 1000,
        )
        _insert_settled_row(
            db,
            _slot(11),
            markers[11].generation,
            has_ip=1,
            client_ip="::ffff:198.51.100.77",
            ja4="c_keep",
            b_min_ms=l10_ms + 2 * _GAP_S * 1000 - 1,
            b_max_ms=l10_ms + 2 * _GAP_S * 1000 - 1,
        )

        cases: dict[str, tuple[tuple[sessions._SessionSlot, ...], dict[Any, Any], int, int, int]] = {
            # (slots, joins, expected_bt_queries, expected_live_scans, expected_settled_scans)
            "four_shared_triples": (
                (
                    _s(0, "settled"),
                    _s(1, "live"),
                    _s(2, "settled"),
                    _s(3, "live"),
                    _s(4, "settled"),
                    _s(5, "live"),
                    _s(6, "settled"),
                    _s(7, "live"),
                    _s(8, "settled"),
                ),
                joins,
                1,
                1,
                3,  # p_only={s0}, c_only={s8}, both={s2,s4,s6} (each shared bucket scanned once via arrayJoin)
            ),
            "four_disjoint_triples": (
                (
                    _s(0, "settled"),
                    _s(1, "live"),
                    _s(2, "settled"),
                    _s(4, "settled"),
                    _s(5, "live"),
                    _s(6, "settled"),
                    _s(9, "settled"),
                    _s(10, "live"),
                    _s(11, "settled"),
                    _s(12, "settled"),
                    _s(13, "live"),
                    _s(14, "settled"),
                ),
                joins,
                1,
                1,
                2,  # p_only={s0,s4,s9,s12}, c_only={s2,s6,s11,s14}
            ),
            "empty_neighbors": (
                (
                    _s(15, "empty"),
                    _s(16, "live"),
                    _s(17, "empty"),
                ),
                joins,
                1,
                1,
                0,
            ),
            "mixed_triples_and_adjacent_live_run": (
                (
                    _s(0, "settled"),
                    _s(1, "live"),
                    _s(2, "settled"),
                    _s(3, "live"),
                    _s(4, "settled"),
                    _s(18, "settled"),
                    _s(19, "live"),
                    _s(20, "live"),
                    _s(21, "settled"),
                ),
                joins,
                2,  # 1 query for fused triples + 1 query for adjacent live run (19, 20)
                2,
                5,  # triples: p_only={s0}, c_only={s4}, both={s2}; adjacent run: s18, s21
            ),
            "raw_partial_edge_and_triples": (
                (
                    _s(0, "settled"),
                    _s(1, "live"),
                    _s(2, "settled"),
                    _s(9, "settled"),
                    _s(10, "live"),
                    _s(11, "settled"),
                    _s(15, "empty"),
                    sessions._SessionSlot(_slot(22) - timedelta(minutes=1), _slot(22), "raw"),
                    _s(22, "live"),
                    _s(23, "settled"),
                ),
                joins,
                2,  # 1 query for fused triples + 1 query for fused (raw, l22, s23) chunk
                2,
                3,
            ),
            "remaining_edges_live_settled": (
                (
                    _s(0, "settled"),
                    _s(1, "live"),
                    _s(15, "empty"),
                    _s(22, "live"),
                    _s(23, "settled"),
                ),
                joins,
                1,
                2,
                2,
            ),
        }

        last_shared_sql = ""
        for analyzer in (0, 1):
            for nulls in (0, 1):
                db.query(f"SET enable_analyzer = {analyzer}")
                db.query(f"SET join_use_nulls = {nulls}")
                for name, (case_slots, case_joins, exp_q, exp_live, exp_settled) in cases.items():
                    _clear_caches()
                    expected = _old_window_boundary_total_sessions(
                        svc,
                        case_slots,
                        case_joins,
                        table="request_facts_v2",
                        req_ts_sql="event_timestamp",
                        is_real_ch=True,
                    )
                    _clear_caches()
                    client.calls.clear()
                    got = sessions._compute_boundary_total_sessions(
                        svc,
                        case_slots,
                        case_joins,
                        table="request_facts_v2",
                        req_ts_sql="event_timestamp",
                        is_real_ch=True,
                    )
                    assert got == expected, (name, analyzer, nulls, got, expected)
                    bt_calls = [(sql, st) for sql, _p, st in client.calls if "/* sessions:boundary_totals */" in sql]
                    assert len(bt_calls) == exp_q, (name, analyzer, nulls, len(bt_calls), exp_q, bt_calls)
                    live_scans = sum(sql.count(f"FROM {SESSION_GAP_BUCKETS_TABLE} ") for sql, _st in bt_calls)
                    settled_scans = sum(
                        sql.count(f"FROM {sessions.SESSION_GAP_BUCKETS_SETTLED_TABLE} ") for sql, _st in bt_calls
                    )
                    assert live_scans == exp_live, (name, analyzer, nulls, live_scans, exp_live)
                    assert settled_scans == exp_settled, (name, analyzer, nulls, settled_scans, exp_settled)
                    for sql, st in bt_calls:
                        assert "lagInFrame" not in sql and "WINDOW " not in sql
                        if f"FROM {SESSION_GAP_BUCKETS_TABLE} " in sql:
                            assert st == {"optimize_aggregation_in_order": "1"}, (name, st)
                    if name == "four_shared_triples":
                        assert got == pre_shared - 3, (analyzer, nulls, got, pre_shared)
                        last_shared_sql = bt_calls[0][0]
                        assert "b_max_ms >=" in last_shared_sql
                        assert "b_min_ms <" in last_shared_sql
                        assert "arrayJoin(" in last_shared_sql
                        assert last_shared_sql.count(fence_sql) == 1
                    elif name == "four_disjoint_triples":
                        assert got == pre_disjoint - 3, (analyzer, nulls, got, pre_disjoint)
                        q = bt_calls[0][0]
                        assert "b_max_ms >=" in q and "b_min_ms <" in q
                        assert "arrayJoin(" not in q
                        assert q.count(fence_sql) == 1
                    elif name == "remaining_edges_live_settled":
                        q = bt_calls[0][0]
                        assert "b_max_ms >=" in q and "b_min_ms <" in q

        # Verify rewrite_publication_fence expands only 1 fence across all 4 fused triples.
        from backend.core.clickhouse.client import ClickHouseClient, PendingBatchSnapshot

        fake_ch = object.__new__(ClickHouseClient)
        fake_ch._replicated_profile = lambda: False  # type: ignore[method-assign]
        fake_ch._publication_table_replicated = lambda: False  # type: ignore[method-assign]
        pending_ids = tuple(str(uuid4()) for _ in range(100))
        fake_ch._get_pending_batches = lambda _sid: PendingBatchSnapshot(  # type: ignore[method-assign]
            taken_at=now,
            by_domain={"session_gap_buckets": pending_ids},
        )
        rewritten = fake_ch.rewrite_publication_fence(last_shared_sql, {"service_id": _SERVICE_ID}, rewrite_cf=False)
        assert rewritten.count("toUUID('") == 100
        assert len(rewritten) < 100_000
