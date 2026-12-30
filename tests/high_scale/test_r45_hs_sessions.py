"""Parity, query-dedup, and observability tests for R45 High-Scale /sessions."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from backend.core.clickhouse.constants import SESSION_GAP_BUCKETS_TABLE
from backend.core.request_telemetry.tracker import current_clickhouse_scope
from backend.high_scale import session_settled_rollup, sessions
from backend.high_scale.archive.manifests import ServingWatermark
from backend.high_scale.ingest_controller.service import HighScaleService
from backend.models.analytics import SessionDetailRequest, SessionsRequest
from tests.high_scale.test_r14_sessions_suffix_and_joins import (
    _SERVICE_ID,
    _clear_caches,
    _isolated_chdb,
)
from tests.high_scale.test_r31_sessions_boundary import _old_window_boundary_total_sessions
from tests.high_scale.test_r36_rollup_discovery_and_boundary import _StatsChdbClient
from tests.high_scale.test_session_rollup import _seed_batch

pytestmark = pytest.mark.no_postgres


class _TracingChdbClient(_StatsChdbClient):
    def __init__(self, db: Any) -> None:
        super().__init__(db)
        self.scopes: list[tuple[str, dict[str, Any]]] = []

    def execute(
        self,
        sql: str,
        params: dict[str, Any] | None = None,
        *,
        settings: dict[str, str] | None = None,
    ) -> list[dict[str, Any]]:
        self.scopes.append((sql, current_clickhouse_scope()))
        exec_sql = sql.replace("custom_fields['ja4']", "`_cf_ja4`")
        return super().execute(exec_sql, params, settings=settings)


def _make_svc(client: _StatsChdbClient) -> HighScaleService:
    return HighScaleService(
        service_id=_SERVICE_ID,
        client=client,  # type: ignore[arg-type]
        cursor_secret=b"test-secret",
        request_watermark=ServingWatermark(
            service_id=_SERVICE_ID,
            domain="request",
            owner_epoch=1,
            coverage_start=datetime(2026, 12, 1, tzinfo=UTC),
            coverage_end=datetime(2026, 12, 31, tzinfo=UTC),
            last_accepted_cursor="c1",
            last_archived_event_id="e1",
            last_visible_event_id="e1",
            exact=True,
        ),
    )


def _insert_pending_session_bucket_row(db: Any, bucket: datetime, ip_v6: str, ja4: str) -> None:
    b_str = bucket.strftime("%Y-%m-%d %H:%M:%S")
    ms = int(bucket.timestamp()) * 1000 + 1000
    db.query(
        f"INSERT INTO {SESSION_GAP_BUCKETS_TABLE} "
        "(service_id, gap_bucket, has_ip, client_ip, ja4, batch_id, publication_state, b_min_ms, b_max_ms, b_reqs, w_b_reqs) "
        f"VALUES ('{_SERVICE_ID}', '{b_str}', 1, toIPv6('{ip_v6}'), '{ja4}', "
        f"'00000000-0000-0000-0000-000000009999', 'pending', {ms}, {ms}, 1, 1.0)"
    )


def test_r45_rollup_coverage_folds_unsettled_edges_single_query(monkeypatch: pytest.MonkeyPatch) -> None:
    now = datetime(2026, 12, 27, 12, 0, tzinfo=UTC)
    b0 = datetime(2026, 12, 26, 4, 0, tzinfo=UTC)
    b1 = b0 + timedelta(minutes=30)
    b2 = b1 + timedelta(minutes=30)
    b3 = b2 + timedelta(minutes=30)
    lead_start = b0 + timedelta(minutes=12)
    trail_end = b3 + timedelta(minutes=15)

    with _isolated_chdb() as (db, _):
        _seed_batch(
            db,
            _SERVICE_ID,
            "r45-lead",
            [
                {"ts": b0 + timedelta(minutes=5), "client_ip": "198.51.100.1", "ja4": "pre"},
                {"ts": lead_start + timedelta(minutes=3), "client_ip": "198.51.100.2", "ja4": "lc"},
                {"ts": lead_start + timedelta(minutes=4), "client_ip": "2001:db8::2", "ja4": "v6"},
                {"ts": lead_start + timedelta(minutes=5), "client_ip": None, "ja4": ""},
            ],
        )
        _seed_batch(
            db,
            _SERVICE_ID,
            "r45-mid1",
            [
                {"ts": b1 + timedelta(minutes=5), "client_ip": "198.51.100.2", "ja4": "lc"},
                {"ts": b1 + timedelta(minutes=20), "client_ip": "198.51.100.4", "ja4": "tc"},
                {"ts": b1 + timedelta(minutes=10), "client_ip": "::", "ja4": ""},
            ],
        )
        _seed_batch(
            db,
            _SERVICE_ID,
            "r45-mid2-a",
            [
                {"ts": b2 + timedelta(minutes=2), "client_ip": "198.51.100.4", "ja4": "tc"},
                {"ts": b2 + timedelta(minutes=6), "client_ip": "2001:db8::9", "ja4": "v6b"},
            ],
        )
        _seed_batch(
            db,
            _SERVICE_ID,
            "r45-mid2-b",
            [
                {"ts": b2 + timedelta(minutes=27), "client_ip": "198.51.100.5", "ja4": "tr"},
                {"ts": b2 + timedelta(minutes=28), "client_ip": None, "ja4": ""},
            ],
        )
        _seed_batch(
            db,
            _SERVICE_ID,
            "r45-trail",
            [
                {"ts": b3 + timedelta(minutes=2), "client_ip": "198.51.100.5", "ja4": "tr"},
                {"ts": b3 + timedelta(minutes=3), "client_ip": None, "ja4": ""},
                {"ts": b3 + timedelta(minutes=25), "client_ip": "198.51.100.6", "ja4": "post"},
            ],
        )
        client = _TracingChdbClient(db)
        svc = _make_svc(client)
        assert (
            session_settled_rollup.compact_settled_session_bucket(client, _SERVICE_ID, b1, now=now).status
            == "compacted"
        )

        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
        monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
        monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: ["ja4", "status"])
        monkeypatch.setattr(sessions, "is_real_clickhouse_client", lambda _c: True)

        for analyzer in (0, 1):
            for nulls in (0, 1):
                db.query(f"SET enable_analyzer = {analyzer}")
                db.query(f"SET join_use_nulls = {nulls}")
                monkeypatch.setenv("HIGH_SCALE_SESSION_ROLLUP_READ", "0")
                _clear_caches()
                expected = sessions.sessions_endpoint(
                    svc,
                    SessionsRequest(sort_by="session_start", sort_dir="desc", page=1, limit=50),
                    lead_start.isoformat(),
                    trail_end.isoformat(),
                )
                monkeypatch.setenv("HIGH_SCALE_SESSION_ROLLUP_READ", "1")
                _clear_caches()
                client.calls.clear()
                client.scopes.clear()
                got = sessions.sessions_endpoint(
                    svc,
                    SessionsRequest(sort_by="session_start", sort_dir="desc", page=1, limit=50),
                    lead_start.isoformat(),
                    trail_end.isoformat(),
                )
                assert got["total"] == expected["total"], (analyzer, nulls, got["total"], expected["total"])
                assert got["sessions"] == expected["sessions"], (analyzer, nulls)
                cov_calls = [sql for sql, _p, _st in client.calls if "/* sessions:rollup_coverage */" in sql]
                assert len(cov_calls) == 1, (analyzer, nulls, len(cov_calls))
                assert "edge_stats" in cov_calls[0]
                for sql, scope in client.scopes:
                    if "/* sessions:" in sql:
                        assert scope["component"] == "sessions", (sql[:60], scope)
                        assert str(scope["section"]).startswith("sessions."), (sql[:60], scope)

        # Unfenced trailing edge must not poison core visibility cache.
        _insert_pending_session_bucket_row(db, b3, "::ffff:198.51.100.99", "pend")
        _clear_caches()
        client.calls.clear()
        got_pend_edge = sessions.sessions_endpoint(
            svc,
            SessionsRequest(sort_by="session_start", sort_dir="desc", page=1, limit=50),
            lead_start.isoformat(),
            trail_end.isoformat(),
        )
        assert got_pend_edge["total"] == expected["total"]
        cov_calls_pend = [sql for sql, _p, _st in client.calls if "/* sessions:rollup_coverage */" in sql]
        # Unfenced edge is intentionally not cached, so boundary_totals re-checks it once while core stays cached True.
        assert len(cov_calls_pend) == 2
        token = sessions.client_cache_token(client)
        core_vis_key = (
            _SERVICE_ID,
            token,
            sessions.normalize_cache_bound(b1),
            sessions.normalize_cache_bound(b3),
        )
        edge_vis_key = (
            _SERVICE_ID,
            token,
            sessions.normalize_cache_bound(b3),
            sessions.normalize_cache_bound(b3 + timedelta(minutes=30)),
        )
        assert sessions._session_rollup_visibility_cache.get(core_vis_key) is True
        assert sessions._session_rollup_visibility_cache.get(edge_vis_key) is None

        # Unfenced core live bucket must not poison a clean leading edge bucket cache entry.
        _insert_pending_session_bucket_row(db, b2, "::ffff:198.51.100.98", "pend-core")
        _clear_caches()
        client.calls.clear()
        got_pend_core = sessions.sessions_endpoint(
            svc,
            SessionsRequest(sort_by="session_start", sort_dir="desc", page=1, limit=50),
            lead_start.isoformat(),
            trail_end.isoformat(),
        )
        assert got_pend_core["total"] == expected["total"]
        lead_edge_vis_key = (
            _SERVICE_ID,
            token,
            sessions.normalize_cache_bound(b0),
            sessions.normalize_cache_bound(b1),
        )
        assert sessions._session_rollup_visibility_cache.get(core_vis_key) is None
        assert sessions._session_rollup_visibility_cache.get(lead_edge_vis_key) is True
        assert sessions._session_rollup_visibility_cache.get(edge_vis_key) is None


def test_r45_triple_groups_single_groupby_ipv6_null_multibatch_parity() -> None:
    now = datetime(2026, 12, 27, 12, 0, tzinfo=UTC)
    base = datetime(2026, 12, 26, 0, 0, tzinfo=UTC)
    fence_sql = sessions.visible_rollup_publication_fence_sql("session_gap_buckets")

    def _slot(i: int) -> datetime:
        return base + timedelta(minutes=30 * i)

    with _isolated_chdb() as (db, _):
        _seed_batch(
            db,
            _SERVICE_ID,
            "r45-tg-a",
            [
                # IPv4-mapped IPv6 continuing across s0 -> l1 -> s2 -> l3 -> s4.
                {"ts": _slot(0) + timedelta(minutes=25), "client_ip": "198.51.100.10", "ja4": "j1"},
                {"ts": _slot(1) + timedelta(minutes=1), "client_ip": "198.51.100.10", "ja4": "j1"},
                {"ts": _slot(2) + timedelta(minutes=1), "client_ip": "198.51.100.10", "ja4": "j1"},
                {"ts": _slot(2) + timedelta(minutes=29), "client_ip": "198.51.100.10", "ja4": "j1"},
                {"ts": _slot(3) + timedelta(minutes=2), "client_ip": "198.51.100.10", "ja4": "j1"},
                {"ts": _slot(4) + timedelta(minutes=2), "client_ip": "198.51.100.10", "ja4": "j1"},
                # Pure IPv6 continuing s0 -> l1 (exact 1800s) and breaking l1 -> s2 (1801s).
                {"ts": _slot(0) + timedelta(seconds=0), "client_ip": "2001:db8::abcd", "ja4": "j6"},
                {"ts": _slot(1) + timedelta(seconds=0, milliseconds=999), "client_ip": "2001:db8::abcd", "ja4": "j6"},
                {"ts": _slot(2) + timedelta(seconds=1), "client_ip": "2001:db8::abcd", "ja4": "j6"},
                # NULL IP (has_ip=0) vs literal '::' (has_ip=1) must not merge.
                {"ts": _slot(0) + timedelta(minutes=15), "client_ip": None, "ja4": ""},
                {"ts": _slot(1) + timedelta(minutes=15), "client_ip": None, "ja4": ""},
                {"ts": _slot(1) + timedelta(minutes=16), "client_ip": "::", "ja4": ""},
                {"ts": _slot(2) + timedelta(minutes=16), "client_ip": "::", "ja4": ""},
            ],
        )
        # Second visible batch in live buckets l1/l3 widens b_min_ms/b_max_ms across batches.
        _seed_batch(
            db,
            _SERVICE_ID,
            "r45-tg-b",
            [
                {"ts": _slot(1) + timedelta(minutes=29), "client_ip": "198.51.100.10", "ja4": "j1"},
                {"ts": _slot(3) + timedelta(minutes=29), "client_ip": "198.51.100.10", "ja4": "j1"},
                {"ts": _slot(3) + timedelta(minutes=10), "client_ip": "2001:db8::ef01", "ja4": ""},
                {"ts": _slot(4) + timedelta(minutes=10), "client_ip": "2001:db8::ef01", "ja4": ""},
            ],
        )
        _insert_pending_session_bucket_row(db, _slot(1), "::ffff:198.51.100.250", "hidden")

        client = _StatsChdbClient(db)
        svc = _make_svc(client)
        markers: dict[int, Any] = {}
        for i in (0, 2, 4):
            res = session_settled_rollup.compact_settled_session_bucket(client, _SERVICE_ID, _slot(i), now=now)
            assert res.status == "compacted"
            markers[i] = res
        joins = session_settled_rollup.read_settled_session_bucket_joins(client, _SERVICE_ID, _slot(0), _slot(5)) or {}
        slots = tuple(
            sessions._SessionSlot(
                _slot(i),
                _slot(i + 1),
                "settled" if i in markers else "live",
                generation=markers[i].generation if i in markers else 0,
            )
            for i in range(5)
        )
        for analyzer in (0, 1):
            for nulls in (0, 1):
                db.query(f"SET enable_analyzer = {analyzer}")
                db.query(f"SET join_use_nulls = {nulls}")
                _clear_caches()
                expected = _old_window_boundary_total_sessions(
                    svc, slots, joins, table="request_facts_v2", req_ts_sql="event_timestamp", is_real_ch=True
                )
                _clear_caches()
                client.calls.clear()
                got = sessions._compute_boundary_total_sessions(
                    svc, slots, joins, table="request_facts_v2", req_ts_sql="event_timestamp", is_real_ch=True
                )
                assert got == expected, (analyzer, nulls, got, expected)
                bt_calls = [(sql, st) for sql, _p, st in client.calls if "/* sessions:boundary_totals */" in sql]
                assert len(bt_calls) == 1
                sql, st = bt_calls[0]
                assert "LEFT JOIN" not in sql
                assert "GROUP BY gap_bucket, has_ip, client_ip, ja4" not in sql
                assert "arrayConcat(" not in sql
                assert "groupBitOr(mask_bit)" in sql
                assert "HAVING bitAnd(mask, 1) != 0" in sql
                assert sql.count(f"FROM {SESSION_GAP_BUCKETS_TABLE} ") == 1
                assert sql.count(f"FROM {sessions.SESSION_GAP_BUCKETS_SETTLED_TABLE} ") == 3
                assert sql.count(fence_sql) == 1
                assert st == {"optimize_aggregation_in_order": "1"}


def test_r45_sessions_detail_and_fallback_report_component_sessions(monkeypatch: pytest.MonkeyPatch) -> None:
    b0 = datetime(2026, 12, 26, 4, 0, tzinfo=UTC)
    with _isolated_chdb() as (db, _):
        _seed_batch(
            db,
            _SERVICE_ID,
            "r45-det",
            [{"ts": b0 + timedelta(minutes=2), "client_ip": "198.51.100.7", "ja4": "jdet"}],
        )
        client = _TracingChdbClient(db)
        svc = _make_svc(client)
        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
        monkeypatch.setenv("HIGH_SCALE_SESSION_ROLLUP_READ", "0")
        monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
        monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: ["ja4", "status"])
        monkeypatch.setattr(sessions, "is_real_clickhouse_client", lambda _c: True)
        _clear_caches()

        client.scopes.clear()
        sessions.sessions_endpoint(
            svc,
            SessionsRequest(sort_by="session_start", sort_dir="desc", page=1, limit=25),
            b0.isoformat(),
            (b0 + timedelta(minutes=30)).isoformat(),
        )
        assert client.scopes
        for sql, scope in client.scopes:
            assert scope["component"] == "sessions", (sql[:60], scope)
            assert str(scope["section"]).startswith("sessions."), (sql[:60], scope)

        client.scopes.clear()
        res = sessions.sessions_detail(
            svc,
            SessionDetailRequest(
                ip="198.51.100.7",
                ja4="jdet",
                start_time=b0.isoformat(),
                end_time=(b0 + timedelta(minutes=30)).isoformat(),
            ),
            b0.isoformat(),
            (b0 + timedelta(minutes=30)).isoformat(),
            "198.51.100.7",
            "jdet",
        )
        assert len(res["data"]) == 1
        assert len(client.scopes) == 1
        assert client.scopes[0][1]["component"] == "sessions"
        assert client.scopes[0][1]["section"] == "sessions.detail"
