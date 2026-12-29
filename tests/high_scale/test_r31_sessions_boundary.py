"""Parity tests comparing the replaced global WINDOW boundary-totals SQL against per-edge joins."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from backend.core.clickhouse.client import rewrite_materialized_cf_sql
from backend.core.clickhouse.constants import (
    SESSION_GAP_BUCKETS_SETTLED_TABLE,
    SESSION_GAP_BUCKETS_TABLE,
)
from backend.high_scale import session_settled_rollup, sessions
from backend.high_scale._common import visible_rollup_publication_fence_sql
from backend.high_scale.archive.clickhouse_batch import publication_batch_uuid
from backend.high_scale.archive.manifests import ServingWatermark, build_batch_id_from_manifest_id
from backend.high_scale.ingest_controller.service import HighScaleService
from backend.models.analytics import SessionsRequest
from tests.high_scale.test_r14_sessions_suffix_and_joins import (
    _SERVICE_ID,
    _bind_params,
    _clear_caches,
    _insert_receipt,
    _isolated_chdb,
    _sql_literal,
)
from tests.high_scale.test_session_rollup import _seed_batch

pytestmark = pytest.mark.no_postgres

_BASE = datetime(2026, 12, 26, 12, 0, tzinfo=UTC)


def _slot(i: int) -> datetime:
    return _BASE + timedelta(minutes=30 * i)


class _RecordingChdbClient:
    def __init__(self, db: Any) -> None:
        self._db = db
        self.calls: list[tuple[str, dict[str, str] | None]] = []

    def execute(
        self,
        sql: str,
        params: dict[str, Any] | None = None,
        *,
        settings: dict[str, str] | None = None,
    ) -> list[dict[str, Any]]:
        self.calls.append((sql, dict(settings) if settings is not None else None))
        rewritten = rewrite_materialized_cf_sql(sql, params)
        bound = _bind_params(rewritten, params)
        raw = self._db.query(bound, "JSONEachRow")
        text = raw.bytes().decode("utf-8").strip() if raw is not None else ""
        if not text:
            return []
        return [json.loads(line) for line in text.splitlines() if line]

    def insert_rows(self, table: str, columns: list[str], rows: list[tuple[Any, ...]]) -> int:
        if not rows:
            return 0
        col_sql = ", ".join(columns)
        vals_sql = ", ".join("(" + ", ".join(_sql_literal(v) for v in row) + ")" for row in rows)
        self._db.query(f"INSERT INTO {table} ({col_sql}) VALUES {vals_sql}")
        return len(rows)


def _make_recording_service(db: Any) -> tuple[HighScaleService, _RecordingChdbClient]:
    client = _RecordingChdbClient(db)
    svc = HighScaleService(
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
    return svc, client


def _old_window_boundary_total_sessions(
    service: HighScaleService,
    slots: tuple[sessions._SessionSlot, ...],
    joins_map: dict[tuple[int, int, int], session_settled_rollup.SettledSessionBucketJoin],
    *,
    table: str,
    req_ts_sql: str,
    is_real_ch: bool,
) -> int:
    """Reference copy of the pre-R31 global WINDOW/lagInFrame boundary-totals SQL."""
    rows_by_bucket_gen: dict[tuple[int, int], tuple[int, int]] = {}
    cont_by_edge: dict[tuple[int, int, int], int] = {}
    for (b, cur_gen, prev_gen), jrow in joins_map.items():
        cont_by_edge[(b, cur_gen, prev_gen)] = jrow.prev_continued_sessions
        existing = rows_by_bucket_gen.get((b, cur_gen))
        if existing is None or jrow.built_at >= existing[0]:
            rows_by_bucket_gen[(b, cur_gen)] = (jrow.built_at, jrow.bucket_rows)

    total_delta = 0
    need_rows: list[int] = []
    need_edges: list[tuple[int, int]] = []
    for idx, slot in enumerate(slots):
        if slot.kind == "empty":
            continue
        b = int(slot.start_dt.timestamp())
        row_entry = rows_by_bucket_gen.get((b, slot.generation)) if slot.kind == "settled" else None
        if row_entry is not None:
            total_delta += row_entry[1]
        else:
            need_rows.append(idx)
        if idx > 0:
            prev_slot = slots[idx - 1]
            if prev_slot.kind != "empty" and prev_slot.end_dt == slot.start_dt:
                if (
                    prev_slot.kind == "settled"
                    and slot.kind == "settled"
                    and (b, slot.generation, prev_slot.generation) in cont_by_edge
                ):
                    total_delta -= cont_by_edge[(b, slot.generation, prev_slot.generation)]
                else:
                    need_edges.append((idx - 1, idx))

    if not need_rows and not need_edges:
        return max(0, total_delta)

    need_rows_set = set(need_rows)
    need_edge_cur_set = {c_idx for _p_idx, c_idx in need_edges}
    need_slot_idxs = sorted(need_rows_set | {idx for pair in need_edges for idx in pair})
    need_slot_set = set(need_slot_idxs)

    resolved_kinds = {idx: slots[idx].kind for idx in need_slot_idxs}
    resolved_gens = {idx: slots[idx].generation for idx in need_slot_idxs}
    bucket_epochs = {idx: int(slots[idx].start_dt.timestamp()) for idx in need_slot_idxs}
    edge_clip_preds: dict[int, str] = {}
    empty_edge_idxs: set[int] = set()

    for idx in need_slot_idxs:
        edge_info = sessions._partial_edge_info(slots, idx)
        if edge_info is None:
            continue
        side, bucket_s, bound_ms = edge_info
        b_start = datetime.fromtimestamp(bucket_s, tz=UTC)
        b_end = b_start + timedelta(seconds=1800)
        markers = session_settled_rollup.read_settled_session_buckets(
            service.client, service.service_id, b_start, b_end, buckets=[b_start]
        )
        marker = markers.get(bucket_s)
        if marker is not None and marker.generation > 0:
            if marker.source_rows == 0 and marker.source_requests == 0:
                empty_edge_idxs.add(idx)
                continue
            resolved_kinds[idx] = "settled"
            resolved_gens[idx] = marker.generation
            bucket_epochs[idx] = bucket_s
            edge_clip_preds[idx] = (
                f"b_max_ms >= toInt64({bound_ms})" if side == "leading" else f"b_min_ms < toInt64({bound_ms})"
            )
            continue
        live_cov = sessions._fetch_session_rollup_coverage(service, b_start, b_end, include_settled=False)
        if live_cov is not None and not live_cov[0]:
            resolved_kinds[idx] = "live"
            bucket_epochs[idx] = bucket_s
            edge_clip_preds[idx] = (
                f"b_max_ms >= toInt64({bound_ms})" if side == "leading" else f"b_min_ms < toInt64({bound_ms})"
            )

    if empty_edge_idxs:
        need_rows_set -= empty_edge_idxs
        need_edges = [(p, c) for p, c in need_edges if p not in empty_edge_idxs and c not in empty_edge_idxs]
        if not need_rows_set and not need_edges:
            return max(0, total_delta)
        need_edge_cur_set = {c_idx for _p_idx, c_idx in need_edges}
        need_slot_idxs = sorted(need_rows_set | {idx for pair in need_edges for idx in pair})
        need_slot_set = set(need_slot_idxs)

    live_idxs = [idx for idx in need_slot_idxs if resolved_kinds[idx] == "live"]
    settled_idxs = [idx for idx in need_slot_idxs if resolved_kinds[idx] == "settled"]
    raw_idxs = [idx for idx in need_slot_idxs if resolved_kinds[idx] == "raw"]

    def _slot_idx_expr(idxs: list[int]) -> str:
        if len(idxs) == 1:
            return f"toInt32({idxs[0]})"
        b0 = bucket_epochs[idxs[0]]
        if all(bucket_epochs[i] == b0 + (i - idxs[0]) * 1800 for i in idxs):
            return f"toInt32(intDiv(toInt64(toUnixTimestamp(gap_bucket)) - {b0}, 1800) + {idxs[0]})"
        keys = ", ".join(f"toInt64({bucket_epochs[i]})" for i in idxs)
        vals = ", ".join(f"toInt32({i})" for i in idxs)
        return f"transform(toInt64(toUnixTimestamp(gap_bucket)), [{keys}], [{vals}], toInt32(-1))"

    branches: list[str] = []
    query_params: dict[str, Any] = {"service_id": service.service_id}

    if live_idxs:
        sess_fence = visible_rollup_publication_fence_sql("session_gap_buckets")
        live_bucket_pred = (
            f"gap_bucket = toDateTime({bucket_epochs[live_idxs[0]]}, 'UTC')"
            if len(live_idxs) == 1
            else "gap_bucket IN (" + ", ".join(f"toDateTime({bucket_epochs[i]}, 'UTC')" for i in live_idxs) + ")"
        )
        live_inner = (
            f"SELECT {_slot_idx_expr(live_idxs)} AS slot_idx, has_ip, client_ip, ja4, "
            "toInt64(min(b_min_ms)) AS b_min_ms, toInt64(max(b_max_ms)) AS b_max_ms "
            f"FROM {SESSION_GAP_BUCKETS_TABLE} "
            f"WHERE service_id={{service_id:String}} AND {live_bucket_pred} "
            f"AND publication_state='visible' AND {sess_fence} "
            "GROUP BY gap_bucket, has_ip, client_ip, ja4"
        )
        live_clips = [(idx, edge_clip_preds[idx]) for idx in live_idxs if idx in edge_clip_preds]
        if live_clips:
            live_filter = " AND ".join(
                f"(slot_idx != toInt32({i}) OR {cond})" if len(live_idxs) > 1 else cond for i, cond in live_clips
            )
            branches.append(
                f"SELECT slot_idx, has_ip, client_ip, ja4, b_min_ms, b_max_ms FROM ({live_inner}) WHERE {live_filter}"
            )
        else:
            branches.append(live_inner)

    if settled_idxs:
        settled_pred = (
            f"gap_bucket = toDateTime({bucket_epochs[settled_idxs[0]]}, 'UTC') "
            f"AND generation = toUInt64({resolved_gens[settled_idxs[0]]})"
            if len(settled_idxs) == 1
            else "(gap_bucket, generation) IN ("
            + ", ".join(f"(toDateTime({bucket_epochs[i]}, 'UTC'), toUInt64({resolved_gens[i]}))" for i in settled_idxs)
            + ")"
        )
        settled_clips = [(idx, edge_clip_preds[idx]) for idx in settled_idxs if idx in edge_clip_preds]
        settled_clip_sql = (
            " AND "
            + " AND ".join(
                f"(gap_bucket != toDateTime({bucket_epochs[i]}, 'UTC') OR {cond})" if len(settled_idxs) > 1 else cond
                for i, cond in settled_clips
            )
            if settled_clips
            else ""
        )
        branches.append(
            f"SELECT {_slot_idx_expr(settled_idxs)} AS slot_idx, has_ip, client_ip, toString(ja4) AS ja4, "
            "toInt64(b_min_ms) AS b_min_ms, toInt64(b_max_ms) AS b_max_ms "
            f"FROM {SESSION_GAP_BUCKETS_SETTLED_TABLE} "
            f"WHERE service_id={{service_id:String}} AND {settled_pred}{settled_clip_sql}"
        )

    for r_idx in raw_idxs:
        r_sql, r_params = sessions._slot_keyed_sql_and_params(
            service, slots[r_idx], prefix=f"bt_r{r_idx}", table=table, req_ts_sql=req_ts_sql, is_real_ch=is_real_ch
        )
        query_params.update(r_params)
        branches.append(
            f"SELECT toInt32({r_idx}) AS slot_idx, has_ip, client_ip, ja4, "
            f"toInt64(b_min_ms) AS b_min_ms, toInt64(b_max_ms) AS b_max_ms FROM ({r_sql})"
        )

    union_sql = " UNION ALL ".join(branches)
    if not need_edges:
        sql = f"SELECT toInt64(count()) AS delta FROM ({union_sql})"
    else:
        if need_rows_set == need_slot_set:
            rows_expr = "toInt64(count())"
        elif need_rows_set:
            rows_expr = f"toInt64(countIf(slot_idx IN ({', '.join(str(i) for i in sorted(need_rows_set))})))"
        else:
            rows_expr = "toInt64(0)"
        all_adj_wanted = all(idx in need_edge_cur_set for idx in need_slot_idxs if (idx - 1) in need_slot_set)
        edge_filter = ""
        if not all_adj_wanted:
            edge_filter = f" AND slot_idx IN ({', '.join(str(i) for i in sorted(need_edge_cur_set))})"
        sql = (
            f"SELECT {rows_expr} - toInt64(countIf("
            f"has_prev = 1 AND prev_slot_idx = slot_idx - 1{edge_filter} "
            "AND intDiv(b_min_ms, 1000) - intDiv(prev_b_max_ms, 1000) <= 1800"
            ")) AS delta FROM ("
            "SELECT slot_idx, b_min_ms, b_max_ms, "
            "lagInFrame(toUInt8(1)) OVER w AS has_prev, "
            "lagInFrame(slot_idx) OVER w AS prev_slot_idx, "
            "lagInFrame(b_max_ms) OVER w AS prev_b_max_ms "
            f"FROM ({union_sql}) "
            "WINDOW w AS (PARTITION BY has_ip, client_ip, ja4 ORDER BY slot_idx ASC "
            "ROWS BETWEEN 1 PRECEDING AND CURRENT ROW))"
        )

    rows = service.client.execute(sql, query_params)
    if rows:
        total_delta += int(rows[0].get("delta") or 0)
    return max(0, total_delta)


def test_r31_boundary_totals_parity_and_settings(monkeypatch: pytest.MonkeyPatch) -> None:
    now = datetime(2026, 12, 29, 12, 0, tzinfo=UTC)
    monkeypatch.setattr(sessions, "_enrich_paginated_sessions", lambda *_a, **_k: None)
    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: ["ja4", "status"])
    monkeypatch.setattr(sessions, "is_real_clickhouse_client", lambda _c: True)

    with _isolated_chdb() as (db, _):
        # Slot 0: settled leading partial edge (starts at +12m).
        _seed_batch(
            db,
            _SERVICE_ID,
            "r31-s0",
            [
                {"ts": _slot(0) + timedelta(minutes=2), "client_ip": "198.51.100.1", "ja4": "pre"},
                {"ts": _slot(0) + timedelta(minutes=20), "client_ip": "198.51.100.2", "ja4": "lead_cont"},
                {"ts": _slot(0) + timedelta(minutes=25), "client_ip": None, "ja4": ""},
                {"ts": _slot(0) + timedelta(minutes=26), "client_ip": "::", "ja4": ""},
            ],
        )
        # Slot 1: settled full bucket continuing lead_cont and bridging to live slot 2.
        _seed_batch(
            db,
            _SERVICE_ID,
            "r31-s1",
            [
                {"ts": _slot(1) + timedelta(minutes=5), "client_ip": "198.51.100.2", "ja4": "lead_cont"},
                {
                    "ts": _slot(1) + timedelta(minutes=29, seconds=59, milliseconds=999),
                    "client_ip": "2001:db8::1",
                    "ja4": "s1_l2_eq",
                },
                {
                    "ts": _slot(1) + timedelta(minutes=29, seconds=58, milliseconds=999),
                    "client_ip": "2001:db8::2",
                    "ja4": "s1_l2_gt",
                },
                {"ts": _slot(1) + timedelta(minutes=15), "client_ip": None, "ja4": ""},
            ],
        )
        # Slot 2: live with weighted + unweighted batches, duplicate keys, IPv6, and pending ghost batch.
        _seed_batch(
            db,
            _SERVICE_ID,
            "r31-s2-a",
            [
                {
                    "ts": _slot(2) + timedelta(minutes=29, seconds=59, milliseconds=0),
                    "client_ip": "2001:db8::1",
                    "ja4": "s1_l2_eq",
                    "sample_prob": 0.25,
                },
                {
                    "ts": _slot(2) + timedelta(minutes=29, seconds=59, milliseconds=0),
                    "client_ip": "2001:db8::2",
                    "ja4": "s1_l2_gt",
                },
                {"ts": _slot(2) + timedelta(minutes=10), "client_ip": "::ffff:198.51.100.9", "ja4": "it's"},
            ],
        )
        _seed_batch(
            db,
            _SERVICE_ID,
            "r31-s2-b",
            [
                {"ts": _slot(2) + timedelta(minutes=28), "client_ip": "198.51.100.9", "ja4": "it's"},
                {
                    "ts": _slot(2) + timedelta(minutes=29),
                    "client_ip": "198.51.100.20",
                    "ja4": "chain",
                    "sample_prob": 0.5,
                },
            ],
        )
        # Pending batch must stay invisible.
        pend_bid = publication_batch_uuid(
            _SERVICE_ID, "session_gap_buckets", "1", build_batch_id_from_manifest_id("r31-pend:session_gap_buckets")
        )
        _insert_receipt(db, _SERVICE_ID, "session_gap_buckets", pend_bid, "pending")
        s2_str = _slot(2).strftime("%Y-%m-%d %H:%M:%S")
        s2_ms = int((_slot(2) + timedelta(minutes=12)).timestamp() * 1000)
        db.query(
            "INSERT INTO session_gap_buckets "
            "(service_id, gap_bucket, has_ip, client_ip, ja4, batch_id, publication_state, b_min_ms, b_max_ms, b_reqs, w_b_reqs) "
            "VALUES "
            f"('{_SERVICE_ID}', '{s2_str}', 1, toIPv6('::ffff:198.51.100.251'), 'ghost', '{pend_bid}', 'visible', {s2_ms}, {s2_ms}, 3, 12.0)"
        )
        # Slot 3: live continuation of chain + NULL IP vs '::'.
        _seed_batch(
            db,
            _SERVICE_ID,
            "r31-s3",
            [
                {"ts": _slot(3) + timedelta(minutes=20), "client_ip": "198.51.100.20", "ja4": "chain"},
                {"ts": _slot(3) + timedelta(minutes=15), "client_ip": None, "ja4": ""},
                {"ts": _slot(3) + timedelta(minutes=16), "client_ip": "::", "ja4": ""},
            ],
        )
        # Slot 4: live with non-zero weighted row continuing into slot 5 raw.
        _seed_batch(
            db,
            _SERVICE_ID,
            "r31-s4",
            [
                {
                    "ts": _slot(4) + timedelta(minutes=5),
                    "client_ip": "198.51.100.20",
                    "ja4": "chain",
                    "sample_prob": 0.1,
                },
                {"ts": _slot(4) + timedelta(minutes=25), "client_ip": "198.51.100.30", "ja4": "l4_r5"},
            ],
        )
        # Slot 5: raw gap (emit_session_rollup=False).
        _seed_batch(
            db,
            _SERVICE_ID,
            "r31-s5-raw",
            [
                {"ts": _slot(5) + timedelta(minutes=10), "client_ip": "198.51.100.30", "ja4": "l4_r5"},
                {"ts": _slot(5) + timedelta(minutes=18), "client_ip": "198.51.100.31", "ja4": "r5_only"},
            ],
            emit_session_rollup=False,
        )
        # Slot 6 is empty.
        # Slot 7: live isolated slot (non-contiguous from slot 5) with same key as slot 5 (must NOT merge).
        _seed_batch(
            db,
            _SERVICE_ID,
            "r31-s7",
            [
                {"ts": _slot(7) + timedelta(minutes=2), "client_ip": "198.51.100.31", "ja4": "r5_only"},
                {"ts": _slot(7) + timedelta(minutes=10), "client_ip": "198.51.100.32", "ja4": "iso"},
            ],
        )
        # Slot 8: empty.
        # Slot 9: settled full bucket.
        _seed_batch(
            db,
            _SERVICE_ID,
            "r31-s9",
            [
                {"ts": _slot(9) + timedelta(minutes=10), "client_ip": "198.51.100.40", "ja4": "s9_10"},
                {"ts": _slot(9) + timedelta(minutes=22), "client_ip": "198.51.100.41", "ja4": "s9_only"},
            ],
        )
        # Slot 10: live trailing partial edge (ends at +15m).
        _seed_batch(
            db,
            _SERVICE_ID,
            "r31-s10",
            [
                {"ts": _slot(10) + timedelta(minutes=5), "client_ip": "198.51.100.40", "ja4": "s9_10"},
                {"ts": _slot(10) + timedelta(minutes=20), "client_ip": "198.51.100.42", "ja4": "post"},
            ],
        )
        # Slot 11: empty settled bucket for leading/trailing empty-edge checks.

        svc, client = _make_recording_service(db)
        for s_i in (0, 1, 9, 11):
            assert (
                session_settled_rollup.compact_settled_session_bucket(client, _SERVICE_ID, _slot(s_i), now=now).status
                == "compacted"
            )
        m0 = session_settled_rollup.get_settled_session_marker(client, _SERVICE_ID, _slot(0))
        m1 = session_settled_rollup.get_settled_session_marker(client, _SERVICE_ID, _slot(1))
        m9 = session_settled_rollup.get_settled_session_marker(client, _SERVICE_ID, _slot(9))
        assert m0 and m1 and m9
        joins_full = session_settled_rollup.read_settled_session_bucket_joins(client, _SERVICE_ID, _slot(0), _slot(10))
        assert joins_full is not None

        # Pre-check raw ground truth for full mixed window.
        lead_start = _slot(0) + timedelta(minutes=12)
        trail_end = _slot(10) + timedelta(minutes=15)
        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
        monkeypatch.setenv("HIGH_SCALE_SESSION_ROLLUP_READ", "0")
        _clear_caches()
        raw_total = int(
            sessions.sessions_endpoint(
                svc,
                SessionsRequest(sort_by="session_start", sort_dir="desc", page=1, limit=50),
                lead_start.isoformat(),
                trail_end.isoformat(),
            )["total"]
        )

        # Case matrix covering single edge, multi-edge chain, non-contiguous gap, empty slot, clipped edges,
        # settled->settled missing join, and isolated live/settled/raw slots.
        cases: dict[str, tuple[tuple[sessions._SessionSlot, ...], dict[tuple[int, int, int], Any]]] = {
            "full_mixed": (
                (
                    sessions._SessionSlot(lead_start, _slot(1), "raw"),
                    sessions._SessionSlot(_slot(1), _slot(2), "settled", generation=m1.generation),
                    sessions._SessionSlot(_slot(2), _slot(3), "live"),
                    sessions._SessionSlot(_slot(3), _slot(4), "live"),
                    sessions._SessionSlot(_slot(4), _slot(5), "live"),
                    sessions._SessionSlot(_slot(5), _slot(6), "raw"),
                    sessions._SessionSlot(_slot(6), _slot(7), "empty"),
                    sessions._SessionSlot(_slot(7), _slot(8), "live"),
                    sessions._SessionSlot(_slot(8), _slot(9), "empty"),
                    sessions._SessionSlot(_slot(9), _slot(10), "settled", generation=m9.generation),
                    sessions._SessionSlot(_slot(10), trail_end, "raw"),
                ),
                joins_full,
            ),
            "single_live_live_edge": (
                (
                    sessions._SessionSlot(_slot(2), _slot(3), "live"),
                    sessions._SessionSlot(_slot(3), _slot(4), "live"),
                ),
                {},
            ),
            "single_settled_settled_missing_join": (
                (
                    sessions._SessionSlot(_slot(0), _slot(1), "settled", generation=m0.generation),
                    sessions._SessionSlot(_slot(1), _slot(2), "settled", generation=m1.generation),
                ),
                {
                    (int(_slot(0).timestamp()), m0.generation, 0): session_settled_rollup.SettledSessionBucketJoin(
                        bucket=int(_slot(0).timestamp()),
                        cur_gen=m0.generation,
                        prev_gen=0,
                        bucket_rows=4,
                        prev_continued_sessions=0,
                        built_at=1,
                    ),
                    (int(_slot(1).timestamp()), m1.generation, 999999): session_settled_rollup.SettledSessionBucketJoin(
                        bucket=int(_slot(1).timestamp()),
                        cur_gen=m1.generation,
                        prev_gen=999999,
                        bucket_rows=4,
                        prev_continued_sessions=0,
                        built_at=1,
                    ),
                },
            ),
            "non_contiguous_live_clipped_edges": (
                (
                    sessions._SessionSlot(_slot(10) - timedelta(minutes=10), _slot(10), "raw"),
                    sessions._SessionSlot(_slot(11), _slot(12), "empty"),
                    sessions._SessionSlot(_slot(10), trail_end, "raw"),
                ),
                {},
            ),
            "live_chain_no_joins": (
                (
                    sessions._SessionSlot(_slot(2), _slot(3), "live"),
                    sessions._SessionSlot(_slot(3), _slot(4), "live"),
                    sessions._SessionSlot(_slot(4), _slot(5), "live"),
                ),
                {},
            ),
            "isolated_live_clipped_pair": (
                (
                    sessions._SessionSlot(lead_start, _slot(1), "raw"),
                    sessions._SessionSlot(_slot(6), _slot(7), "empty"),
                    sessions._SessionSlot(_slot(10), trail_end, "raw"),
                ),
                {},
            ),
            "isolated_live_both_clipped_having": (
                (
                    sessions._SessionSlot(_slot(2) + timedelta(minutes=15), _slot(3), "raw"),
                    sessions._SessionSlot(_slot(6), _slot(7), "empty"),
                    sessions._SessionSlot(_slot(10), trail_end, "raw"),
                ),
                {},
            ),
            "empty_settled_edges": (
                (
                    sessions._SessionSlot(_slot(11) + timedelta(minutes=5), _slot(12), "raw"),
                    sessions._SessionSlot(_slot(7), _slot(8), "live"),
                ),
                {},
            ),
            "single_raw_isolated": (
                (sessions._SessionSlot(_slot(5), _slot(6), "raw"),),
                {},
            ),
        }

        for analyzer in (0, 1):
            for nulls in (0, 1):
                db.query(f"SET enable_analyzer = {analyzer}")
                db.query(f"SET join_use_nulls = {nulls}")
                for name, (case_slots, case_joins) in cases.items():
                    _clear_caches()
                    old_total = _old_window_boundary_total_sessions(
                        svc,
                        case_slots,
                        case_joins,
                        table="request_facts_v2",
                        req_ts_sql="event_timestamp",
                        is_real_ch=True,
                    )
                    _clear_caches()
                    client.calls.clear()
                    new_total = sessions._compute_boundary_total_sessions(
                        svc,
                        case_slots,
                        case_joins,
                        table="request_facts_v2",
                        req_ts_sql="event_timestamp",
                        is_real_ch=True,
                    )
                    assert new_total == old_total, (name, analyzer, nulls, new_total, old_total)
                    if name == "full_mixed":
                        assert new_total == raw_total, (analyzer, nulls, new_total, raw_total)
                    bt_calls = [(q, st) for q, st in client.calls if "/* sessions:boundary_totals */" in q]
                    assert bt_calls, (name, analyzer, nulls)
                    for q, st in bt_calls:
                        assert "lagInFrame" not in q and "WINDOW " not in q, (name, q)
                        touches_live = f"FROM {SESSION_GAP_BUCKETS_TABLE} " in q
                        if touches_live:
                            assert st == {"optimize_aggregation_in_order": "1"}, (name, st, q)
                        else:
                            assert st is None, (name, st, q)
