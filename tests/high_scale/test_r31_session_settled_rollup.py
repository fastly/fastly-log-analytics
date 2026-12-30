"""Focused unit and chDB parity tests for R31 session settled rollup digest optimization."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from typing import Any

import pytest

from backend.core.clickhouse.constants import (
    SESSION_GAP_BUCKETS_SETTLED_MARKER_TABLE,
    SESSION_GAP_BUCKETS_SETTLED_TABLE,
    SESSION_GAP_BUCKETS_TABLE,
)
from backend.high_scale import session_settled_rollup
from backend.high_scale.archive.clickhouse_batch import publication_batch_uuid
from backend.high_scale.archive.manifests import build_batch_id_from_manifest_id
from tests.high_scale.test_session_rollup import _insert_receipt, _seed_batch
from tests.high_scale.test_session_settled_rollup import (
    _SERVICE_ID,
    _bind_params,
    _isolated_chdb,
    _make_service,
)

pytestmark = pytest.mark.no_postgres


def _count_full_digests(calls: list[str]) -> int:
    return sum(1 for sql in calls if "groupBitXor" in sql)


def _count_batch_state_checks(calls: list[str]) -> int:
    return sum(1 for sql in calls if "GROUP BY batch_id" in sql and "groupBitXor" not in sql)


def _insert_raw_visible_row(
    db: Any,
    service_id: str,
    bucket: datetime,
    manifest_name: str,
    *,
    has_ip: int = 1,
    client_ip: str = "198.51.100.1",
    ja4: str = "t13d",
    b_min_ms: int | None = None,
    b_max_ms: int | None = None,
    b_reqs: int = 1,
    w_b_reqs: float = 0.0,
) -> str:
    bid = publication_batch_uuid(
        service_id, "session_gap_buckets", "1", build_batch_id_from_manifest_id(f"{manifest_name}:session_gap_buckets")
    )
    _insert_receipt(db, service_id, "session_gap_buckets", bid, "visible")
    lo = int((bucket + timedelta(minutes=5)).timestamp() * 1000) if b_min_ms is None else b_min_ms
    hi = lo if b_max_ms is None else b_max_ms
    ip_expr = f"toIPv6('{client_ip}')" if ":" in client_ip else f"toIPv6('::ffff:{client_ip}')"
    db.query(
        f"INSERT INTO {SESSION_GAP_BUCKETS_TABLE} "
        "(service_id, gap_bucket, has_ip, client_ip, ja4, batch_id, publication_state, "
        "b_min_ms, b_max_ms, b_reqs, w_b_reqs) VALUES "
        f"('{service_id}', toDateTime({int(bucket.timestamp())}, 'UTC'), {has_ip}, {ip_expr}, '{ja4}', "
        f"toUUID('{bid}'), 'visible', {lo}, {hi}, {b_reqs}, {w_b_reqs})"
    )
    return bid


def test_digest_v2_uses_native_siphash64_inorder_and_versions_prefix() -> None:
    bkt = datetime(2026, 12, 26, 20, 0, tzinfo=UTC)
    calls: list[tuple[str, dict[str, str] | None]] = []

    class _CaptureClient:
        def execute(
            self, sql: str, params: dict[str, Any] | None = None, settings: dict[str, str] | None = None
        ) -> list[dict[str, Any]]:
            calls.append((sql, settings))
            return [
                {
                    "source_rows": 1,
                    "distinct_keys": 1,
                    "source_requests": 3,
                    "raw_w_requests": 0.0,
                    "resolved_w_requests": 3.0,
                    "batch_checksum": 11,
                    "batch_count": 1,
                    "batch_xor": 22,
                    "min_ms": 100,
                    "max_ms": 200,
                }
            ]

        def insert_rows(self, *_a: Any, **_kw: Any) -> None:
            return None

    client = _CaptureClient()
    d_v2 = session_settled_rollup.compute_session_bucket_digest(client, _SERVICE_ID, bkt)
    sql_v2, settings_v2 = calls[-1]
    assert "sipHash64(batch_id, has_ip, client_ip, ja4, k_min, k_max, k_reqs)" in sql_v2
    assert "toString(" not in sql_v2
    assert "IPv6NumToString(" not in sql_v2
    assert "GROUP BY has_ip, client_ip, ja4, batch_id" in sql_v2
    assert settings_v2 == {
        "max_execution_time": "120",
        "max_threads": "2",
        "max_bytes_before_external_group_by": "1073741824",
        "optimize_aggregation_in_order": "1",
    }
    assert d_v2.digest.startswith("sha256-v2:")

    d_v1 = session_settled_rollup.compute_session_bucket_digest(client, _SERVICE_ID, bkt, digest_version=1)
    sql_v1, settings_v1 = calls[-1]
    assert (
        "sipHash64(toString(batch_id), toString(has_ip), IPv6NumToString(client_ip), ja4, "
        "toString(k_min), toString(k_max), toString(k_reqs))" in sql_v1
    )
    assert "GROUP BY has_ip, client_ip, ja4, batch_id" in sql_v1
    assert settings_v1 == settings_v2
    assert d_v1.digest.startswith("sha256:")
    assert not d_v1.digest.startswith("sha256-v2:")

    with pytest.raises(ValueError, match="digest_version"):
        session_settled_rollup.compute_session_bucket_digest(client, _SERVICE_ID, bkt, digest_version=3)


def test_digest_v2_chdb_types_sensitivity_merge_invariance_and_explain() -> None:
    bkt = datetime(2026, 12, 26, 20, 0, tzinfo=UTC)
    with _isolated_chdb() as (db, _):
        _, client = _make_service(db)
        _insert_raw_visible_row(
            db,
            _SERVICE_ID,
            bkt,
            "r-v4",
            has_ip=1,
            client_ip="198.51.100.1",
            ja4="t13d",
            b_min_ms=-10,
            b_max_ms=50,
            b_reqs=2,
            w_b_reqs=4.5,
        )
        _insert_raw_visible_row(
            db,
            _SERVICE_ID,
            bkt,
            "r-v6",
            has_ip=1,
            client_ip="2001:db8::1",
            ja4="q13d_α",
            b_min_ms=10,
            b_max_ms=90,
            b_reqs=3,
            w_b_reqs=3.0,
        )
        _insert_raw_visible_row(
            db,
            _SERVICE_ID,
            bkt,
            "r-empty",
            has_ip=0,
            client_ip="::",
            ja4="",
            b_min_ms=0,
            b_max_ms=0,
            b_reqs=1,
            w_b_reqs=0.0,
        )
        _insert_raw_visible_row(
            db,
            _SERVICE_ID,
            bkt,
            "r-unspec",
            has_ip=1,
            client_ip="::",
            ja4="",
            b_min_ms=0,
            b_max_ms=0,
            b_reqs=1,
            w_b_reqs=0.0,
        )

        # Verify EXPLAIN confirms in-order aggregation matching table sorting key.
        plan_sql = _bind_params(
            "EXPLAIN actions=1 "
            "SELECT has_ip, client_ip, ja4, batch_id, min(b_min_ms), max(b_max_ms), toUInt64(sum(b_reqs)) "
            f"FROM {SESSION_GAP_BUCKETS_TABLE} "
            "WHERE service_id={service_id:String} "
            "AND gap_bucket=toDateTime({b_start:DateTime64(3, 'UTC')}) "
            "AND publication_state='visible' "
            "GROUP BY has_ip, client_ip, ja4, batch_id "
            "SETTINGS optimize_aggregation_in_order = 1",
            {"service_id": _SERVICE_ID, "b_start": bkt},
        )
        plan = db.query(plan_sql, "TSV").bytes().decode("utf-8")
        assert "Read type: InOrder" in plan
        assert "Order: has_ip ASC, client_ip ASC, ja4 ASC, batch_id ASC" in plan

        d1 = session_settled_rollup.compute_session_bucket_digest(client, _SERVICE_ID, bkt, digest_version=1)
        d2 = session_settled_rollup.compute_session_bucket_digest(client, _SERVICE_ID, bkt, digest_version=2)
        assert d1.digest.startswith("sha256:")
        assert d2.digest.startswith("sha256-v2:")
        assert d2.source_rows == d1.source_rows == 4
        assert d2.distinct_keys == d1.distinct_keys == 4
        assert d2.source_requests == d1.source_requests == 7
        assert d2.batch_checksum == d1.batch_checksum
        assert d2.batch_count == d1.batch_count == 4
        assert d2.min_ms == d1.min_ms == -10
        assert d2.max_ms == d1.max_ms == 90
        assert d2.source_w_requests == pytest.approx(d1.source_w_requests)
        assert d2.batch_xor != d1.batch_xor

        # Duplicate row in same batch_id unmerged vs merged -> identical v2 digest.
        _insert_raw_visible_row(
            db,
            _SERVICE_ID,
            bkt,
            "r-v4",
            has_ip=1,
            client_ip="198.51.100.1",
            ja4="t13d",
            b_min_ms=-10,
            b_max_ms=50,
            b_reqs=2,
            w_b_reqs=4.5,
        )
        before_merge = session_settled_rollup.compute_session_bucket_digest(client, _SERVICE_ID, bkt)
        db.query(f"OPTIMIZE TABLE {SESSION_GAP_BUCKETS_TABLE} FINAL")
        after_merge = session_settled_rollup.compute_session_bucket_digest(client, _SERVICE_ID, bkt)
        assert after_merge == before_merge

        # Sensitivity: changing any single hashed column shifts v2 batch_xor.
        base_bkt = datetime(2026, 12, 26, 21, 0, tzinfo=UTC)
        _insert_raw_visible_row(
            db, _SERVICE_ID, base_bkt, "sens-a", has_ip=0, client_ip="::", ja4="a", b_min_ms=10, b_max_ms=20, b_reqs=1
        )
        base_d = session_settled_rollup.compute_session_bucket_digest(client, _SERVICE_ID, base_bkt)

        variants = [
            (
                "has_ip",
                {
                    "manifest_name": "sens-a",
                    "has_ip": 1,
                    "client_ip": "::",
                    "ja4": "a",
                    "b_min_ms": 10,
                    "b_max_ms": 20,
                    "b_reqs": 1,
                },
            ),
            (
                "client_ip",
                {
                    "manifest_name": "sens-a",
                    "has_ip": 0,
                    "client_ip": "198.51.100.2",
                    "ja4": "a",
                    "b_min_ms": 10,
                    "b_max_ms": 20,
                    "b_reqs": 1,
                },
            ),
            (
                "ja4",
                {
                    "manifest_name": "sens-a",
                    "has_ip": 0,
                    "client_ip": "::",
                    "ja4": "b",
                    "b_min_ms": 10,
                    "b_max_ms": 20,
                    "b_reqs": 1,
                },
            ),
            (
                "b_min_ms",
                {
                    "manifest_name": "sens-a",
                    "has_ip": 0,
                    "client_ip": "::",
                    "ja4": "a",
                    "b_min_ms": 9,
                    "b_max_ms": 20,
                    "b_reqs": 1,
                },
            ),
            (
                "b_max_ms",
                {
                    "manifest_name": "sens-a",
                    "has_ip": 0,
                    "client_ip": "::",
                    "ja4": "a",
                    "b_min_ms": 10,
                    "b_max_ms": 21,
                    "b_reqs": 1,
                },
            ),
            (
                "b_reqs",
                {
                    "manifest_name": "sens-a",
                    "has_ip": 0,
                    "client_ip": "::",
                    "ja4": "a",
                    "b_min_ms": 10,
                    "b_max_ms": 20,
                    "b_reqs": 2,
                },
            ),
            (
                "batch_id",
                {
                    "manifest_name": "sens-b",
                    "has_ip": 0,
                    "client_ip": "::",
                    "ja4": "a",
                    "b_min_ms": 10,
                    "b_max_ms": 20,
                    "b_reqs": 1,
                },
            ),
        ]
        for idx, (label, kwargs) in enumerate(variants):
            vb = base_bkt + timedelta(minutes=30 * (idx + 1))
            _insert_raw_visible_row(db, _SERVICE_ID, vb, **kwargs)
            vd = session_settled_rollup.compute_session_bucket_digest(client, _SERVICE_ID, vb)
            assert vd.batch_xor != base_d.batch_xor, label


def test_legacy_v1_marker_backward_compatible_on_compact_and_dry_run() -> None:
    now = datetime(2026, 12, 27, 4, 0, tzinfo=UTC)
    b1 = datetime(2026, 12, 26, 20, 0, tzinfo=UTC)
    with _isolated_chdb() as (db, _):
        _seed_batch(
            db,
            _SERVICE_ID,
            "legacy-1",
            [{"ts": b1 + timedelta(minutes=5), "client_ip": "198.51.100.1", "ja4": "j1"}],
        )
        _, client = _make_service(db)
        v1 = session_settled_rollup.compute_session_bucket_digest(client, _SERVICE_ID, b1, digest_version=1)
        assert v1.digest.startswith("sha256:")

        # Compact once normally, then insert a clean legacy v1 marker at a newer generation.
        comp = session_settled_rollup.compact_settled_session_bucket(client, _SERVICE_ID, b1, now=now)
        assert comp.status == "compacted" and comp.generation is not None
        legacy_gen = comp.generation + 10
        client.insert_rows(
            SESSION_GAP_BUCKETS_SETTLED_MARKER_TABLE,
            list(session_settled_rollup.SESSION_SETTLED_MARKER_COLUMNS),
            [
                (
                    _SERVICE_ID,
                    b1,
                    legacy_gen,
                    v1.source_rows,
                    v1.source_requests,
                    v1.batch_checksum,
                    v1.digest,
                    legacy_gen,
                    v1.source_w_requests,
                )
            ],
        )

        # Clean v1 marker stays clean without re-inserting into settled table.
        client.calls.clear()
        clean = session_settled_rollup.compact_settled_session_bucket(client, _SERVICE_ID, b1, now=now)
        assert clean.status == "clean"
        assert clean.generation == legacy_gen
        assert not any(f"INSERT INTO {SESSION_GAP_BUCKETS_SETTLED_TABLE}" in q for q in client.calls)

        # Dry-run backfill also treats clean v1 marker as settled, not stale.
        dry = session_settled_rollup.backfill_settled_sessions(client, _SERVICE_ID, days=1, apply=False, now=now)
        assert b1 in dry.settled
        assert b1 not in dry.stale

        # Unmarked drift against a v1 marker is still caught precisely by dry-run backfill.
        _insert_raw_visible_row(db, _SERVICE_ID, b1, "legacy-drift", client_ip="198.51.100.99", ja4="drift")
        dry_drifted = session_settled_rollup.backfill_settled_sessions(
            client, _SERVICE_ID, days=1, apply=False, now=now
        )
        assert b1 in dry_drifted.stale

        # Force compaction upgrades marker to sha256-v2:.
        upgraded = session_settled_rollup.compact_settled_session_bucket(client, _SERVICE_ID, b1, now=now, force=True)
        assert upgraded.status == "compacted"
        marker = session_settled_rollup.get_settled_session_marker(client, _SERVICE_ID, b1)
        assert marker is not None
        assert marker.source_digest.startswith("sha256-v2:")


def test_compact_uses_lightweight_after_check_and_aborts_on_races() -> None:
    now = datetime(2026, 12, 27, 4, 0, tzinfo=UTC)
    b_ok = datetime(2026, 12, 26, 20, 0, tzinfo=UTC)
    b_merge = datetime(2026, 12, 26, 20, 30, tzinfo=UTC)
    b_dirty = datetime(2026, 12, 26, 21, 0, tzinfo=UTC)
    b_pub = datetime(2026, 12, 26, 21, 30, tzinfo=UTC)
    b_del = datetime(2026, 12, 26, 22, 0, tzinfo=UTC)
    b_swap = datetime(2026, 12, 26, 22, 30, tzinfo=UTC)
    b_empty = datetime(2026, 12, 26, 23, 0, tzinfo=UTC)
    b_mixed = datetime(2026, 12, 26, 23, 30, tzinfo=UTC)

    with _isolated_chdb() as (db, _):
        _, client = _make_service(db)

        # 1. Happy path: full digest called once, lightweight batch-state check called once.
        _seed_batch(
            db, _SERVICE_ID, "ok-1", [{"ts": b_ok + timedelta(minutes=5), "client_ip": "198.51.100.1", "ja4": "j1"}]
        )
        client.calls.clear()
        res_ok = session_settled_rollup.compact_settled_session_bucket(client, _SERVICE_ID, b_ok, now=now)
        assert res_ok.status == "compacted"
        assert _count_full_digests(client.calls) == 1
        assert _count_batch_state_checks(client.calls) == 1
        m_ok = session_settled_rollup.get_settled_session_marker(client, _SERVICE_ID, b_ok)
        assert m_ok is not None and m_ok.source_digest.startswith("sha256-v2:")

        # 2. Background merge between before and after check -> still merge-invariant, only 1 full digest.
        _seed_batch(
            db,
            _SERVICE_ID,
            "m-agg",
            [{"ts": b_merge + timedelta(minutes=5), "client_ip": "198.51.100.2", "ja4": "jm"}],
            emit_session_rollup=False,
        )
        _insert_raw_visible_row(db, _SERVICE_ID, b_merge, "m-1", client_ip="198.51.100.2", ja4="jm", b_reqs=2)
        _insert_raw_visible_row(db, _SERVICE_ID, b_merge, "m-1", client_ip="198.51.100.2", ja4="jm", b_reqs=3)
        client.calls.clear()
        client.on_before_verify_read = lambda: db.query(f"OPTIMIZE TABLE {SESSION_GAP_BUCKETS_TABLE} FINAL")
        res_merge = session_settled_rollup.compact_settled_session_bucket(client, _SERVICE_ID, b_merge, now=now)
        assert res_merge.status == "compacted"
        assert _count_full_digests(client.calls) == 1
        assert _count_batch_state_checks(client.calls) == 1

        # 3. Concurrent dirty mark aborts immediately without running batch-state check or second full digest.
        _seed_batch(
            db,
            _SERVICE_ID,
            "dirty-1",
            [{"ts": b_dirty + timedelta(minutes=5), "client_ip": "198.51.100.3", "ja4": "jd"}],
        )
        client.calls.clear()
        client.on_before_verify_read = lambda: session_settled_rollup.mark_session_buckets_dirty(
            client, _SERVICE_ID, [b_dirty], now=now + timedelta(seconds=10)
        )
        res_dirty = session_settled_rollup.compact_settled_session_bucket(client, _SERVICE_ID, b_dirty, now=now)
        assert res_dirty.status == "aborted_race"
        assert _count_full_digests(client.calls) == 1
        assert _count_batch_state_checks(client.calls) == 0
        assert session_settled_rollup.get_settled_session_marker(client, _SERVICE_ID, b_dirty) is None

        # 4. Concurrent unmarked visible publish triggers fallback full digest and aborts.
        _seed_batch(
            db, _SERVICE_ID, "pub-1", [{"ts": b_pub + timedelta(minutes=5), "client_ip": "198.51.100.4", "ja4": "jp"}]
        )
        client.calls.clear()
        client.on_before_verify_read = lambda: _insert_raw_visible_row(
            db, _SERVICE_ID, b_pub, "pub-race", client_ip="198.51.100.44", ja4="jp2"
        )
        res_pub = session_settled_rollup.compact_settled_session_bucket(client, _SERVICE_ID, b_pub, now=now)
        assert res_pub.status == "aborted_race"
        assert _count_full_digests(client.calls) == 2
        assert _count_batch_state_checks(client.calls) == 1
        assert session_settled_rollup.get_settled_session_marker(client, _SERVICE_ID, b_pub) is None

        # 5. Concurrent unmarked visible delete triggers fallback full digest and aborts.
        _seed_batch(
            db, _SERVICE_ID, "del-1", [{"ts": b_del + timedelta(minutes=5), "client_ip": "198.51.100.5", "ja4": "jx"}]
        )
        bid_del2 = _insert_raw_visible_row(db, _SERVICE_ID, b_del, "del-2", client_ip="198.51.100.55", ja4="jx2")
        client.calls.clear()
        client.on_before_verify_read = lambda: db.query(
            f"ALTER TABLE {SESSION_GAP_BUCKETS_TABLE} DELETE WHERE batch_id = toUUID('{bid_del2}') SETTINGS mutations_sync = 1"
        )
        res_del = session_settled_rollup.compact_settled_session_bucket(client, _SERVICE_ID, b_del, now=now)
        assert res_del.status == "aborted_race"
        assert _count_full_digests(client.calls) == 2
        assert _count_batch_state_checks(client.calls) == 1
        assert session_settled_rollup.get_settled_session_marker(client, _SERVICE_ID, b_del) is None

        # 6. Concurrent unmarked batch swap with identical counts/timestamps/requests caught by batch_checksum.
        ts_ms = int((b_swap + timedelta(minutes=5)).timestamp() * 1000)
        bid_swap_a = _insert_raw_visible_row(
            db,
            _SERVICE_ID,
            b_swap,
            "swap-a",
            client_ip="198.51.100.6",
            ja4="js",
            b_min_ms=ts_ms,
            b_max_ms=ts_ms,
            b_reqs=1,
        )
        _seed_batch(
            db,
            _SERVICE_ID,
            "swap-agg",
            [{"ts": b_swap + timedelta(minutes=5), "client_ip": "198.51.100.6", "ja4": "js"}],
            emit_session_rollup=False,
        )

        def _swap_batches() -> None:
            db.query(
                f"ALTER TABLE {SESSION_GAP_BUCKETS_TABLE} DELETE WHERE batch_id = toUUID('{bid_swap_a}') SETTINGS mutations_sync = 1"
            )
            _insert_raw_visible_row(
                db,
                _SERVICE_ID,
                b_swap,
                "swap-b",
                client_ip="198.51.100.6",
                ja4="js",
                b_min_ms=ts_ms,
                b_max_ms=ts_ms,
                b_reqs=1,
            )

        client.calls.clear()
        client.on_before_verify_read = _swap_batches
        res_swap = session_settled_rollup.compact_settled_session_bucket(client, _SERVICE_ID, b_swap, now=now)
        assert res_swap.status == "aborted_race"
        assert _count_full_digests(client.calls) == 2
        assert _count_batch_state_checks(client.calls) == 1
        assert session_settled_rollup.get_settled_session_marker(client, _SERVICE_ID, b_swap) is None

        # 7. Empty bucket still guards against concurrent unmarked visible publish.
        client.calls.clear()
        orig_execute = client.execute

        def _inject_empty_race(
            sql: str, params: dict[str, Any] | None = None, *, settings: dict[str, str] | None = None
        ) -> list[dict[str, Any]]:
            out = orig_execute(sql, params, settings=settings)
            if "groupBitXor" in sql and _count_full_digests(client.calls) == 1:
                _insert_raw_visible_row(db, _SERVICE_ID, b_empty, "empty-race", client_ip="198.51.100.7", ja4="je")
            return out

        client.execute = _inject_empty_race  # type: ignore[method-assign]
        res_empty = session_settled_rollup.compact_settled_session_bucket(client, _SERVICE_ID, b_empty, now=now)
        client.execute = orig_execute  # type: ignore[method-assign]
        assert res_empty.status == "aborted_race"
        assert _count_full_digests(client.calls) == 2
        assert _count_batch_state_checks(client.calls) == 1
        assert session_settled_rollup.get_settled_session_marker(client, _SERVICE_ID, b_empty) is None

        # 8. Mixed w_b_reqs within one batch (benign per-key vs per-batch difference) falls back cleanly and commits.
        _seed_batch(
            db,
            _SERVICE_ID,
            "mix-agg",
            [{"ts": b_mixed + timedelta(minutes=5), "client_ip": "198.51.100.8", "ja4": "m1"}],
            emit_session_rollup=False,
        )
        _seed_batch(
            db,
            _SERVICE_ID,
            "mix-agg2",
            [{"ts": b_mixed + timedelta(minutes=6), "client_ip": "198.51.100.9", "ja4": "m2"}],
            emit_session_rollup=False,
        )
        _insert_raw_visible_row(
            db, _SERVICE_ID, b_mixed, "mix-one", client_ip="198.51.100.8", ja4="m1", b_reqs=1, w_b_reqs=2.5
        )
        _insert_raw_visible_row(
            db, _SERVICE_ID, b_mixed, "mix-one", client_ip="198.51.100.9", ja4="m2", b_reqs=1, w_b_reqs=0.0
        )
        client.calls.clear()
        res_mixed = session_settled_rollup.compact_settled_session_bucket(client, _SERVICE_ID, b_mixed, now=now)
        assert res_mixed.status == "compacted"
        assert _count_full_digests(client.calls) == 2
        assert _count_batch_state_checks(client.calls) == 1
        m_mixed = session_settled_rollup.get_settled_session_marker(client, _SERVICE_ID, b_mixed)
        assert m_mixed is not None and m_mixed.source_w_requests == pytest.approx(3.5)


def test_compute_prev_continued_sessions_uses_full_sorting_merge_and_chdb_parity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    assert session_settled_rollup._ROLLUP_QUERY_SETTINGS["join_algorithm"] == "full_sorting_merge"

    prev_b = datetime(2026, 12, 26, 20, 0, tzinfo=UTC)
    cur_b = prev_b + timedelta(minutes=30)
    prev_ms = int(prev_b.timestamp() * 1000)
    cur_ms = int(cur_b.timestamp() * 1000)
    seen_settings: list[dict[str, str] | None] = []

    class _CaptureSettingsClient:
        def execute(
            self, sql: str, params: dict[str, Any] | None = None, settings: dict[str, str] | None = None
        ) -> list[dict[str, Any]]:
            seen_settings.append(settings)
            return [{"cont": 2}]

        def insert_rows(self, *_a: Any, **_kw: Any) -> None:
            return None

    monkeypatch.setenv("CLICKHOUSE_ROLLUP_MAX_THREADS", "1")
    assert (
        session_settled_rollup._compute_prev_continued_sessions(
            _CaptureSettingsClient(), _SERVICE_ID, prev_b, 1, cur_b, 2
        )
        == 2
    )
    assert seen_settings == [
        {
            "max_execution_time": "120",
            "max_threads": "1",
            "max_bytes_before_external_group_by": "134217728",
            "join_algorithm": "full_sorting_merge",
        }
    ]

    with _isolated_chdb() as (db, _):
        db.query(
            f"INSERT INTO {SESSION_GAP_BUCKETS_SETTLED_TABLE} "
            "(service_id, gap_bucket, has_ip, client_ip, ja4, generation, b_min_ms, b_max_ms, b_reqs, w_b_reqs) VALUES "
            f"('{_SERVICE_ID}', toDateTime({int(prev_b.timestamp())}, 'UTC'), 0, toIPv6('::'), '', 10, {prev_ms}, {prev_ms + 1_750_000}, 1, 1.0), "
            f"('{_SERVICE_ID}', toDateTime({int(prev_b.timestamp())}, 'UTC'), 0, toIPv6('::'), 'j-noip', 10, {prev_ms}, {prev_ms + 1_750_000}, 1, 1.0), "
            f"('{_SERVICE_ID}', toDateTime({int(prev_b.timestamp())}, 'UTC'), 1, toIPv6('::ffff:198.51.100.1'), '', 10, {prev_ms}, {prev_ms + 1_799_000}, 2, 2.0), "
            f"('{_SERVICE_ID}', toDateTime({int(prev_b.timestamp())}, 'UTC'), 1, toIPv6('2001:db8::1'), 't13d', 10, {prev_ms}, {prev_ms}, 1, 1.0), "
            f"('{_SERVICE_ID}', toDateTime({int(prev_b.timestamp())}, 'UTC'), 1, toIPv6('2001:db8::2'), 't13d', 10, {prev_ms}, {prev_ms + 1_799_000}, 1, 1.0), "
            f"('{_SERVICE_ID}', toDateTime({int(cur_b.timestamp())}, 'UTC'), 0, toIPv6('::'), '', 20, {cur_ms + 100_000}, {cur_ms + 100_000}, 1, 1.0), "
            f"('{_SERVICE_ID}', toDateTime({int(cur_b.timestamp())}, 'UTC'), 0, toIPv6('::'), 'j-noip', 20, {cur_ms + 1_800_000}, {cur_ms + 1_800_000}, 1, 1.0), "
            f"('{_SERVICE_ID}', toDateTime({int(cur_b.timestamp())}, 'UTC'), 1, toIPv6('::ffff:198.51.100.1'), '', 20, {cur_ms + 1_799_000}, {cur_ms + 1_799_000}, 1, 1.0), "
            f"('{_SERVICE_ID}', toDateTime({int(cur_b.timestamp())}, 'UTC'), 1, toIPv6('2001:db8::1'), 't13d', 20, {cur_ms + 1_000}, {cur_ms + 1_000}, 1, 1.0), "
            f"('{_SERVICE_ID}', toDateTime({int(cur_b.timestamp())}, 'UTC'), 1, toIPv6('2001:db8::2'), 't13d', 20, {cur_ms + 1_799_000}, {cur_ms + 1_799_000}, 1, 1.0)"
        )
        db.query(f"OPTIMIZE TABLE {SESSION_GAP_BUCKETS_SETTLED_TABLE} FINAL")

        captured_sql: list[str] = []

        def _make_settings_client(extra_settings: dict[str, str]):
            class _DirectChdb:
                def execute(
                    self, sql: str, params: dict[str, Any] | None = None, settings: dict[str, str] | None = None
                ) -> list[dict[str, Any]]:
                    captured_sql.append(sql)
                    merged = {**(settings or {}), **extra_settings}
                    settings_sql = ", ".join(f"{k}='{v}'" if not v.isdigit() else f"{k}={v}" for k, v in merged.items())
                    bound = _bind_params(sql, params)
                    raw = db.query(f"{bound} SETTINGS {settings_sql}", "JSONEachRow").bytes().decode("utf-8").strip()
                    return [json.loads(line) for line in raw.splitlines() if line]

                def insert_rows(self, *_a: Any, **_kw: Any) -> None:
                    return None

            return _DirectChdb()

        expected = 3
        for alg in ("hash", "full_sorting_merge", "grace_hash", "partial_merge"):
            for az in (0, 1):
                for nulls in (0, 1):
                    got = session_settled_rollup._compute_prev_continued_sessions(
                        _make_settings_client(
                            {"join_algorithm": alg, "enable_analyzer": str(az), "join_use_nulls": str(nulls)}
                        ),
                        _SERVICE_ID,
                        prev_b,
                        10,
                        cur_b,
                        20,
                    )
                    assert got == expected, f"mismatch for alg={alg} az={az} nulls={nulls}: {got} != {expected}"

        plan_sql = _bind_params(
            f"EXPLAIN actions=1 {captured_sql[0]} SETTINGS max_threads=1, join_algorithm='full_sorting_merge'",
            {"service_id": _SERVICE_ID, "prev_b": prev_b, "prev_gen": 10, "cur_b": cur_b, "cur_gen": 20},
        )
        plan = db.query(plan_sql, "TSV").bytes().decode("utf-8")
        assert "FullSortingMergeJoin" in plan
        assert "Read type: InOrder" in plan

        db.query(
            "CREATE TABLE null_client_ip_settled ("
            "service_id LowCardinality(String), gap_bucket DateTime('UTC'), generation UInt64, "
            "has_ip UInt8, client_ip Nullable(IPv6), ja4 LowCardinality(String), b_min_ms Int64, b_max_ms Int64"
            ") ENGINE = MergeTree ORDER BY (service_id, gap_bucket, generation, has_ip, client_ip, ja4) "
            "SETTINGS allow_nullable_key = 1"
        )
        db.query(
            "INSERT INTO null_client_ip_settled VALUES "
            f"('{_SERVICE_ID}', toDateTime({int(prev_b.timestamp())}, 'UTC'), 10, 0, NULL, '', {prev_ms}, {prev_ms + 1_750_000}), "
            f"('{_SERVICE_ID}', toDateTime({int(prev_b.timestamp())}, 'UTC'), 10, 1, toIPv6('::ffff:1.2.3.4'), '', {prev_ms}, {prev_ms + 1_750_000}), "
            f"('{_SERVICE_ID}', toDateTime({int(cur_b.timestamp())}, 'UTC'), 20, 0, NULL, '', {cur_ms + 100_000}, {cur_ms + 100_000}), "
            f"('{_SERVICE_ID}', toDateTime({int(cur_b.timestamp())}, 'UTC'), 20, 1, toIPv6('::ffff:1.2.3.4'), '', {cur_ms + 100_000}, {cur_ms + 100_000})"
        )
        null_sql = _bind_params(
            captured_sql[0].replace(SESSION_GAP_BUCKETS_SETTLED_TABLE, "null_client_ip_settled"),
            {"service_id": _SERVICE_ID, "prev_b": prev_b, "prev_gen": 10, "cur_b": cur_b, "cur_gen": 20},
        )
        for alg in ("hash", "full_sorting_merge", "grace_hash", "partial_merge"):
            for az in (0, 1):
                for nulls in (0, 1):
                    out = (
                        db.query(
                            f"{null_sql} SETTINGS max_threads=1, join_algorithm='{alg}', "
                            f"enable_analyzer={az}, join_use_nulls={nulls}",
                            "TSV",
                        )
                        .bytes()
                        .decode("utf-8")
                        .strip()
                    )
                    assert int(out) == 1, f"nullable mismatch for alg={alg} az={az} nulls={nulls}: {out}"
