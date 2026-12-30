"""Tests for R14 CMCD scattered empty-gap handling and batch-free split session hourly rollups."""

from __future__ import annotations

import logging
import re
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest

from backend.core.clickhouse.constants import (
    CLICKHOUSE_HIGH_SCALE_COLUMNS,
    CMCD_SESSION_MINUTE_TABLE,
    ClickHouseError,
)
from backend.high_scale import cmcd as hs_cmcd
from backend.high_scale import cmcd_rollup as hs_cmcd_rollup
from backend.high_scale import cmcd_session_hourly_rollup as csh
from backend.high_scale.archive.clickhouse_batch import prepare_schema_sql
from backend.models.analytics import CmcdAggregatesResponse, CmcdRequest
from backend.repositories.utils.response_cache import invalidate_service_cache
from backend.utils.bounded_cache import CacheRegistry
from tests.high_scale._ch_test_helpers import make_ch_test_service
from tests.high_scale.test_cmcd_rollup import (
    _ALL_SECTIONS,
    _SERVICE_ID,
    _assert_close_or_eq,
    _blake2b_64_be,
    _ChdbClient,
    _cmcd_wire,
    _ingest_batch,
    _insert_publication,
    _insert_request_agg_minutes,
    _isolated_chdb,
)

pytestmark = pytest.mark.no_postgres

SQL_ROOT = Path(__file__).resolve().parents[2] / "backend" / "high_scale" / "sql"
_SPLIT_TABLES = (
    csh.CMCD_SESSION_CORE_MINUTE_V1_TABLE,
    csh.CMCD_SESSION_HOURLY_COUNTRY_V1_TABLE,
    csh.CMCD_SESSION_HOURLY_ASN_V1_TABLE,
    csh.CMCD_SESSION_HOURLY_V1_MARKER_TABLE,
    csh.CMCD_SESSION_HOURLY_V1_DIRTY_TABLE,
)


class _WritableChdbClient(_ChdbClient):
    def insert_rows(self, table: str, columns: list[str], rows: list[tuple[Any, ...]]) -> int:
        if not rows:
            return 0
        vals: list[str] = []
        for row in rows:
            parts: list[str] = []
            for item in row:
                if isinstance(item, datetime):
                    utc = item.astimezone(UTC) if item.tzinfo is not None else item.replace(tzinfo=UTC)
                    parts.append(f"toDateTime64('{utc.strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]}', 3, 'UTC')")
                elif isinstance(item, str):
                    esc = item.replace("\\", "\\\\").replace("'", "\\'")
                    parts.append(f"'{esc}'")
                elif isinstance(item, bool):
                    parts.append("1" if item else "0")
                elif item is None:
                    parts.append("NULL")
                else:
                    parts.append(str(item))
            vals.append(f"({', '.join(parts)})")
        sql = f"INSERT INTO {table} ({', '.join(columns)}) VALUES {', '.join(vals)}"
        self.calls.append((sql, {}))
        self._db.query(sql)
        return len(rows)


def _clear_cmcd_caches(service_id: str = _SERVICE_ID) -> None:
    hs_cmcd._memo.cache.clear()
    invalidate_service_cache(service_id)


def _assert_response_parity(
    got: dict[str, Any],
    exp: dict[str, Any],
    *,
    check_country_mtp: bool = True,
) -> None:
    CmcdAggregatesResponse.model_validate(got)
    for key in (
        "sessions_ts",
        "bitrate_ts",
        "startup_ts",
        "session_duration_dist",
        "top_content",
        "rebuffer_by_asn",
        "object_type_dist",
        "streaming_format_dist",
        "bitrate_ladder",
        "stream_type_dist",
    ):
        assert got[key] == exp[key], f"mismatch in {key}: got={got[key]} exp={exp[key]}"
    for key in (
        "active_sessions",
        "rebuffer_rate",
        "avg_bitrate",
        "avg_buffer_length",
        "peak_viewers",
        "avg_session_duration",
    ):
        assert got["overview"][key] == exp["overview"][key], f"mismatch in overview.{key}"
    _assert_close_or_eq(got["overview"]["median_throughput"], exp["overview"]["median_throughput"])
    assert len(got["rebuffer_by_country"]) == len(exp["rebuffer_by_country"])
    for g_row, e_row in zip(got["rebuffer_by_country"], exp["rebuffer_by_country"], strict=True):
        assert g_row["country"] == e_row["country"]
        assert g_row["rebuffer_rate"] == e_row["rebuffer_rate"]
        assert g_row["session_count"] == e_row["session_count"]
        if check_country_mtp:
            _assert_close_or_eq(g_row["median_throughput"], e_row["median_throughput"])
    for key in ("buffer_health_ts", "throughput_ts"):
        assert len(got[key]) == len(exp[key]), f"len mismatch in {key}"
        for g_b, e_b in zip(got[key], exp[key], strict=True):
            assert g_b["bucket"] == e_b["bucket"]
            for field, val in e_b.items():
                if field == "bucket":
                    continue
                _assert_close_or_eq(g_b[field], val)


def _insert_legacy_v1_session_row(
    db: Any,
    service_id: str,
    bucket_start: datetime,
    batch_id: str,
    *,
    sid: str,
    cid: str,
    country: str,
    asn: int,
    sf: str,
    st: str,
    events: int,
    bs_true: int,
    br_sum_v: float,
    br_cnt_v: int,
    bl_sum_v: float,
    bl_cnt_v: int,
    mtp_slot: int,
    mtp_cnt: int,
    semantic_version: int = 1,
) -> None:
    ts_s = bucket_start.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S")
    ms = int(bucket_start.timestamp() * 1000)
    db.query(
        "INSERT INTO cmcd_session_minute "
        "(service_id, bucket_start, sid_h, cid, country, asn, sf, st, semantic_version, batch_id, publication_state, "
        "first_ts_ms, last_ts_ms, events, bs_true_cnt, ladder_mask, "
        "br_sum_v, br_cnt_v, br_sum_all, br_cnt_all, bl_sum_v, bl_cnt_v, bl_sum_all, bl_cnt_all, "
        "mtp_hist_v, mtp_hist_all) VALUES "
        f"('{service_id}', toDateTime('{ts_s}', 'UTC'), {_blake2b_64_be(sid)}, '{cid}', '{country}', {asn}, '{sf}', '{st}', "
        f"{semantic_version}, '{batch_id}', 'visible', {ms}, {ms + 5000}, {events}, {bs_true}, 2, "
        f"{br_sum_v}, {br_cnt_v}, {br_sum_v}, {br_cnt_v}, {bl_sum_v}, {bl_cnt_v}, {bl_sum_v}, {bl_cnt_v}, "
        f"map(toUInt16({mtp_slot}), toUInt64({mtp_cnt})), map(toUInt16({mtp_slot}), toUInt64({mtp_cnt})))"
    )


def test_cmcd_session_hourly_schema_ddl_and_column_allowlist() -> None:
    raw = (SQL_ROOT / "cmcd_rollup_schema.sql").read_text("utf-8")
    standalone = prepare_schema_sql(raw, replicated=False)
    for table in _SPLIT_TABLES:
        assert f"CREATE TABLE IF NOT EXISTS {table}" in raw
        assert f"CREATE TABLE IF NOT EXISTS {table}" in standalone
    assert (
        "ReplicatedReplacingMergeTree(generation)\n('/clickhouse/tables/{shard}/cmcd_session_hourly_v1_marker'" in raw
    )
    assert "ReplicatedReplacingMergeTree(dirty_at)\n('/clickhouse/tables/{shard}/cmcd_session_hourly_v1_dirty'" in raw
    assert "ReplacingMergeTree(generation)" in standalone
    assert "ReplacingMergeTree(dirty_at)" in standalone

    required_cols = {
        "service_id",
        "bucket_start",
        "generation",
        "sid_h",
        "cid",
        "country",
        "asn",
        "sf",
        "st",
        "first_ts_ms",
        "last_ts_ms",
        "events",
        "bs_true_cnt",
        "ladder_mask",
        "br_sum_v",
        "br_cnt_v",
        "br_sum_all",
        "br_cnt_all",
        "bl_sum_v",
        "bl_cnt_v",
        "bl_sum_all",
        "bl_cnt_all",
        "mtp_hist_v",
        "mtp_hist_all",
        "source_digest",
        "source_rows",
        "source_requests",
        "source_w_requests",
        "built_at",
        "dirty_at",
    }
    assert required_cols <= CLICKHOUSE_HIGH_SCALE_COLUMNS


def test_cache_registered_and_invalidated_by_service_and_timeout_reraised() -> None:
    assert "high_scale.cmcd_rollup._session_hourly_plan_cache" in CacheRegistry.names()
    hs_cmcd_rollup._session_hourly_plan_cache[(_SERVICE_ID, "tok", "a", "b")] = hs_cmcd_rollup._CmcdSessionHourlyPlan(
        clean_pairs=((1700002800, 1),),
        minute_spans=(),
    )
    hs_cmcd_rollup._session_hourly_plan_cache[("other-svc", "tok", "a", "b")] = hs_cmcd_rollup._CmcdSessionHourlyPlan(
        clean_pairs=((1700002800, 1),),
        minute_spans=(),
    )
    invalidate_service_cache(_SERVICE_ID)
    assert hs_cmcd_rollup._session_hourly_plan_cache.get((_SERVICE_ID, "tok", "a", "b")) is None
    assert hs_cmcd_rollup._session_hourly_plan_cache.get(("other-svc", "tok", "a", "b")) is not None
    hs_cmcd_rollup._session_hourly_plan_cache.clear()

    base = datetime(2026, 12, 27, 10, 0, tzinfo=UTC)
    end = base + timedelta(hours=2)

    class _TimeoutClient:
        def __init__(self, exc: Exception) -> None:
            self._exc = exc

        def execute(self, _sql: str, _params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            raise self._exc

    with pytest.raises(ClickHouseError):
        hs_cmcd_rollup._resolve_cmcd_session_hourly_plan(
            _TimeoutClient(ClickHouseError("timeout", query_id="q1", ch_code=159)),
            _SERVICE_ID,
            base,
            end,
        )
    with pytest.raises(ClickHouseError):
        hs_cmcd_rollup._resolve_cmcd_session_hourly_plan(
            _TimeoutClient(ClickHouseError("timeout", query_id="q2")),
            _SERVICE_ID,
            base,
            end,
        )


def test_builder_lifecycle_mixed_versions_dirty_unsupported_and_cli(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, capsys: pytest.CaptureFixture[str]
) -> None:
    h0 = datetime(2026, 12, 27, 10, 0, tzinfo=UTC)
    h1 = h0 + timedelta(hours=1)
    h2 = h0 + timedelta(hours=2)
    now = h2 + timedelta(hours=2)
    wires_h0 = [
        _cmcd_wire(
            h0 + timedelta(minutes=5, seconds=10),
            sid="s-mix",
            cid="c1",
            country="US",
            asn=13335,
            sf="h",
            st="v",
            br="2000",
            bl="1000",
            mtp="4000",
            bs="false",
        ),
        _cmcd_wire(
            h0 + timedelta(minutes=5, seconds=40),
            sid="s-mix",
            cid="c2",
            country="",
            asn=0,
            sf="d",
            st="l",
            br="4000",
            bl="3000",
            mtp="8000",
            bs="true",
        ),
    ]
    wires_h1_pending = [
        _cmcd_wire(
            h1 + timedelta(minutes=10),
            sid="s-pend",
            cid="c3",
            country="DE",
            asn=3320,
            br="3000",
            bl="2000",
            mtp="5000",
        )
    ]
    with _isolated_chdb() as (db, _):
        _ingest_batch(db, tmp_path, _SERVICE_ID, "r14-h0-v2", wires_h0)
        legacy_bid = "00000000-0000-0000-0000-0000000000a1"
        _insert_legacy_v1_session_row(
            db,
            _SERVICE_ID,
            h0 + timedelta(minutes=5),
            legacy_bid,
            sid="s-mix",
            cid="c1",
            country="GB",
            asn=20940,
            sf="h",
            st="v",
            events=3,
            bs_true=0,
            br_sum_v=9000.0,
            br_cnt_v=3,
            bl_sum_v=6000.0,
            bl_cnt_v=3,
            mtp_slot=600,
            mtp_cnt=3,
            semantic_version=1,
        )
        _insert_publication(db, _SERVICE_ID, "cmcd_session_minute", legacy_bid, state="visible", rows=1)
        _ingest_batch(
            db,
            tmp_path,
            _SERVICE_ID,
            "r14-h1-pend",
            wires_h1_pending,
            pub_states={"cmcd_session_minute": "pending"},
        )
        bad_bid = "00000000-0000-0000-0000-0000000000b3"
        _insert_legacy_v1_session_row(
            db,
            _SERVICE_ID,
            h2 + timedelta(minutes=5),
            bad_bid,
            sid="s-bad",
            cid="c9",
            country="FR",
            asn=5555,
            sf="h",
            st="v",
            events=1,
            bs_true=0,
            br_sum_v=1000.0,
            br_cnt_v=1,
            bl_sum_v=1000.0,
            bl_cnt_v=1,
            mtp_slot=500,
            mtp_cnt=1,
            semantic_version=3,
        )
        _insert_publication(db, _SERVICE_ID, "cmcd_session_minute", bad_bid, state="visible", rows=1)

        client = _WritableChdbClient(db)
        monkeypatch.setattr(csh, "_load_retired_batch_uuids", lambda *_a, **_kw: frozenset())

        dry = csh.backfill_cmcd_session_hours(client, _SERVICE_ID, days=2, apply=False, now=now)
        assert dry.stale == [h0]
        assert dry.open_or_unpublished == [h1]
        assert dry.unsupported == [h2]

        applied = csh.backfill_cmcd_session_hours(client, _SERVICE_ID, days=2, apply=True, now=now)
        assert applied.rebuilt == [h0]
        assert applied.open_or_unpublished == [h1]
        assert applied.unsupported == [h2]
        assert not applied.aborted

        clean = csh.build_cmcd_session_hour(client, _SERVICE_ID, h0, now=now)
        assert clean.status == "clean"
        assert clean.generation is not None

        # Filtered country/asn tables drop empty country and asn=0 rows while core keeps both.
        core_rows = client.execute(
            f"SELECT cid, sf, st FROM {csh.CMCD_SESSION_CORE_MINUTE_V1_TABLE} ORDER BY cid, sf, st"
        )
        assert {(r["cid"], r["sf"], r["st"]) for r in core_rows} == {("c1", "h", "v"), ("c2", "d", "l")}
        country_rows = client.execute(
            f"SELECT country FROM {csh.CMCD_SESSION_HOURLY_COUNTRY_V1_TABLE} ORDER BY country"
        )
        assert [r["country"] for r in country_rows] == ["GB", "US"]
        asn_rows = client.execute(f"SELECT asn FROM {csh.CMCD_SESSION_HOURLY_ASN_V1_TABLE} ORDER BY asn")
        assert [int(r["asn"]) for r in asn_rows] == [13335, 20940]

        # mark_cmcd_session_batch_hours_dirty marks the hour dirty and rebuild increments generation + cleans stale gen.
        assert csh.mark_cmcd_session_batch_hours_dirty(client, "other_table", legacy_bid, now=now) == []
        marked = csh.mark_cmcd_session_batch_hours_dirty(
            client, CMCD_SESSION_MINUTE_TABLE, legacy_bid, now=now + timedelta(seconds=5)
        )
        assert marked == [(_SERVICE_ID, h0)]
        dirty_report = csh.backfill_cmcd_session_hours(
            client, _SERVICE_ID, days=2, apply=False, now=now + timedelta(seconds=5)
        )
        assert dirty_report.dirty == [h0]

        client.calls.clear()
        rebuilt = csh.build_cmcd_session_hour(client, _SERVICE_ID, h0, now=now + timedelta(seconds=10))
        assert rebuilt.status == "rebuilt"
        assert rebuilt.generation is not None and rebuilt.generation > (clean.generation or 0)
        delete_sqls = [sql for sql, _ in client.calls if sql.startswith("ALTER TABLE")]
        assert len(delete_sqls) == 3
        for tbl in (
            csh.CMCD_SESSION_CORE_MINUTE_V1_TABLE,
            csh.CMCD_SESSION_HOURLY_COUNTRY_V1_TABLE,
            csh.CMCD_SESSION_HOURLY_ASN_V1_TABLE,
        ):
            assert any(f"ALTER TABLE {tbl} DELETE" in s for s in delete_sqls)

        # CLI smoke test (dry-run).
        monkeypatch.setattr("backend.core.clickhouse.get_clickhouse_client", lambda: client)
        rc = csh.main(["--service-id", _SERVICE_ID, "--days", "1"])
        assert rc == 0
        out = capsys.readouterr().out
        assert "cmcd_session_hourly_rollup_v1 (dry-run)" in out


@pytest.mark.parametrize("enable_analyzer", [0, 1])
@pytest.mark.parametrize("bucket_seconds", [60, 300])
def test_sealed_split_tables_exact_parity_zero_session_minute_scan_and_fail_closed(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
    enable_analyzer: int,
    bucket_seconds: int,
) -> None:
    h0 = datetime(2026, 12, 27, 8, 0, tzinfo=UTC)
    h1 = h0 + timedelta(hours=1)
    h2 = h0 + timedelta(hours=2)
    h3 = h0 + timedelta(hours=3)
    wires_h0 = [
        _cmcd_wire(
            h0 + timedelta(minutes=2, seconds=5),
            sid="s-cross",
            cid="c-a",
            country="US",
            asn=13335,
            sf="h",
            st="v",
            br="2000",
            bl="1500",
            mtp="4000",
            bs="false",
        ),
        _cmcd_wire(
            h0 + timedelta(minutes=2, seconds=45),
            sid="s-cross",
            cid="c-b",
            country="GB",
            asn=20940,
            sf="d",
            st="l",
            br="6000",
            bl="3500",
            mtp="9000",
            bs="false",
        ),
    ]
    wires_h1 = [
        _cmcd_wire(
            h1 + timedelta(minutes=15, seconds=10),
            sid="s-cross",
            cid="c-a",
            country="US",
            asn=13335,
            sf="h",
            st="v",
            br="12000",
            bl="5000",
            mtp="12000",
            bs="true",
        ),
        _cmcd_wire(
            h1 + timedelta(minutes=40, seconds=20),
            sid="s-only-h1",
            cid="c-c",
            country="DE",
            asn=3320,
            sf="s",
            st="v",
            br="800",
            bl="900",
            mtp="3000",
            bs="false",
        ),
    ]
    with _isolated_chdb() as (db, _):
        db.query(f"SET enable_analyzer = {enable_analyzer}")
        _ingest_batch(db, tmp_path, _SERVICE_ID, "p-h0", wires_h0)
        _ingest_batch(db, tmp_path, _SERVICE_ID, "p-h1", wires_h1)
        client = _WritableChdbClient(db)
        monkeypatch.setattr(csh, "_load_retired_batch_uuids", lambda *_a, **_kw: frozenset())
        assert csh.build_cmcd_session_hour(client, _SERVICE_ID, h0, now=h3).status == "rebuilt"
        assert csh.build_cmcd_session_hour(client, _SERVICE_ID, h1, now=h3).status == "rebuilt"

        svc = make_ch_test_service(client, _SERVICE_ID, b"s" * 32)
        req = CmcdRequest(bucket_seconds=bucket_seconds, top_n=10)

        monkeypatch.setenv("HIGH_SCALE_CMCD_ROLLUP_READ", "0")
        raw_res = hs_cmcd.cmcd_aggregates(svc, req, h0.isoformat(), h2.isoformat(), _ALL_SECTIONS, False)

        monkeypatch.setenv("HIGH_SCALE_CMCD_ROLLUP_READ", "1")
        _clear_cmcd_caches()
        client.calls.clear()
        sealed_res = hs_cmcd.cmcd_aggregates(svc, req, h0.isoformat(), h2.isoformat(), _ALL_SECTIONS, False)
        sqls = [sql for sql, _ in client.calls]

        assert any(csh.CMCD_SESSION_CORE_MINUTE_V1_TABLE in s for s in sqls)
        assert any(csh.CMCD_SESSION_HOURLY_COUNTRY_V1_TABLE in s for s in sqls)
        assert any(csh.CMCD_SESSION_HOURLY_ASN_V1_TABLE in s for s in sqls)
        assert not any(CMCD_SESSION_MINUTE_TABLE in s for s in sqls)
        assert not any("content_and_asn" in s for s in sqls)
        assert any("cmcd_rollup:top_content" in s for s in sqls)
        assert any("cmcd_rollup:rebuffer_by_asn" in s for s in sqls)
        _assert_response_parity(sealed_res, raw_res)

        # Rolling deploy fail-closed: dropping the new tables falls back cleanly to cmcd_session_minute.
        for tbl in _SPLIT_TABLES:
            db.query(f"DROP TABLE IF EXISTS {tbl}")
        _clear_cmcd_caches()
        client.calls.clear()
        fallback_res = hs_cmcd.cmcd_aggregates(svc, req, h0.isoformat(), h2.isoformat(), _ALL_SECTIONS, False)
        assert any(CMCD_SESSION_MINUTE_TABLE in sql for sql, _ in client.calls)
        _assert_response_parity(fallback_res, raw_res)


@pytest.mark.parametrize("enable_analyzer", [0, 1])
def test_mixed_sealed_dirty_open_and_subminute_edge_stitch_parity(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, enable_analyzer: int
) -> None:
    h0 = datetime(2026, 12, 27, 12, 0, tzinfo=UTC)
    h1 = h0 + timedelta(hours=1)
    h2 = h0 + timedelta(hours=2)
    h3 = h0 + timedelta(hours=3)
    h4 = h0 + timedelta(hours=4)
    start = h0 + timedelta(seconds=20)
    end = h3 + timedelta(minutes=2, seconds=40)
    wires = [
        # Leading sub-minute edge (h0).
        _cmcd_wire(
            h0 + timedelta(seconds=35),
            sid="s-edge",
            cid="c1",
            country="US",
            asn=13335,
            sf="h",
            st="v",
            br="2000",
            bl="1000",
            mtp="4000",
            bs="false",
        ),
        # Unsealed partial hour h0 interior.
        _cmcd_wire(
            h0 + timedelta(minutes=10),
            sid="s-edge",
            cid="c1",
            country="US",
            asn=13335,
            sf="h",
            st="v",
            br="3000",
            bl="1500",
            mtp="5000",
            bs="false",
        ),
        # Sealed hour h1.
        _cmcd_wire(
            h1 + timedelta(minutes=10),
            sid="s-edge",
            cid="c1",
            country="US",
            asn=13335,
            sf="h",
            st="v",
            br="4000",
            bl="2000",
            mtp="6000",
            bs="true",
        ),
        # Dirty hour h2.
        _cmcd_wire(
            h2 + timedelta(minutes=20),
            sid="s-edge",
            cid="c2",
            country="GB",
            asn=20940,
            sf="d",
            st="l",
            br="6000",
            bl="3000",
            mtp="10000",
            bs="false",
        ),
        # Open/unsealed hour h3 interior + trailing sub-minute edge.
        _cmcd_wire(
            h3 + timedelta(minutes=1, seconds=10),
            sid="s-open",
            cid="c3",
            country="DE",
            asn=3320,
            sf="s",
            st="v",
            br="3000",
            bl="2500",
            mtp="7000",
            bs="false",
        ),
        _cmcd_wire(
            h3 + timedelta(minutes=2, seconds=25),
            sid="s-edge",
            cid="c1",
            country="US",
            asn=13335,
            sf="h",
            st="v",
            br="8000",
            bl="4000",
            mtp="12000",
            bs="false",
        ),
    ]
    with _isolated_chdb() as (db, _):
        db.query(f"SET enable_analyzer = {enable_analyzer}")
        _ingest_batch(db, tmp_path, _SERVICE_ID, "mix-vis", wires)
        pending = [
            _cmcd_wire(
                h0 + timedelta(seconds=30),
                sid="s-pend",
                cid="c-pend",
                country="FR",
                asn=5555,
                br="9999",
                bl="9999",
                mtp="15000",
                bs="true",
            )
        ]
        _ingest_batch(
            db,
            tmp_path,
            _SERVICE_ID,
            "mix-pend",
            pending,
            pub_states={d: "pending" for d in ("cmcd", "cmcd_summary", "cmcd_dims", "cmcd_session_minute")},
        )
        client = _WritableChdbClient(db)
        monkeypatch.setattr(csh, "_load_retired_batch_uuids", lambda *_a, **_kw: frozenset())
        assert csh.build_cmcd_session_hour(client, _SERVICE_ID, h1, now=h4).status == "rebuilt"
        assert csh.build_cmcd_session_hour(client, _SERVICE_ID, h2, now=h4).status == "rebuilt"
        # Mark h2 dirty so h1 is sealed, h2 is dirty (minute table), h0/h3 are unsealed (minute table).
        csh.mark_cmcd_session_hours_dirty(client, _SERVICE_ID, [h2], now=h4 + timedelta(seconds=5))

        svc = make_ch_test_service(client, _SERVICE_ID, b"s" * 32)
        req = CmcdRequest(bucket_seconds=60, top_n=10)

        monkeypatch.setenv("HIGH_SCALE_CMCD_ROLLUP_READ", "0")
        raw_res = hs_cmcd.cmcd_aggregates(svc, req, start.isoformat(), end.isoformat(), _ALL_SECTIONS, False)

        monkeypatch.setenv("HIGH_SCALE_CMCD_ROLLUP_READ", "1")
        _clear_cmcd_caches()
        client.calls.clear()
        roll_res = hs_cmcd.cmcd_aggregates(svc, req, start.isoformat(), end.isoformat(), _ALL_SECTIONS, False)
        sqls = [sql for sql, _ in client.calls]
        assert any(csh.CMCD_SESSION_CORE_MINUTE_V1_TABLE in s for s in sqls)
        assert any(csh.CMCD_SESSION_HOURLY_COUNTRY_V1_TABLE in s for s in sqls)
        assert any(csh.CMCD_SESSION_HOURLY_ASN_V1_TABLE in s for s in sqls)
        assert any(CMCD_SESSION_MINUTE_TABLE in s for s in sqls)
        _assert_response_parity(roll_res, raw_res)
        assert all(r["content_id"] != "c-pend" for r in roll_res["top_content"])


def test_scattered_empty_gaps_and_partial_nonempty_gap_probe(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO, logger="backend.high_scale.cmcd_rollup")
    base = datetime(2026, 12, 27, 0, 0, tzinfo=UTC)
    end = base + timedelta(hours=2)
    # 21 disjoint empty uncovered minutes across 2h (> MAX_GAP_SPANS = 16).
    empty_minutes = {base + timedelta(minutes=i * 3 + 1): 10 for i in range(21)}
    covered = [
        _cmcd_wire(
            base + timedelta(minutes=2), sid="s1", cid="c1", country="US", asn=13335, br="2000", bl="1500", mtp="4000"
        ),
        _cmcd_wire(
            base + timedelta(minutes=90), sid="s2", cid="c2", country="GB", asn=20940, br="4000", bl="2500", mtp="7000"
        ),
    ]
    with _isolated_chdb() as (db, _):
        _ingest_batch(db, tmp_path, _SERVICE_ID, "sg-cov", covered)
        _insert_request_agg_minutes(db, _SERVICE_ID, empty_minutes)
        client = _WritableChdbClient(db)
        monkeypatch.setattr(csh, "_load_retired_batch_uuids", lambda *_a, **_kw: frozenset())
        assert csh.build_cmcd_session_hour(client, _SERVICE_ID, base, now=end + timedelta(hours=1)).status == "rebuilt"
        assert (
            csh.build_cmcd_session_hour(
                client, _SERVICE_ID, base + timedelta(hours=1), now=end + timedelta(hours=1)
            ).status
            == "rebuilt"
        )

        svc = make_ch_test_service(client, _SERVICE_ID, b"s" * 32)
        req = CmcdRequest(bucket_seconds=300, top_n=10)
        monkeypatch.setenv("HIGH_SCALE_CMCD_ROLLUP_READ", "0")
        raw_res = hs_cmcd.cmcd_aggregates(svc, req, base.isoformat(), end.isoformat(), _ALL_SECTIONS, False)

        monkeypatch.setenv("HIGH_SCALE_CMCD_ROLLUP_READ", "1")
        _clear_cmcd_caches()
        client.calls.clear()
        caplog.clear()
        roll_res = hs_cmcd.cmcd_aggregates(svc, req, base.isoformat(), end.isoformat(), _ALL_SECTIONS, False)
        probe_sqls = [sql for sql, _ in client.calls if "cmcd_rollup:gap_probe" in sql]
        assert len(probe_sqls) == 1
        assert "toStartOfMinute(event_timestamp) IN (" in probe_sqls[0]
        assert "reason=gap_empty_served_from_rollup" in caplog.text
        assert "reason=gap_limit_exceeded" not in caplog.text
        assert not any(CMCD_SESSION_MINUTE_TABLE in sql for sql, _ in client.calls)
        _assert_response_parity(roll_res, raw_res)

        # Add 1 genuinely non-empty uncovered minute: gap_probe narrows interior_uncovered_spans to just that 1 minute.
        non_empty_min = base + timedelta(minutes=1)
        _ingest_batch(
            db,
            tmp_path,
            _SERVICE_ID,
            "sg-one-gap",
            [
                _cmcd_wire(
                    non_empty_min + timedelta(seconds=10),
                    sid="s3",
                    cid="c3",
                    country="DE",
                    asn=3320,
                    br="6000",
                    bl="3500",
                    mtp="9000",
                )
            ],
            emit_domains=("cmcd",),
            emit_request_agg=True,
        )
        _clear_cmcd_caches()
        client.calls.clear()
        caplog.clear()
        stitched_res = hs_cmcd.cmcd_aggregates(svc, req, base.isoformat(), end.isoformat(), _ALL_SECTIONS, False)
        assert "reason=partial_gap_stitched" in caplog.text
        assert "reason=gap_limit_exceeded" not in caplog.text
        summary_gap_sqls = [sql for sql, _ in client.calls if "cmcd_rollup:gap_summary" in sql]
        assert len(summary_gap_sqls) == 1
        assert "00:01:00" in summary_gap_sqls[0]
        assert "00:04:00" not in summary_gap_sqls[0]
        monkeypatch.setenv("HIGH_SCALE_CMCD_ROLLUP_READ", "0")
        _clear_cmcd_caches()
        raw_res_2 = hs_cmcd.cmcd_aggregates(svc, req, base.isoformat(), end.isoformat(), _ALL_SECTIONS, False)
        _assert_response_parity(stitched_res, raw_res_2)


def test_gap_probe_chunks_above_64_minutes_and_caps_above_256(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO, logger="backend.high_scale.cmcd_rollup")
    base = datetime(2026, 12, 27, 0, 0, tzinfo=UTC)
    end = base + timedelta(hours=4)
    # 70 scattered empty minutes (> 64 chunk size, <= 256 cap).
    empty_minutes = {base + timedelta(minutes=i * 2 + 1): 5 for i in range(70)}
    covered = [
        _cmcd_wire(
            base + timedelta(minutes=2), sid="s1", cid="c1", country="US", asn=13335, br="2000", bl="1500", mtp="4000"
        ),
    ]
    with _isolated_chdb() as (db, _):
        _ingest_batch(db, tmp_path, _SERVICE_ID, "chunk-cov", covered)
        _insert_request_agg_minutes(db, _SERVICE_ID, empty_minutes)
        client = _WritableChdbClient(db)
        svc = make_ch_test_service(client, _SERVICE_ID, b"s" * 32)
        req = CmcdRequest(bucket_seconds=300, top_n=10)
        monkeypatch.setenv("HIGH_SCALE_CMCD_ROLLUP_READ", "1")
        _clear_cmcd_caches()
        client.calls.clear()
        caplog.clear()
        res = hs_cmcd.cmcd_aggregates(svc, req, base.isoformat(), end.isoformat(), _ALL_SECTIONS, False)
        probe_sqls = [sql for sql, _ in client.calls if "cmcd_rollup:gap_probe" in sql]
        assert len(probe_sqls) == 1
        assert "UNION ALL" in probe_sqls[0]
        assert "groupBitOr(presence_bits)" in probe_sqls[0]
        assert "groupUniqArrayArray(non_empty_minutes)" in probe_sqls[0]
        in_parts = probe_sqls[0].split("toStartOfMinute(event_timestamp) IN (")[1:]
        assert len(in_parts) == 2
        total_in_mins = 0
        for part in in_parts:
            in_body = part.split("))", 1)[0]
            count = len(re.findall(r"toDateTime\(", in_body))
            assert 1 <= count <= hs_cmcd_rollup.GAP_PROBE_CHUNK_MINUTES
            total_in_mins += count
        assert total_in_mins == 70
        assert "reason=gap_empty_served_from_rollup" in caplog.text
        assert res["overview"]["active_sessions"] == 1

    # >64 scattered minutes with non-empty hits in both chunks + sub-minute edges stays 1 query with exact parity.
    edge_base = datetime(2026, 12, 27, 0, 0, 30, tzinfo=UTC)
    edge_end = datetime(2026, 12, 27, 4, 0, 30, tzinfo=UTC)
    int_base = datetime(2026, 12, 27, 1, 0, tzinfo=UTC)
    edge_empty_minutes = {int_base + timedelta(minutes=i * 2 + 1): 3 for i in range(70)}
    mixed_events = [
        _cmcd_wire(
            edge_base + timedelta(seconds=5),
            sid="s-lead",
            cid="c-lead",
            country="US",
            asn=13335,
            br="1000",
            bl="500",
            mtp="2000",
        ),
        _cmcd_wire(
            int_base + timedelta(minutes=2),
            sid="s-cov",
            cid="c-cov",
            country="US",
            asn=13335,
            br="2000",
            bl="1500",
            mtp="4000",
        ),
        _cmcd_wire(
            int_base + timedelta(minutes=1, seconds=10),
            sid="s-c0",
            cid="c-0",
            country="CA",
            asn=15169,
            br="3000",
            bl="2500",
            mtp="6000",
            bs="true",
        ),
        _cmcd_wire(
            int_base + timedelta(minutes=135, seconds=10),
            sid="s-c1",
            cid="c-1",
            country="DE",
            asn=3320,
            br="4000",
            bl="3500",
            mtp="8000",
            su="true",
        ),
        _cmcd_wire(
            datetime(2026, 12, 27, 4, 0, 10, tzinfo=UTC),
            sid="s-trail",
            cid="c-trail",
            country="GB",
            asn=2856,
            br="5000",
            bl="4500",
            mtp="9000",
        ),
    ]
    with _isolated_chdb() as (db, _):
        _ingest_batch(db, tmp_path, _SERVICE_ID, "chunk-mixed", mixed_events)
        _insert_request_agg_minutes(db, _SERVICE_ID, edge_empty_minutes)
        client = _WritableChdbClient(db)
        svc = make_ch_test_service(client, _SERVICE_ID, b"s" * 32)
        req = CmcdRequest(bucket_seconds=300, top_n=10)
        monkeypatch.setenv("HIGH_SCALE_CMCD_ROLLUP_READ", "1")
        _clear_cmcd_caches()
        client.calls.clear()
        rollup_res = hs_cmcd.cmcd_aggregates(
            svc, req, edge_base.isoformat(), edge_end.isoformat(), _ALL_SECTIONS, False
        )
        probe_sqls = [sql for sql, _ in client.calls if "cmcd_rollup:gap_probe" in sql]
        assert len(probe_sqls) == 1
        assert probe_sqls[0].count("UNION ALL") == 2  # 2 whole-minute chunks + 1 sub-minute edge branch
        assert "gp_s_0" in probe_sqls[0] and "gp_s_1" in probe_sqls[0] and "gp_s_2" in probe_sqls[0]
        monkeypatch.setenv("HIGH_SCALE_CMCD_ROLLUP_READ", "0")
        _clear_cmcd_caches()
        raw_res = hs_cmcd.cmcd_aggregates(svc, req, edge_base.isoformat(), edge_end.isoformat(), _ALL_SECTIONS, False)
        _assert_response_parity(rollup_res, raw_res)

    # > 256 scattered uncovered minutes fails closed with gap_limit_exceeded.
    cap_base = datetime(2026, 12, 27, 0, 0, tzinfo=UTC)
    cap_end = cap_base + timedelta(hours=12)
    too_many = [int((cap_base + timedelta(minutes=i * 2)).timestamp()) for i in range(257)]

    class _StubClient:
        def execute(self, _sql: str, _params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            return [
                {
                    "s_unfenced": 0,
                    "d_unfenced": 0,
                    "m_unfenced": 0,
                    "orphan_minutes": 0,
                    "uncovered_minutes": 257,
                    "bad_ver": 0,
                    "missing_dim_minutes": 0,
                    "missing_session_minutes": 0,
                    "uncovered_buckets": too_many,
                    "missing_dim_buckets": [],
                    "missing_sess_buckets": [],
                    "events": 10,
                    "presence_bits": hs_cmcd_rollup.PRES_OT | hs_cmcd_rollup.PRES_BR,
                }
            ]

    caplog.clear()
    _clear_cmcd_caches()
    svc_cap = make_ch_test_service(_StubClient(), _SERVICE_ID, b"s" * 32)
    assert (
        hs_cmcd_rollup.try_cmcd_rollup_aggregates(
            svc_cap,
            CmcdRequest(bucket_seconds=60, top_n=10),
            cap_base,
            cap_end,
            {"overview"},
            cmcd_available=True,
            trace=SimpleNamespace(run=lambda _n, fn, **_kw: fn(), timings=lambda: {}),  # type: ignore[arg-type]
            format_bucket_ts=hs_cmcd._format_bucket_ts,
            pad_fn=hs_cmcd._pad,
            round_fn=hs_cmcd._round,
            sessions_ts_fn=hs_cmcd._sessions_ts,
            asn_names_fn=hs_cmcd._asn_names,
            duration_buckets=hs_cmcd._DURATION_BUCKETS,
            bitrate_ladder_tiers=hs_cmcd._BITRATE_LADDER_TIERS,
            raw_gap_probe_fn=lambda _s: {"events": 0, "presence_bits": 0},
            raw_gap_summary_fn=lambda *_a: {},
            raw_gap_quantiles_fn=lambda *_a: [],
            raw_gap_dims_fn=lambda *_a: [],
            raw_non_additive_fn=lambda _s: {},
        )
        is None
    )
    assert "reason=gap_limit_exceeded" in caplog.text


def test_sealed_hour_with_missing_session_minute_is_detected_via_core_table(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO, logger="backend.high_scale.cmcd_rollup")
    h0 = datetime(2026, 12, 27, 16, 0, tzinfo=UTC)
    h1 = h0 + timedelta(hours=1)
    h2 = h0 + timedelta(hours=2)
    with _isolated_chdb() as (db, _):
        _ingest_batch(
            db,
            tmp_path,
            _SERVICE_ID,
            "ms-ok",
            [_cmcd_wire(h0 + timedelta(minutes=5), sid="s1", cid="c1", br="2000", bl="1000", mtp="5000")],
        )
        _ingest_batch(
            db,
            tmp_path,
            _SERVICE_ID,
            "ms-miss",
            [_cmcd_wire(h0 + timedelta(minutes=20), sid="s2", cid="c2", br="3000", bl="2000", mtp="6000")],
            emit_domains=("cmcd", "cmcd_summary", "cmcd_dims"),
        )
        client = _WritableChdbClient(db)
        monkeypatch.setattr(csh, "_load_retired_batch_uuids", lambda *_a, **_kw: frozenset())
        assert csh.build_cmcd_session_hour(client, _SERVICE_ID, h0, now=h2).status == "rebuilt"

        svc = make_ch_test_service(client, _SERVICE_ID, b"s" * 32)
        req = CmcdRequest(bucket_seconds=60, top_n=10)
        monkeypatch.setenv("HIGH_SCALE_CMCD_ROLLUP_READ", "1")
        _clear_cmcd_caches()
        client.calls.clear()
        caplog.clear()
        res = hs_cmcd.cmcd_aggregates(svc, req, h0.isoformat(), h1.isoformat(), _ALL_SECTIONS, False)
        assert "missing_session_minutes" in caplog.text
        assert res["overview"]["active_sessions"] == 2
        cov_sqls = [sql for sql, _ in client.calls if "cmcd_rollup:coverage" in sql]
        assert len(cov_sqls) == 1
        assert csh.CMCD_SESSION_CORE_MINUTE_V1_TABLE in cov_sqls[0]
        assert CMCD_SESSION_MINUTE_TABLE not in cov_sqls[0]


def test_scattered_empty_interior_with_subminute_edges_preserves_edge_stitch(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path, caplog: pytest.LogCaptureFixture
) -> None:
    caplog.set_level(logging.INFO, logger="backend.high_scale.cmcd_rollup")
    base = datetime(2026, 12, 27, 18, 0, tzinfo=UTC)
    start = base + timedelta(seconds=15)
    end = base + timedelta(hours=2, seconds=45)
    empty_minutes = {base + timedelta(minutes=i * 3 + 2): 3 for i in range(20)}
    wires = [
        _cmcd_wire(
            base + timedelta(seconds=30), sid="s-e", cid="c1", country="US", asn=13335, br="2000", bl="1000", mtp="4000"
        ),
        _cmcd_wire(
            base + timedelta(minutes=10), sid="s-e", cid="c1", country="US", asn=13335, br="4000", bl="2000", mtp="6000"
        ),
        _cmcd_wire(
            base + timedelta(hours=2, seconds=25),
            sid="s-e",
            cid="c2",
            country="GB",
            asn=20940,
            br="6000",
            bl="3000",
            mtp="8000",
        ),
    ]
    with _isolated_chdb() as (db, _):
        _ingest_batch(db, tmp_path, _SERVICE_ID, "se-edge", wires)
        _insert_request_agg_minutes(db, _SERVICE_ID, empty_minutes)
        client = _WritableChdbClient(db)
        monkeypatch.setattr(csh, "_load_retired_batch_uuids", lambda *_a, **_kw: frozenset())
        assert csh.build_cmcd_session_hour(client, _SERVICE_ID, base, now=end + timedelta(hours=1)).status == "rebuilt"
        assert (
            csh.build_cmcd_session_hour(
                client, _SERVICE_ID, base + timedelta(hours=1), now=end + timedelta(hours=1)
            ).status
            == "rebuilt"
        )
        svc = make_ch_test_service(client, _SERVICE_ID, b"s" * 32)
        req = CmcdRequest(bucket_seconds=300, top_n=10)

        monkeypatch.setenv("HIGH_SCALE_CMCD_ROLLUP_READ", "0")
        raw_res = hs_cmcd.cmcd_aggregates(svc, req, start.isoformat(), end.isoformat(), _ALL_SECTIONS, False)
        monkeypatch.setenv("HIGH_SCALE_CMCD_ROLLUP_READ", "1")
        _clear_cmcd_caches()
        client.calls.clear()
        caplog.clear()
        roll_res = hs_cmcd.cmcd_aggregates(svc, req, start.isoformat(), end.isoformat(), _ALL_SECTIONS, False)
        sqls = [sql for sql, _ in client.calls]
        assert any("sessions_edge" in r.getMessage() for r in caplog.records)
        assert not any("/* cmcd:timeseries */" in s for s in sqls)
        assert any(csh.CMCD_SESSION_CORE_MINUTE_V1_TABLE in s for s in sqls)
        _assert_response_parity(roll_res, raw_res)


def test_cmcd_session_weighted_only_fast_path_and_lightweight_after_check() -> None:
    now = datetime(2026, 12, 23, 12, 10, tzinfo=UTC)
    hour = datetime(2026, 12, 23, 10, 0, tzinfo=UTC)

    class _FakeCmcdClient:
        def __init__(self, min_ver: int) -> None:
            self.executed: list[tuple[str, dict[str, Any]]] = []
            self.inserted: list[tuple[str, list[str], list[tuple[Any, ...]]]] = []
            self._min_ver = min_ver

        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            bound = dict(params or {})
            self.executed.append((sql, bound))
            if "AS pub_count" in sql:
                return [{"pub_count": 2, "pub_xor": 11}]
            if "batch_xor" in sql:
                assert "sipHash64(batch_id," in sql
                assert "toString(batch_id)" not in sql
                return [
                    {
                        "source_rows": 4,
                        "unsupported_rows": 0,
                        "min_semantic_version": self._min_ver,
                        "source_events": 10,
                        "source_w_events": 12.0,
                        "country_w_events": 12.0,
                        "asn_w_events": 12.0,
                        "total_w_bs_true_cnt": 2.0,
                        "batch_count": 1,
                        "batch_xor": 7,
                    }
                ]
            if f"FROM {csh.CMCD_SESSION_CORE_MINUTE_V1_TABLE}" in sql:
                return [{"total_events": 12.0, "total_bs": 2.0}]
            if (
                f"FROM {csh.CMCD_SESSION_HOURLY_COUNTRY_V1_TABLE}" in sql
                or f"FROM {csh.CMCD_SESSION_HOURLY_ASN_V1_TABLE}" in sql
            ):
                return [{"total_events": 12.0}]
            return []

        def insert_rows(self, table: str, columns: list[str], rows: list[tuple[Any, ...]]) -> None:
            self.inserted.append((table, columns, rows))

    v2_client = _FakeCmcdClient(min_ver=2)
    assert csh.build_cmcd_session_hour(v2_client, _SERVICE_ID, hour, now=now).status == "rebuilt"
    assert sum("batch_xor" in sql for sql, _ in v2_client.executed) == 1
    v2_inserts = [sql for sql, _ in v2_client.executed if sql.startswith("INSERT INTO ")]
    assert len(v2_inserts) == 3
    assert all("if(semantic_version >= 2" not in sql for sql in v2_inserts)
    country_v2 = next(sql for sql in v2_inserts if csh.CMCD_SESSION_HOURLY_COUNTRY_V1_TABLE in sql)
    assert "sumMap(w_mtp_hist_v)" in country_v2 and "CAST(mtp_hist_v" not in country_v2

    mix_client = _FakeCmcdClient(min_ver=1)
    assert csh.build_cmcd_session_hour(mix_client, _SERVICE_ID, hour, now=now).status == "rebuilt"
    mix_inserts = [sql for sql, _ in mix_client.executed if sql.startswith("INSERT INTO ")]
    assert all("if(semantic_version >= 2" in sql for sql in mix_inserts)


def test_partial_sealed_boundary_hour_uses_core_minute_with_exact_clipping(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    h0 = datetime(2026, 12, 23, 10, 0, tzinfo=UTC)
    h1 = h0 + timedelta(hours=1)
    h2 = h0 + timedelta(hours=2)
    h3 = h0 + timedelta(hours=3)
    win_start = h0 + timedelta(minutes=15)
    win_end = h2
    wires_h0 = [
        _cmcd_wire(
            h0 + timedelta(minutes=5),
            sid="s-excluded",
            cid="c-excluded",
            country="JP",
            asn=2516,
            sf="h",
            st="v",
            br="500",
            bl="500",
            mtp="1000",
            bs="true",
        ),
        _cmcd_wire(
            h0 + timedelta(minutes=20),
            sid="s-kept-h0",
            cid="c-kept",
            country="US",
            asn=13335,
            sf="h",
            st="v",
            br="4000",
            bl="2000",
            mtp="8000",
            bs="false",
        ),
    ]
    wires_h1 = [
        _cmcd_wire(
            h1 + timedelta(minutes=10),
            sid="s-kept-h1",
            cid="c-h1",
            country="DE",
            asn=3320,
            sf="s",
            st="v",
            br="6000",
            bl="3000",
            mtp="10000",
            bs="true",
        ),
    ]
    with _isolated_chdb() as (db, _):
        _ingest_batch(db, tmp_path, _SERVICE_ID, "pb-h0", wires_h0)
        _ingest_batch(db, tmp_path, _SERVICE_ID, "pb-h1", wires_h1)
        client = _WritableChdbClient(db)
        monkeypatch.setattr(csh, "_load_retired_batch_uuids", lambda *_a, **_kw: frozenset())
        assert csh.build_cmcd_session_hour(client, _SERVICE_ID, h0, now=h3).status == "rebuilt"
        assert csh.build_cmcd_session_hour(client, _SERVICE_ID, h1, now=h3).status == "rebuilt"

        svc = make_ch_test_service(client, _SERVICE_ID, b"s" * 32)
        req = CmcdRequest(bucket_seconds=300, top_n=10)

        monkeypatch.setenv("HIGH_SCALE_CMCD_ROLLUP_READ", "0")
        raw_res = hs_cmcd.cmcd_aggregates(svc, req, win_start.isoformat(), win_end.isoformat(), _ALL_SECTIONS, False)

        monkeypatch.setenv("HIGH_SCALE_CMCD_ROLLUP_READ", "1")
        _clear_cmcd_caches()
        client.calls.clear()
        roll_res = hs_cmcd.cmcd_aggregates(svc, req, win_start.isoformat(), win_end.isoformat(), _ALL_SECTIONS, False)

        sql_by_tag = {
            tag: [sql for sql, _ in client.calls if f"/* cmcd_rollup:{tag} */" in sql]
            for tag in (
                "coverage",
                "sessions_life_ts",
                "top_content",
                "session_dims",
                "rebuffer_by_country",
                "rebuffer_by_asn",
            )
        }
        start_ts = int(win_start.timestamp())
        for tag in ("coverage", "sessions_life_ts", "top_content", "session_dims"):
            assert len(sql_by_tag[tag]) == 1, tag
            sql = sql_by_tag[tag][0]
            assert csh.CMCD_SESSION_CORE_MINUTE_V1_TABLE in sql, tag
            assert f"toDateTime({start_ts}, 'UTC')" in sql, tag
            assert CMCD_SESSION_MINUTE_TABLE not in sql, tag
        assert csh.CMCD_SESSION_HOURLY_COUNTRY_V1_TABLE in sql_by_tag["rebuffer_by_country"][0]
        assert CMCD_SESSION_MINUTE_TABLE in sql_by_tag["rebuffer_by_country"][0]
        assert csh.CMCD_SESSION_HOURLY_ASN_V1_TABLE in sql_by_tag["rebuffer_by_asn"][0]
        assert CMCD_SESSION_MINUTE_TABLE in sql_by_tag["rebuffer_by_asn"][0]
        content_ids = {row["content_id"] for row in roll_res["top_content"]}
        assert content_ids == {"c-kept", "c-h1"}
        _assert_response_parity(roll_res, raw_res)
