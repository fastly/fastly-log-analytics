"""Unit and real chDB parity tests for ``network_hourly_dimensions_v1`` rollup and readers."""

from __future__ import annotations

import json
import math
from collections import defaultdict
from collections.abc import Sequence
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import Any

import pytest

from backend.core.cache_state import classify as classify_cache_state
from backend.high_scale import network as hs_network
from backend.high_scale import network_hourly_rollup as nhr
from backend.high_scale.archive.clickhouse_batch import prepare_schema_sql
from backend.high_scale.capture import capture_mask
from backend.high_scale.ingest_controller import HighScaleService
from backend.high_scale.network import (
    _invalidate_network_caches,
    _network_memo,
    get_pop_health,
    get_transport_metrics,
    network_health,
    network_quality,
)
from backend.high_scale.origin import _weighted_sketch
from backend.models.analytics import NetworkHealthRequest, NetworkQualityRequest

pytestmark = pytest.mark.no_postgres

_SQL_ROOT = Path(__file__).resolve().parents[2] / "backend" / "high_scale" / "sql"
_SVC = "svc-r12-net"
_BID_1 = "00000000-0000-4000-8000-000000000101"
_BID_2 = "00000000-0000-4000-8000-000000000102"
_BID_3 = "00000000-0000-4000-8000-000000000103"
_BID_4 = "00000000-0000-4000-8000-000000000104"


def _clear_caches() -> None:
    _network_memo.cache.clear()
    _invalidate_network_caches(_SVC)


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


def _digest_row(
    *,
    source_rows: int = 4,
    legacy_rows: int = 0,
    min_semantic_version: int = 2,
    dimensions: tuple[str, ...] = ("summary", "pop"),
    summary_requests: int = 10,
    raw_summary_w_requests: float = 15.0,
    resolved_summary_w_requests: float = 15.0,
    total_w_requests: float = 60.0,
    total_w_tcp_rtt_count: float = 48.0,
    batch_count: int = 2,
    batch_xor: int = 7,
) -> dict[str, Any]:
    return {
        "source_rows": source_rows,
        "legacy_rows": legacy_rows,
        "min_semantic_version": min_semantic_version,
        "dimensions": list(dimensions),
        "summary_requests": summary_requests,
        "raw_summary_w_requests": raw_summary_w_requests,
        "resolved_summary_w_requests": resolved_summary_w_requests,
        "total_w_requests": total_w_requests,
        "total_w_tcp_rtt_count": total_w_tcp_rtt_count,
        "batch_count": batch_count,
        "batch_xor": batch_xor,
    }


def test_mark_network_hours_dirty_deduplicates_and_enforces_ttl_guard() -> None:
    now = datetime(2026, 12, 23, 12, 0, tzinfo=UTC)
    recent = datetime(2026, 12, 23, 10, 35, tzinfo=UTC)
    too_old = now - timedelta(days=30)
    client = _FakeClient()

    marked = nhr.mark_network_hours_dirty(client, _SVC, [recent, recent.replace(minute=5), too_old], now=now)

    assert marked == [datetime(2026, 12, 23, 10, 0, tzinfo=UTC)]
    assert len(client.inserted) == 1
    table, cols, rows = client.inserted[0]
    assert table == nhr.NETWORK_HOURLY_V1_DIRTY_TABLE
    assert cols == list(nhr.NETWORK_HOURLY_V1_DIRTY_COLUMNS)
    assert rows == [(_SVC, datetime(2026, 12, 23, 10, 0, tzinfo=UTC), int(now.timestamp() * 1000))]


def test_mark_network_batch_hours_dirty_filters_table() -> None:
    now = datetime(2026, 12, 23, 12, 0, tzinfo=UTC)
    hour = datetime(2026, 12, 23, 9, 0, tzinfo=UTC)

    def handler(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        assert "FROM network_minute_dimensions" in sql
        assert params["batch_id"] == _BID_1
        return [{"service_id": _SVC, "hour": hour}]

    client = _FakeClient(handler)
    assert nhr.mark_network_batch_hours_dirty(client, "network_minute_dimensions", _BID_1, now=now) == [(_SVC, hour)]
    assert client.inserted[0][0] == nhr.NETWORK_HOURLY_V1_DIRTY_TABLE
    assert nhr.mark_network_batch_hours_dirty(client, "request_aggregates", _BID_1, now=now) == []


def test_build_network_hour_guards_ttl_open_unpublished_and_legacy() -> None:
    now = datetime(2026, 12, 23, 12, 2, tzinfo=UTC)
    old_client = _FakeClient()
    assert nhr.build_network_hour(old_client, _SVC, now - timedelta(days=31), now=now).status == "skipped_ttl"
    assert old_client.executed == []

    open_client = _FakeClient()
    assert (
        nhr.build_network_hour(
            open_client, _SVC, datetime(2026, 12, 23, 11, 0, tzinfo=UTC), now=now, settle_grace_seconds=300
        ).status
        == "open"
    )
    assert open_client.executed == []

    unpub_client = _FakeClient(lambda sql, _p: [{"found": 1}] if "LIMIT 1" in sql else [])
    res = nhr.build_network_hour(unpub_client, _SVC, datetime(2026, 12, 23, 10, 0, tzinfo=UTC), now=now)
    assert res.status == "unpublished"
    assert unpub_client.inserted == []

    legacy_client = _FakeClient(lambda sql, _p: [_digest_row(legacy_rows=2)] if "groupBitXor" in sql else [])
    legacy_res = nhr.build_network_hour(legacy_client, _SVC, datetime(2026, 12, 23, 10, 0, tzinfo=UTC), now=now)
    assert legacy_res.status == "legacy"
    assert legacy_client.inserted == []


def test_build_network_hour_ignores_retired_unpublished_batches() -> None:
    now = datetime(2026, 12, 23, 12, 10, tzinfo=UTC)
    hour = datetime(2026, 12, 23, 10, 0, tzinfo=UTC)

    def handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
        if "SELECT DISTINCT toString(batch_id)" in sql:
            return [{"batch_id": _BID_2}]
        if "AS pub_count" in sql:
            return [{"pub_count": 2, "pub_xor": 11}]
        if "batch_xor" in sql:
            assert "sipHash64(batch_id," in sql
            assert "toString(batch_id)" not in sql
            return [_digest_row(min_semantic_version=3)]
        if f"FROM {nhr.NETWORK_HOURLY_V1_TABLE}" in sql:
            return [{"summary_requests": 15.0, "total_requests": 60.0, "total_tcp_rtt_count": 48.0}]
        return []

    client = _FakeClient(handler)
    res = nhr.build_network_hour(client, _SVC, hour, now=now, retired_batch_uuids=frozenset({_BID_2}))
    assert res.status == "rebuilt"
    assert sum("batch_xor" in sql for sql, _ in client.executed) == 1
    inserts = [(sql, p) for sql, p in client.executed if sql.startswith(f"INSERT INTO {nhr.NETWORK_HOURLY_V1_TABLE}")]
    assert [p["dimension"] for _sql, p in inserts] == ["pop", "summary"]
    assert all("if(semantic_version >= 3" not in sql and "_sk_w)" not in sql for sql, _p in inserts)
    assert all("tcp_rtt_sk_wf" in sql for sql, _p in inserts)
    assert client.inserted[0][0] == nhr.NETWORK_HOURLY_V1_MARKER_TABLE


def test_build_network_hour_skips_clean_and_aborts_on_mismatch_or_race() -> None:
    now = datetime(2026, 12, 23, 12, 10, tzinfo=UTC)
    hour = datetime(2026, 12, 23, 10, 0, tzinfo=UTC)
    digest = nhr.NetworkHourDigest(4, 0, 10, 15.0, 60.0, 48.0, 2, 7, 15.0).digest

    def clean_handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
        if nhr.NETWORK_HOURLY_V1_MARKER_TABLE in sql:
            return [
                {
                    "latest_generation": 1000,
                    "source_digest": digest,
                    "source_rows": 4,
                    "source_requests": 10,
                    "source_w_requests": 15.0,
                    "built_at": 1000,
                }
            ]
        if nhr.NETWORK_HOURLY_V1_DIRTY_TABLE in sql:
            return [{"dirty_at": 900}]
        if "batch_xor" in sql:
            return [_digest_row()]
        return []

    clean_client = _FakeClient(clean_handler)
    clean_res = nhr.build_network_hour(clean_client, _SVC, hour, now=now)
    assert clean_res.status == "clean"
    assert clean_client.inserted == []

    def mismatch_handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
        if "AS pub_count" in sql:
            return [{"pub_count": 2, "pub_xor": 11}]
        if "batch_xor" in sql:
            return [_digest_row()]
        if f"FROM {nhr.NETWORK_HOURLY_V1_TABLE}" in sql:
            return [{"summary_requests": 15.0, "total_requests": 59.0, "total_tcp_rtt_count": 48.0}]
        return []

    mismatch_client = _FakeClient(mismatch_handler)
    assert nhr.build_network_hour(mismatch_client, _SVC, hour, now=now).status == "aborted_mismatch"
    assert mismatch_client.inserted == []

    pub_calls = {"n": 0}
    calls = {"n": 0}

    def race_handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
        if "AS pub_count" in sql:
            pub_calls["n"] += 1
            return [{"pub_count": 2 if pub_calls["n"] == 1 else 3, "pub_xor": 11 if pub_calls["n"] == 1 else 99}]
        if "batch_xor" in sql:
            calls["n"] += 1
            return [_digest_row(batch_xor=7 if calls["n"] == 1 else 99)]
        if f"FROM {nhr.NETWORK_HOURLY_V1_TABLE}" in sql:
            return [{"summary_requests": 15.0, "total_requests": 60.0, "total_tcp_rtt_count": 48.0}]
        return []

    race_client = _FakeClient(race_handler)
    assert nhr.build_network_hour(race_client, _SVC, hour, now=now).status == "aborted_race"
    assert all(
        "if(semantic_version >= 3" in sql
        for sql, _p in race_client.executed
        if sql.startswith(f"INSERT INTO {nhr.NETWORK_HOURLY_V1_TABLE}")
    )
    assert race_client.inserted == []


def test_backfill_network_hours_verify_clean_fast_path_vs_full_check() -> None:
    now = datetime(2026, 12, 23, 12, 10, tzinfo=UTC)
    hour = datetime(2026, 12, 23, 10, 0, tzinfo=UTC)
    digest = nhr.NetworkHourDigest(4, 0, 10, 15.0, 60.0, 48.0, 2, 7, 15.0).digest

    def handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
        if "SELECT DISTINCT toStartOfHour" in sql:
            return [{"hour": hour}]
        if nhr.NETWORK_HOURLY_V1_MARKER_TABLE in sql:
            return [
                {
                    "latest_generation": 1000,
                    "source_digest": digest,
                    "source_rows": 4,
                    "source_requests": 10,
                    "source_w_requests": 15.0,
                    "built_at": 1000,
                }
            ]
        if nhr.NETWORK_HOURLY_V1_DIRTY_TABLE in sql:
            return [{"dirty_at": 900}]
        if "groupBitXor" in sql:
            return [_digest_row()]
        return []

    fast_client = _FakeClient(handler)
    fast_report = nhr.backfill_network_hours(fast_client, _SVC, apply=True, now=now, verify_clean=False)
    assert fast_report.sealed == [hour]
    assert not any("groupBitXor" in sql for sql, _ in fast_client.executed)
    assert not any("LIMIT 1" in sql for sql, _ in fast_client.executed)

    full_client = _FakeClient(handler)
    full_report = nhr.backfill_network_hours(full_client, _SVC, apply=True, now=now, verify_clean=True)
    assert full_report.sealed == [hour]
    assert any("groupBitXor" in sql for sql, _ in full_client.executed)


def test_build_network_hour_cleans_stale_generations_and_publishes_empty_marker() -> None:
    now = datetime(2026, 12, 23, 12, 10, tzinfo=UTC)
    hour = datetime(2026, 12, 23, 10, 0, tzinfo=UTC)
    prev_gen = int((now - timedelta(hours=1)).timestamp() * 1000)

    def handler(sql: str, _p: dict[str, Any]) -> list[dict[str, Any]]:
        if nhr.NETWORK_HOURLY_V1_MARKER_TABLE in sql:
            return [
                {
                    "latest_generation": prev_gen,
                    "source_digest": "sha256:old",
                    "source_rows": 4,
                    "source_requests": 10,
                    "source_w_requests": 15.0,
                    "built_at": prev_gen,
                }
            ]
        if nhr.NETWORK_HOURLY_V1_DIRTY_TABLE in sql:
            return [{"dirty_at": prev_gen + 10}]
        if "groupBitXor" in sql:
            return [
                _digest_row(
                    source_rows=0,
                    summary_requests=0,
                    raw_summary_w_requests=0.0,
                    resolved_summary_w_requests=0.0,
                    total_w_requests=0.0,
                    total_w_tcp_rtt_count=0.0,
                    batch_count=0,
                    batch_xor=0,
                )
            ]
        return []

    client = _FakeClient(handler)
    res = nhr.build_network_hour(client, _SVC, hour, now=now)
    assert res.status == "rebuilt"
    assert res.source_rows == 0
    assert not any(sql.startswith("INSERT INTO") for sql, _ in client.executed)
    assert any(sql.startswith(f"ALTER TABLE {nhr.NETWORK_HOURLY_V1_TABLE} DELETE") for sql, _ in client.executed)


class _ChdbClient:
    def __init__(self, db: Any, *, real_ch: bool = True) -> None:
        self._db = db
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self._real_ch = real_ch

    def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        bound = dict(params or {})
        self.calls.append((sql, bound))
        rendered = sql
        for key, val in bound.items():
            if isinstance(val, datetime):
                dt = val.astimezone(UTC)
                lit = f"toDateTime64('{dt.strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]}', 3, 'UTC')"
                rendered = rendered.replace(f"{{{key}:DateTime64(3, 'UTC')}}", lit)
                rendered = rendered.replace(f"{{{key}:DateTime64(3)}}", lit)
            elif isinstance(val, int):
                rendered = rendered.replace(f"{{{key}:UInt64}}", str(val))
                rendered = rendered.replace(f"{{{key}:UInt8}}", str(val))
                rendered = rendered.replace(f"{{{key}:Int32}}", str(val))
            elif isinstance(val, list):
                items = ", ".join(f"'{str(v)}'" for v in val)
                rendered = rendered.replace(f"{{{key}:Array(UUID)}}", f"[{items}]")
            else:
                esc = str(val).replace("\\", "\\\\").replace("'", "\\'")
                rendered = rendered.replace(f"{{{key}:String}}", f"'{esc}'")
                rendered = rendered.replace(f"{{{key}:UUID}}", f"'{esc}'")
        raw = str(self._db.query(rendered, "JSON")).strip()
        if not raw:
            return []
        try:
            payload = json.loads(raw)
        except json.JSONDecodeError:
            return []
        return payload.get("data", [])

    def insert_rows(self, table: str, columns: Sequence[str], rows: Sequence[tuple[Any, ...]]) -> None:
        if not rows:
            return
        values_sql = []
        for row in rows:
            cells = []
            for v in row:
                if isinstance(v, datetime):
                    cells.append(f"toDateTime('{v.astimezone(UTC).strftime('%Y-%m-%d %H:%M:%S')}', 'UTC')")
                elif isinstance(v, (int, float)):
                    cells.append(str(v))
                else:
                    esc = str(v).replace("\\", "\\\\").replace("'", "\\'")
                    cells.append(f"'{esc}'")
            values_sql.append(f"({', '.join(cells)})")
        self._db.query(f"INSERT INTO {table} ({', '.join(columns)}) VALUES {', '.join(values_sql)}")


def _clean_proto(raw: str) -> str:
    return {
        "3.0": "HTTP/3",
        "3": "HTTP/3",
        "2.0": "HTTP/2",
        "2": "HTTP/2",
        "1.1": "HTTP/1.1",
        "1.0": "HTTP/1.0",
        "": "Other",
    }.get(raw, raw)


def _build_dim_rows(events: list[dict[str, Any]], *, batch_id: str, sem_ver: int) -> list[dict[str, Any]]:
    groups: dict[tuple[str, str, str, str], dict[str, Any]] = defaultdict(
        lambda: {
            "requests": 0,
            "errors": 0,
            "tcp_rtts": [],
            "tcp_rtt_w": [],
            "ttfbs": [],
            "ttfb_w": [],
            "ploss_sum": 0.0,
            "ploss_count": 0,
            "bytes": 0,
            "cache_hits": 0,
            "cache_cacheable": 0,
            "delivery_rate_sum": 0.0,
            "delivery_rate_count": 0,
            "non_tq_count": 0,
            "retrans_pos_count": 0,
            "retrans_unverified_count": 0,
            "tcp_count": 0,
            "lat": None,
            "lon": None,
            "rtt_mins": [],
            "rtt_min_w": [],
            "rtt_congs": [],
            "rtt_cong_w": [],
            "rtt_vars": [],
            "rtt_var_w": [],
            "throughputs": [],
            "tp_w": [],
            "w_requests": 0.0,
            "w_errors": 0.0,
            "w_tcp_rtt_count": 0.0,
            "w_tcp_rtt_sum": 0.0,
            "w_ploss_sum": 0.0,
            "w_ploss_count": 0.0,
            "w_bytes": 0.0,
            "w_cache_hits": 0.0,
            "w_cache_cacheable": 0.0,
            "w_delivery_rate_sum": 0.0,
            "w_delivery_rate_count": 0.0,
            "w_non_tq_count": 0.0,
            "w_retrans_pos_count": 0.0,
            "w_retrans_unverified_count": 0.0,
            "w_tcp_count": 0.0,
            "w_ttfb_count": 0.0,
        }
    )
    for ev in events:
        dt = datetime.fromisoformat(ev["timestamp"].replace("Z", "+00:00")).astimezone(UTC)
        bkt = dt.replace(second=0, microsecond=0).strftime("%Y-%m-%d %H:%M:%S")
        sp = float(ev.get("sample_prob") or 1.0)
        w = 1.0 / sp if sem_ver >= 3 and 0 < sp <= 1 else 1.0
        status = int(ev["status"])
        is_error = status >= 500
        tcp_rtt = float(ev["tcp_rtt"]) if ev.get("tcp_rtt") not in (None, "") else None
        ttfb = float(ev["ttfb"]) if ev.get("ttfb") not in (None, "") else None
        ploss = float(ev["ploss"]) if ev.get("ploss") not in (None, "") else None
        resp_bytes = max(0, int(ev.get("resp_bytes") or 0))
        elapsed = float(ev["elapsed"]) if ev.get("elapsed") not in (None, "") else None
        outcome = classify_cache_state(ev.get("cache"))
        is_hit = outcome == "hit"
        is_cacheable = outcome in ("hit", "miss")
        del_rate = float(ev["delivery_rate"]) if ev.get("delivery_rate") not in (None, "") else None
        transport = str(ev.get("transport") or "")
        is_tcp = transport == "tcp"
        is_non_tq = transport not in ("tcp", "quic")
        retrans = float(ev["retrans"]) if is_tcp and ev.get("retrans") not in (None, "") else None
        retrans_pos = is_tcp and retrans is not None and retrans > 0.0
        retrans_unver = is_tcp and not ev.get("retrans_verified", True)
        rtt_min = float(ev["rtt_min"]) if ev.get("rtt_min") not in (None, "") else None
        rtt_var = float(ev["rtt_var"]) if ev.get("rtt_var") not in (None, "") else None
        tp = resp_bytes * 1_000_000.0 / elapsed if (is_hit and elapsed is not None and elapsed > 0) else None
        lat = float(ev["lat"]) if ev.get("lat") not in (None, "") else None
        lon = float(ev["lon"]) if ev.get("lon") not in (None, "") else None

        def _acc(dim: str, val: str, cs: str = "") -> None:
            g = groups[(bkt, dim, val, cs)]
            g["requests"] += 1
            g["w_requests"] += w
            if is_error:
                g["errors"] += 1
                g["w_errors"] += w
            if tcp_rtt is not None and tcp_rtt > 0:
                g["tcp_rtts"].append(tcp_rtt)
                g["tcp_rtt_w"].append(w)
                g["w_tcp_rtt_count"] += w
                g["w_tcp_rtt_sum"] += w * tcp_rtt
                if dim == "asn":
                    if rtt_min is not None:
                        g["rtt_mins"].append(rtt_min)
                        g["rtt_min_w"].append(w)
                        g["rtt_congs"].append(tcp_rtt - rtt_min)
                        g["rtt_cong_w"].append(w)
                    if rtt_var is not None:
                        g["rtt_vars"].append(rtt_var)
                        g["rtt_var_w"].append(w)
            if ttfb is not None and ttfb > 0:
                g["ttfbs"].append(ttfb)
                g["ttfb_w"].append(w)
                g["w_ttfb_count"] += w
            if ploss is not None:
                g["ploss_sum"] += ploss
                g["ploss_count"] += 1
                g["w_ploss_sum"] += w * ploss
                g["w_ploss_count"] += w
            g["bytes"] += resp_bytes
            g["w_bytes"] += w * resp_bytes
            if is_hit:
                g["cache_hits"] += 1
                g["w_cache_hits"] += w
            if is_cacheable:
                g["cache_cacheable"] += 1
                g["w_cache_cacheable"] += w
            if del_rate is not None:
                g["delivery_rate_sum"] += del_rate
                g["delivery_rate_count"] += 1
                g["w_delivery_rate_sum"] += w * del_rate
                g["w_delivery_rate_count"] += w
            if is_non_tq:
                g["non_tq_count"] += 1
                g["w_non_tq_count"] += w
            if retrans_pos:
                g["retrans_pos_count"] += 1
                g["w_retrans_pos_count"] += w
            if retrans_unver:
                g["retrans_unverified_count"] += 1
                g["w_retrans_unverified_count"] += w
            if is_tcp:
                g["tcp_count"] += 1
                g["w_tcp_count"] += w
            if dim == "asn" and tp is not None:
                g["throughputs"].append(tp)
                g["tp_w"].append(w)
            if dim == "geo" and g["lat"] is None and lat is not None and lon is not None:
                g["lat"] = lat
                g["lon"] = lon

        country = str(ev.get("country") or "")
        city = str(ev.get("city") or "")
        region = str(ev.get("region") or "")
        metro = str(ev.get("metro") or "")
        asn = str(ev.get("asn") or "")
        pop = str(ev.get("pop") or "")
        cs = str(ev.get("c_speed") or "")
        if country:
            _acc("country", country)
        if asn:
            _acc("asn", asn, cs)
        if pop:
            _acc("pop", pop)
        if region:
            _acc("region", region)
        _acc("summary", "")
        _acc("proto", _clean_proto(str(ev.get("proto") or "")))
        if country and tcp_rtt is not None and tcp_rtt > 0:
            _acc("geo", f"{country}\t{city}\t{region}\t{metro}")

    out: list[dict[str, Any]] = []
    for (bkt, dim, val, cs), g in sorted(groups.items()):
        rtt_v, rtt_w, rtt_wf = _weighted_sketch(g["tcp_rtts"], g["tcp_rtt_w"])
        ttfb_v, ttfb_w, ttfb_wf = _weighted_sketch(g["ttfbs"], g["ttfb_w"])
        min_v, min_w, min_wf = _weighted_sketch(g["rtt_mins"], g["rtt_min_w"])
        cong_v, cong_w, cong_wf = _weighted_sketch(g["rtt_congs"], g["rtt_cong_w"])
        var_v, var_w, var_wf = _weighted_sketch(g["rtt_vars"], g["rtt_var_w"])
        tp_v, tp_w, tp_wf = _weighted_sketch(g["throughputs"], g["tp_w"])
        row: dict[str, Any] = {
            "service_id": _SVC,
            "bucket_start": bkt,
            "dimension": dim,
            "value": val,
            "c_speed": cs,
            "requests": g["requests"],
            "errors": g["errors"],
            "tcp_rtt_count": len(g["tcp_rtts"]),
            "tcp_rtt_sum": sum(g["tcp_rtts"]) if g["tcp_rtts"] else None,
            "ploss_sum": g["ploss_sum"] if g["ploss_count"] > 0 else None,
            "ploss_count": g["ploss_count"],
            "batch_id": batch_id,
            "publication_state": "visible",
            "bytes": g["bytes"],
            "cache_hits": g["cache_hits"],
            "cache_cacheable": g["cache_cacheable"],
            "delivery_rate_sum": g["delivery_rate_sum"],
            "delivery_rate_count": g["delivery_rate_count"],
            "non_tq_count": g["non_tq_count"],
            "retrans_pos_count": g["retrans_pos_count"],
            "retrans_unverified_count": g["retrans_unverified_count"],
            "tcp_count": g["tcp_count"],
            "lat": g["lat"],
            "lon": g["lon"],
            "ttfb_count": len(g["ttfbs"]),
            "tcp_rtt_sk_v": rtt_v,
            "tcp_rtt_sk_w": rtt_w,
            "ttfb_sk_v": ttfb_v,
            "ttfb_sk_w": ttfb_w,
            "rtt_min_sk_v": min_v,
            "rtt_min_sk_w": min_w,
            "rtt_cong_sk_v": cong_v,
            "rtt_cong_sk_w": cong_w,
            "rtt_var_sk_v": var_v,
            "rtt_var_sk_w": var_w,
            "throughput_sk_v": tp_v,
            "throughput_sk_w": tp_w,
            "semantic_version": sem_ver,
        }
        if sem_ver >= 3:
            row.update(
                {
                    "w_requests": g["w_requests"],
                    "w_errors": g["w_errors"],
                    "w_tcp_rtt_count": g["w_tcp_rtt_count"],
                    "w_ploss_count": g["w_ploss_count"],
                    "w_bytes": g["w_bytes"],
                    "w_cache_hits": g["w_cache_hits"],
                    "w_cache_cacheable": g["w_cache_cacheable"],
                    "w_delivery_rate_sum": g["w_delivery_rate_sum"],
                    "w_delivery_rate_count": g["w_delivery_rate_count"],
                    "w_non_tq_count": g["w_non_tq_count"],
                    "w_retrans_pos_count": g["w_retrans_pos_count"],
                    "w_retrans_unverified_count": g["w_retrans_unverified_count"],
                    "w_tcp_count": g["w_tcp_count"],
                    "w_ttfb_count": g["w_ttfb_count"],
                    "w_tcp_rtt_sum": g["w_tcp_rtt_sum"] if g["tcp_rtts"] else None,
                    "w_ploss_sum": g["w_ploss_sum"] if g["ploss_count"] > 0 else None,
                    "tcp_rtt_sk_wf": rtt_wf,
                    "ttfb_sk_wf": ttfb_wf,
                    "rtt_min_sk_wf": min_wf,
                    "rtt_cong_sk_wf": cong_wf,
                    "rtt_var_sk_wf": var_wf,
                    "throughput_sk_wf": tp_wf,
                }
            )
        out.append(row)
    return out


def _sample_events() -> tuple[list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]], list[dict[str, Any]]]:
    def _ev(
        eid: str,
        ts: str,
        *,
        country: str = "US",
        region: str = "CA",
        city: str = "San Jose",
        metro: str = "41940",
        lat: float | None = 37.33,
        lon: float | None = -121.89,
        pop: str = "SJC",
        asn: int = 15169,
        c_speed: str = "broadband",
        status: int = 200,
        cache: str = "HIT",
        resp_bytes: int = 50000,
        elapsed: float = 20000.0,
        ttfb: float = 0.04,
        tcp_rtt: float = 18000.0,
        rtt_min: float = 12000.0,
        rtt_var: float = 2500.0,
        ploss: float = 0.01,
        delivery_rate: float = 5000000.0,
        transport: str = "tcp",
        retrans: float = 0.0,
        proto: str = "2.0",
        sample_prob: float = 1.0,
    ) -> dict[str, Any]:
        return {
            "event_id": eid,
            "timestamp": ts,
            "country": country,
            "region": region,
            "city": city,
            "metro": metro,
            "lat": lat,
            "lon": lon,
            "pop": pop,
            "asn": asn,
            "c_speed": c_speed,
            "status": status,
            "cache": cache,
            "resp_bytes": resp_bytes,
            "elapsed": elapsed,
            "ttfb": ttfb,
            "tcp_rtt": tcp_rtt,
            "rtt_min": rtt_min,
            "rtt_var": rtt_var,
            "ploss": ploss,
            "delivery_rate": delivery_rate,
            "transport": transport,
            "retrans": retrans,
            "proto": proto,
            "sample_prob": sample_prob,
            "retrans_verified": True,
        }

    # Edge events (partial minutes outside [10:00, 13:00)).
    edge_evs = [
        _ev("e-pre", "2026-12-25T09:59:30Z", tcp_rtt=22000.0, sample_prob=0.5),
        _ev(
            "e-post",
            "2026-12-25T13:00:20Z",
            country="DE",
            region="HE",
            city="Frankfurt",
            metro="",
            lat=50.11,
            lon=8.68,
            pop="FRA",
            asn=3320,
            proto="3.0",
            tcp_rtt=11000.0,
            sample_prob=0.5,
        ),
    ]
    # Hour 10:00: mixed sem_ver=2 (pre-R9) and sem_ver=3 (R9 weighted fractional + negative rtt_cong).
    h10_v2 = [
        _ev("h10-v2-1", "2026-12-25T10:05:00Z", tcp_rtt=15000.0, rtt_min=10000.0, retrans=1.0),
        _ev(
            "h10-v2-2",
            "2026-12-25T10:40:00Z",
            country="DE",
            region="HE",
            city="Frankfurt",
            metro="",
            lat=None,
            lon=None,
            pop="FRA",
            asn=3320,
            c_speed="mobile",
            status=502,
            cache="MISS",
            tcp_rtt=32000.0,
            rtt_min=20000.0,
            rtt_var=8000.0,
            ploss=0.05,
            proto="3.0",
        ),
    ]
    h10_v3 = [
        _ev("h10-v3-1", "2026-12-25T10:15:00Z", tcp_rtt=12000.0, rtt_min=14000.0, rtt_var=1500.0, sample_prob=0.5),
        _ev(
            "h10-v3-2",
            "2026-12-25T10:50:00Z",
            country="GB",
            region="ENG",
            city="London",
            metro="",
            lat=51.5,
            lon=-0.12,
            pop="LHR",
            asn=2856,
            c_speed="fiber",
            tcp_rtt=25000.0,
            rtt_min=18000.0,
            ploss=0.02,
            sample_prob=0.25,
            proto="1.1",
        ),
    ]
    # Hour 11:00: initially sealed, then dirtied by a late batch (_BID_4).
    h11_v3 = [
        _ev("h11-v3-1", "2026-12-25T11:10:00Z", tcp_rtt=19000.0, sample_prob=0.5),
        _ev(
            "h11-late",
            "2026-12-25T11:55:00Z",
            asn=3320,
            pop="FRA",
            country="DE",
            region="HE",
            city="Frankfurt",
            metro="",
            lat=50.11,
            lon=8.68,
            tcp_rtt=45000.0,
            status=500,
            sample_prob=0.5,
        ),
    ]
    # Hour 12:00: unbuilt (never sealed).
    h12_v3 = [
        _ev("h12-v3-1", "2026-12-25T12:05:00Z", tcp_rtt=21000.0, sample_prob=0.5),
        _ev(
            "h12-v3-2",
            "2026-12-25T12:35:00Z",
            country="US",
            region="NY",
            city="New York",
            metro="35620",
            lat=40.71,
            lon=-74.0,
            pop="EWR",
            asn=15169,
            c_speed="fiber",
            tcp_rtt=9000.0,
            rtt_min=7000.0,
            sample_prob=0.5,
        ),
    ]
    return edge_evs, h10_v2, h10_v3, h11_v3 + h12_v3


def _exec_ddl(db: Any, filename: str) -> None:
    ddl = prepare_schema_sql((_SQL_ROOT / filename).read_text("utf-8"), replicated=False)
    cleaned = "\n".join(line for line in ddl.splitlines() if not line.lstrip().startswith("--"))
    for stmt in cleaned.split(";"):
        if stmt.strip():
            db.query(stmt.strip())


def _seed_chdb(db: Any, *, ea: int) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    db.query(
        f"SET max_threads=1; SET session_timezone='UTC'; SET date_time_input_format='best_effort'; SET enable_analyzer={ea}"
    )
    for tbl in (
        "high_scale_batch_publications",
        "request_facts",
        "request_aggregates",
        "network_minute_dimensions",
        nhr.NETWORK_HOURLY_V1_TABLE,
        nhr.NETWORK_HOURLY_V1_MARKER_TABLE,
        nhr.NETWORK_HOURLY_V1_DIRTY_TABLE,
    ):
        db.query(f"DROP TABLE IF EXISTS {tbl} SYNC")
    db.query(
        """
        CREATE TABLE high_scale_batch_publications (
            service_id String, domain String, generation String, batch_id UUID,
            publication_state Enum8('pending' = 1, 'visible' = 2), manifest_version UInt64
        ) ENGINE = ReplacingMergeTree(manifest_version) ORDER BY (service_id, domain, generation, batch_id);
        CREATE TABLE request_facts (
            service_id String, event_id String, event_timestamp DateTime64(3, 'UTC'),
            batch_id UUID, publication_state Enum8('pending' = 1, 'visible' = 2), line_ordinal UInt64,
            country String, custom_fields Map(String, String), capture_v1 UInt32
        ) ENGINE = MergeTree() ORDER BY (service_id, event_timestamp);
        CREATE TABLE request_aggregates (
            service_id LowCardinality(String), bucket_start DateTime('UTC'),
            dimension LowCardinality(String), value String, request_count UInt64,
            batch_id UUID, publication_state Enum8('pending' = 1, 'visible' = 2)
        ) ENGINE = MergeTree() ORDER BY (service_id, bucket_start, dimension, value, batch_id);
        """
    )
    _exec_ddl(db, "network_schema.sql")

    edge_evs, h10_v2, h10_v3, h11_h12_v3 = _sample_events()
    h11_early = [e for e in h11_h12_v3 if e["event_id"] == "h11-v3-1"]
    h11_late = [e for e in h11_h12_v3 if e["event_id"] == "h11-late"]
    h12_evs = [e for e in h11_h12_v3 if e["event_id"].startswith("h12-")]
    all_evs = [*edge_evs, *h10_v2, *h10_v3, *h11_early, *h11_late, *h12_evs]

    pubs = [
        f"('{_SVC}', '{dom}', '1', '{bid}', 'visible', 1)"
        for bid in (_BID_1, _BID_2, _BID_3, _BID_4)
        for dom in ("request", "request_aggregate", "network_dimensions")
    ]
    db.query("INSERT INTO high_scale_batch_publications VALUES " + ", ".join(pubs))

    retrans_bit = capture_mask("retrans_verified")
    fact_rows = []
    agg_counts: dict[tuple[str, str, str], int] = defaultdict(int)
    for idx, ev in enumerate(all_evs):
        ts = datetime.fromisoformat(ev["timestamp"].replace("Z", "+00:00")).astimezone(UTC)
        bkt = ts.replace(second=0, microsecond=0).strftime("%Y-%m-%d %H:%M:%S")
        cf = {
            k: "" if ev.get(k) is None else str(ev[k])
            for k in (
                "region",
                "city",
                "metro",
                "lat",
                "lon",
                "pop",
                "asn",
                "c_speed",
                "status",
                "cache",
                "resp_bytes",
                "elapsed",
                "ttfb",
                "tcp_rtt",
                "rtt_min",
                "rtt_var",
                "ploss",
                "delivery_rate",
                "transport",
                "retrans",
                "proto",
                "sample_prob",
            )
        }
        fact_rows.append(
            {
                "service_id": _SVC,
                "event_id": ev["event_id"],
                "event_timestamp": ts.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3],
                "batch_id": _BID_1,
                "publication_state": "visible",
                "line_ordinal": idx + 1,
                "country": ev["country"],
                "custom_fields": cf,
                "capture_v1": retrans_bit if ev["retrans_verified"] else 0,
            }
        )
        agg_counts[(bkt, "status", cf["status"])] += 1
        agg_counts[(bkt, "cache", cf["cache"])] += 1

    db.query("INSERT INTO request_facts FORMAT JSONEachRow\n" + "\n".join(json.dumps(r) for r in fact_rows))
    agg_rows = [
        {
            "service_id": _SVC,
            "bucket_start": bkt,
            "dimension": dim,
            "value": val,
            "request_count": cnt,
            "batch_id": _BID_1,
            "publication_state": "visible",
        }
        for (bkt, dim, val), cnt in sorted(agg_counts.items())
    ]
    db.query("INSERT INTO request_aggregates FORMAT JSONEachRow\n" + "\n".join(json.dumps(r) for r in agg_rows))

    # Insert initial v2/v3 minute rows (10:00 mixed v2+v3, 11:00 early v3, 12:00 unbuilt v3).
    initial_dims = [
        *_build_dim_rows(h10_v2, batch_id=_BID_1, sem_ver=2),
        *_build_dim_rows(h10_v3, batch_id=_BID_2, sem_ver=3),
        *_build_dim_rows(h11_early, batch_id=_BID_2, sem_ver=3),
        *_build_dim_rows(h12_evs, batch_id=_BID_3, sem_ver=3),
    ]
    db.query(
        "INSERT INTO network_minute_dimensions FORMAT JSONEachRow\n" + "\n".join(json.dumps(r) for r in initial_dims)
    )
    late_dims = _build_dim_rows(h11_late, batch_id=_BID_4, sem_ver=3)
    return all_evs, late_dims


def _svc(client: _ChdbClient) -> HighScaleService:
    return HighScaleService(service_id=_SVC, client=client, cursor_secret=b"secret", request_watermark=None)


def _assert_close(a: Any, b: Any, *, rel: float = 1e-6) -> None:
    if isinstance(a, dict) and isinstance(b, dict):
        assert sorted(a.keys()) == sorted(b.keys())
        for k in a:
            if k in {
                "section_timings",
                "debug_queries",
                "debug_calls",
                "debug_sqlite",
                "debug_postgres",
                "is_cached",
                "response_cache",
            }:
                continue
            _assert_close(a[k], b[k], rel=rel)
    elif isinstance(a, list) and isinstance(b, list):
        assert len(a) == len(b)
        for x, y in zip(a, b, strict=True):
            _assert_close(x, y, rel=rel)
    elif isinstance(a, float) or isinstance(b, float):
        assert a is not None and b is not None
        assert math.isclose(float(a), float(b), rel_tol=rel, abs_tol=1e-6), f"{a} != {b}"
    else:
        assert a == b


@pytest.mark.parametrize("enable_analyzer", [0, 1])
def test_network_hourly_v1_exact_parity_mixed_versions_dirty_open_edges_and_fail_closed(
    monkeypatch: pytest.MonkeyPatch, enable_analyzer: int
) -> None:
    from chdb.session import Session

    monkeypatch.setattr(hs_network, "is_real_clickhouse_client", lambda c: getattr(c, "_real_ch", False))
    monkeypatch.setattr(hs_network, "resolve_asn_display_labels", lambda _sid, asns: {a: f"AS{a}" for a in asns})
    monkeypatch.setattr(hs_network, "_is_service_edge_only", lambda _sid: False)

    start_iso = "2026-12-25T09:59:30Z"
    end_iso = "2026-12-25T13:00:30Z"
    start_dt = datetime(2026, 12, 25, 9, 59, 30, tzinfo=UTC)
    end_dt = datetime(2026, 12, 25, 13, 0, 30, tzinfo=UTC)
    seal_now = datetime(2026, 12, 25, 12, 10, tzinfo=UTC)  # 10:00 and 11:00 settled; 12:00 open.

    with Session() as db:
        _, late_dims = _seed_chdb(db, ea=enable_analyzer)
        # Seal 10:00 (mixed sem_ver=2 + 3) and 11:00 (early only).
        build_client = _ChdbClient(db)
        report = nhr.backfill_network_hours(build_client, _SVC, days=2, apply=True, now=seal_now)
        assert sorted(report.rebuilt) == [
            datetime(2026, 12, 25, 10, 0, tzinfo=UTC),
            datetime(2026, 12, 25, 11, 0, tzinfo=UTC),
        ]
        assert datetime(2026, 12, 25, 12, 0, tzinfo=UTC) in report.open_or_unpublished

        # Mark 11:00 dirty and land a late batch; readers must route 11:00 back to minute rows.
        late_now = seal_now + timedelta(minutes=2)
        nhr.mark_network_hours_dirty(build_client, _SVC, [datetime(2026, 12, 25, 11, 0, tzinfo=UTC)], now=late_now)
        db.query(
            "INSERT INTO network_minute_dimensions FORMAT JSONEachRow\n" + "\n".join(json.dumps(r) for r in late_dims)
        )

        # Baseline: force hourly plan to None (pure network_minute_dimensions + edge raw).
        _clear_caches()
        base_client = _ChdbClient(db)
        monkeypatch.setattr(hs_network, "_resolve_network_hourly_plan", lambda *_a, **_kw: None)
        base_health_h = network_health(
            _svc(base_client), NetworkHealthRequest(bucket_seconds=3600, top_n=10), start_iso, end_iso
        )
        base_health_5m = network_health(
            _svc(base_client), NetworkHealthRequest(bucket_seconds=300, top_n=10), start_iso, end_iso
        )
        base_health_15m = network_health(
            _svc(base_client), NetworkHealthRequest(bucket_seconds=900, top_n=10), start_iso, end_iso
        )
        base_quality = network_quality(_svc(base_client), NetworkQualityRequest(), start_iso, end_iso)
        base_pop = get_pop_health(_svc(base_client), start_dt, end_dt)
        base_tr = get_transport_metrics(_svc(base_client), start_iso, end_iso)

        # Accelerated: real _resolve_network_hourly_plan reading sealed 10:00 from hourly, 11:00 dirty + 12:00 open from minute, edges from raw.
        monkeypatch.undo()
        monkeypatch.setattr(hs_network, "is_real_clickhouse_client", lambda c: getattr(c, "_real_ch", False))
        monkeypatch.setattr(hs_network, "resolve_asn_display_labels", lambda _sid, asns: {a: f"AS{a}" for a in asns})
        monkeypatch.setattr(hs_network, "_is_service_edge_only", lambda _sid: False)
        _clear_caches()
        hr_client = _ChdbClient(db)
        hr_health_h = network_health(
            _svc(hr_client), NetworkHealthRequest(bucket_seconds=3600, top_n=10), start_iso, end_iso
        )
        assert any(
            nhr.NETWORK_HOURLY_V1_TABLE in sql and "/* hs_network:heatmap_v2 */" in sql for sql, _ in hr_client.calls
        )
        assert any(
            nhr.NETWORK_HOURLY_V1_TABLE in sql and "/* hs_network:map_metro_v2 */" in sql for sql, _ in hr_client.calls
        )
        _assert_close(hr_health_h.model_dump(mode="json"), base_health_h.model_dump(mode="json"))

        # Sub-hour bucket resolution keeps bucketed queries on minute dims while routing whole-window halves through hourly.
        for bs, base_resp in ((300, base_health_5m), (900, base_health_15m)):
            _clear_caches()
            sub_client = _ChdbClient(db)
            sub_resp = network_health(
                _svc(sub_client), NetworkHealthRequest(bucket_seconds=bs, top_n=10), start_iso, end_iso
            )
            heatmap_calls = [sql for sql, _ in sub_client.calls if "/* hs_network:heatmap_v2 */" in sql]
            map_calls = [sql for sql, _ in sub_client.calls if "/* hs_network:map_v2 */" in sql]
            hm_whole_calls = [sql for sql, _ in sub_client.calls if "/* hs_network:heatmap_whole_v2 */" in sql]
            metro_whole_calls = [sql for sql, _ in sub_client.calls if "/* hs_network:metro_whole_v2 */" in sql]
            assert heatmap_calls and all(
                nhr.NETWORK_HOURLY_V1_TABLE not in sql and "GROUPING SETS" not in sql for sql in heatmap_calls
            )
            assert map_calls and all(
                nhr.NETWORK_HOURLY_V1_TABLE not in sql and "GROUPING SETS" not in sql for sql in map_calls
            )
            assert len(hm_whole_calls) == 1
            assert nhr.NETWORK_HOURLY_V1_TABLE in hm_whole_calls[0]
            assert "network_minute_dimensions" in hm_whole_calls[0]
            assert "UNION ALL" in hm_whole_calls[0]
            for unused in ("throughput_sk_", "rtt_min_sk_", "rtt_cong_sk_", "rtt_var_sk_", "c_speed", "bucket_ts"):
                assert unused not in hm_whole_calls[0]
            assert len(metro_whole_calls) == 1
            assert nhr.NETWORK_HOURLY_V1_TABLE in metro_whole_calls[0]
            assert "network_minute_dimensions" in metro_whole_calls[0]
            assert "UNION ALL" in metro_whole_calls[0]
            assert "bucket_ts" not in metro_whole_calls[0]
            assert "i_lat" not in metro_whole_calls[0] and "i_lon" not in metro_whole_calls[0]
            _assert_close(sub_resp.model_dump(mode="json"), base_resp.model_dump(mode="json"))

        # map_only skips metro_whole_v2 when bs < 3600.
        _clear_caches()
        mo_client = _ChdbClient(db)
        network_health(
            _svc(mo_client),
            NetworkHealthRequest(bucket_seconds=300, top_n=10, sections=["map_buckets"]),
            start_iso,
            end_iso,
        )
        assert any("/* hs_network:map_v2 */" in sql for sql, _ in mo_client.calls)
        assert not any("/* hs_network:metro_whole_v2 */" in sql for sql, _ in mo_client.calls)

        _clear_caches()
        hr_q_client = _ChdbClient(db)
        hr_quality = network_quality(_svc(hr_q_client), NetworkQualityRequest(), start_iso, end_iso)
        assert any(
            nhr.NETWORK_HOURLY_V1_TABLE in sql and "/* hs_network:quality_v2 */" in sql for sql, _ in hr_q_client.calls
        )
        _assert_close(hr_quality.model_dump(mode="json"), base_quality.model_dump(mode="json"))

        _clear_caches()
        hr_pop_client = _ChdbClient(db)
        hr_pop = get_pop_health(_svc(hr_pop_client), start_dt, end_dt)
        assert any(
            nhr.NETWORK_HOURLY_V1_TABLE in sql and "/* hs_network:pop_v2 */" in sql for sql, _ in hr_pop_client.calls
        )
        _assert_close(hr_pop.model_dump(mode="json"), base_pop.model_dump(mode="json"))

        _clear_caches()
        hr_tr_client = _ChdbClient(db)
        hr_tr = get_transport_metrics(_svc(hr_tr_client), start_iso, end_iso)
        assert any(
            nhr.NETWORK_HOURLY_V1_TABLE in sql and "/* hs_network:transport_v2 */" in sql
            for sql, _ in hr_tr_client.calls
        )
        _assert_close(hr_tr.model_dump(mode="json"), base_tr.model_dump(mode="json"))

        # Gap inside sealed hour 10:00 excludes 10:00 from clean_pairs (routes to minute + gap raw fallback).
        _clear_caches()
        gap_client = _ChdbClient(db)
        gap_plan = hs_network._resolve_network_hourly_plan(
            gap_client,
            _SVC,
            start_dt,
            end_dt,
            ((datetime(2026, 12, 25, 10, 15, tzinfo=UTC), datetime(2026, 12, 25, 10, 16, tzinfo=UTC)),),
        )
        assert gap_plan is None  # 10:00 excluded due to gap; 11:00 is dirty; 12:00 is open.

        # Fully sealed aligned hour [10:00, 11:00) scans ONLY network_hourly_dimensions_v1 (no minute table or double sumMapState).
        _clear_caches()
        pure_client = _ChdbClient(db)
        pure_s, pure_e = "2026-12-25T10:00:00Z", "2026-12-25T11:00:00Z"
        pure_tr = get_transport_metrics(_svc(pure_client), pure_s, pure_e)
        tr_calls = [sql for sql, _ in pure_client.calls if "/* hs_network:transport_v2 */" in sql]
        assert len(tr_calls) == 1
        assert nhr.NETWORK_HOURLY_V1_TABLE in tr_calls[0]
        assert "FROM network_minute_dimensions" not in tr_calls[0]
        assert pure_tr.total_requests == 8  # 1+1 (sem_ver 2) + 2+4 (sem_ver 3 weighted)

        for pure_bs in (300, 900, 3600):
            _clear_caches()
            monkeypatch.setattr(hs_network, "_resolve_network_hourly_plan", lambda *_a, **_kw: None)
            pure_base = network_health(
                _svc(_ChdbClient(db)), NetworkHealthRequest(bucket_seconds=pure_bs, top_n=10), pure_s, pure_e
            )
            monkeypatch.undo()
            monkeypatch.setattr(hs_network, "is_real_clickhouse_client", lambda c: getattr(c, "_real_ch", False))
            monkeypatch.setattr(
                hs_network, "resolve_asn_display_labels", lambda _sid, asns: {a: f"AS{a}" for a in asns}
            )
            monkeypatch.setattr(hs_network, "_is_service_edge_only", lambda _sid: False)
            _clear_caches()
            p_client = _ChdbClient(db)
            pure_hr = network_health(
                _svc(p_client), NetworkHealthRequest(bucket_seconds=pure_bs, top_n=10), pure_s, pure_e
            )
            if pure_bs >= 3600:
                hm_sql = next(sql for sql, _ in p_client.calls if "/* hs_network:heatmap_v2 */" in sql)
                mm_sql = next(sql for sql, _ in p_client.calls if "/* hs_network:map_metro_v2 */" in sql)
                for q in (hm_sql, mm_sql):
                    assert nhr.NETWORK_HOURLY_V1_TABLE in q
                    assert "FROM network_minute_dimensions" not in q
                    assert "sumMapState(" not in q
                    assert "sumMapMerge(" not in q
            else:
                hm_sql = next(sql for sql, _ in p_client.calls if "/* hs_network:heatmap_v2 */" in sql)
                map_sql = next(sql for sql, _ in p_client.calls if "/* hs_network:map_v2 */" in sql)
                hm_w_sql = next(sql for sql, _ in p_client.calls if "/* hs_network:heatmap_whole_v2 */" in sql)
                metro_w_sql = next(sql for sql, _ in p_client.calls if "/* hs_network:metro_whole_v2 */" in sql)
                for q in (hm_sql, map_sql):
                    assert nhr.NETWORK_HOURLY_V1_TABLE not in q
                    assert "GROUPING SETS" not in q
                    assert "sumMapState(" not in q
                    assert "sumMapMerge(" not in q
                for q in (hm_w_sql, metro_w_sql):
                    assert nhr.NETWORK_HOURLY_V1_TABLE in q
                    assert "FROM network_minute_dimensions" not in q
                    assert "sumMapState(" not in q
                    assert "sumMapMerge(" not in q
            _assert_close(pure_hr.model_dump(mode="json"), pure_base.model_dump(mode="json"))

        # Sealed hour [10:00, 11:00) with sub-minute raw edge [09:59:30, 10:00:00): minute_spans is empty, raw_spans non-empty.
        edge_s, edge_e = "2026-12-25T09:59:30Z", "2026-12-25T11:00:00Z"
        _clear_caches()
        monkeypatch.setattr(hs_network, "_resolve_network_hourly_plan", lambda *_a, **_kw: None)
        edge_base = network_health(
            _svc(_ChdbClient(db)), NetworkHealthRequest(bucket_seconds=300, top_n=10), edge_s, edge_e
        )
        monkeypatch.undo()
        monkeypatch.setattr(hs_network, "is_real_clickhouse_client", lambda c: getattr(c, "_real_ch", False))
        monkeypatch.setattr(hs_network, "resolve_asn_display_labels", lambda _sid, asns: {a: f"AS{a}" for a in asns})
        monkeypatch.setattr(hs_network, "_is_service_edge_only", lambda _sid: False)
        _clear_caches()
        edge_client = _ChdbClient(db)
        edge_hr = network_health(_svc(edge_client), NetworkHealthRequest(bucket_seconds=300, top_n=10), edge_s, edge_e)
        hm_w_edge = next(sql for sql, _ in edge_client.calls if "/* hs_network:heatmap_whole_v2 */" in sql)
        metro_w_edge = next(sql for sql, _ in edge_client.calls if "/* hs_network:metro_whole_v2 */" in sql)
        for q in (hm_w_edge, metro_w_edge):
            assert nhr.NETWORK_HOURLY_V1_TABLE in q
            assert "FROM network_minute_dimensions" not in q
            assert "request_facts" in q
        _assert_close(edge_hr.model_dump(mode="json"), edge_base.model_dump(mode="json"))

        # Rolling deploy safety: dropping hourly tables fails closed to network_minute_dimensions cleanly.
        for tbl in (
            nhr.NETWORK_HOURLY_V1_TABLE,
            nhr.NETWORK_HOURLY_V1_MARKER_TABLE,
            nhr.NETWORK_HOURLY_V1_DIRTY_TABLE,
        ):
            db.query(f"DROP TABLE IF EXISTS {tbl} SYNC")
        _clear_caches()
        fc_client = _ChdbClient(db)
        fc_health = network_health(
            _svc(fc_client), NetworkHealthRequest(bucket_seconds=3600, top_n=10), start_iso, end_iso
        )
        _assert_close(fc_health.model_dump(mode="json"), base_health_h.model_dump(mode="json"))


@pytest.mark.parametrize("enable_analyzer", [0, 1])
def test_metro_whole_v2_limit_200_tie_breakers_and_valid_metro_filtering(
    monkeypatch: pytest.MonkeyPatch, enable_analyzer: int
) -> None:
    from chdb.session import Session

    monkeypatch.setattr(hs_network, "is_real_clickhouse_client", lambda c: getattr(c, "_real_ch", False))
    monkeypatch.setattr(hs_network, "_network_v2_coverage_status", lambda *_a, **_kw: "v2")
    monkeypatch.setattr(hs_network, "resolve_asn_display_labels", lambda _sid, asns: {a: f"AS{a}" for a in asns})
    monkeypatch.setattr(hs_network, "_is_service_edge_only", lambda _sid: False)

    start_iso, end_iso = "2026-12-25T10:00:00Z", "2026-12-25T11:00:00Z"
    seal_now = datetime(2026, 12, 25, 12, 10, tzinfo=UTC)

    with Session() as db:
        _seed_chdb(db, ea=enable_analyzer)
        # Reset minute table with 205 valid metros + invalid metro edge cases (including trailing-tab >3-tab key).
        db.query("TRUNCATE TABLE network_minute_dimensions")
        db.query(f"TRUNCATE TABLE {nhr.NETWORK_HOURLY_V1_TABLE}")
        db.query(f"TRUNCATE TABLE {nhr.NETWORK_HOURLY_V1_MARKER_TABLE}")
        db.query(f"TRUNCATE TABLE {nhr.NETWORK_HOURLY_V1_DIRTY_TABLE}")
        rows: list[dict[str, Any]] = []
        base_ev = _sample_events()[1][0]
        for idx in range(205):
            # Give distinct weights so top 200 is unambiguous; tie the last few only inside top 200 to verify determinism.
            reqs = 500 - idx if idx < 195 else 50
            ev = {
                **base_ev,
                "country": "US",
                "region": "CA",
                "city": f"City{idx:03d}",
                "metro": str(10000 + idx),
                "tcp_rtt": 15000.0 + idx * 10.0,
                "sample_prob": 1.0,
            }
            for r in _build_dim_rows([ev], batch_id=_BID_1, sem_ver=3):
                if r["dimension"] in ("geo", "summary", "asn"):
                    r["requests"] = reqs
                    r["w_requests"] = float(reqs)
                    r["tcp_rtt_count"] = reqs
                    r["w_tcp_rtt_count"] = float(reqs)
                    rows.append(r)
        # Add invalid metro strings and a 4-tab value whose 4th field is a valid metro.
        for bad_val, reqs in (
            ("US\tNoMetro\tCA\t", 9999),
            ("US\tZero\tCA\t0", 9999),
            ("US\tAlpha\tCA\tabc", 9999),
            ("US\tFloat\tCA\t12.5", 9999),
            ("US\tShort", 9999),
            ("US\tExtraTab\tCA\t99999\t", 1000),
        ):
            r = _build_dim_rows([base_ev], batch_id=_BID_1, sem_ver=3)[0]
            r.update(
                {
                    "dimension": "geo",
                    "value": bad_val,
                    "c_speed": "",
                    "requests": reqs,
                    "w_requests": float(reqs),
                    "tcp_rtt_count": reqs,
                    "w_tcp_rtt_count": float(reqs),
                }
            )
            rows.append(r)
        db.query("INSERT INTO network_minute_dimensions FORMAT JSONEachRow\n" + "\n".join(json.dumps(r) for r in rows))
        build_client = _ChdbClient(db)
        report = nhr.backfill_network_hours(build_client, _SVC, days=2, apply=True, now=seal_now)
        assert report.rebuilt == [datetime(2026, 12, 25, 10, 0, tzinfo=UTC)]

        _clear_caches()
        hr_client = _ChdbClient(db)
        hr_resp = network_health(_svc(hr_client), NetworkHealthRequest(bucket_seconds=300, top_n=5), start_iso, end_iso)
        metro_sql = next(sql for sql, _ in hr_client.calls if "/* hs_network:metro_whole_v2 */" in sql)
        assert "LIMIT 200" in metro_sql
        assert "ORDER BY reqs DESC, country ASC, city ASC, region ASC, metro ASC" in metro_sql
        cities = [m.city for m in hr_resp.metro_leaderboard]
        assert len(cities) == 200
        assert any("Extratab" in c for c in cities)
        for bad_label in ("Nometro", "Zero", "Alpha", "Float", "Short"):
            assert all(bad_label not in c for c in cities)
        # Tied rows at reqs=50 must be ordered deterministically by city/metro.
        tied = [m.city for m in hr_resp.metro_leaderboard if m.total_reqs == 50]
        assert len(tied) == 4  # 1 (Extratab=1000) + 195 (500..306) + 4 tied at 50 = 200
        assert tied == sorted(tied)

        # Verify exact parity vs minute-level path across the non-tied top 196 metros.
        _clear_caches()
        monkeypatch.setattr(hs_network, "_resolve_network_hourly_plan", lambda *_a, **_kw: None)
        base_resp = network_health(
            _svc(_ChdbClient(db)), NetworkHealthRequest(bucket_seconds=300, top_n=5), start_iso, end_iso
        )
        assert [m.model_dump() for m in hr_resp.metro_leaderboard[:196]] == [
            m.model_dump() for m in base_resp.metro_leaderboard[:196]
        ]


@pytest.mark.parametrize("enable_analyzer", [0, 1])
def test_heatmap_v2_single_stage_summap_raw_float_and_negative_rtt_cong_parity(
    monkeypatch: pytest.MonkeyPatch, enable_analyzer: int
) -> None:
    from chdb.session import Session

    monkeypatch.setattr(hs_network, "is_real_clickhouse_client", lambda c: getattr(c, "_real_ch", False))
    monkeypatch.setattr(hs_network, "resolve_asn_display_labels", lambda _sid, asns: {a: f"AS{a}" for a in asns})
    monkeypatch.setattr(hs_network, "_is_service_edge_only", lambda _sid: False)

    start_iso = "2026-12-25T09:59:30Z"
    end_iso = "2026-12-25T13:00:30Z"
    seal_now = datetime(2026, 12, 25, 12, 10, tzinfo=UTC)

    with Session() as db:
        _seed_chdb(db, ea=enable_analyzer)
        # Inject events with tcp_rtt < rtt_min so rtt_cong_sk_v holds negative values in both hourly and minute rows.
        neg_h10 = [
            {
                "timestamp": "2026-12-25T10:20:00Z",
                "country": "US",
                "city": "SF",
                "region": "CA",
                "metro": "807",
                "asn": 13335,
                "pop": "SJC",
                "status": 200,
                "cache": "HIT",
                "tcp_rtt": 2000.0,
                "rtt_min": 7500.0,
                "rtt_var": 300.0,
                "ttfb": 5000.0,
                "ploss": 0.0,
                "resp_bytes": 1000,
                "elapsed": 1000.0,
                "transport": "tcp",
                "c_speed": "broadband",
                "sample_prob": 1.0,
            },
            {
                "timestamp": "2026-12-25T10:25:00Z",
                "country": "US",
                "city": "SF",
                "region": "CA",
                "metro": "807",
                "asn": 13335,
                "pop": "SJC",
                "status": 200,
                "cache": "HIT",
                "tcp_rtt": 4000.0,
                "rtt_min": 6000.0,
                "rtt_var": 0.0,
                "ttfb": 5000.0,
                "ploss": 0.0,
                "resp_bytes": 0,
                "elapsed": 1000.0,
                "transport": "tcp",
                "c_speed": "mobile",
                "sample_prob": 1.0,
            },
        ]
        neg_h12 = [
            {
                **neg_h10[0],
                "timestamp": "2026-12-25T12:20:00Z",
                "tcp_rtt": 1500.0,
                "rtt_min": 9000.0,
            }
        ]
        extra_dims = [
            *_build_dim_rows(neg_h10, batch_id=_BID_2, sem_ver=3),
            *_build_dim_rows(neg_h12, batch_id=_BID_3, sem_ver=3),
        ]
        # Force -0.0 in rtt_min_sk_v and throughput_sk_v to verify raw_float zero normalization too.
        for r in extra_dims:
            if r["dimension"] == "asn" and r["value"] == "13335" and r["c_speed"] == "mobile":
                r["throughput_sk_v"] = [-0.0 if v == 0.0 else v for v in r["throughput_sk_v"]]
        db.query(
            "INSERT INTO network_minute_dimensions FORMAT JSONEachRow\n" + "\n".join(json.dumps(r) for r in extra_dims)
        )
        # Keep request_aggregates in sync with extra_dims so _network_v2_coverage_plan sees complete v2 hours.
        extra_agg_counts: dict[tuple[str, str, str], int] = defaultdict(int)
        for ev in (*neg_h10, *neg_h12):
            bkt = ev["timestamp"][:16] + ":00"
            extra_agg_counts[(bkt, "status", str(ev["status"]))] += 1
            extra_agg_counts[(bkt, "cache", str(ev["cache"]))] += 1
        extra_agg_rows = [
            {
                "service_id": _SVC,
                "bucket_start": bkt,
                "dimension": dim,
                "value": val,
                "request_count": cnt,
                "batch_id": _BID_2 if "T10:" in bkt else _BID_3,
                "publication_state": "visible",
            }
            for (bkt, dim, val), cnt in sorted(extra_agg_counts.items())
        ]
        db.query(
            "INSERT INTO request_aggregates FORMAT JSONEachRow\n" + "\n".join(json.dumps(r) for r in extra_agg_rows)
        )
        build_client = _ChdbClient(db)
        report = nhr.backfill_network_hours(build_client, _SVC, days=2, apply=True, now=seal_now)
        assert datetime(2026, 12, 25, 10, 0, tzinfo=UTC) in report.rebuilt

        # Baseline: force hourly plan to None.
        _clear_caches()
        monkeypatch.setattr(hs_network, "_resolve_network_hourly_plan", lambda *_a, **_kw: None)
        base_resp = network_health(
            _svc(_ChdbClient(db)),
            NetworkHealthRequest(bucket_seconds=3600, top_n=10, sections=["heatmap"]),
            start_iso,
            end_iso,
        )

        # Optimized hybrid path (sealed hourly + open minute + raw edges).
        monkeypatch.undo()
        monkeypatch.setattr(hs_network, "is_real_clickhouse_client", lambda c: getattr(c, "_real_ch", False))
        monkeypatch.setattr(hs_network, "resolve_asn_display_labels", lambda _sid, asns: {a: f"AS{a}" for a in asns})
        monkeypatch.setattr(hs_network, "_is_service_edge_only", lambda _sid: False)
        _clear_caches()
        hyb_client = _ChdbClient(db)
        hyb_resp = network_health(
            _svc(hyb_client),
            NetworkHealthRequest(bucket_seconds=3600, top_n=10, sections=["heatmap"]),
            start_iso,
            end_iso,
        )
        hm_sql = next(sql for sql, _ in hyb_client.calls if "/* hs_network:heatmap_v2 */" in sql)
        assert nhr.NETWORK_HOURLY_V1_TABLE in hm_sql
        assert "sumMapState(" not in hm_sql
        assert "sumMapMerge(" not in hm_sql
        assert "sumMap(" in hm_sql
        for col in ("throughput_sk_v", "tcp_rtt_sk_v", "rtt_min_sk_v", "rtt_var_sk_v"):
            assert f"9223372036854775808)))), {col})" not in hm_sql
        assert "rtt_cong_sk_v" in hm_sql and "9223372036854775808)))), rtt_cong_sk_v)" in hm_sql
        _assert_close(hyb_resp.model_dump(mode="json"), base_resp.model_dump(mode="json"))

        # Confirm negative congestion values actually appeared in the response.
        cong_vals = [
            b.rtt_congestion_us for row in hyb_resp.heatmap for b in row.buckets if b.rtt_congestion_us is not None
        ]
        assert any(v < 0 for v in cong_vals), f"expected negative congestion in {cong_vals}"

        # Pure hourly aligned window [10:00, 11:00) also uses raw_float on the 4 non-neg sketches and bit-preserving encoding on rtt_cong.
        pure_s, pure_e = "2026-12-25T10:00:00Z", "2026-12-25T11:00:00Z"
        _clear_caches()
        monkeypatch.setattr(hs_network, "_resolve_network_hourly_plan", lambda *_a, **_kw: None)
        pure_base = network_health(
            _svc(_ChdbClient(db)),
            NetworkHealthRequest(bucket_seconds=3600, top_n=10, sections=["heatmap"]),
            pure_s,
            pure_e,
        )
        monkeypatch.undo()
        monkeypatch.setattr(hs_network, "is_real_clickhouse_client", lambda c: getattr(c, "_real_ch", False))
        monkeypatch.setattr(hs_network, "resolve_asn_display_labels", lambda _sid, asns: {a: f"AS{a}" for a in asns})
        monkeypatch.setattr(hs_network, "_is_service_edge_only", lambda _sid: False)
        _clear_caches()
        pure_client = _ChdbClient(db)
        pure_resp = network_health(
            _svc(pure_client),
            NetworkHealthRequest(bucket_seconds=3600, top_n=10, sections=["heatmap"]),
            pure_s,
            pure_e,
        )
        pure_hm_sql = next(sql for sql, _ in pure_client.calls if "/* hs_network:heatmap_v2 */" in sql)
        assert "sumMapState(" not in pure_hm_sql
        assert "sumMapMerge(" not in pure_hm_sql
        for col in ("throughput_sk_v", "tcp_rtt_sk_v", "rtt_min_sk_v", "rtt_var_sk_v"):
            assert f"9223372036854775808)))), {col})" not in pure_hm_sql
        assert "9223372036854775808)))), rtt_cong_sk_v)" in pure_hm_sql
        _assert_close(pure_resp.model_dump(mode="json"), pure_base.model_dump(mode="json"))


@pytest.mark.parametrize("enable_analyzer", [0, 1])
def test_network_raw_sites_aggregate_int32_slots_before_key_conversion(
    monkeypatch: pytest.MonkeyPatch, enable_analyzer: int
) -> None:
    from chdb.session import Session

    monkeypatch.setattr(hs_network, "is_real_clickhouse_client", lambda c: getattr(c, "_real_ch", False))
    monkeypatch.setattr(hs_network, "resolve_asn_display_labels", lambda _sid, asns: {a: f"AS{a}" for a in asns})
    monkeypatch.setattr(hs_network, "_is_service_edge_only", lambda _sid: False)

    start_iso = "2026-12-25T09:59:30Z"
    end_iso = "2026-12-25T13:00:30Z"
    s_dt = datetime(2026, 12, 25, 9, 59, 30, tzinfo=UTC)
    e_dt = datetime(2026, 12, 25, 13, 0, 30, tzinfo=UTC)
    seal_now = datetime(2026, 12, 25, 12, 10, tzinfo=UTC)
    retrans_bit = capture_mask("retrans_verified")

    with Session() as db:
        _, late_dims = _seed_chdb(db, ea=enable_analyzer)
        db.query(
            "INSERT INTO network_minute_dimensions FORMAT JSONEachRow\n" + "\n".join(json.dumps(r) for r in late_dims)
        )
        # Edge rows covering negative rtt_cong, zero/negative-zero, NULL/NaN/Inf, and empty sketch groups.
        edge_facts = [
            {
                "service_id": _SVC,
                "event_id": "edge-neg-cong",
                "event_timestamp": "2026-12-25 09:59:40.000",
                "batch_id": _BID_1,
                "publication_state": "visible",
                "line_ordinal": 9001,
                "country": "US",
                "custom_fields": {
                    "region": "CA",
                    "city": "SF",
                    "metro": "807",
                    "lat": "37.77",
                    "lon": "-122.42",
                    "pop": "SJC",
                    "asn": "13335",
                    "c_speed": "broadband",
                    "status": "200",
                    "cache": "HIT",
                    "resp_bytes": "0",
                    "elapsed": "1000",
                    "ttfb": "5000",
                    "tcp_rtt": "2000",
                    "rtt_min": "7500",
                    "rtt_var": "-0.0",
                    "ploss": "0.0",
                    "delivery_rate": "1000",
                    "transport": "tcp",
                    "retrans": "0",
                    "proto": "h2",
                    "sample_prob": "1.0",
                },
                "capture_v1": retrans_bit,
            },
            {
                "service_id": _SVC,
                "event_id": "edge-nonfinite-empty-sk",
                "event_timestamp": "2026-12-25 13:00:10.000",
                "batch_id": _BID_1,
                "publication_state": "visible",
                "line_ordinal": 9002,
                "country": "DE",
                "custom_fields": {
                    "region": "BE",
                    "city": "Berlin",
                    "metro": "999",
                    "lat": "52.52",
                    "lon": "13.40",
                    "pop": "BER",
                    "asn": "13335",
                    "c_speed": "mobile",
                    "status": "200",
                    "cache": "MISS",
                    "resp_bytes": "100",
                    "elapsed": "0",
                    "ttfb": "nan",
                    "tcp_rtt": "inf",
                    "rtt_min": "nan",
                    "rtt_var": "inf",
                    "ploss": "0.0",
                    "delivery_rate": "",
                    "transport": "tcp",
                    "retrans": "0",
                    "proto": "h2",
                    "sample_prob": "1.0",
                },
                "capture_v1": retrans_bit,
            },
        ]
        db.query("INSERT INTO request_facts FORMAT JSONEachRow\n" + "\n".join(json.dumps(r) for r in edge_facts))
        nhr.backfill_network_hours(_ChdbClient(db), _SVC, days=2, apply=True, now=seal_now)

        _clear_caches()
        client_split = _ChdbClient(db)
        nh_split = network_health(
            _svc(client_split),
            NetworkHealthRequest(bucket_seconds=300, top_n=10),
            start_iso,
            end_iso,
        )
        _clear_caches()
        client_hm = _ChdbClient(db)
        nh_hm = network_health(
            _svc(client_hm),
            NetworkHealthRequest(bucket_seconds=3600, top_n=10, sections=["heatmap", "buckets"]),
            start_iso,
            end_iso,
        )
        _clear_caches()
        client_pop = _ChdbClient(db)
        pop_resp = get_pop_health(_svc(client_pop), s_dt, e_dt)
        _clear_caches()
        client_tr = _ChdbClient(db)
        tr_resp = get_transport_metrics(_svc(client_tr), start_iso, end_iso)

        map_sql = next(s for s, _ in client_split.calls if "/* hs_network:map_v2 */" in s)
        metro_sql = next(s for s, _ in client_split.calls if "/* hs_network:metro_whole_v2 */" in s)
        hm_whole_sql = next(s for s, _ in client_split.calls if "/* hs_network:heatmap_whole_v2 */" in s)
        hm_sql = next(s for s, _ in client_hm.calls if "/* hs_network:heatmap_v2 */" in s)
        pop_sql = next(s for s, _ in client_pop.calls if "/* hs_network:pop_v2 */" in s)
        tr_sql = next(s for s, _ in client_tr.calls if "/* hs_network:transport_v2 */" in s)

        for tag, sql in (
            ("map_v2", map_sql),
            ("metro_whole_v2", metro_sql),
            ("heatmap_whole_v2", hm_whole_sql),
            ("heatmap_v2", hm_sql),
            ("pop_v2", pop_sql),
            ("transport_v2", tr_sql),
        ):
            assert "arrayMap(_rv ->" not in sql, f"{tag} still quantizes per raw row via nested arrayMap"
            assert "sumMapIf([" in sql, f"{tag} must aggregate Int32 slots via sumMapIf"
            assert "SELECT *, " not in sql, f"{tag} must not project unused columns via SELECT *"
            assert "initializeAggregation(" not in sql, f"{tag} must merge directly without sumMapState"
        assert "sumMap(rtt_v, rtt_w)" in map_sql
        assert "sumMap(rtt_v, rtt_w)" in metro_sql
        assert "sumMap(rtt_v, rtt_w)" in hm_whole_sql
        assert "sumMap(rtt_v, rtt_w)" in pop_sql
        assert "sumMap(ttfb_v, ttfb_w)" in pop_sql
        assert "sumMapIf(rtt_v, rtt_w, dimension = 'summary')" in tr_sql
        for slot_col in ("tp_m.1", "rtt_m.1", "min_m.1", "var_m.1"):
            assert "arrayMap(_rm ->" not in hm_sql.split(slot_col, 1)[0].rsplit("AS ", 1)[-1]
            assert slot_col in hm_sql
        assert "cong_m.1" in hm_sql
        assert "9223372036854775808" in hm_sql.split("AS cong_v", 1)[0].rsplit("AS min_w", 1)[-1]
        assert "9223372036854775808" not in hm_sql.split("AS tp_v", 1)[0].rsplit("i_total_reqs,", 1)[-1]

        # Verify empty-sketch raw row (BER / inf RTT) and negative congestion / -0.0 edge row materialized cleanly.
        pop_by_name = {p.pop: p for p in pop_resp.data}
        assert pop_by_name["BER"].requests == 1
        assert pop_by_name["BER"].p50_rtt_us is None
        assert pop_by_name["BER"].p95_ttfb_ms is None
        assert pop_by_name["SJC"].requests >= 1
        assert tr_resp.tcp_rtt_p50_ms is not None
        assert nh_split.has_data is True
        edge_hm_buckets = [
            b
            for row in nh_hm.heatmap
            if row.asn == 13335
            for b in row.buckets
            if b.bucket.startswith("2026-12-25T09:00:00")
        ]
        assert len(edge_hm_buckets) == 1
        assert edge_hm_buckets[0].rtt_congestion_us is not None and edge_hm_buckets[0].rtt_congestion_us < 0
        assert edge_hm_buckets[0].rtt_jitter_us == 0.0
        assert edge_hm_buckets[0].throughput_bps == 0.0


@pytest.mark.parametrize("enable_analyzer", [0, 1])
def test_heatmap_v2_prewhere_inline_clean_pairs_and_cutoff_pushdown(
    monkeypatch: pytest.MonkeyPatch, enable_analyzer: int
) -> None:
    from chdb.session import Session

    monkeypatch.setattr(hs_network, "is_real_clickhouse_client", lambda c: getattr(c, "_real_ch", False))
    monkeypatch.setattr(hs_network, "resolve_asn_display_labels", lambda _sid, asns: {a: f"AS{a}" for a in asns})
    monkeypatch.setattr(hs_network, "_is_service_edge_only", lambda _sid: False)

    # 1. Inline clean_pairs in PREWHERE + use_bucket_pre_pass cutoff pushdown.
    start_iso = "2026-12-25T09:59:30Z"
    end_iso = "2026-12-25T13:30:30Z"
    seal_now = datetime(2026, 12, 25, 12, 10, tzinfo=UTC)
    with Session() as db:
        _seed_chdb(db, ea=enable_analyzer)
        nhr.backfill_network_hours(_ChdbClient(db), _SVC, days=2, apply=True, now=seal_now)
        _clear_caches()
        client_pre = _ChdbClient(db)
        # 3.5h at bs=60 -> 12,630s > 200*60 (12,000s), triggering use_bucket_pre_pass.
        resp_pre = network_health(
            _svc(client_pre),
            NetworkHealthRequest(bucket_seconds=60, top_n=10, sections=["heatmap"]),
            start_iso,
            end_iso,
        )
        hm_sql = next(s for s, _ in client_pre.calls if "/* hs_network:heatmap_v2 */" in s)
        prewhere_part = hm_sql.split("PREWHERE ", 1)[1].split(" WHERE ", 1)[0]
        assert "bucket_start >= toDateTime64(" in prewhere_part
        raw_pre_part = hm_sql.split("PREWHERE ", 2)[2].split(")))) GROUP BY asn, bucket_ts", 1)[0]
        assert "event_timestamp >= toDateTime64(" in raw_pre_part.split(") WHERE ", 1)[0]
        assert resp_pre.has_data is True

        # Pure hourly window with 1 sealed hour pushes clean_pairs predicate into PREWHERE (no arrayJoin).
        _clear_caches()
        client_hr = _ChdbClient(db)
        resp_hr = network_health(
            _svc(client_hr),
            NetworkHealthRequest(bucket_seconds=3600, top_n=10, sections=["heatmap"]),
            "2026-12-25T10:00:00Z",
            "2026-12-25T11:00:00Z",
        )
        hr_hm_sql = next(s for s, _ in client_hr.calls if "/* hs_network:heatmap_v2 */" in s)
        assert "arrayJoin(" not in hr_hm_sql
        assert "generation = toUInt64(" in hr_hm_sql.split("PREWHERE ", 1)[1].split(" GROUP BY ", 1)[0]
        assert resp_hr.has_data is True

    # 2. Fallback to arrayJoin in WHERE when clean_pairs exceeds inline caps (> 48 ranges).
    base_h = int(datetime(2026, 12, 20, 0, 0, tzinfo=UTC).timestamp())
    many_pairs = tuple((base_h + i * 3600, 1 + (i % 2)) for i in range(50))
    pre_sql, where_sql = hs_network._network_hourly_pairs_split(many_pairs)
    assert pre_sql == ""
    assert "arrayJoin(" in where_sql
    small_pre, small_where = hs_network._network_hourly_pairs_split(many_pairs[:4])
    assert "generation = toUInt64(" in small_pre
    assert small_where == ""


def test_window_rows_and_non_v2_top_asns_pin_hourly_rollup_plan(monkeypatch: pytest.MonkeyPatch) -> None:
    from types import SimpleNamespace

    from backend.high_scale import aggregate_query as aq

    start = datetime(2026, 12, 20, 0, 0, tzinfo=UTC)
    end = start + timedelta(hours=4)
    calls: list[tuple[str, dict[str, Any]]] = []

    class _PlanClient:
        _http = SimpleNamespace(_transport=object())
        enable_hourly_rollups = True

        def execute(self, sql: str, params: dict[str, Any] | None = None, **_kw: Any) -> list[dict[str, Any]]:
            calls.append((sql, dict(params or {})))
            if "/* hs_network:window_rows_plan */" in sql or "/* hs_network:top_asns_plan */" in sql:
                return [
                    {"hour_ts": int((start + timedelta(hours=h)).timestamp()), "max_generation": 1} for h in range(4)
                ]
            if "/* hs_network:window_rows */" in sql:
                return [{"total_rows": 1200}]
            if "request_aggregates_1h_v2" in sql and "dimension='asn'" in sql:
                return [{"asn": 13335, "cnt": 500}]
            return []

    _clear_caches()
    aq._agg_hourly_plan_cache.clear()
    monkeypatch.setattr(hs_network, "is_real_clickhouse_client", lambda _c: True)
    monkeypatch.setattr(hs_network, "resolve_asn_display_labels", lambda _sid, asns: {a: f"AS{a}" for a in asns})
    monkeypatch.setattr(hs_network, "_is_service_edge_only", lambda _sid: False)
    client = _PlanClient()
    assert hs_network._hs_window_rows_from_aggregates(client, _SVC, start, end) == 1200.0
    win_sql = next(sql for sql, _ in calls if "/* hs_network:window_rows */" in sql)
    assert any("/* hs_network:window_rows_plan */" in sql for sql, _ in calls)
    assert "request_aggregates_1h_v2" in win_sql
    assert "request_aggregates_1h_v2_marker" not in win_sql
    assert "request_aggregates_1h_v2_dirty" not in win_sql
    assert "generation = toUInt64(1)" in win_sql

    _clear_caches()
    aq._agg_hourly_plan_cache.clear()
    calls.clear()
    key_info = hs_network._window_rows_cache_key(client, _SVC, start, end)
    assert key_info is not None
    hs_network._window_rows_cache[key_info[0]] = 1200.0
    network_health(
        _svc(client),
        NetworkHealthRequest(bucket_seconds=3600, top_n=5, sections=["heatmap"]),
        start.isoformat(),
        end.isoformat(),
    )
    assert any("/* hs_network:top_asns_plan */" in sql for sql, _ in calls)
    asn_sql = next(sql for sql, _ in calls if "request_aggregates_1h_v2" in sql and "dimension='asn'" in sql)
    assert "request_aggregates_1h_v2_marker" not in asn_sql
    assert "request_aggregates_1h_v2_dirty" not in asn_sql
    assert "generation = toUInt64(1)" in asn_sql
