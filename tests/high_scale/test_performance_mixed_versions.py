"""chDB tests for scoped legacy fallback merged with current performance minute projections."""

from __future__ import annotations

from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from uuid import uuid4

import pytest

from backend.high_scale._common import pk_range_or_expr
from backend.high_scale.archive.clickhouse_batch import prepare_schema_sql
from backend.high_scale.performance import (
    DIMENSIONS_SEMANTIC_VERSION,
    TTL_SEMANTIC_VERSION,
    WATERFALL_SEMANTIC_VERSION,
    _perf_memo,
    _projection_percentile_batch,
    build_performance_projection_rows,
    performance_aggregates,
)
from backend.models.analytics import PerformanceRequest
from backend.models.common import FilterSpec
from tests.high_scale._ch_test_helpers import EmbeddedInsightClient, make_ch_test_service

pytestmark = pytest.mark.no_postgres

SQL_ROOT = Path(__file__).resolve().parents[2] / "backend" / "high_scale" / "sql"
_ALL_SECTIONS = {"top_urls", "top_asns", "ttl_dist", "waterfall"}


@pytest.fixture(autouse=True)
def _stub_asn_names(monkeypatch: pytest.MonkeyPatch) -> None:
    from backend.core import fos_client

    monkeypatch.setattr(fos_client, "get_asn_names", lambda _service_id, _asns: {})


def _sql_lit(value: Any) -> str:
    if value is None:
        return "NULL"
    if isinstance(value, bool):
        return "true" if value else "false"
    if isinstance(value, str):
        return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"
    return str(value)


def _ch_map(mapping: dict[str, str]) -> str:
    return "map(" + ", ".join(f"{_sql_lit(k)}, {_sql_lit(v)}" for k, v in mapping.items()) + ")"


def _ch_array(values: list[Any], elem_type: str) -> str:
    return f"CAST([{', '.join(str(v) for v in values)}], 'Array({elem_type})')"


def _strip_meta(payload: dict[str, Any]) -> dict[str, Any]:
    return {k: v for k, v in payload.items() if k not in ("section_timings", "response_cache")}


class _RecordingClient(EmbeddedInsightClient):
    def __init__(self, db: Any, *, real_ch: bool = False) -> None:
        super().__init__(db)
        self.calls: list[str] = []
        if real_ch:
            self._http = SimpleNamespace(_transport=object())

    def execute(self, sql: str, params: dict[str, Any] | None = None, *, settings: Any = None) -> list[dict[str, Any]]:
        self.calls.append(sql)
        return super().execute(sql, params or {}, settings=settings)


def _init_db(tmp_path: Path) -> Any:
    chdb = pytest.importorskip("chdb.session")
    db = chdb.Session(str(tmp_path))
    db.query("SET session_timezone='UTC', date_time_input_format='best_effort'")
    for fname in ("publication_schema.sql", "request_schema.sql", "performance_schema.sql"):
        ddl = prepare_schema_sql((SQL_ROOT / fname).read_text("utf-8"), replicated=False)
        for stmt in ddl.split(";"):
            lines = [line for line in stmt.splitlines() if not line.lstrip().startswith("--")]
            cleaned = "\n".join(lines).strip()
            if cleaned:
                db.query(cleaned)
    return db


def _event(
    ts: datetime,
    url: str,
    *,
    asn: str | int | None = "64500",
    elapsed: float | None = 50_000.0,
    ttfb: float | None = 0.03,
    ottfb: float | None = 15_000.0,
    ottlb: float | None = 35_000.0,
    cache: str = "MISS",
    ttl: str | int | float | None = "120",
    country: str = "US",
    event_id: str | None = None,
) -> dict[str, Any]:
    row: dict[str, Any] = {
        "event_id": event_id or str(uuid4()),
        "timestamp": ts.astimezone(UTC).isoformat(),
        "url": url,
        "cache": cache,
        "country": country,
    }
    if asn is not None:
        row["asn"] = asn
    if elapsed is not None:
        row["elapsed"] = elapsed
    if ttfb is not None:
        row["ttfb"] = ttfb
    if ottfb is not None:
        row["ottfb"] = ottfb
    if ottlb is not None:
        row["ottlb"] = ottlb
    if ttl is not None:
        row["ttl"] = ttl
    return row


def _seed_dataset(
    db: Any,
    service_id: str,
    rows: list[dict[str, Any]],
    *,
    legacy_dim_minutes: set[tuple[datetime, str]] = frozenset(),  # type: ignore[assignment]
    legacy_wf_minutes: set[datetime] = frozenset(),  # type: ignore[assignment]
    legacy_ttl_minutes: set[datetime] = frozenset(),  # type: ignore[assignment]
    skip_projection_minutes: set[datetime] = frozenset(),  # type: ignore[assignment]
    poison_facts_rows: list[dict[str, Any]] | None = None,
) -> None:
    batch_id = str(uuid4())
    for domain in ("request", "performance_dimensions", "performance_summary"):
        db.query(
            "INSERT INTO high_scale_batch_publications VALUES ("
            f"{_sql_lit(batch_id)}, {_sql_lit(service_id)}, {_sql_lit(domain)}, "
            f"'g1', 'dig', 1, 1, 1, 'visible', 1, now64(3))"
        )

    fact_rows = list(rows) + list(poison_facts_rows or [])
    for idx, ev in enumerate(fact_rows):
        cf: dict[str, str] = {}
        for k in ("cache", "elapsed", "ttfb", "ottfb", "ottlb", "ttl", "asn"):
            if k in ev and ev[k] is not None:
                cf[k] = str(ev[k])
        ts_str = ev["timestamp"].replace("T", " ").replace("+00:00", "").replace("Z", "")
        db.query(
            "INSERT INTO request_facts "
            "(service_id, event_id, event_timestamp, ingest_timestamp, source_object_key, source_object_version, "
            "line_ordinal, transform_version, batch_id, publication_state, country, client_ip, url, "
            "custom_fields, cmcd, capture_v1) VALUES ("
            f"{_sql_lit(service_id)}, {_sql_lit(ev['event_id'])}, "
            f"toDateTime64({_sql_lit(ts_str)}, 3, 'UTC'), toDateTime64({_sql_lit(ts_str)}, 3, 'UTC'), "
            f"'obj', 'v1', {idx}, 't1', {_sql_lit(batch_id)}, 'visible', "
            f"{_sql_lit(ev.get('country', 'US'))}, '198.51.100.1', {_sql_lit(ev['url'])}, "
            f"CAST({_ch_map(cf)}, 'Map(String, String)'), CAST(map(), 'Map(String, String)'), 0)"
        )

    proj_source = tuple(
        ev
        for ev in rows
        if datetime.fromisoformat(ev["timestamp"]).astimezone(UTC).replace(second=0, microsecond=0)
        not in skip_projection_minutes
    )
    proj = build_performance_projection_rows(proj_source, emit_weighted=True)

    for d in proj.dimension_rows:
        bucket_dt = datetime.fromisoformat(d["bucket_start"]).astimezone(UTC)
        ts_str = bucket_dt.strftime("%Y-%m-%d %H:%M:%S")
        is_legacy = (bucket_dt, d["dimension"]) in legacy_dim_minutes
        sem_ver = 1 if is_legacy else DIMENSIONS_SEMANTIC_VERSION
        p50 = 999_999.0 if is_legacy else d["latency_p50_ms"]
        p95 = 999_999.0 if is_legacy else d["latency_p95_ms"]
        p99 = 999_999.0 if is_legacy else d["latency_p99_ms"]
        lat_sum = 999_999_999.0 if is_legacy else d["latency_sum_ms"]
        w_lat_sum = 999_999_999.0 if is_legacy else d["w_latency_sum_ms"]
        sk_v = [] if is_legacy else d["latency_sk_v"]
        sk_w = [] if is_legacy else d["latency_sk_w"]
        sk_wf = [] if is_legacy else d["latency_sk_wf"]
        db.query(
            "INSERT INTO performance_minute_dimensions ("
            "service_id, bucket_start, dimension, value, requests, latency_count, latency_sum_ms, "
            "latency_p50_ms, latency_p95_ms, latency_p99_ms, latency_min_us, latency_max_us, "
            "latency_sk_v, latency_sk_w, semantic_version, batch_id, publication_state, "
            "w_requests, w_latency_count, w_latency_sum_ms, latency_sk_wf"
            ") VALUES ("
            f"{_sql_lit(service_id)}, {_sql_lit(ts_str)}, {_sql_lit(d['dimension'])}, {_sql_lit(d['value'])}, "
            f"{d['requests']}, {d['latency_count']}, {_sql_lit(lat_sum)}, "
            f"{_sql_lit(p50)}, {_sql_lit(p95)}, {_sql_lit(p99)}, "
            f"{_sql_lit(d['latency_min_us'])}, {_sql_lit(d['latency_max_us'])}, "
            f"{_ch_array(sk_v, 'Float64')}, {_ch_array(sk_w, 'UInt32')}, "
            f"{sem_ver}, {_sql_lit(batch_id)}, 'visible', "
            f"{d['w_requests']}, {d['w_latency_count']}, {_sql_lit(w_lat_sum)}, "
            f"{_ch_array(sk_wf, 'Float64')})"
        )

    for s in proj.summary_rows:
        bucket_dt = datetime.fromisoformat(s["bucket_start"]).astimezone(UTC)
        ts_str = bucket_dt.strftime("%Y-%m-%d %H:%M:%S")
        wf_leg = bucket_dt in legacy_wf_minutes
        ttl_leg = bucket_dt in legacy_ttl_minutes
        wf_ver = 2 if wf_leg else WATERFALL_SEMANTIC_VERSION
        ttl_ver = 0 if ttl_leg else TTL_SEMANTIC_VERSION
        edge_ms = 999_999.0 if wf_leg else s["edge_processing_sum_ms"]
        wait_ms = 999_999.0 if wf_leg else s["origin_wait_sum_ms"]
        odl_ms = 999_999.0 if wf_leg else s["origin_download_sum_ms"]
        cdl_ms = 999_999.0 if wf_leg else s["client_download_sum_ms"]
        w_edge_ms = 999_999.0 if wf_leg else s["w_edge_processing_sum_ms"]
        w_wait_ms = 999_999.0 if wf_leg else s["w_origin_wait_sum_ms"]
        w_odl_ms = 999_999.0 if wf_leg else s["w_origin_download_sum_ms"]
        w_cdl_ms = 999_999.0 if wf_leg else s["w_client_download_sum_ms"]
        ttl_lt = 999_999 if ttl_leg else s["ttl_lt_60s"]
        w_ttl_lt = 999_999.0 if ttl_leg else s["w_ttl_lt_60s"]
        db.query(
            "INSERT INTO performance_minute_summary ("
            "service_id, bucket_start, component_count, edge_processing_sum_ms, origin_wait_sum_ms, "
            "origin_download_sum_ms, client_download_sum_ms, batch_id, publication_state, "
            "first_byte_count, last_byte_count, semantic_version, "
            "ttl_lt_60s, ttl_1m_1h, ttl_1h_1d, ttl_gt_1d, ttl_semantic_version, "
            "w_component_count, w_first_byte_count, w_last_byte_count, "
            "w_edge_processing_sum_ms, w_origin_wait_sum_ms, w_origin_download_sum_ms, w_client_download_sum_ms, "
            "w_ttl_lt_60s, w_ttl_1m_1h, w_ttl_1h_1d, w_ttl_gt_1d"
            ") VALUES ("
            f"{_sql_lit(service_id)}, {_sql_lit(ts_str)}, {s['component_count']}, "
            f"{edge_ms}, {wait_ms}, {odl_ms}, {cdl_ms}, {_sql_lit(batch_id)}, 'visible', "
            f"{s['first_byte_count']}, {s['last_byte_count']}, {wf_ver}, "
            f"{ttl_lt}, {s['ttl_1m_1h']}, {s['ttl_1h_1d']}, {s['ttl_gt_1d']}, {ttl_ver}, "
            f"{s['w_component_count']}, {s['w_first_byte_count']}, {s['w_last_byte_count']}, "
            f"{w_edge_ms}, {w_wait_ms}, {w_odl_ms}, {w_cdl_ms}, "
            f"{w_ttl_lt}, {s['w_ttl_1m_1h']}, {s['w_ttl_1h_1d']}, {s['w_ttl_gt_1d']})"
        )


def _build_30d_rows(
    base: datetime,
) -> tuple[list[dict[str, Any]], set[tuple[datetime, str]], set[datetime], set[datetime]]:
    m_day1 = base + timedelta(hours=1, minutes=5)
    m_day8 = base + timedelta(days=7, hours=2, minutes=10)
    m_day12 = base + timedelta(days=11, hours=3, minutes=20)
    m_day20 = base + timedelta(days=19, hours=4, minutes=30)
    m_day25 = base + timedelta(days=24, hours=5, minutes=40)

    rows: list[dict[str, Any]] = []
    # Day 1 (clean v2/v3/v1): waterfall + TTL boundary rows + TTL-only + invalid TTL
    rows.extend(
        [
            _event(
                m_day1 + timedelta(seconds=1),
                "/v2-clean",
                asn="64502",
                elapsed=12_345.6,
                ttfb=0.04,
                ottfb=10_000,
                ottlb=25_000,
                ttl="0",
            ),
            _event(
                m_day1 + timedelta(seconds=2),
                "/v2-clean",
                asn="64502",
                elapsed=42.5,
                ttfb=0.01,
                ottfb=None,
                ottlb=None,
                cache="HIT",
                ttl="60",
            ),
            _event(
                m_day1 + timedelta(seconds=3),
                "/v2-clean",
                asn="64502",
                elapsed=0.0,
                ttfb=0.02,
                ottfb=5_000,
                ottlb=None,
                cache="HITPASS",
                ttl="3600",
            ),
            _event(
                m_day1 + timedelta(seconds=4),
                "/v2-clean",
                asn="64502",
                elapsed=75_000_000.0,
                ttfb=0.1,
                ottfb=None,
                ottlb=None,
                cache="MISS-CLUSTER",
                ttl="86400",
            ),
            _event(
                m_day1 + timedelta(seconds=5),
                "/v2-clean",
                asn="64502",
                elapsed=None,
                ttfb=None,
                ottfb=None,
                ottlb=None,
                ttl="NaN",
            ),
            _event(
                m_day1 + timedelta(seconds=6),
                "/v2-clean",
                asn="64502",
                elapsed=None,
                ttfb=None,
                ottfb=None,
                ottlb=None,
                ttl="Inf",
            ),
            _event(
                m_day1 + timedelta(seconds=7),
                "/v2-clean",
                asn="64502",
                elapsed=None,
                ttfb=None,
                ottfb=None,
                ottlb=None,
                ttl="-",
            ),
            _event(
                m_day1 + timedelta(seconds=8),
                "/v2-clean",
                asn="64502",
                elapsed=None,
                ttfb=None,
                ottfb=None,
                ottlb=None,
                ttl="59.5",
            ),
        ]
    )
    # Day 8 (legacy dims for url + asn): contributes half of /threshold (3+3=6 > 5) and 64501 (5+6=11 > 10)
    for i in range(3):
        rows.append(
            _event(m_day8 + timedelta(seconds=i), "/threshold", asn="64501", elapsed=20_000.0 + i * 1000, ttl="10")
        )
    for i in range(2):
        rows.append(
            _event(
                m_day8 + timedelta(seconds=10 + i),
                "/legacy-only",
                asn="64501",
                elapsed=-5.0 if i == 0 else 100_000.0,
                ttl="120",
            )
        )
    for i in range(4):
        rows.append(
            _event(
                m_day8 + timedelta(seconds=20 + i), "/legacy-only", asn="64502", elapsed=80_000.0 + i * 500, ttl="7200"
            )
        )

    # Day 12 (legacy waterfall only, clean TTL)
    rows.extend(
        [
            _event(
                m_day12 + timedelta(seconds=1),
                "/wf-leg",
                asn="64502",
                elapsed=200_000.0,
                ttfb=0.08,
                ottfb=50_000,
                ottlb=120_000,
                ttl="30",
            ),
            _event(
                m_day12 + timedelta(seconds=2),
                "/wf-leg",
                asn="64502",
                elapsed=90_000.0,
                ttfb=0.03,
                ottfb=None,
                ottlb=None,
                cache="HIT",
                ttl="1800",
            ),
        ]
    )
    # Day 20 (clean dims, clean waterfall, legacy TTL only)
    for i in range(3):
        rows.append(
            _event(m_day20 + timedelta(seconds=i), "/threshold", asn="64501", elapsed=30_000.0 + i * 500, ttl="90000")
        )
    for i in range(3):
        rows.append(
            _event(m_day20 + timedelta(seconds=10 + i), "/v2-clean", asn="64501", elapsed=25_000.0 + i * 500, ttl="45")
        )
    for i in range(4):
        rows.append(
            _event(
                m_day20 + timedelta(seconds=20 + i), "/v2-clean", asn="64502", elapsed=40_000.0 + i * 500, ttl="3600"
            )
        )
    # Day 25 (legacy waterfall AND legacy TTL)
    rows.append(
        _event(
            m_day25 + timedelta(seconds=1),
            "/both-leg",
            asn="64502",
            elapsed=150_000.0,
            ttfb=0.06,
            ottfb=20_000,
            ottlb=90_000,
            ttl="5",
        )
    )
    rows.append(
        _event(
            m_day25 + timedelta(seconds=2),
            "/both-leg",
            asn="64502",
            elapsed=None,
            ttfb=None,
            ottfb=None,
            ottlb=None,
            ttl="100000",
        )
    )

    legacy_dims = {(m_day8, "url"), (m_day8, "asn")}
    legacy_wf = {m_day12, m_day25}
    legacy_ttl = {m_day20, m_day25}
    return rows, legacy_dims, legacy_wf, legacy_ttl


@pytest.mark.parametrize("real_ch", [False, True])
def test_performance_mixed_legacy_and_current_30d_scopes_facts_and_matches_pure(tmp_path: Path, real_ch: bool) -> None:
    _perf_memo.cache.clear()
    base = datetime(2027, 1, 1, 0, 0, tzinfo=UTC)
    end = base + timedelta(days=30)
    rows, leg_dims, leg_wf, leg_ttl = _build_30d_rows(base)

    # Poison a clean day (Day 15) in request_facts: any full-window scan breaks counts/percentiles/ttl/waterfall.
    poison_ts = base + timedelta(days=14, hours=10, minutes=1)
    poison = [
        _event(
            poison_ts + timedelta(seconds=i),
            "/poison-must-not-be-scanned",
            asn="65500",
            elapsed=99_999_999.0,
            ttfb=50.0,
            ottfb=40_000_000.0,
            ottlb=45_000_000.0,
            ttl="10",
        )
        for i in range(20)
    ]

    db = _init_db(tmp_path / "db")
    try:
        _seed_dataset(
            db,
            "svc-mixed",
            rows,
            legacy_dim_minutes=leg_dims,
            legacy_wf_minutes=leg_wf,
            legacy_ttl_minutes=leg_ttl,
            poison_facts_rows=poison,
        )
        _seed_dataset(db, "svc-pure", rows)
        req = PerformanceRequest(sort_by="p95")
        mixed_client = _RecordingClient(db, real_ch=real_ch)
        pure_client = _RecordingClient(db, real_ch=real_ch)
        mixed = performance_aggregates(
            make_ch_test_service(mixed_client, "svc-mixed", b""),
            req,
            base.isoformat(),
            end.isoformat(),
            sections=_ALL_SECTIONS,
        )
        pure = performance_aggregates(
            make_ch_test_service(pure_client, "svc-pure", b""),
            req,
            base.isoformat(),
            end.isoformat(),
            sections=_ALL_SECTIONS,
        )
    finally:
        db.close()

    assert _strip_meta(mixed.model_dump()) == _strip_meta(pure.model_dump())
    assert {r.url for r in mixed.top_urls} == {"/v2-clean", "/legacy-only", "/threshold"}
    assert {r.asn for r in mixed.top_asns} == {64501, 64502}
    assert "/poison-must-not-be-scanned" not in {r.url for r in mixed.top_urls}
    assert 65500 not in {r.asn for r in mixed.top_asns}

    hybrid_sqls = [sql for sql in mixed_client.calls if "request_facts" in sql]
    assert hybrid_sqls
    assert all("performance_minute_" in sql for sql in hybrid_sqls)
    if real_ch:
        assert not any("perf:legacy_windows" in sql for sql in mixed_client.calls)
        assert not any("perf:top_dims */" in sql for sql in mixed_client.calls)
        assert any("perf:hourly_plan" in sql for sql in mixed_client.calls)
        assert any("perf:legacy_precheck" in sql for sql in mixed_client.calls)
        assert any("perf:top_dims_eligible" in sql for sql in mixed_client.calls)
        assert len(mixed_client.calls) == 6
    else:
        assert any("perf:legacy_windows" in sql for sql in mixed_client.calls)

    dim_wins = sorted({(int(m.timestamp()), int((m + timedelta(minutes=1)).timestamp())) for m, _ in leg_dims})
    dim_facts_sqls = [sql for sql in hybrid_sqls if "performance_minute_dimensions" in sql]
    assert len(dim_facts_sqls) == 2
    for sql in dim_facts_sqls:
        assert pk_range_or_expr(dim_wins, column="event_timestamp") in sql
        assert f"NOT ({pk_range_or_expr(dim_wins, column='bucket_start')})" in sql
    if real_ch:
        assert "/* perf:top_dims_eligible */" in dim_facts_sqls[0]
        assert "/* perf:top_dims_fallback */" in dim_facts_sqls[1]

    sum_facts_sqls = [sql for sql in hybrid_sqls if "performance_minute_summary" in sql]
    assert len(sum_facts_sqls) == (1 if real_ch else 2)
    wf_wins = sorted((int(m.timestamp()), int((m + timedelta(minutes=1)).timestamp())) for m in leg_wf)
    ttl_wins = sorted((int(m.timestamp()), int((m + timedelta(minutes=1)).timestamp())) for m in leg_ttl)
    if real_ch:
        assert "/* perf:ttl_waterfall_fallback */" in sum_facts_sqls[0]
        assert pk_range_or_expr(wf_wins, column="event_timestamp") in sum_facts_sqls[0]
        assert pk_range_or_expr(ttl_wins, column="event_timestamp") in sum_facts_sqls[0]
        assert pk_range_or_expr(wf_wins, column="bucket_start") in sum_facts_sqls[0]
        assert pk_range_or_expr(ttl_wins, column="bucket_start") in sum_facts_sqls[0]


def test_performance_mixed_url_only_legacy_leaves_asns_on_wave1(tmp_path: Path) -> None:
    _perf_memo.cache.clear()
    base = datetime(2027, 1, 1, 0, 0, tzinfo=UTC)
    end = base + timedelta(days=10)
    m_leg = base + timedelta(days=2, hours=1)
    m_clean = base + timedelta(days=5, hours=1)
    rows = [
        *[_event(m_leg + timedelta(seconds=i), "/url-leg", asn="64500", elapsed=50_000.0 + i * 100) for i in range(6)],
        *[
            _event(m_clean + timedelta(seconds=i), "/url-clean", asn="64500", elapsed=20_000.0 + i * 100)
            for i in range(6)
        ],
    ]
    poison = [_event(base + timedelta(days=7), "/poison", asn="65500", elapsed=99_999_999.0) for _ in range(15)]
    db = _init_db(tmp_path / "url-only")
    try:
        _seed_dataset(db, "svc-u", rows, legacy_dim_minutes={(m_leg, "url")}, poison_facts_rows=poison)
        _seed_dataset(db, "svc-pure", rows)
        c_mix = _RecordingClient(db, real_ch=True)
        c_pure = _RecordingClient(db, real_ch=True)
        mixed = performance_aggregates(
            make_ch_test_service(c_mix, "svc-u", b""),
            PerformanceRequest(sort_by="p50"),
            base.isoformat(),
            end.isoformat(),
            sections={"top_urls", "top_asns"},
        )
        pure = performance_aggregates(
            make_ch_test_service(c_pure, "svc-pure", b""),
            PerformanceRequest(sort_by="p50"),
            base.isoformat(),
            end.isoformat(),
            sections={"top_urls", "top_asns"},
        )
    finally:
        db.close()
    assert _strip_meta(mixed.model_dump()) == _strip_meta(pure.model_dump())
    fallback_sqls = [s for s in c_mix.calls if "request_facts" in s]
    assert len(fallback_sqls) == 1
    assert "/* perf:top_urls_fallback */" in fallback_sqls[0]
    assert "performance_minute_dimensions" in fallback_sqls[0]


def test_performance_mixed_summary_wf_legacy_with_full_ttl_legacy_fuses_single_raw_scan(tmp_path: Path) -> None:
    _perf_memo.cache.clear()
    base = datetime(2027, 1, 1, 0, 0, tzinfo=UTC)
    end = base + timedelta(minutes=2)
    m1 = base
    m2 = base + timedelta(minutes=1)
    rows = [
        _event(m1 + timedelta(seconds=1), "/a", elapsed=100_000.0, ttfb=0.05, ottfb=10_000, ottlb=40_000, ttl="30"),
        _event(m2 + timedelta(seconds=1), "/a", elapsed=200_000.0, ttfb=0.08, ottfb=20_000, ottlb=90_000, ttl="3600"),
    ]
    db = _init_db(tmp_path / "wf-partial-ttl-full")
    try:
        _seed_dataset(db, "svc-mix", rows, legacy_wf_minutes={m1}, legacy_ttl_minutes={m1, m2})
        _seed_dataset(db, "svc-pure", rows)
        c_mix = _RecordingClient(db, real_ch=True)
        c_pure = _RecordingClient(db, real_ch=True)
        mixed = performance_aggregates(
            make_ch_test_service(c_mix, "svc-mix", b""),
            PerformanceRequest(),
            base.isoformat(),
            end.isoformat(),
            sections={"ttl_dist", "waterfall"},
        )
        pure = performance_aggregates(
            make_ch_test_service(c_pure, "svc-pure", b""),
            PerformanceRequest(),
            base.isoformat(),
            end.isoformat(),
            sections={"ttl_dist", "waterfall"},
        )
    finally:
        db.close()
    assert _strip_meta(mixed.model_dump()) == _strip_meta(pure.model_dump())
    facts_sqls = [s for s in c_mix.calls if "request_facts" in s]
    assert len(facts_sqls) == 1
    assert "/* perf:ttl_waterfall_fallback */" in facts_sqls[0]
    assert "performance_minute_summary" not in facts_sqls[0]


def test_performance_mixed_edges_and_partial_legacy_window_match_raw_filtered(tmp_path: Path) -> None:
    _perf_memo.cache.clear()
    base = datetime(2027, 1, 1, 14, 0, tzinfo=UTC)
    start = base + timedelta(seconds=30)
    end = base + timedelta(minutes=5, seconds=30)
    m_leg = base + timedelta(minutes=2)
    m_clean = base + timedelta(minutes=3)
    m_edge_start = base + timedelta(seconds=40)
    m_edge_end = base + timedelta(minutes=5, seconds=10)
    rows = [
        *[
            _event(
                m_edge_start + timedelta(milliseconds=i),
                "/e",
                asn="64500",
                elapsed=10_000.0 + i * 100,
                ttfb=0.02,
                ttl="15",
            )
            for i in range(2)
        ],
        *[
            _event(m_leg + timedelta(seconds=i), "/e", asn="64500", elapsed=30_000.0 + i * 100, ttfb=0.05, ttl="120")
            for i in range(3)
        ],
        *[
            _event(m_clean + timedelta(seconds=i), "/e", asn="64500", elapsed=20_000.0 + i * 100, ttfb=0.04, ttl="7200")
            for i in range(3)
        ],
        *[
            _event(
                m_edge_end + timedelta(seconds=i), "/e", asn="64500", elapsed=40_000.0 + i * 100, ttfb=0.06, ttl="90000"
            )
            for i in range(2)
        ],
    ]
    # Poison inside clean minute m_clean in request_facts to prove it is never rescanned.
    poison = [
        _event(m_clean + timedelta(seconds=50), "/poison", asn="65500", elapsed=99_999_999.0, ttfb=9.0, ttl="5")
        for _ in range(10)
    ]
    db = _init_db(tmp_path / "edges")
    try:
        _seed_dataset(
            db,
            "svc-edge",
            rows,
            legacy_dim_minutes={(m_leg, "url"), (m_leg, "asn")},
            legacy_wf_minutes={m_leg},
            legacy_ttl_minutes={m_leg},
            skip_projection_minutes={base, base + timedelta(minutes=5)},
            poison_facts_rows=poison,
        )
        _seed_dataset(
            db,
            "svc-pure",
            rows,
            skip_projection_minutes={base, base + timedelta(minutes=5)},
        )
        c_mix = _RecordingClient(db, real_ch=True)
        c_pure = _RecordingClient(db, real_ch=True)
        mixed = performance_aggregates(
            make_ch_test_service(c_mix, "svc-edge", b""),
            PerformanceRequest(sort_by="p95"),
            start.isoformat(),
            end.isoformat(),
            sections=_ALL_SECTIONS,
        )
        pure = performance_aggregates(
            make_ch_test_service(c_pure, "svc-pure", b""),
            PerformanceRequest(sort_by="p95"),
            start.isoformat(),
            end.isoformat(),
            sections=_ALL_SECTIONS,
        )
        raw_filtered = performance_aggregates(
            make_ch_test_service(_RecordingClient(db, real_ch=True), "svc-pure", b""),
            PerformanceRequest(sort_by="p95", filters={"country": FilterSpec(mode="include", values=["US"])}),
            start.isoformat(),
            end.isoformat(),
            sections={"ttl_dist", "waterfall"},
        )
    finally:
        db.close()

    assert _strip_meta(mixed.model_dump()) == _strip_meta(pure.model_dump())
    assert mixed.ttl_dist == raw_filtered.ttl_dist
    assert mixed.waterfall == raw_filtered.waterfall
    assert mixed.waterfall.total_requests == 10
    assert mixed.top_urls[0].requests == 10
    assert "/poison" not in {r.url for r in mixed.top_urls}


def test_performance_mixed_full_window_and_empty_windows_use_raw_fallback(tmp_path: Path) -> None:
    _perf_memo.cache.clear()
    base = datetime(2027, 1, 1, 0, 0, tzinfo=UTC)
    end = base + timedelta(minutes=2)
    m0, m1 = base, base + timedelta(minutes=1)
    rows = [
        *[
            _event(m0 + timedelta(seconds=i), "/full", asn="64500", elapsed=10_000.0 + i * 500, ttl="20")
            for i in range(6)
        ],
        *[
            _event(m1 + timedelta(seconds=i), "/full", asn="64500", elapsed=20_000.0 + i * 500, ttl="200")
            for i in range(6)
        ],
    ]
    db = _init_db(tmp_path / "full")
    try:
        _seed_dataset(
            db,
            "svc-full",
            rows,
            legacy_dim_minutes={(m0, "url"), (m1, "url"), (m0, "asn"), (m1, "asn")},
            legacy_wf_minutes={m0, m1},
            legacy_ttl_minutes={m0, m1},
        )
        c_full = _RecordingClient(db, real_ch=True)
        res_full = performance_aggregates(
            make_ch_test_service(c_full, "svc-full", b""),
            PerformanceRequest(sort_by="p50"),
            base.isoformat(),
            end.isoformat(),
            sections=_ALL_SECTIONS,
        )

        # Compaction race: legacy_windows returns empty even though Wave 1 saw legacy_rows > 0.
        class _EmptyWindowsClient(_RecordingClient):
            def execute(
                self, sql: str, params: dict[str, Any] | None = None, *, settings: Any = None
            ) -> list[dict[str, Any]]:
                if "/* perf:legacy_windows */" in sql:
                    self.calls.append(sql)
                    return []
                return super().execute(sql, params, settings=settings)

        _perf_memo.cache.clear()
        c_race = _EmptyWindowsClient(db, real_ch=True)
        res_race = performance_aggregates(
            make_ch_test_service(c_race, "svc-full", b""),
            PerformanceRequest(sort_by="p50"),
            base.isoformat(),
            end.isoformat(),
            sections=_ALL_SECTIONS,
        )
    finally:
        db.close()

    assert res_full.top_urls[0].requests == 12
    assert res_full.waterfall.total_requests == 12
    for client in (c_full, c_race):
        fallback_sqls = [s for s in client.calls if "request_facts" in s]
        assert len(fallback_sqls) == 2
        assert all("performance_minute_" not in s for s in fallback_sqls)
    assert _strip_meta(res_race.model_dump()) == _strip_meta(res_full.model_dump())


def test_performance_summary_only_legacy_30d_skips_legacy_windows(tmp_path: Path) -> None:
    _perf_memo.cache.clear()
    base = datetime(2027, 1, 1, 0, 0, tzinfo=UTC)
    end = base + timedelta(days=30)
    rows, _, leg_wf, leg_ttl = _build_30d_rows(base)
    db = _init_db(tmp_path / "sum-only-30d")
    try:
        _seed_dataset(db, "svc-sum", rows, legacy_wf_minutes=leg_wf, legacy_ttl_minutes=leg_ttl)
        _seed_dataset(db, "svc-pure", rows)
        c_sum = _RecordingClient(db, real_ch=True)
        c_pure = _RecordingClient(db, real_ch=True)
        r_sum = performance_aggregates(
            make_ch_test_service(c_sum, "svc-sum", b""),
            PerformanceRequest(sort_by="p95"),
            base.isoformat(),
            end.isoformat(),
            sections={"ttl_dist", "waterfall"},
        )
        r_pure = performance_aggregates(
            make_ch_test_service(c_pure, "svc-pure", b""),
            PerformanceRequest(sort_by="p95"),
            base.isoformat(),
            end.isoformat(),
            sections={"ttl_dist", "waterfall"},
        )
    finally:
        db.close()

    assert _strip_meta(r_sum.model_dump()) == _strip_meta(r_pure.model_dump())
    assert len(c_sum.calls) == 2
    assert not any("perf:legacy_windows" in sql for sql in c_sum.calls)
    wf_wins = sorted((int(m.timestamp()), int((m + timedelta(minutes=1)).timestamp())) for m in leg_wf)
    ttl_wins = sorted((int(m.timestamp()), int((m + timedelta(minutes=1)).timestamp())) for m in leg_ttl)
    assert pk_range_or_expr(wf_wins, column="event_timestamp") in c_sum.calls[1]
    assert pk_range_or_expr(ttl_wins, column="event_timestamp") in c_sum.calls[1]


def test_performance_mixed_wide_ttl_splits_hybrid_queries_in_parallel(tmp_path: Path) -> None:
    _perf_memo.cache.clear()
    base = datetime(2027, 1, 1, 0, 0, tzinfo=UTC)
    end = base + timedelta(days=30)
    m_clean = base + timedelta(hours=1)
    m_wf = base + timedelta(days=5, hours=2)
    m_ttl1 = base + timedelta(days=10, hours=3)
    m_ttl2 = base + timedelta(days=18, hours=4)
    m_ttl3 = base + timedelta(days=25, hours=5)
    rows = [
        _event(m_clean, "/clean", elapsed=20_000.0, ttfb=0.02, ottfb=5_000, ottlb=12_000, ttl="30"),
        _event(m_wf, "/wf", elapsed=100_000.0, ttfb=0.05, ottfb=20_000, ottlb=60_000, ttl="120"),
        _event(m_ttl1, "/t1", elapsed=40_000.0, ttfb=0.03, ottfb=10_000, ottlb=25_000, ttl="3600"),
        _event(m_ttl2, "/t2", elapsed=60_000.0, ttfb=0.04, ottfb=15_000, ottlb=35_000, ttl="90000"),
        _event(m_ttl3, "/t3", elapsed=80_000.0, ttfb=0.05, ottfb=20_000, ottlb=45_000, ttl="45"),
    ]
    poison = [
        _event(
            base + timedelta(days=14, hours=10),
            "/poison",
            elapsed=99_999_999.0,
            ttfb=9.0,
            ottfb=1_000_000,
            ottlb=2_000_000,
            ttl="10",
        )
        for _ in range(10)
    ]
    leg_wf = {m_wf}
    leg_ttl = {m_ttl1, m_ttl2, m_ttl3}
    db = _init_db(tmp_path / "wide-ttl")
    try:
        _seed_dataset(
            db,
            "svc-wide",
            rows,
            legacy_wf_minutes=leg_wf,
            legacy_ttl_minutes=leg_ttl,
            poison_facts_rows=poison,
        )
        _seed_dataset(db, "svc-pure", rows)
        c_mix = _RecordingClient(db, real_ch=True)
        r_mix = performance_aggregates(
            make_ch_test_service(c_mix, "svc-wide", b""),
            PerformanceRequest(sort_by="p95"),
            base.isoformat(),
            end.isoformat(),
            sections={"ttl_dist", "waterfall"},
        )
        r_pure = performance_aggregates(
            make_ch_test_service(_RecordingClient(db, real_ch=True), "svc-pure", b""),
            PerformanceRequest(sort_by="p95"),
            base.isoformat(),
            end.isoformat(),
            sections={"ttl_dist", "waterfall"},
        )
    finally:
        db.close()

    assert _strip_meta(r_mix.model_dump()) == _strip_meta(r_pure.model_dump())
    assert not any("perf:legacy_windows" in s for s in c_mix.calls)
    assert not any("perf:ttl_waterfall_fallback" in s for s in c_mix.calls)
    ttl_fb = [s for s in c_mix.calls if "perf:ttl_dist_fallback" in s]
    wf_fb = [s for s in c_mix.calls if "perf:waterfall_fallback" in s]
    assert len(ttl_fb) == 1
    assert len(wf_fb) == 1
    assert "raw_ttl" in ttl_fb[0]
    assert "ottfb" not in ttl_fb[0] and "ottlb" not in ttl_fb[0] and "elapsed" not in ttl_fb[0]
    wf_wins = [(int(m_wf.timestamp()), int((m_wf + timedelta(minutes=1)).timestamp()))]
    ttl_wins = sorted((int(m.timestamp()), int((m + timedelta(minutes=1)).timestamp())) for m in leg_ttl)
    assert pk_range_or_expr(wf_wins, column="event_timestamp") in wf_fb[0]
    for m in leg_ttl:
        assert str(int(m.timestamp())) not in wf_fb[0]
    assert pk_range_or_expr(ttl_wins, column="event_timestamp") in ttl_fb[0]


def test_performance_top_dims_inlines_low_count_legacy_and_edge_spans(tmp_path: Path) -> None:
    _perf_memo.cache.clear()
    base = datetime(2027, 1, 1, 14, 0, tzinfo=UTC)
    start = base + timedelta(seconds=30)
    end = base + timedelta(days=5, minutes=5, seconds=30)
    m_leg = base + timedelta(days=2, hours=3, minutes=10)
    rows = [
        *[
            _event(base + timedelta(days=1, minutes=i), "/hi", asn="64500", elapsed=20_000.0 + i * 500)
            for i in range(12)
        ],
        *[
            _event(m_leg + timedelta(seconds=i * 5), "/tiny-leg", asn="64599", elapsed=100_000.0 + i * 1_000)
            for i in range(2)
        ],
        *[_event(m_leg + timedelta(seconds=20 + i), "/hi", asn="64500", elapsed=50_000.0 + i * 100) for i in range(4)],
        _event(base + timedelta(seconds=45), "/hi", asn="64500", elapsed=15_000.0),
    ]
    poison = [_event(base + timedelta(days=3), "/poison", asn="65500", elapsed=99_999_999.0) for _ in range(15)]
    db = _init_db(tmp_path / "low-cnt-perf")
    try:
        _seed_dataset(
            db,
            "svc-low",
            rows,
            legacy_dim_minutes={(m_leg, "url"), (m_leg, "asn")},
            skip_projection_minutes={base},
            poison_facts_rows=poison,
        )
        _seed_dataset(db, "svc-pure", rows, skip_projection_minutes={base})
        # Mark only the low-count rows legacy so QUALIFY must not drop their spans from the window aggregates.
        db.query(
            "ALTER TABLE performance_minute_dimensions UPDATE semantic_version = 2 "
            "WHERE service_id = 'svc-low' AND NOT (value IN ('/tiny-leg', '64599'))"
        )
        c_mix = _RecordingClient(db, real_ch=True)
        r_mix = performance_aggregates(
            make_ch_test_service(c_mix, "svc-low", b""),
            PerformanceRequest(sort_by="p95"),
            start.isoformat(),
            end.isoformat(),
            sections={"top_urls", "top_asns"},
        )
        r_pure = performance_aggregates(
            make_ch_test_service(_RecordingClient(db, real_ch=True), "svc-pure", b""),
            PerformanceRequest(sort_by="p95"),
            start.isoformat(),
            end.isoformat(),
            sections={"top_urls", "top_asns"},
        )
    finally:
        db.close()

    assert _strip_meta(r_mix.model_dump()) == _strip_meta(r_pure.model_dump())
    assert [r.url for r in r_mix.top_urls] == ["/hi"]
    assert [r.asn for r in r_mix.top_asns] == [64500]
    assert not any("perf:legacy_windows" in s for s in c_mix.calls)
    assert not any("perf:top_dims */" in s for s in c_mix.calls)
    assert any("perf:legacy_precheck" in s for s in c_mix.calls)
    fb = [s for s in c_mix.calls if "perf:top_dims_fallback" in s]
    assert len(fb) == 1
    win = [(int(m_leg.timestamp()), int((m_leg + timedelta(minutes=1)).timestamp()))]
    assert pk_range_or_expr(win, column="event_timestamp") in fb[0]

    # Verify _projection_percentile_batch still emits inline legacy-span SQL when invoked directly.
    db_direct = _init_db(tmp_path / "low-cnt-perf-direct")
    try:
        _seed_dataset(
            db_direct,
            "svc-low",
            rows,
            legacy_dim_minutes={(m_leg, "url"), (m_leg, "asn")},
            skip_projection_minutes={base},
        )
        db_direct.query(
            "ALTER TABLE performance_minute_dimensions UPDATE semantic_version = 2 "
            "WHERE service_id = 'svc-low' AND NOT (value IN ('/tiny-leg', '64599'))"
        )
        c_direct = _RecordingClient(db_direct, real_ch=True)
        _projection_percentile_batch(
            make_ch_test_service(c_direct, "svc-low", b""),
            dimensions=["url", "asn"],
            start_time=start.isoformat(),
            end_time=end.isoformat(),
            sort_column="p95_ms",
        )
    finally:
        db_direct.close()
    cand_sql = next(s for s in c_direct.calls if "perf:top_dims_candidates" in s)
    top_dims_sql = next(s for s in c_direct.calls if "perf:top_dims */" in s)
    assert "leg AS (" in cand_sql
    assert "FULL OUTER JOIN leg USING (dimension)" in cand_sql
    assert "PREWHERE service_id={service_id:String}" in top_dims_sql
    assert "dimension IN (" in top_dims_sql
    assert "eligible AS (" not in top_dims_sql
    assert "leg AS (" not in top_dims_sql
    assert "HAVING req_count >" in top_dims_sql
    assert "FULL OUTER JOIN leg" not in top_dims_sql
    assert "minMap(" not in top_dims_sql
    assert "minMapIf(" not in top_dims_sql


def test_performance_top_dims_empty_eligible_with_legacy_rows(tmp_path: Path) -> None:
    _perf_memo.cache.clear()
    base = datetime(2027, 1, 1, 14, 0, tzinfo=UTC)
    end = base + timedelta(days=5)
    m_leg = base + timedelta(days=2, hours=3, minutes=10)
    rows = [
        *[
            _event(m_leg + timedelta(seconds=i * 5), "/tiny-leg", asn="64599", elapsed=100_000.0 + i * 1_000)
            for i in range(6)
        ],
    ]
    poison = [_event(base + timedelta(days=3), "/poison", asn="65500", elapsed=99_999_999.0) for _ in range(15)]
    db = _init_db(tmp_path / "empty-elig-leg")
    try:
        _seed_dataset(
            db,
            "svc-empty-leg",
            rows,
            legacy_dim_minutes={(m_leg, "url"), (m_leg, "asn")},
            poison_facts_rows=poison,
        )
        _seed_dataset(db, "svc-pure", rows)
        db.query(
            "ALTER TABLE performance_minute_dimensions UPDATE latency_count = 2 WHERE service_id = 'svc-empty-leg'"
        )
        c_direct = _RecordingClient(db, real_ch=True)
        direct = _projection_percentile_batch(
            make_ch_test_service(c_direct, "svc-empty-leg", b""),
            dimensions=["url", "asn"],
            start_time=base.isoformat(),
            end_time=end.isoformat(),
            sort_column="p95_ms",
        )
        c_mix = _RecordingClient(db, real_ch=True)
        r_mix = performance_aggregates(
            make_ch_test_service(c_mix, "svc-empty-leg", b""),
            PerformanceRequest(sort_by="p95"),
            base.isoformat(),
            end.isoformat(),
            sections={"top_urls", "top_asns"},
        )
        r_pure = performance_aggregates(
            make_ch_test_service(_RecordingClient(db, real_ch=True), "svc-pure", b""),
            PerformanceRequest(sort_by="p95"),
            base.isoformat(),
            end.isoformat(),
            sections={"top_urls", "top_asns"},
        )
    finally:
        db.close()

    for dim in ("url", "asn"):
        assert len(direct[dim]) == 1
        assert direct[dim][0]["value"] == ""
        assert int(direct[dim][0]["req_count"]) == 0
        assert int(direct[dim][0]["legacy_rows"]) > 0
        assert direct[dim][0]["legacy_lo_map"][0]
        assert direct[dim][0]["legacy_hi_map"][0]
    assert _strip_meta(r_mix.model_dump()) == _strip_meta(r_pure.model_dump())
    assert [r.url for r in r_mix.top_urls] == ["/tiny-leg"]
    assert r_mix.top_asns == []
    assert not any("perf:legacy_windows" in s for s in c_mix.calls)
    fb = [s for s in c_mix.calls if "perf:top_dims_fallback" in s]
    assert len(fb) == 1
    win = [(int(m_leg.timestamp()), int((m_leg + timedelta(minutes=1)).timestamp()))]
    assert pk_range_or_expr(win, column="event_timestamp") in fb[0]


def test_performance_legacy_precheck_skips_dims_scan_and_caches_per_dim(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from backend.high_scale import performance as hs_perf
    from backend.high_scale.performance import _perf_legacy_precheck_cache
    from backend.repositories.utils.response_cache import invalidate_service_cache

    _perf_memo.cache.clear()
    _perf_legacy_precheck_cache.clear()
    base = datetime(2027, 1, 1, 0, 0, tzinfo=UTC)
    end = base + timedelta(hours=4)
    # 75% legacy (still partial, NOT full window): performance has no majority-legacy threshold, so hybrid applies.
    leg_most = {
        base,
        base + timedelta(minutes=59),
        base + timedelta(hours=1),
        base + timedelta(hours=2, minutes=59),
    }
    rows = [
        *[_event(base + timedelta(minutes=i * 30), "/most", asn="64500", elapsed=20_000.0 + i * 500) for i in range(8)],
        *[
            _event(base + timedelta(hours=2, minutes=59, seconds=i), "/most", asn="64500", elapsed=30_000.0 + i * 100)
            for i in range(4)
        ],
    ]
    db = _init_db(tmp_path / "precheck-perf")
    try:
        _seed_dataset(
            db,
            "svc-most",
            rows,
            legacy_dim_minutes={(m, "url") for m in leg_most} | {(m, "asn") for m in leg_most},
        )
        _seed_dataset(db, "svc-v2", rows)
        req = PerformanceRequest(sort_by="p95")

        c_most = _RecordingClient(db, real_ch=True)
        r_most = performance_aggregates(
            make_ch_test_service(c_most, "svc-most", b""),
            req,
            base.isoformat(),
            end.isoformat(),
            sections={"top_urls", "top_asns"},
        )
        assert not any("perf:top_dims */" in s for s in c_most.calls)
        fb_calls = [s for s in c_most.calls if "perf:top_dims_fallback" in s]
        assert len(fb_calls) == 1
        assert "performance_minute_dimensions" in fb_calls[0]
        assert [r.url for r in r_most.top_urls] == ["/most"]
        assert [r.asn for r in r_most.top_asns] == [64500]

        # All-v2 caches probe per dimension, handles callable watermark, respects table/owner_epoch/client isolation,
        # survives scope="ingest", and clears on scope="all".
        c_v2 = _RecordingClient(db, real_ch=True)
        svc_v2_cb = SimpleNamespace(
            service_id="svc-v2", client=c_v2, request_watermark=lambda: SimpleNamespace(owner_epoch=7)
        )
        r_v2_1 = performance_aggregates(
            svc_v2_cb, req, base.isoformat(), end.isoformat(), sections={"top_urls", "top_asns"}
        )
        assert sum("perf:legacy_precheck" in s for s in c_v2.calls) == 1
        _perf_memo.cache.clear()
        r_v2_2 = performance_aggregates(
            svc_v2_cb, req, base.isoformat(), end.isoformat(), sections={"top_urls", "top_asns"}
        )
        assert sum("perf:legacy_precheck" in s for s in c_v2.calls) == 1
        assert _strip_meta(r_v2_1.model_dump()) == _strip_meta(r_v2_2.model_dump())

        _perf_memo.cache.clear()
        invalidate_service_cache("svc-v2", scope="ingest")
        performance_aggregates(svc_v2_cb, req, base.isoformat(), end.isoformat(), sections={"top_urls", "top_asns"})
        assert sum("perf:legacy_precheck" in s for s in c_v2.calls) == 1

        _perf_memo.cache.clear()
        svc_v2_wm1 = SimpleNamespace(service_id="svc-v2", client=c_v2, request_watermark=SimpleNamespace(owner_epoch=1))
        performance_aggregates(svc_v2_wm1, req, base.isoformat(), end.isoformat(), sections={"top_urls", "top_asns"})
        assert sum("perf:legacy_precheck" in s for s in c_v2.calls) == 2

        # Different read table misses cache on the same client.
        _perf_memo.cache.clear()
        tbl_spy_calls: list[str] = []

        class _TableSpy:
            _http = SimpleNamespace(_transport=object())

            def execute(
                self, sql: str, params: dict[str, Any] | None = None, *, settings: Any = None
            ) -> list[dict[str, Any]]:
                tbl_spy_calls.append(sql)
                return []

        spy_client = _TableSpy()
        svc_tbl_spy = SimpleNamespace(
            service_id="svc-v2", client=spy_client, request_watermark=SimpleNamespace(owner_epoch=1)
        )
        orig_read_table = hs_perf.performance_dimensions_read_table
        monkeypatch.setattr(hs_perf, "performance_dimensions_read_table", lambda: "performance_minute_dimensions")
        performance_aggregates(svc_tbl_spy, req, base.isoformat(), end.isoformat(), sections={"top_urls"})
        assert sum("perf:legacy_precheck" in s for s in tbl_spy_calls) == 1
        _perf_memo.cache.clear()
        monkeypatch.setattr(hs_perf, "performance_dimensions_read_table", lambda: "performance_minute_dimensions_v2")
        performance_aggregates(svc_tbl_spy, req, base.isoformat(), end.isoformat(), sections={"top_urls"})
        assert sum("perf:legacy_precheck" in s for s in tbl_spy_calls) == 2
        assert "performance_minute_dimensions_v2" in next(
            s for s in reversed(tbl_spy_calls) if "perf:legacy_precheck" in s
        )
        _perf_memo.cache.clear()
        performance_aggregates(svc_tbl_spy, req, base.isoformat(), end.isoformat(), sections={"top_urls"})
        assert sum("perf:legacy_precheck" in s for s in tbl_spy_calls) == 2
        monkeypatch.setattr(hs_perf, "performance_dimensions_read_table", orig_read_table)

        # Different client token misses cache.
        c_v2_other = _RecordingClient(db, real_ch=True)
        svc_v2_other = SimpleNamespace(
            service_id="svc-v2", client=c_v2_other, request_watermark=SimpleNamespace(owner_epoch=1)
        )
        performance_aggregates(svc_v2_other, req, base.isoformat(), end.isoformat(), sections={"top_urls", "top_asns"})
        assert sum("perf:legacy_precheck" in s for s in c_v2_other.calls) == 1

        _perf_memo.cache.clear()
        invalidate_service_cache("svc-v2", scope="all")
        performance_aggregates(svc_v2_wm1, req, base.isoformat(), end.isoformat(), sections={"top_urls", "top_asns"})
        assert sum("perf:legacy_precheck" in s for s in c_v2.calls) == 3
    finally:
        db.close()


def test_performance_top_dims_skips_leg_cte_after_clean_precheck_with_parity(tmp_path: Path) -> None:
    from backend.high_scale.performance import _perf_legacy_precheck_cache

    _perf_memo.cache.clear()
    _perf_legacy_precheck_cache.clear()
    base = datetime(2027, 1, 2, 10, 0, tzinfo=UTC)
    start = base + timedelta(seconds=30)
    end = base + timedelta(hours=3, minutes=5, seconds=30)
    rows = [
        *[_event(base + timedelta(minutes=10 + i), "/a", asn="64501", elapsed=20_000.0 + i * 500) for i in range(12)],
        *[_event(base + timedelta(minutes=40 + i), "/b", asn="64502", elapsed=50_000.0 + i * 500) for i in range(12)],
        _event(base + timedelta(seconds=45), "/a", asn="64501", elapsed=10_000.0),
    ]
    db = _init_db(tmp_path / "skip-leg-perf")
    try:
        _seed_dataset(db, "svc-clean", rows, skip_projection_minutes={base})
        req = PerformanceRequest(sort_by="p95")

        c_pre = _RecordingClient(db, real_ch=True)
        svc_clean = make_ch_test_service(c_pre, "svc-clean", b"")
        r_pre = performance_aggregates(
            svc_clean, req, start.isoformat(), end.isoformat(), sections={"top_urls", "top_asns"}
        )
        assert any("perf:legacy_precheck" in s for s in c_pre.calls)
        top_sql = next(s for s in c_pre.calls if "perf:top_dims */" in s)
        assert "leg AS (" not in top_sql
        assert "FULL OUTER JOIN leg" not in top_sql
        assert "dimensions_semantic_version" not in top_sql
        assert "eligible AS (" not in top_sql
        assert "HAVING req_count >" in top_sql

        # Direct include_legacy=True preserves leg CTE and matches data rows.
        c_with = _RecordingClient(db, real_ch=True)
        with_leg = _projection_percentile_batch(
            make_ch_test_service(c_with, "svc-clean", b""),
            dimensions=["url", "asn"],
            start_time=start.isoformat(),
            end_time=end.isoformat(),
            sort_column="p95_ms",
            include_legacy=True,
        )
        c_without = _RecordingClient(db, real_ch=True)
        without_leg = _projection_percentile_batch(
            make_ch_test_service(c_without, "svc-clean", b""),
            dimensions=["url", "asn"],
            start_time=start.isoformat(),
            end_time=end.isoformat(),
            sort_column="p95_ms",
            include_legacy=False,
        )
        with_cand_sql = next(s for s in c_with.calls if "perf:top_dims_candidates" in s)
        with_sql = next(s for s in c_with.calls if "perf:top_dims */" in s)
        without_cand_sql = next(s for s in c_without.calls if "perf:top_dims_candidates" in s)
        without_sql = next(s for s in c_without.calls if "perf:top_dims */" in s)
        assert "leg AS (" in with_cand_sql and "FULL OUTER JOIN leg USING (dimension)" in with_cand_sql
        assert "leg AS (" not in with_sql and "FULL OUTER JOIN leg" not in with_sql
        assert "leg AS (" not in without_cand_sql and "FULL OUTER JOIN leg" not in without_cand_sql
        assert "leg AS (" not in without_sql and "FULL OUTER JOIN leg" not in without_sql
        keep = ("dimension", "value", "req_count", "avg_ms", "p50_ms", "p95_ms", "p99_ms")
        for dim in ("url", "asn"):
            assert [{k: row[k] for k in keep} for row in without_leg[dim]] == [
                {k: row[k] for k in keep} for row in with_leg[dim]
            ]
        assert [r.url for r in r_pre.top_urls] == ["/b", "/a"]
        assert [r.asn for r in r_pre.top_asns] == [64502, 64501]

        # When start/end are omitted, precheck does not run so leg CTE must remain enabled.
        _perf_memo.cache.clear()
        c_open = _RecordingClient(db, real_ch=True)
        performance_aggregates(
            make_ch_test_service(c_open, "svc-clean", b""), req, None, None, sections={"top_urls", "top_asns"}
        )
        assert not any("perf:legacy_precheck" in s for s in c_open.calls)
        open_cand_sql = next(s for s in c_open.calls if "perf:top_dims_candidates" in s)
        open_sql = next(s for s in c_open.calls if "perf:top_dims */" in s)
        assert "leg AS (" in open_cand_sql and "FULL OUTER JOIN leg USING (dimension)" in open_cand_sql
        assert "leg AS (" not in open_sql and "FULL OUTER JOIN leg" not in open_sql
    finally:
        db.close()


def test_top_dims_legacy_reuse_single_dim_and_edge_outlier_bounds(tmp_path: Path) -> None:
    from backend.high_scale.performance import _effective_proj_bounds, _performance_sources

    _perf_memo.cache.clear()
    base = datetime(2027, 1, 2, 10, 0, tzinfo=UTC)
    m_leg = base + timedelta(minutes=1)
    end = base + timedelta(minutes=3)
    rows: list[dict[str, Any]] = []
    # URL dimension has ONLY a legacy minute row below min_requests (zero eligible rows); ASN has eligible v3 rows.
    for i in range(3):
        rows.append(_event(m_leg + timedelta(seconds=i), "/legacy-only", asn=64501, elapsed=20_000.0))
    for i in range(12):
        rows.append(_event(base + timedelta(seconds=i), "/v3-url", asn=64502, elapsed=10_000.0))
    db_leg = _init_db(tmp_path / "leg-single")
    try:
        _seed_dataset(db_leg, "svc-leg-dim", rows, legacy_dim_minutes={(m_leg, "url")})
        # Remove v3 url row from performance_minute_dimensions so url has legacy_rows > 0 and 0 eligible rows.
        db_leg.query("DELETE FROM performance_minute_dimensions WHERE dimension = 'url' AND semantic_version >= 3")
        client = _RecordingClient(db_leg, real_ch=True)
        svc = make_ch_test_service(client, "svc-leg-dim", b"")
        grouped = _projection_percentile_batch(
            svc,
            dimensions=["url", "asn"],
            start_time=base.isoformat(),
            end_time=end.isoformat(),
            sort_column="p95_ms",
            include_legacy=True,
        )
        cand_sql = next(s for s in client.calls if "perf:top_dims_candidates" in s)
        q2_sql = next(s for s in client.calls if "perf:top_dims */" in s)
        assert "leg AS (" in cand_sql
        assert "leg AS (" not in q2_sql
        assert len(grouped["url"]) == 1
        assert grouped["url"][0]["value"] == ""
        assert int(grouped["url"][0]["legacy_rows"]) > 0
        assert [r["value"] for r in grouped["asn"]] == ["64502"]
    finally:
        db_leg.close()

    # Edge outlier test: 25 low-latency URLs + 1 huge edge outlier on an edge minute must prune tighter than max_us.
    e_start = base + timedelta(seconds=30)
    e_end = base + timedelta(minutes=2, seconds=30)
    edge_rows: list[dict[str, Any]] = []
    for u in range(25):
        url = f"/u/{u:02d}"
        base_us = (10.0 + u * 5.0) * 1000.0
        for i in range(12):
            edge_rows.append(
                _event(
                    base + timedelta(minutes=1, seconds=i),
                    url,
                    asn=64500 + u,
                    elapsed=base_us,
                )
            )
        edge_rows.append(_event(base + timedelta(seconds=45), url, asn=64500 + u, elapsed=base_us))
    # 20 fast edge events + 1 huge outlier on /u/00: max_us is 50s, while edge p50/p95 stay at 10ms.
    for _ in range(19):
        edge_rows.append(_event(base + timedelta(seconds=45), "/u/00", asn=64500, elapsed=10_000.0))
    edge_rows.append(_event(base + timedelta(seconds=46), "/u/00", asn=64500, elapsed=50_000_000.0))
    db_edge = _init_db(tmp_path / "edge-bounds")
    try:
        _seed_dataset(
            db_edge,
            "svc-edge",
            edge_rows,
            skip_projection_minutes={base, base + timedelta(minutes=2)},
        )
        client_e = _RecordingClient(db_edge, real_ch=True)
        svc_e = make_ch_test_service(client_e, "svc-edge", b"")
        _, edges = _performance_sources("svc-edge", e_start.isoformat(), e_end.isoformat(), {})
        assert edges is not None
        eff_start, eff_end = _effective_proj_bounds(e_start.isoformat(), e_end.isoformat(), edges)
        for sort_col in ("p50_ms", "p95_ms", "p99_ms"):
            client_e.calls.clear()
            got = _projection_percentile_batch(
                svc_e,
                dimensions=["url", "asn"],
                start_time=eff_start,
                end_time=eff_end,
                sort_column=sort_col,
                edges=edges,
                include_legacy=False,
            )
            q1_sql = next(s for s in client_e.calls if "perf:top_dims_candidates" in s)
            assert "_hist_bounds" in q1_sql
            assert "edge_q_slot" in q1_sql
            q1_rows = client_e.execute(
                q1_sql,
                {
                    "service_id": "svc-edge",
                    "start": base + timedelta(minutes=1),
                    "end": base + timedelta(minutes=2),
                    "dim_0": "url",
                    "dim_1": "asn",
                    "limit": 20,
                    **edges.params,
                },
            )
            u00 = next(r for r in q1_rows if r["dimension"] == "url" and r["value"] == "/u/00")
            assert float(u00["max_us"]) >= 49_000_000.0
            assert len(got["url"]) == 20
            if sort_col in ("p50_ms", "p95_ms"):
                assert float(u00["max_row_ub_us"]) < 1_000_000.0
                assert "/u/00" not in [r["value"] for r in got["url"]]
            else:
                assert got["url"][0]["value"] == "/u/00"
    finally:
        db_edge.close()
