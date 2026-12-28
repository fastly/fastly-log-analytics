"""Round 9 additive Float64 IPW reader and compaction parity tests."""

from __future__ import annotations

import json
import re
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from uuid import uuid4

import pytest

from backend.high_scale import (
    aggregate_query as aq,
)
from backend.high_scale import (
    alerts as hs_alerts,
)
from backend.high_scale import (
    bubbleup as hs_bubbleup,
)
from backend.high_scale import (
    dashboard as hs_dashboard,
)
from backend.high_scale import (
    hourly_rollup as hr,
)
from backend.high_scale import (
    security as hs_security,
)
from backend.high_scale import (
    session_settled_rollup as ssr,
)
from backend.high_scale import (
    sessions as hs_sessions,
)
from backend.high_scale.archive.clickhouse_batch import prepare_schema_sql
from backend.high_scale.archive.manifests import ServingWatermark
from backend.models.analytics import SessionsRequest
from backend.models.analytics.bubbleup import BubbleUpRequest

pytestmark = pytest.mark.no_postgres

_SQL_ROOT = Path(__file__).resolve().parents[2] / "backend" / "high_scale" / "sql"
_SVC = "svc-r9-ipw"


def _apply_ddl(db: Any, *files: str) -> None:
    db.query("SET session_timezone='UTC'")
    for filename in files:
        ddl = prepare_schema_sql((_SQL_ROOT / filename).read_text("utf-8"), replicated=False)
        for chunk in ddl.split(";"):
            stmt = "\n".join(line for line in chunk.splitlines() if not line.lstrip().startswith("--")).strip()
            if stmt and "CREATE MATERIALIZED VIEW" not in stmt and "request_insight_hourly" not in stmt:
                db.query(stmt)
    for tbl in ("request_aggregates", "request_aggregates_v2", "request_aggregates_1h_v2"):
        if filename_present(db, tbl):
            db.query(f"ALTER TABLE {tbl} ADD COLUMN IF NOT EXISTS w_request_count Float64 DEFAULT 0")
    if filename_present(db, "request_aggregates_1h_v2_marker"):
        db.query(
            "ALTER TABLE request_aggregates_1h_v2_marker ADD COLUMN IF NOT EXISTS source_w_requests Float64 DEFAULT 0"
        )
    if filename_present(db, "rum_vitals_aggregates"):
        db.query("ALTER TABLE rum_vitals_aggregates ADD COLUMN IF NOT EXISTS w_event_count Float64 DEFAULT 0")
    if filename_present(db, "rum_error_aggregates"):
        db.query("ALTER TABLE rum_error_aggregates ADD COLUMN IF NOT EXISTS w_error_count Float64 DEFAULT 0")
    if filename_present(db, "security_minute_dimensions"):
        for col in ("w_requests", "w_verified_count", "w_impersonator_count", "w_unverified_count"):
            db.query(f"ALTER TABLE security_minute_dimensions ADD COLUMN IF NOT EXISTS {col} Float64 DEFAULT 0")
    if filename_present(db, "session_gap_buckets"):
        db.query(
            "ALTER TABLE session_gap_buckets "
            "ADD COLUMN IF NOT EXISTS w_b_reqs SimpleAggregateFunction(sum, Float64) DEFAULT 0"
        )
    if filename_present(db, "session_gap_buckets_settled_v1"):
        db.query("ALTER TABLE session_gap_buckets_settled_v1 ADD COLUMN IF NOT EXISTS w_b_reqs Float64 DEFAULT 0")
    if filename_present(db, "session_gap_buckets_settled_v1_marker"):
        db.query(
            "ALTER TABLE session_gap_buckets_settled_v1_marker "
            "ADD COLUMN IF NOT EXISTS source_w_requests Float64 DEFAULT 0"
        )


def filename_present(db: Any, table: str) -> bool:
    return bool(json.loads(str(db.query(f"EXISTS TABLE {table}", "JSON")))["data"][0]["result"])


def _sql_lit(val: Any) -> str:
    if isinstance(val, datetime):
        dt = val.astimezone(UTC) if val.tzinfo else val.replace(tzinfo=UTC)
        return f"toDateTime64('{dt:%Y-%m-%d %H:%M:%S.%f}', 3, 'UTC')"
    if isinstance(val, (int, float)):
        return repr(val)
    return "'" + str(val).replace("\\", "\\\\").replace("'", "\\'") + "'"


class _ChdbClient:
    enable_hourly_rollups = True

    def __init__(self, db: Any) -> None:
        self._db = db
        self._http = SimpleNamespace(_transport=SimpleNamespace())

    def execute(self, sql: str, params: dict[str, Any] | None = None, **_kw: Any) -> list[dict[str, Any]]:
        p = params or {}
        rendered = re.sub(
            r"\{([a-zA-Z0-9_]+):[^}]+\}",
            lambda m: _sql_lit(p[m.group(1)]) if m.group(1) in p else m.group(0),
            sql,
        )
        raw = self._db.query(rendered, "JSONEachRow").bytes().decode("utf-8").strip()
        return [json.loads(line) for line in raw.splitlines() if line] if raw else []

    def insert_rows(self, table: str, columns: list[str], rows: list[tuple[Any, ...]]) -> int:
        if not rows:
            return 0
        vals = ", ".join("(" + ", ".join(_sql_lit(v) for v in row) + ")" for row in rows)
        self._db.query(f"INSERT INTO {table} ({', '.join(columns)}) VALUES {vals}")
        return len(rows)


def _wm(domain: str = "request") -> ServingWatermark:
    return ServingWatermark(
        service_id=_SVC,
        domain=domain,
        owner_epoch=1,
        coverage_start=datetime(2026, 12, 20, tzinfo=UTC),
        coverage_end=datetime(2026, 12, 30, tzinfo=UTC),
        last_accepted_cursor="c",
        last_archived_event_id="e",
        last_visible_event_id="e",
        exact=True,
    )


def _pub(db: Any, domain: str, bid: str) -> None:
    db.query(
        "INSERT INTO high_scale_batch_publications "
        "(batch_id, service_id, domain, generation, batch_digest, expected_rows, visible_rows, "
        "quorum_acked, publication_state, manifest_version, updated_at) VALUES "
        f"('{bid}', '{_SVC}', '{domain}', '1', 'dg', 1, 1, 1, 'visible', 1, now64(3))"
    )


def test_hourly_rollup_pre_r9_digest_stable_and_mixed_hour_resolves_per_row() -> None:
    chdb = pytest.importorskip("chdb.session")
    now = datetime(2026, 12, 27, 6, 0, tzinfo=UTC)
    h_pre = datetime(2026, 12, 26, 20, 0, tzinfo=UTC)
    h_mix = datetime(2026, 12, 26, 21, 0, tzinfo=UTC)
    b1, b2 = str(uuid4()), str(uuid4())

    assert hr.HourDigest(2, 20, 10, 1, 7).digest == hr.HourDigest(2, 20, 10, 1, 7, 0.0).digest
    assert hr.HourDigest(2, 20, 10, 1, 7).digest != hr.HourDigest(2, 20, 10, 1, 7, 10.0).digest

    with chdb.Session() as db:
        _apply_ddl(db, "publication_schema.sql", "request_schema.sql")
        _pub(db, "request_aggregate", b1)
        _pub(db, "request_aggregate", b2)
        db.query(
            "INSERT INTO request_aggregates "
            "(service_id, bucket_start, dimension, value, request_count, w_request_count, batch_id, publication_state) VALUES "
            f"('{_SVC}', '2026-12-26 20:05:00', 'status', '200', 10, 0, '{b1}', 'visible'),"
            f"('{_SVC}', '2026-12-26 21:05:00', 'status', '200', 10, 0, '{b1}', 'visible'),"
            f"('{_SVC}', '2026-12-26 21:05:00', 'status', '200', 5, 50.0, '{b2}', 'visible')"
        )
        client = _ChdbClient(db)
        d_pre = hr.compute_hour_digest(client, _SVC, h_pre)
        assert d_pre.status_requests == 10
        assert d_pre.source_w_requests == 0.0
        assert (
            d_pre.digest
            == hr.HourDigest(
                d_pre.source_rows, d_pre.total_requests, d_pre.status_requests, d_pre.batch_count, d_pre.batch_xor
            ).digest
        )

        r_mix = hr.build_hour(client, _SVC, h_mix, now=now)
        assert r_mix.status == "rebuilt"
        assert r_mix.source_requests == 15
        assert r_mix.source_w_requests == pytest.approx(60.0)
        marker = hr.get_hour_marker(client, _SVC, h_mix)
        assert marker is not None and marker.source_w_requests == pytest.approx(60.0)

        # aggregate_query rounds Float64 weighted counts cleanly at the int boundary.
        res = aq.query_clickhouse_aggregate(
            client,
            aq.AggregateRequest(
                service_id=_SVC,
                domain="request",
                start=h_mix,
                end=h_mix + timedelta(hours=1),
                dimension="status",
            ),
            watermark=_wm(),
            now=now,
        )
        assert res.request_count == 60
        assert res.top_values == (("200", 60),)


def test_session_compaction_and_reader_resolve_per_batch_before_dropping_batch_id(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    chdb = pytest.importorskip("chdb.session")
    now = datetime(2026, 12, 27, 6, 0, tzinfo=UTC)
    bkt = datetime(2026, 12, 26, 20, 0, tzinfo=UTC)
    b_ms = int((bkt + timedelta(minutes=5)).timestamp() * 1000)
    b_pre, b_r9, b_agg = str(uuid4()), str(uuid4()), str(uuid4())

    with chdb.Session() as db:
        _apply_ddl(
            db,
            "publication_schema.sql",
            "request_schema.sql",
            "request_facts_v2_schema.sql",
            "session_rollup_schema.sql",
        )
        _pub(db, "session_gap_buckets", b_pre)
        _pub(db, "session_gap_buckets", b_r9)
        _pub(db, "request_aggregate", b_agg)
        db.query(
            "INSERT INTO request_aggregates "
            "(service_id, bucket_start, dimension, value, request_count, w_request_count, batch_id, publication_state) VALUES "
            f"('{_SVC}', '2026-12-26 20:05:00', 'status', '200', 15, 60.0, '{b_agg}', 'visible')"
        )
        db.query(
            "INSERT INTO session_gap_buckets "
            "(service_id, gap_bucket, has_ip, client_ip, ja4, batch_id, publication_state, b_min_ms, b_max_ms, b_reqs, w_b_reqs) VALUES "
            f"('{_SVC}', '2026-12-26 20:00:00', 1, toIPv6('::ffff:198.51.100.1'), 'j1', '{b_pre}', 'visible', {b_ms}, {b_ms}, 10, 0),"
            f"('{_SVC}', '2026-12-26 20:00:00', 1, toIPv6('::ffff:198.51.100.1'), 'j1', '{b_r9}', 'visible', {b_ms + 1000}, {b_ms + 1000}, 5, 50.0)"
        )
        client = _ChdbClient(db)
        assert ssr.bucket_coverage_matches_agg(client, _SVC, bkt) is True

        res = ssr.compact_settled_session_bucket(client, _SVC, bkt, now=now)
        assert res.status == "compacted"
        assert res.source_requests == 15
        assert res.source_w_requests == pytest.approx(60.0)
        settled = client.execute(
            "SELECT b_reqs, w_b_reqs FROM session_gap_buckets_settled_v1 "
            f"WHERE service_id='{_SVC}' AND generation={res.generation}"
        )
        assert settled == [{"b_reqs": 15, "w_b_reqs": 60.0}]

        # Live reader (before using settled) must also resolve per-batch -> 60, not 50.
        svc = SimpleNamespace(service_id=_SVC, client=client, request_watermark=_wm())
        monkeypatch.setattr(hs_sessions, "_enrich_paginated_sessions", lambda *_a, **_k: None)
        monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
        monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: ["ja4", "status"])
        monkeypatch.setenv("HIGH_SCALE_SESSION_ROLLUP_READ", "1")
        for sess_mod_cache in (
            hs_sessions._sessions_memo.cache,
            hs_sessions._session_rollup_visibility_cache,
            hs_sessions._session_rollup_coverage_cache,
            hs_sessions._session_ip_form_cache,
        ):
            sess_mod_cache.clear()
        ssr.mark_session_buckets_dirty(client, _SVC, [bkt], now=now + timedelta(seconds=1))
        out_live = hs_sessions.sessions_endpoint(
            svc,
            SessionsRequest(sort_by="session_start", sort_dir="desc"),
            bkt.isoformat(),
            (bkt + timedelta(minutes=30)).isoformat(),
        )
        assert out_live["sessions"][0]["req_count"] == 60


def test_rum_aggregates_alerts_dashboard_header_and_security_accumulator(monkeypatch: pytest.MonkeyPatch) -> None:
    chdb = pytest.importorskip("chdb.session")
    b1 = str(uuid4())
    start = datetime(2026, 12, 26, 20, 0, tzinfo=UTC)
    end = start + timedelta(hours=1)

    with chdb.Session() as db:
        _apply_ddl(db, "publication_schema.sql", "rum_aggregate_schema.sql", "request_schema.sql")
        _pub(db, "rum_vitals_aggregate", b1)
        _pub(db, "rum_errors_aggregate", b1)
        _pub(db, "request_aggregate", b1)
        db.query(
            "INSERT INTO rum_vitals_aggregates "
            "(service_id, bucket_start, dimension, value, event_count, w_event_count, value_sum, batch_id, publication_state) VALUES "
            f"('{_SVC}', '2026-12-26 20:10:00', 'metric_name', 'LCP', 2, 0, 100.0, '{b1}', 'visible'),"
            f"('{_SVC}', '2026-12-26 20:10:00', 'metric_name', 'LCP', 3, 30.0, 200.0, '{b1}', 'visible')"
        )
        db.query(
            "INSERT INTO rum_error_aggregates "
            "(service_id, bucket_start, dimension, value, error_count, w_error_count, batch_id, publication_state) VALUES "
            f"('{_SVC}', '2026-12-26 20:10:00', 'error_message', 'boom', 4, 0, '{b1}', 'visible'),"
            f"('{_SVC}', '2026-12-26 20:10:00', 'error_message', 'boom', 2, 20.0, '{b1}', 'visible')"
        )
        client = _ChdbClient(db)

        rv = aq.query_clickhouse_aggregate(
            client,
            aq.AggregateRequest(service_id=_SVC, domain="rum_vitals", start=start, end=end, dimension="metric_name"),
            watermark=_wm("rum_vitals"),
        )
        re_resp = aq.query_clickhouse_aggregate(
            client,
            aq.AggregateRequest(service_id=_SVC, domain="rum_errors", start=start, end=end, dimension="error_message"),
            watermark=_wm("rum_errors"),
        )
        assert rv.request_count == 32
        assert re_resp.request_count == 24

        total, _, _ = hs_dashboard._query_source_extents(
            client,
            _SVC,
            "rum_error_aggregates",
            domain="rum_errors_aggregate",
            count_expr=f"sum({hs_dashboard._RUM_ERROR_AGG_WEIGHT})",
            ts_col="bucket_start",
        )
        assert total == 24

    # Security Python fallback accumulator carries inverse-probability weights.
    proj = hs_security.build_security_projection_rows(
        (
            {
                "timestamp": "2026-12-26T20:10:00Z",
                "_ngwaf_bot_name": "GoodBot",
                "ngwaf_bot_verification_state": "verified",
                "sample_prob": 0.25,
            },
            {
                "timestamp": "2026-12-26T20:10:10Z",
                "_ngwaf_bot_name": "GoodBot",
                "ngwaf_bot_verification_state": "unverified",
                "sample_prob": 0.5,
            },
        ),
        emit_weighted=True,
    )
    row = proj.dimension_rows[0]
    assert row["requests"] == 2
    assert row["w_requests"] == pytest.approx(6.0)
    assert row["w_verified_count"] == pytest.approx(4.0)
    assert row["w_unverified_count"] == pytest.approx(2.0)
    assert row["w_impersonator_count"] == 0.0

    # Verify alerts SQL gates on w_request_count > 0 and keeps float counts.
    seen_sql: list[str] = []

    class _AlertClient:
        def execute(self, sql: str, _p: Any = None) -> list[dict[str, Any]]:
            seen_sql.append(sql)
            if len(seen_sql) == 1:
                return [{"req_5m": 100.5, "err_rate_5m": 0.05, "req_30m": 200.5, "err_rate_30m": 0.05}]
            return [{"req_1h": 150.5, "err_rate_1h": 0.05, "req_6h": 300.5, "err_rate_6h": 0.05}]

    monkeypatch.delenv("HIGH_SCALE_AGG_V2_READ", raising=False)
    fired, *_ = hs_alerts.evaluate_slo_burn_alert(
        _SVC, {"name": "SLO", "config": {"slo_objective": 0.999, "min_requests": 100}}, _AlertClient(), "Svc"
    )
    assert fired is True
    assert all("if(w_request_count > 0, w_request_count, toFloat64(request_count))" in s for s in seen_sql)

    # Verify bubbleup weights raw totals and keeps float arithmetic.
    b_calls: list[str] = []

    class _BubbleClient:
        def execute(self, sql: str, _p: Any = None) -> list[dict[str, Any]]:
            b_calls.append(sql)
            if "sel_total" in sql:
                return [{"sel_total": 10.5, "base_total": 10.5}]
            return [{"dim": "status", "val": "500", "c_sel": 5.5, "c_base": 0.0}]

    b_res = hs_bubbleup.bubbleup(
        SimpleNamespace(service_id=_SVC, client=_BubbleClient()),
        BubbleUpRequest(
            start_time="2026-12-01T01:00:00Z",
            end_time="2026-12-01T02:00:00Z",
            baseline_start_time="2026-12-01T00:00:00Z",
            baseline_end_time="2026-12-01T01:00:00Z",
            dimensions=["status"],
        ),
        SimpleNamespace(analyst_session=SimpleNamespace(role="admin")),
        "2026-12-01T01:00:00Z",
        "2026-12-01T02:00:00Z",
    )
    assert all("_sample_weight" in s for s in b_calls)
    assert b_res.dimensions[0].values[0].sel_share == pytest.approx(5.5 / 10.5)


def test_dashboard_header_comment_removed() -> None:
    src = Path("backend/high_scale/dashboard.py").read_text("utf-8")
    assert "no sample_rate column" not in src


def test_sessions_enrich_uses_unweighted_row_count_for_completeness() -> None:
    seen: list[str] = []

    class _EnrichClient:
        def execute(self, sql: str, _p: Any = None) -> list[dict[str, Any]]:
            seen.append(sql)
            return [
                {
                    "row_idx": 0,
                    "en_req_count": 2,
                    "en_status_known": 2,
                    "en_reqs_4xx": 4,
                    "en_reqs_5xx": 0,
                    "en_total_bytes": 400,
                    "en_edge_count": 8,
                    "en_shield_count": 0,
                    "en_streaming_reqs": 0,
                    "en_unique_urls": 1,
                }
            ]

    rows = [
        {
            "ip": "198.51.100.1",
            "ja4": "j1",
            "session_start": datetime(2026, 12, 26, 20, 0, tzinfo=UTC),
            "session_end": datetime(2026, 12, 26, 20, 5, tzinfo=UTC),
            "req_count": 8,
        }
    ]
    hs_sessions._enrich_paginated_sessions(
        SimpleNamespace(service_id=_SVC, client=_EnrichClient()),
        rows,
        "service_id={service_id:String}",
        {"service_id": _SVC, "min_reqs_flag": 100, "min_4xx_pct_flag": 10.0},
    )
    assert "sumIf(en_w, en_status >= 400 AND en_status < 500)" in seen[0]
    assert rows[0]["reqs_4xx"] == 4
    assert rows[0]["reqs_5xx"] == 0
    assert rows[0]["flagged"] is True
