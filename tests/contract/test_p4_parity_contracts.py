"""Phase 4 cross-edition parity contract tests (High-Scale <-> Cloud)."""

from __future__ import annotations

import json
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

import pytest
from fastapi import HTTPException

from backend.high_scale import bubbleup as hs_bubbleup
from backend.high_scale import dashboard as hs_dashboard
from backend.high_scale.ingest_controller import service as hs_service
from backend.models.analytics import (
    AggregatesRequest,
    AggregatesResponse,
    AssetsAggregatesResponse,
    AssetsRequest,
    BubbleUpRequest,
    BundleResponse,
    SecurityTopBotsResponse,
)
from backend.routers.session_scoring import scoring_analytics as sa
from tests.high_scale._ch_test_helpers import FakeRealCHClient, make_ch_test_service

pytestmark = pytest.mark.no_postgres


def _fake_scoring_request(analyst_session: Any = None, query_params: dict[str, str] | None = None) -> SimpleNamespace:
    return SimpleNamespace(
        state=SimpleNamespace(analyst_session=analyst_session),
        query_params=query_params or {},
    )


# ── 1. Assets URL tables parity ───────────────────────────────────────────────


def test_high_scale_assets_url_tables_match_cloud_columns_and_low_ttl_rule(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr(
        "backend.config.active_log_field_ids", lambda _cfg: ["url", "ttl", "resp_header_content_encoding"]
    )
    hs_service._memo.cache.clear()
    hs_service._memo._telemetry_cache.clear()

    def _handler(sql: str, _params: dict[str, Any]) -> list[dict[str, Any]]:
        if "assets:summary_dims" in sql:
            return [
                {
                    "asset_type": "JavaScript/CSS",
                    "cache_status": "MISS",
                    "content_encoding_norm": "uncompressed",
                    "is_compressed": 0,
                    "is_compressible": 1,
                    "requests": 50,
                    "bytes": 1_000_000,
                }
            ]
        if "assets:hotspots" in sql:
            return [
                {
                    "kind": "large",
                    "url": "https://cdn.example.com/app.js",
                    "requests": 50,
                    "metric_float": 20480.44,
                    "total_bytes": 1_024_022,
                    "status": 200,
                    "asset_type": "JavaScript/CSS",
                },
                {
                    "kind": "low_ttl",
                    "url": "https://cdn.example.com/logo.png",
                    "requests": 120,
                    "metric_float": 45.67,
                    "total_bytes": 0,
                    "status": 0,
                    "asset_type": "Images",
                },
            ]
        return []

    ch = FakeRealCHClient(_handler, materialized_cf=True)
    svc = make_ch_test_service(ch, "svc-assets-parity", b"assets-parity-secret-32-bytes-00")
    res = hs_service.assets_aggregates(
        svc,
        AssetsRequest(filters={}, start_time="2026-11-25T10:00:00Z", end_time="2026-11-25T11:00:00Z"),
        "2026-11-25T10:00:00Z",
        "2026-11-25T11:00:00Z",
    )

    hotspots_sql = next(sql for sql, _, _ in ch.calls if "assets:hotspots" in sql)
    assert "upper(trimBoth(" in hotspots_sql
    assert "asset_type != 'API/Dynamic'" in hotspots_sql
    assert "metric_float < 3600" in hotspots_sql

    dumped = res.model_dump()
    assert len(dumped["large_uncompressed_assets"]) == 1
    assert dumped["large_uncompressed_assets"][0] == {
        "url": "https://cdn.example.com/app.js",
        "asset_type": "JavaScript/CSS",
        "content_encoding": "uncompressed",
        "requests": 50,
        "avg_size_bytes": 20480.4,
        "avg_bytes": 20480.4,
        "total_bytes": 1_024_022,
        "status": 200,
    }
    assert len(dumped["low_ttl_assets"]) == 1
    assert dumped["low_ttl_assets"][0] == {
        "url": "https://cdn.example.com/logo.png",
        "asset_type": "Images",
        "cache_status": "MISS",
        "requests": 120,
        "avg_ttl_seconds": 45.7,
        "avg_ttl": 45.7,
        "hit_ratio_pct": 0.0,
    }

    # Verify AssetsAggregatesResponse validation preserves all Cloud-parity fields.
    validated = AssetsAggregatesResponse.model_validate(dumped).model_dump()
    assert validated["low_ttl_assets"][0]["hit_ratio_pct"] == 0.0
    assert validated["low_ttl_assets"][0]["cache_status"] == "MISS"
    assert validated["low_ttl_assets"][0]["avg_ttl_seconds"] == 45.7


# ── 2. Scoring time anchor parity ─────────────────────────────────────────────


def test_scoring_time_window_honors_end_time_and_clamp_end_anchors(monkeypatch: pytest.MonkeyPatch) -> None:
    req_admin = _fake_scoring_request(None)
    pred_default, disc_default = sa._scoring_time_window(req_admin, 24)
    assert pred_default == "timestamp >= now() - INTERVAL 24 HOUR"
    assert disc_default is None

    # end_time takes precedence over clamp_end (matching Cloud scoring-reads.ts).
    pred_end, disc_end = sa._scoring_time_window(
        req_admin,
        6,
        end_time="2026-11-20T12:00:00Z",
        clamp_end="2026-11-20T18:00:00Z",
    )
    assert disc_end == "2026-11-20T06:00:00+00:00|2026-11-20T12:00:00+00:00"
    assert "parseDateTime64BestEffort('2026-11-20T06:00:00+00:00'" in pred_end
    assert "parseDateTime64BestEffort('2026-11-20T12:00:00+00:00'" in pred_end

    # Falls back to clamp_end (and request.query_params) when end_time is omitted.
    req_qp = _fake_scoring_request(None, {"clamp_end": "2026-11-20T18:00:00Z"})
    pred_clamp, disc_clamp = sa._scoring_time_window(req_qp, 12)
    assert disc_clamp == "2026-11-20T06:00:00+00:00|2026-11-20T18:00:00+00:00"
    assert "parseDateTime64BestEffort('2026-11-20T18:00:00+00:00'" in pred_clamp

    # Invalid anchor fails closed with 400.
    with pytest.raises(HTTPException) as exc_info:
        sa._scoring_time_window(req_admin, 24, end_time="not-a-timestamp")
    assert exc_info.value.status_code == 400

    # Analyst window clamping intersects with the requested anchor.
    analyst_session = SimpleNamespace(
        query_window_hours=None,
        query_start_time="2026-11-20T10:00:00Z",
        query_end_time="2026-11-20T12:00:00Z",
        pii_policy={"mask_ips": False},
    )
    _, disc_clamped = sa._scoring_time_window(
        _fake_scoring_request(analyst_session),
        24,
        end_time="2026-11-20T15:00:00Z",
    )
    assert disc_clamped == "2026-11-20T10:00:00+00:00|2026-11-20T12:00:00+00:00"

    # Endpoints propagate end_time / clamp_end into SQL and cache keys separately.
    sa._analytics_cache.clear()
    monkeypatch.setattr(sa, "_enforce_scoring_service_scope", lambda *_a: None)
    monkeypatch.setattr(sa, "_table_columns", lambda _sid: {"edge_score"})
    seen_sql: list[str] = []
    monkeypatch.setattr(
        sa,
        "query_logs",
        lambda _sid, sql, _params=(): seen_sql.append(sql) or [{"edge_score": 85}],
    )
    r1 = sa.scoring_top_flagged(
        request=_fake_scoring_request(None),
        service_id="svc-anchor",
        since_hours=24,
        limit=10,
        end_time="2026-11-20T12:00:00Z",
    )
    r2 = sa.scoring_top_flagged(
        request=_fake_scoring_request(None),
        service_id="svc-anchor",
        since_hours=24,
        limit=10,
        clamp_end="2026-11-21T12:00:00Z",
    )
    assert len(seen_sql) == 2
    assert "2026-11-20T12:00:00+00:00" in seen_sql[0]
    assert "2026-11-21T12:00:00+00:00" in seen_sql[1]
    assert r1["rows"] and r2["rows"]


# ── 3. BubbleUp default baseline parity ───────────────────────────────────────


def test_bubbleup_defaults_baseline_to_preceding_equal_span_when_omitted() -> None:
    calls: list[tuple[str, dict[str, Any]]] = []

    class _Client:
        def execute(self, sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
            calls.append((sql, dict(params)))
            if "sel_total" in sql:
                return [{"sel_total": 10, "base_total": 10}]
            return [{"dim": "status", "val": "200", "c_sel": 10, "c_base": 10}]

    svc = SimpleNamespace(service_id="svc-bu", client=_Client())
    ctx = SimpleNamespace(analyst_session=SimpleNamespace(role="admin"))
    req = BubbleUpRequest(
        start_time="2026-12-01T04:00:00Z",
        end_time="2026-12-01T06:00:00Z",
        dimensions=["status"],
    )
    assert req.baseline_start_time is None
    assert req.baseline_end_time is None

    res = hs_bubbleup.bubbleup(svc, req, ctx, req.start_time, req.end_time)
    assert len(res.dimensions) == 1
    assert calls
    params = calls[0][1]
    assert params["sel_start"] == datetime(2026, 12, 1, 4, 0, tzinfo=UTC)
    assert params["sel_end"] == datetime(2026, 12, 1, 6, 0, tzinfo=UTC)
    assert params["base_start"] == datetime(2026, 12, 1, 2, 0, tzinfo=UTC)
    assert params["base_end"] == datetime(2026, 12, 1, 4, 0, tzinfo=UTC)
    assert params["sel_end"] - params["sel_start"] == timedelta(hours=2)
    assert params["base_end"] - params["base_start"] == timedelta(hours=2)


# ── 4. Dashboard BundleResponse shape parity ──────────────────────────────────


def test_dashboard_bundle_response_accepts_both_high_scale_and_cloud_shapes() -> None:
    agg = AggregatesResponse(
        data={},
        time_series=[],
        map_data=[],
        where_clause="1=1",
        interval="1 hour",
        metric="requests",
        total_rows=0,
        total_rows_total=0,
    )
    bots = SecurityTopBotsResponse(bots=[], ngwaf_bots=[])

    # High-Scale shape omits unset optional summary/fields.
    hs_bundle = BundleResponse(aggregates=agg, top_bots=bots)
    hs_json = json.loads(hs_bundle.model_dump_json())
    assert set(hs_json.keys()) >= {"aggregates", "top_bots"}
    assert "summary" not in hs_json
    assert "fields" not in hs_json

    # Cloud-superset shape with summary and fields validates cleanly too.
    cloud_payload = {
        "_is_cached": False,
        "summary": {
            "total_requests": 100,
            "error_rate": 1.0,
            "error_5xx_rate": 0.5,
            "error_4xx_rate": 0.5,
            "avg_latency_ms": 0,
            "p95_latency_ms": 0,
            "p99_latency_ms": 0,
            "cache_hit_ratio": 90.0,
            "total_bandwidth_bytes": 4096,
            "unique_visitors": 12,
        },
        "aggregates": agg.model_dump(),
        "fields": {"status": {"field": "status", "rows": [], "total_count": 0}},
        "top_bots": bots.model_dump(),
    }
    validated = BundleResponse.model_validate(cloud_payload)
    assert validated.summary is not None and validated.summary["total_requests"] == 100
    assert validated.fields is not None and "status" in validated.fields
    assert validated.aggregates is not None
    assert validated.top_bots is not None

    # Verify high_scale.dashboard.bundle forwards sections=["core", "topten", "bots"] cleanly.
    class _EmptyCh:
        def execute(self, _sql: str, _params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            return []

    wm = SimpleNamespace(
        service_id="svc-dash",
        domain="request",
        coverage_start=None,
        coverage_end=None,
        last_visible_event_id=None,
        truncated=False,
        validate=lambda: None,
    )
    empty_svc = SimpleNamespace(
        service_id="svc-dash", client=_EmptyCh(), watermark=lambda: wm, watermark_for=lambda _d="request": wm
    )
    out = hs_dashboard.bundle(
        empty_svc,
        AggregatesRequest(
            start_time="2026-11-25T10:00:00Z",
            end_time="2026-11-25T11:00:00Z",
            fields=["status"],
            sections=["core", "topten", "bots"],
        ),
        "2026-11-25T10:00:00Z",
        "2026-11-25T11:00:00Z",
    )
    assert out["aggregates"] is not None
    assert out["top_bots"] is not None
    BundleResponse.model_validate(out)
