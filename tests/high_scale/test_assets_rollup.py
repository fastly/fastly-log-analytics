"""Unit and chDB parity tests for ``assets_minute_dims`` and ``assets_minute_hotspots`` rollups."""

from __future__ import annotations

import json
import re
import threading
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from uuid import uuid4

import pytest

from backend.core.clickhouse.client import _domain_tables
from backend.core.clickhouse.constants import (
    ASSETS_DIMS_TABLE,
    ASSETS_HOTSPOTS_TABLE,
    assets_rollup_read_enabled,
    assets_rollup_write_enabled,
)
from backend.core.clickhouse.params import _date_value
from backend.high_scale.archive import HighScaleBatch, InMemoryBatchManifestStore, build_batch_id_from_manifest_id
from backend.high_scale.archive.clickhouse_batch import _extract_custom_fields, prepare_schema_sql
from backend.high_scale.capture import ALL_CAPTURED, capture_masks
from backend.high_scale.ingest_controller import service as hs_service
from backend.high_scale.ingest_controller.batch_coordinator import HighScaleIngestController
from backend.high_scale.postgres_control.control_plane import _PUBLICATION_PARENT_DOMAINS
from backend.high_scale.request_projections import build_request_projections
from backend.models.analytics import AssetsRequest
from tests.high_scale._ch_test_helpers import make_ch_test_service

pytestmark = pytest.mark.no_postgres

SQL_ROOT = Path(__file__).resolve().parents[2] / "backend" / "high_scale" / "sql"
_PARAM_RE = re.compile(r"\{([a-zA-Z0-9_]+):[^}]+\}")
_SVC = "svc-assets-rollup"


def _clear_assets_memo() -> None:
    hs_service._memo.cache.clear()
    hs_service._memo._telemetry_cache.clear()


def _sql_lit(val: Any) -> str:
    if isinstance(val, datetime):
        return f"toDateTime64('{_date_value(val)}', 3, 'UTC')"
    if isinstance(val, bool):
        return "1" if val else "0"
    if isinstance(val, int):
        return str(val)
    escaped = str(val).replace("\\", "\\\\").replace("'", "\\'")
    return f"'{escaped}'"


def _bind_sql(sql: str, params: dict[str, Any]) -> str:
    return _PARAM_RE.sub(lambda m: _sql_lit(params[m.group(1)]), sql)


class _ChdbRealClient:
    def __init__(self, sess: Any) -> None:
        self.sess = sess
        self.calls: list[str] = []
        self._lock = threading.Lock()
        self._http = SimpleNamespace(_transport=object())

    def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        bound = _bind_sql(sql, dict(params or {}))
        with self._lock:
            self.calls.append(sql)
            raw = str(self.sess.query(bound, "JSONEachRow")).splitlines()
        return [json.loads(line) for line in raw if line.strip()]


def _init_chdb_schema(sess: Any) -> None:
    for fname in ("publication_schema.sql", "request_schema.sql", "assets_schema.sql"):
        ddl = prepare_schema_sql((SQL_ROOT / fname).read_text("utf-8"), replicated=False)
        for raw_stmt in ddl.split(";"):
            lines = [line for line in raw_stmt.splitlines() if not line.lstrip().startswith("--")]
            stmt = "\n".join(lines).strip()
            if stmt:
                sess.query(stmt)


def _insert_publication(
    sess: Any,
    batch_id: str,
    domain: str,
    *,
    state: str = "visible",
    version: int = 1,
    updated_at: str = "2026-12-20 10:05:00.000",
) -> None:
    sess.query(
        "INSERT INTO high_scale_batch_publications VALUES "
        f"('{batch_id}', '{_SVC}', '{domain}', '1', 'dg', 1, 1, 1, '{state}', {version}, "
        f"toDateTime64('{updated_at}', 3, 'UTC'))"
    )


def _sample_events() -> tuple[dict[str, Any], ...]:
    base = [
        {
            "timestamp": "2026-12-20T10:00:15Z",
            "url": "/assets/edge-start.js?v=1",
            "cache": "MISS",
            "status": "200",
            "resp_bytes": "15000",
            "resp_header_content_encoding": "",
            "ttl": "120",
            "pop": "SFO",
            "country": "US",
        },
        {
            "timestamp": "2026-12-20T10:00:45Z",
            "url": "/assets/edge-start.js?v=1",
            "cache": "MISS-CLUSTER",
            "status": "200",
            "resp_bytes": "16000",
            "resp_header_content_encoding": "",
            "ttl": "60",
            "pop": "SFO",
            "country": "US",
        },
        {
            "timestamp": "2026-12-20T10:01:05Z",
            "url": "/assets/edge-start.js?v=1",
            "cache": "MISS",
            "status": "200",
            "resp_bytes": "20000",
            "resp_header_content_encoding": "",
            "ttl": "300",
            "pop": "SFO",
            "country": "US",
        },
        {
            "timestamp": "2026-12-20T10:01:10Z",
            "url": "/assets/cross.js",
            "cache": "MISS",
            "status": "200",
            "resp_bytes": "5000",
            "resp_header_content_encoding": "",
            "ttl": "5000",
            "pop": "LAX",
            "country": "US",
        },
        {
            "timestamp": "2026-12-20T10:02:10Z",
            "url": "/assets/cross.js",
            "cache": "MISS-REFRESH",
            "status": "200",
            "resp_bytes": "25000",
            "resp_header_content_encoding": "",
            "ttl": "100",
            "pop": "LAX",
            "country": "US",
        },
        {
            "timestamp": "2026-12-20T10:01:15Z",
            "url": "/assets/bad-ttl.css",
            "cache": " miss ",
            "status": "",
            "resp_bytes": "12000",
            "resp_header_content_encoding": "deflate",
            "ttl": "bad",
            "pop": "JFK",
            "country": "GB",
        },
        {
            "timestamp": "2026-12-20T10:01:20Z",
            "url": "/assets/bad-ttl.css",
            "cache": "HIT",
            "status": "304",
            "resp_bytes": "0",
            "content_encoding": "BR",
            "ttl": "60",
            "pop": "JFK",
            "country": "GB",
        },
        {
            "timestamp": "2026-12-20T10:01:25Z",
            "url": "/dir.js/app.MJS#?v=photo.png",
            "cache": "HIT-CLUSTER",
            "status": "200",
            "resp_bytes": "14000",
            "resp_header_content_encoding": "zstd",
            "ttl": "86400",
            "pop": "CDG",
            "country": "FR",
        },
        {
            "timestamp": "2026-12-20T10:01:30Z",
            "url": "/file.TAR.GZ?a=/style.css#x",
            "cache": "",
            "status": "200",
            "resp_bytes": "50000",
            "resp_header_content_encoding": "gzip",
            "ttl": "30",
            "pop": "CDG",
            "country": "FR",
        },
        {
            "timestamp": "2026-12-20T10:01:35Z",
            "url": "/hero.JPG",
            "cache": "MISS",
            "status": "204",
            "resp_bytes": "40000",
            "resp_header_content_encoding": "",
            "ttl": "500",
            "pop": "SFO",
            "country": "US",
        },
        {
            "timestamp": "2026-12-20T10:01:40Z",
            "url": "/api/items",
            "cache": "PASS",
            "status": "200",
            "resp_bytes": "30000",
            "resp_header_content_encoding": "custom-enc",
            "ttl": "10",
            "pop": "SFO",
            "country": "US",
        },
        {
            "timestamp": "2026-12-20T10:01:45Z",
            "url": "/assets/invalid-bytes.json",
            "cache": "MISS",
            "status": "200",
            "resp_bytes": "invalid",
            "ttl": "90",
            "pop": "SFO",
            "country": "US",
        },
        {
            "timestamp": "2026-12-20T10:01:50Z",
            "url": "/assets/float.js",
            "cache": "MISS",
            "status": "200",
            "resp_bytes": "123.5",
            "resp_header_content_encoding": "",
            "ttl": "45",
            "pop": "SFO",
            "country": "US",
        },
        {
            "timestamp": "2026-12-20T10:02:20Z",
            "url": "/assets/invalid-bytes.json",
            "cache": "MISS",
            "status": "200",
            "resp_bytes": "30000",
            "resp_header_content_encoding": "",
            "ttl": "10",
            "pop": "SFO",
            "country": "US",
        },
        {
            "timestamp": "2026-12-20T10:02:25Z",
            "url": "/video/seg.mp4",
            "cache": "MISS",
            "status": "200",
            "resp_bytes": "250000",
            "resp_header_content_encoding": "",
            "ttl": "40",
            "pop": "ORD",
            "country": "US",
        },
        {
            "timestamp": "2026-12-20T10:02:30Z",
            "url": "/fonts/inter.woff2",
            "cache": "MISS",
            "status": "200",
            "resp_bytes": "90000",
            "resp_header_content_encoding": "",
            "ttl": "120",
            "pop": "ORD",
            "country": "US",
        },
        {
            "timestamp": "2026-12-20T10:02:35Z",
            "url": "",
            "cache": "MISS",
            "status": "200",
            "resp_bytes": "99999",
            "resp_header_content_encoding": "",
            "ttl": "5",
            "pop": "ORD",
            "country": "US",
        },
        {
            "timestamp": "2026-12-20T10:03:20Z",
            "url": "/assets/edge-end.js",
            "cache": "MISS",
            "status": "200",
            "resp_bytes": "18000",
            "resp_header_content_encoding": "",
            "ttl": "200",
            "pop": "SFO",
            "country": "US",
        },
        {
            "timestamp": "2026-12-20T10:03:45Z",
            "url": "/assets/outside.js",
            "cache": "MISS",
            "status": "200",
            "resp_bytes": "99000",
            "resp_header_content_encoding": "",
            "ttl": "1",
            "pop": "SFO",
            "country": "US",
        },
    ]
    return tuple(base)


def _seed_chdb(
    sess: Any,
    events: tuple[dict[str, Any], ...],
    *,
    include_rollups: bool = True,
    skip_dim_minutes: frozenset[str] = frozenset(),
    skip_hotspot_minutes: frozenset[str] = frozenset(),
) -> dict[str, str]:
    bids = {
        "request": str(uuid4()),
        "request_aggregate": str(uuid4()),
        "assets_dims": str(uuid4()),
        "assets_hotspots": str(uuid4()),
    }
    _insert_publication(sess, bids["request"], "request")
    _insert_publication(sess, bids["request_aggregate"], "request_aggregate")
    fact_values: list[str] = []
    for idx, ev in enumerate(events):
        cap_v1, insight_mask = capture_masks(ev)
        cf = _extract_custom_fields(ev, masks=(cap_v1, insight_mask))
        cf_items = ", ".join(f"{_sql_lit(k)}, {_sql_lit(v)}" for k, v in sorted(cf.items()))
        ts = datetime.fromisoformat(ev["timestamp"].replace("Z", "+00:00"))
        fact_values.append(
            f"({_sql_lit(_SVC)}, '{uuid4()}', {_sql_lit(ts)}, {_sql_lit(ts)}, "
            f"'raw/a.gz', 'v1', {idx}, 'request.v1', '{bids['request']}', 'visible', {cap_v1}, "
            f"{_sql_lit(ev.get('country', ''))}, '192.0.2.1', {_sql_lit(ev.get('url', ''))}, "
            f"map({cf_items}), map(), "
            f"{_sql_lit(cf.get('_fla_encoding_captured_v1', ''))}, "
            f"{_sql_lit(cf.get('_fla_insight_capture_v1', ''))}, "
            f"{_sql_lit(cf.get('bytes', ''))}, {_sql_lit(cf.get('cache', ''))}, "
            f"{_sql_lit(cf.get('cid', ''))}, {_sql_lit(cf.get('data_segs_out', ''))}, "
            f"{_sql_lit(cf.get('edge_cookie_compliance', ''))}, {_sql_lit(cf.get('edge_score', ''))}, "
            f"{_sql_lit(cf.get('edge_score_exec_us', ''))}, {_sql_lit(cf.get('edge_score_l1', ''))}, "
            f"{_sql_lit(cf.get('edge_score_l2', ''))}, {_sql_lit(cf.get('edge_score_reason', ''))}, "
            f"{_sql_lit(cf.get('edge_score_rtt_us', ''))}, {_sql_lit(cf.get('edge_sid', ''))}, "
            f"{_sql_lit(cf.get('ipv6', ''))}, {_sql_lit(cf.get('is_bot', ''))}, "
            f"{_sql_lit(cf.get('is_shield', ''))}, {_sql_lit(cf.get('is_ssl', ''))}, "
            f"{_sql_lit(cf.get('ngwaf_bot', ''))}, {_sql_lit(cf.get('ngwaf_bot_category', ''))}, "
            f"{_sql_lit(cf.get('ngwaf_wellknown_bot', ''))}, {_sql_lit(cf.get('protocol', ''))}, "
            f"{_sql_lit(cf.get('req_bytes', ''))}, {_sql_lit(cf.get('resp_bytes', ''))}, "
            f"{_sql_lit(cf.get('resp_header_content_encoding', ''))}, {_sql_lit(cf.get('status', ''))}, "
            f"{_sql_lit(cf.get('tls_version', ''))}, {_sql_lit(cf.get('ts_ms', ''))}, "
            f"{_sql_lit(cf.get('ttl', ''))}, {_sql_lit(cf.get('waf_blocked_rules', ''))}, "
            f"{_sql_lit(cf.get('waf_logged_rules', ''))}, {_sql_lit(cf.get('waf_req_id', ''))})"
        )
    sess.query(
        "INSERT INTO request_facts ("
        "service_id, event_id, event_timestamp, ingest_timestamp, source_object_key, source_object_version, "
        "line_ordinal, transform_version, batch_id, publication_state, capture_v1, country, client_ip, url, "
        "custom_fields, cmcd, _cf__fla_encoding_captured_v1, _cf__fla_insight_capture_v1, _cf_bytes, _cf_cache, "
        "_cf_cid, _cf_data_segs_out, _cf_edge_cookie_compliance, _cf_edge_score, _cf_edge_score_exec_us, "
        "_cf_edge_score_l1, _cf_edge_score_l2, _cf_edge_score_reason, _cf_edge_score_rtt_us, _cf_edge_sid, "
        "_cf_ipv6, _cf_is_bot, _cf_is_shield, _cf_is_ssl, _cf_ngwaf_bot, _cf_ngwaf_bot_category, "
        "_cf_ngwaf_wellknown_bot, _cf_protocol, _cf_req_bytes, _cf_resp_bytes, _cf_resp_header_content_encoding, "
        "_cf_status, _cf_tls_version, _cf_ts_ms, _cf_ttl, _cf_waf_blocked_rules, _cf_waf_logged_rules, _cf_waf_req_id"
        ") VALUES " + ", ".join(fact_values)
    )
    if include_rollups:
        proj = build_request_projections(events)
        agg_values = [
            f"({_sql_lit(_SVC)}, {_sql_lit(datetime.fromisoformat(r['bucket_start']))}, "
            f"{_sql_lit(r['dimension'])}, {_sql_lit(r['value'])}, {int(r['count'])}, "
            f"'{bids['request_aggregate']}', 'visible')"
            for r in proj.dimension_counts
            if r["dimension"] == "status"
        ]
        if agg_values:
            sess.query(
                "INSERT INTO request_aggregates ("
                "service_id, bucket_start, dimension, value, request_count, batch_id, publication_state"
                ") VALUES " + ", ".join(agg_values)
            )
        dim_rows = [r for r in proj.assets.dimension_rows if r["bucket_start"][:16] not in skip_dim_minutes]
        if dim_rows:
            _insert_publication(sess, bids["assets_dims"], "assets_dims")
            dim_vals = [
                f"({_sql_lit(_SVC)}, {_sql_lit(datetime.fromisoformat(r['bucket_start']))}, "
                f"{_sql_lit(r['asset_type'])}, {_sql_lit(r['cache_status'])}, {_sql_lit(r['content_encoding_norm'])}, "
                f"{r['is_compressed']}, {r['is_compressible']}, {r['requests']}, {r['bytes']}, "
                f"{r['missing_ttl']}, {r['missing_encoding']}, {r['capture_v1']}, {r['semantic_version']}, "
                f"'{bids['assets_dims']}', 'visible')"
                for r in dim_rows
            ]
            sess.query(
                "INSERT INTO assets_minute_dims ("
                "service_id, bucket_start, asset_type, cache_status, content_encoding_norm, "
                "is_compressed, is_compressible, requests, bytes, missing_ttl, missing_encoding, "
                "capture_v1, semantic_version, batch_id, publication_state"
                ") VALUES " + ", ".join(dim_vals)
            )
        hs_rows = [r for r in proj.assets.hotspot_rows if r["bucket_start"][:16] not in skip_hotspot_minutes]
        if hs_rows:
            _insert_publication(sess, bids["assets_hotspots"], "assets_hotspots")
            hs_vals = [
                f"({_sql_lit(_SVC)}, {_sql_lit(datetime.fromisoformat(r['bucket_start']))}, "
                f"{_sql_lit(r['kind'])}, {_sql_lit(r['url'])}, {r['status']}, {_sql_lit(r['asset_type'])}, "
                f"{r['requests']}, {r['bytes']}, {float(r['ttl_sum'])}, {r['ttl_count']}, {r['semantic_version']}, "
                f"'{bids['assets_hotspots']}', 'visible')"
                for r in hs_rows
            ]
            sess.query(
                "INSERT INTO assets_minute_hotspots ("
                "service_id, bucket_start, kind, url, status, asset_type, requests, bytes, "
                "ttl_sum, ttl_count, semantic_version, batch_id, publication_state"
                ") VALUES " + ", ".join(hs_vals)
            )
    return bids


def _normalized_payload(resp: Any) -> dict[str, Any]:
    data = resp.model_dump()
    data.pop("telemetry", None)
    return data


def test_assets_rollup_flags_default_off_and_domain_wiring(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("HIGH_SCALE_ASSETS_ROLLUP_WRITE", raising=False)
    monkeypatch.delenv("HIGH_SCALE_ASSETS_ROLLUP_READ", raising=False)
    assert assets_rollup_write_enabled() is False
    assert assets_rollup_read_enabled() is False
    assert _domain_tables("assets_dims") == (ASSETS_DIMS_TABLE,)
    assert _domain_tables("assets_hotspots") == (ASSETS_HOTSPOTS_TABLE,)
    assert _PUBLICATION_PARENT_DOMAINS["assets_dims"] == "request"
    assert _PUBLICATION_PARENT_DOMAINS["assets_hotspots"] == "request"

    proj_off = build_request_projections(_sample_events())
    assert proj_off.assets.dimension_rows == ()
    assert proj_off.assets.hotspot_rows == ()

    monkeypatch.setenv("HIGH_SCALE_ASSETS_ROLLUP_WRITE", "1")
    monkeypatch.setenv("HIGH_SCALE_ASSETS_ROLLUP_READ", "1")
    assert assets_rollup_write_enabled() is True
    assert assets_rollup_read_enabled() is True
    proj_on = build_request_projections(_sample_events())
    assert len(proj_on.assets.dimension_rows) > 0
    assert len(proj_on.assets.hotspot_rows) > 0

    neg_proj = build_request_projections(
        (
            {
                "timestamp": "2026-12-20T10:01:00Z",
                "url": "/assets/neg.json",
                "cache": "MISS",
                "status": "200",
                "resp_bytes": "-50",
            },
        )
    )
    assert neg_proj.assets.dimension_rows[0]["bytes"] == 0
    assert neg_proj.assets.hotspot_rows[0]["bytes"] == 0

    empty_url_proj = build_request_projections(
        (
            {
                "timestamp": "2026-12-20T10:04:10Z",
                "url": "",
                "cache": "MISS",
                "status": "200",
                "resp_bytes": "500",
            },
            {
                "timestamp": "2026-12-20T10:05:10Z",
                "url": "",
                "cache": "MISS",
                "status": "200",
                "resp_bytes": "500",
            },
            {
                "timestamp": "2026-12-20T10:05:20Z",
                "url": "/assets/ok.js",
                "cache": "MISS",
                "status": "200",
                "resp_bytes": "100",
            },
        )
    )
    assert not any(r["bucket_start"].startswith("2026-12-20T10:04") for r in empty_url_proj.assets.hotspot_rows)
    assert all(r["url"] == "/assets/ok.js" for r in empty_url_proj.assets.hotspot_rows)
    assert len(empty_url_proj.assets.dimension_rows) == 2
    sentinel_rows = [
        r for r in empty_url_proj.assets.dimension_rows if r["bucket_start"].startswith("2026-12-20T10:04")
    ]
    assert sentinel_rows == [
        {
            "bucket_start": "2026-12-20T10:04:00+00:00",
            "asset_type": "",
            "cache_status": "",
            "content_encoding_norm": "",
            "is_compressed": 0,
            "is_compressible": 0,
            "requests": 0,
            "bytes": 0,
            "missing_ttl": 0,
            "missing_encoding": 0,
            "capture_v1": ALL_CAPTURED,
            "semantic_version": hs_service.ASSETS_ROLLUP_SEMANTIC_VERSION,
        }
    ]
    mixed_rows = [r for r in empty_url_proj.assets.dimension_rows if r["bucket_start"].startswith("2026-12-20T10:05")]
    assert len(mixed_rows) == 1
    assert mixed_rows[0]["asset_type"] == "JavaScript/CSS"
    assert mixed_rows[0]["requests"] == 1


def test_batch_coordinator_publishes_assets_only_when_write_flag_on(monkeypatch: pytest.MonkeyPatch) -> None:
    published: list[HighScaleBatch] = []

    class _FakePublisher:
        _manifests = InMemoryBatchManifestStore()

        def publish(self, batch: HighScaleBatch) -> None:
            published.append(batch)

    coordinator = HighScaleIngestController(
        control_plane=SimpleNamespace(),  # type: ignore[arg-type]
        archive=SimpleNamespace(),  # type: ignore[arg-type]
        serving=SimpleNamespace(),  # type: ignore[arg-type]
        worker_id="worker-1",
        aggregates=_FakePublisher(),
    )
    events = list(_sample_events())

    monkeypatch.delenv("HIGH_SCALE_ASSETS_ROLLUP_WRITE", raising=False)
    ok, err = coordinator._publish_aggregates_batch(_SVC, "request", "manifest-1", 1, events)
    assert ok and err is None
    assert "assets_dims" not in {b.domain for b in published}
    assert "assets_hotspots" not in {b.domain for b in published}

    published.clear()
    monkeypatch.setenv("HIGH_SCALE_ASSETS_ROLLUP_WRITE", "true")
    ok, err = coordinator._publish_aggregates_batch(_SVC, "request", "manifest-2", 1, events)
    assert ok and err is None
    domains = {b.domain for b in published}
    assert {"assets_dims", "assets_hotspots"} <= domains
    assert build_batch_id_from_manifest_id("manifest-2:assets_dims") in {b.batch_id for b in published}
    assert build_batch_id_from_manifest_id("manifest-2:assets_hotspots") in {b.batch_id for b in published}


def test_assets_memo_key_separates_flag_state(monkeypatch: pytest.MonkeyPatch) -> None:
    _clear_assets_memo()
    calls: list[str] = []

    def _handler(sql: str, _params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        calls.append(sql)
        if "assets:rollup_coverage" in sql:
            return [
                {
                    "dim_rows": 1,
                    "dim_legacy": 0,
                    "hs_legacy": 0,
                    "pending_hotspots": 0,
                    "uncovered_minutes": 0,
                }
            ]
        return []

    client = SimpleNamespace(execute=_handler, _http=SimpleNamespace(_transport=object()))
    svc = make_ch_test_service(client, _SVC, b"")
    req = AssetsRequest(filters={})

    monkeypatch.delenv("HIGH_SCALE_ASSETS_ROLLUP_READ", raising=False)
    hs_service.assets_aggregates(svc, req, "2026-12-20T10:00:00Z", "2026-12-20T10:05:00Z")
    assert any("assets:combined" in s for s in calls)
    calls.clear()

    monkeypatch.setenv("HIGH_SCALE_ASSETS_ROLLUP_READ", "true")
    hs_service.assets_aggregates(svc, req, "2026-12-20T10:00:00Z", "2026-12-20T10:05:00Z")
    cov_calls = [s for s in calls if "assets:rollup_coverage" in s]
    spec_calls = [s for s in calls if "assets:rollup_speculative" in s]
    combined_calls = [s for s in calls if "assets:rollup_combined" in s]
    assert len(cov_calls) == 1
    assert len(spec_calls) == 1
    assert len(combined_calls) == 0
    cov_sql = cov_calls[0]
    assert cov_sql.count(ASSETS_DIMS_TABLE) == 1
    assert cov_sql.count(ASSETS_HOTSPOTS_TABLE) == 1
    assert cov_sql.count("request_aggregates") == 1
    assert cov_sql.count("high_scale_batch_publications") == 4
    assert "hs_dirty_buckets" in cov_sql
    assert f"groupUniqArray({hs_service._ASSETS_MAX_UNCOVERED_MINUTES + 1})(" in cov_sql
    assert "kind = 'dim' AND out_requests > 0" in spec_calls[0]
    assert hs_service.visible_publication_fence_sql("assets_dims") in cov_sql
    assert hs_service.visible_publication_fence_sql("assets_hotspots") in cov_sql
    assert hs_service.visible_publication_fence_sql("request_aggregate") in cov_sql
    assert "bucket_start >= {full_start:DateTime64(3)} AND bucket_start < {full_end:DateTime64(3)}" in cov_sql


def test_assets_rollup_chdb_parity_edges_and_fallbacks(monkeypatch: pytest.MonkeyPatch) -> None:
    from backend import config as svcconfig

    chdb = pytest.importorskip("chdb")
    monkeypatch.setattr(svcconfig, "load_config", lambda _sid: {"service_id": _SVC})
    monkeypatch.setattr(
        svcconfig,
        "active_log_field_ids",
        lambda _cfg: ["url", "cache", "ttl", "resp_header_content_encoding", "resp_bytes", "status"],
    )
    sess = chdb.session.Session()
    _init_chdb_schema(sess)
    monkeypatch.setenv("HIGH_SCALE_ASSETS_ROLLUP_WRITE", "1")
    bids = _seed_chdb(sess, _sample_events())
    client = _ChdbRealClient(sess)
    svc = make_ch_test_service(client, _SVC, b"")

    for start, end, expect_rollup in (
        ("2026-12-20T10:01:00Z", "2026-12-20T10:03:00Z", True),
        ("2026-12-20T10:00:30Z", "2026-12-20T10:03:40Z", True),
        ("2026-12-20T10:00:10Z", "2026-12-20T10:00:50Z", False),
    ):
        _clear_assets_memo()
        monkeypatch.delenv("HIGH_SCALE_ASSETS_ROLLUP_READ", raising=False)
        client.calls.clear()
        raw_res = hs_service.assets_aggregates(svc, AssetsRequest(filters={}), start, end)
        assert any("assets:combined" in s for s in client.calls)

        _clear_assets_memo()
        monkeypatch.setenv("HIGH_SCALE_ASSETS_ROLLUP_READ", "1")
        client.calls.clear()
        rollup_res = hs_service.assets_aggregates(svc, AssetsRequest(filters={}), start, end)
        if expect_rollup:
            assert any("assets:rollup_speculative" in s or "assets:rollup_combined" in s for s in client.calls)
        else:
            assert not any("assets:rollup_combined" in s for s in client.calls)
        assert any("assets:combined" in s for s in client.calls) is (not expect_rollup)
        assert _normalized_payload(rollup_res) == _normalized_payload(raw_res)

    _clear_assets_memo()
    client.calls.clear()
    hs_service.assets_aggregates(
        svc,
        AssetsRequest(filters={"country": {"mode": "include", "values": ["US"]}}),
        "2026-12-20T10:01:00Z",
        "2026-12-20T10:03:00Z",
    )
    assert any("assets:combined" in s for s in client.calls)
    assert not any("assets:rollup_combined" in s for s in client.calls)

    _clear_assets_memo()
    client.calls.clear()
    empty_res = hs_service.assets_aggregates(
        svc, AssetsRequest(filters={}), "2026-12-20T12:00:00Z", "2026-12-20T12:05:00Z"
    )
    assert empty_res.asset_type_breakdown == []
    assert empty_res.large_uncompressed_assets == []
    assert empty_res.low_ttl_assets == []
    assert not any("assets:combined" in s for s in client.calls)
    assert not any("assets:rollup_combined" in s for s in client.calls)

    # Bounded uncovered minute in request_aggregates stays on rollup with raw-leg gap fill.
    sess.query(
        "INSERT INTO request_aggregates ("
        "service_id, bucket_start, dimension, value, request_count, batch_id, publication_state"
        f") VALUES ('{_SVC}', toDateTime('2026-12-20 10:09:00', 'UTC'), "
        f"'status', '200', 1, '{bids['request_aggregate']}', 'visible')"
    )
    _clear_assets_memo()
    monkeypatch.delenv("HIGH_SCALE_ASSETS_ROLLUP_READ", raising=False)
    raw_gap = hs_service.assets_aggregates(
        svc, AssetsRequest(filters={}), "2026-12-20T10:01:00Z", "2026-12-20T10:10:00Z"
    )
    _clear_assets_memo()
    monkeypatch.setenv("HIGH_SCALE_ASSETS_ROLLUP_READ", "1")
    client.calls.clear()
    rollup_gap = hs_service.assets_aggregates(
        svc, AssetsRequest(filters={}), "2026-12-20T10:01:00Z", "2026-12-20T10:10:00Z"
    )
    assert any("assets:rollup_combined" in s for s in client.calls)
    assert not any("assets:combined" in s for s in client.calls)
    assert _normalized_payload(rollup_gap) == _normalized_payload(raw_gap)

    # Legacy semantic_version row in assets_minute_dims excludes that slice instead of full fallback (50% <= 50%).
    legacy_bid = str(uuid4())
    _insert_publication(sess, legacy_bid, "assets_dims")
    sess.query(
        "INSERT INTO assets_minute_dims ("
        "service_id, bucket_start, asset_type, cache_status, content_encoding_norm, "
        "is_compressed, is_compressible, requests, bytes, missing_ttl, missing_encoding, "
        "capture_v1, semantic_version, batch_id, publication_state"
        f") VALUES ('{_SVC}', toDateTime('2026-12-20 10:01:00', 'UTC'), "
        f"'API/Dynamic', 'MISS', 'uncompressed', 0, 0, 1, 100, 0, 0, 0, 0, '{legacy_bid}', 'visible')"
    )
    _clear_assets_memo()
    monkeypatch.delenv("HIGH_SCALE_ASSETS_ROLLUP_READ", raising=False)
    raw_legacy_dim = hs_service.assets_aggregates(
        svc, AssetsRequest(filters={}), "2026-12-20T10:01:00Z", "2026-12-20T10:03:00Z"
    )
    _clear_assets_memo()
    monkeypatch.setenv("HIGH_SCALE_ASSETS_ROLLUP_READ", "1")
    client.calls.clear()
    rollup_legacy_dim = hs_service.assets_aggregates(
        svc, AssetsRequest(filters={}), "2026-12-20T10:01:00Z", "2026-12-20T10:03:00Z"
    )
    assert any("assets:rollup_combined" in s for s in client.calls)
    assert not any("assets:combined" in s for s in client.calls)
    assert _normalized_payload(rollup_legacy_dim) == _normalized_payload(raw_legacy_dim)

    # Pending assets_hotspots batches outside the query window (or with no rows in window) stay on rollup.
    for tbl in (
        "high_scale_batch_publications",
        "request_facts",
        "request_aggregates",
        "assets_minute_dims",
        "assets_minute_hotspots",
    ):
        sess.query(f"TRUNCATE TABLE {tbl}")
    _seed_chdb(sess, _sample_events())
    unrelated_hs_bid = str(uuid4())
    sess.query(
        f"INSERT INTO high_scale_batch_publications VALUES ('{unrelated_hs_bid}', '{_SVC}', 'assets_hotspots', "
        "'1', 'dg', 1, 0, 0, 'pending', 1, now())"
    )
    sess.query(
        "INSERT INTO assets_minute_hotspots ("
        "service_id, bucket_start, kind, url, status, asset_type, requests, bytes, "
        "ttl_sum, ttl_count, semantic_version, batch_id, publication_state"
        f") VALUES ('{_SVC}', toDateTime('2026-12-20 10:09:00', 'UTC'), "
        f"'large', '/outside.js', 200, 'JavaScript/CSS', 1, 20000, 0.0, 0, 1, '{unrelated_hs_bid}', 'visible')"
    )
    _clear_assets_memo()
    client.calls.clear()
    hs_service.assets_aggregates(svc, AssetsRequest(filters={}), "2026-12-20T10:01:00Z", "2026-12-20T10:03:00Z")
    assert any("assets:rollup_speculative" in s for s in client.calls)
    assert not any("assets:rollup_combined" in s for s in client.calls)
    assert not any("assets:combined" in s for s in client.calls)

    # Recent pending assets_hotspots batch with rows in the query window excludes only that minute via raw gap fill.
    in_window_hs_bid = str(uuid4())
    sess.query(
        f"INSERT INTO high_scale_batch_publications VALUES ('{in_window_hs_bid}', '{_SVC}', 'assets_hotspots', "
        "'1', 'dg', 1, 0, 0, 'pending', 1, now())"
    )
    sess.query(
        "INSERT INTO assets_minute_hotspots ("
        "service_id, bucket_start, kind, url, status, asset_type, requests, bytes, "
        "ttl_sum, ttl_count, semantic_version, batch_id, publication_state"
        f") VALUES ('{_SVC}', toDateTime('2026-12-20 10:01:00', 'UTC'), "
        f"'large', '/inflight.js', 200, 'JavaScript/CSS', 1, 20000, 0.0, 0, 1, '{in_window_hs_bid}', 'visible')"
    )
    _clear_assets_memo()
    monkeypatch.delenv("HIGH_SCALE_ASSETS_ROLLUP_READ", raising=False)
    raw_pending = hs_service.assets_aggregates(
        svc, AssetsRequest(filters={}), "2026-12-20T10:01:00Z", "2026-12-20T10:03:00Z"
    )
    _clear_assets_memo()
    monkeypatch.setenv("HIGH_SCALE_ASSETS_ROLLUP_READ", "1")
    client.calls.clear()
    rollup_pending = hs_service.assets_aggregates(
        svc, AssetsRequest(filters={}), "2026-12-20T10:01:00Z", "2026-12-20T10:03:00Z"
    )
    assert any("assets:rollup_combined" in s for s in client.calls)
    assert not any("assets:combined" in s for s in client.calls)
    assert _normalized_payload(rollup_pending) == _normalized_payload(raw_pending)
    assert "/inflight.js" not in {row.url for row in rollup_pending.large_uncompressed_assets}

    # Stale abandoned pending assets_hotspots batch in window ages out without exposing its rows.
    sess.query("TRUNCATE TABLE high_scale_batch_publications")
    for tbl in ("request_facts", "request_aggregates", "assets_minute_dims", "assets_minute_hotspots"):
        sess.query(f"TRUNCATE TABLE {tbl}")
    _seed_chdb(sess, _sample_events())
    stale_hs_bid = str(uuid4())
    sess.query(
        f"INSERT INTO high_scale_batch_publications VALUES ('{stale_hs_bid}', '{_SVC}', 'assets_hotspots', "
        "'1', 'dg', 1, 0, 0, 'pending', 1, now() - INTERVAL 600 SECOND)"
    )
    sess.query(
        "INSERT INTO assets_minute_hotspots ("
        "service_id, bucket_start, kind, url, status, asset_type, requests, bytes, "
        "ttl_sum, ttl_count, semantic_version, batch_id, publication_state"
        f") VALUES ('{_SVC}', toDateTime('2026-12-20 10:01:00', 'UTC'), "
        f"'large', '/abandoned.js', 200, 'JavaScript/CSS', 1, 20000, 0.0, 0, 1, '{stale_hs_bid}', 'visible')"
    )
    _clear_assets_memo()
    monkeypatch.delenv("HIGH_SCALE_ASSETS_ROLLUP_READ", raising=False)
    raw_stale = hs_service.assets_aggregates(
        svc, AssetsRequest(filters={}), "2026-12-20T10:01:00Z", "2026-12-20T10:03:00Z"
    )
    _clear_assets_memo()
    monkeypatch.setenv("HIGH_SCALE_ASSETS_ROLLUP_READ", "1")
    client.calls.clear()
    rollup_stale = hs_service.assets_aggregates(
        svc, AssetsRequest(filters={}), "2026-12-20T10:01:00Z", "2026-12-20T10:03:00Z"
    )
    assert any("assets:rollup_speculative" in s for s in client.calls)
    assert not any("assets:rollup_combined" in s for s in client.calls)
    assert _normalized_payload(rollup_stale) == _normalized_payload(raw_stale)

    # Empty-URL-only minute stays on rollup with exact parity (no sentinel leak).
    empty_url_events = (
        *_sample_events(),
        {
            "timestamp": "2026-12-20T10:04:15Z",
            "url": "",
            "cache": "MISS",
            "status": "200",
            "resp_bytes": "5000",
            "resp_header_content_encoding": "",
            "ttl": "10",
            "pop": "SFO",
            "country": "US",
        },
    )
    sess.query("TRUNCATE TABLE high_scale_batch_publications")
    for tbl in ("request_facts", "request_aggregates", "assets_minute_dims", "assets_minute_hotspots"):
        sess.query(f"TRUNCATE TABLE {tbl}")
    _seed_chdb(sess, empty_url_events)
    for s_ts, e_ts in (
        ("2026-12-20T10:01:00Z", "2026-12-20T10:05:00Z"),
        ("2026-12-20T10:04:00Z", "2026-12-20T10:05:00Z"),
    ):
        _clear_assets_memo()
        monkeypatch.delenv("HIGH_SCALE_ASSETS_ROLLUP_READ", raising=False)
        raw_eu = hs_service.assets_aggregates(svc, AssetsRequest(filters={}), s_ts, e_ts)
        _clear_assets_memo()
        monkeypatch.setenv("HIGH_SCALE_ASSETS_ROLLUP_READ", "1")
        client.calls.clear()
        rollup_eu = hs_service.assets_aggregates(svc, AssetsRequest(filters={}), s_ts, e_ts)
        assert any("assets:rollup_speculative" in s for s in client.calls)
        assert not any("assets:rollup_combined" in s for s in client.calls)
        assert not any("assets:combined" in s for s in client.calls)
        assert _normalized_payload(rollup_eu) == _normalized_payload(raw_eu)

    # Legacy semantic_version row in assets_minute_hotspots excludes that slice instead of full fallback (50% <= 50%).
    sess.query("TRUNCATE TABLE high_scale_batch_publications")
    for tbl in ("request_facts", "request_aggregates", "assets_minute_dims", "assets_minute_hotspots"):
        sess.query(f"TRUNCATE TABLE {tbl}")
    _seed_chdb(sess, _sample_events())
    legacy_hs_bid = str(uuid4())
    _insert_publication(sess, legacy_hs_bid, "assets_hotspots")
    sess.query(
        "INSERT INTO assets_minute_hotspots ("
        "service_id, bucket_start, kind, url, status, asset_type, requests, bytes, "
        "ttl_sum, ttl_count, semantic_version, batch_id, publication_state"
        f") VALUES ('{_SVC}', toDateTime('2026-12-20 10:01:00', 'UTC'), "
        f"'large', '/old.js', 200, 'JavaScript/CSS', 1, 20000, 0.0, 0, 0, '{legacy_hs_bid}', 'visible')"
    )
    _clear_assets_memo()
    monkeypatch.delenv("HIGH_SCALE_ASSETS_ROLLUP_READ", raising=False)
    raw_legacy_hs = hs_service.assets_aggregates(
        svc, AssetsRequest(filters={}), "2026-12-20T10:01:00Z", "2026-12-20T10:03:00Z"
    )
    _clear_assets_memo()
    monkeypatch.setenv("HIGH_SCALE_ASSETS_ROLLUP_READ", "1")
    client.calls.clear()
    rollup_legacy_hs = hs_service.assets_aggregates(
        svc, AssetsRequest(filters={}), "2026-12-20T10:01:00Z", "2026-12-20T10:03:00Z"
    )
    assert any("assets:rollup_combined" in s for s in client.calls)
    assert not any("assets:combined" in s for s in client.calls)
    assert _normalized_payload(rollup_legacy_hs) == _normalized_payload(raw_legacy_hs)
    assert all(row.url != "/old.js" for row in rollup_legacy_hs.large_uncompressed_assets)


def test_assets_rollup_partial_uncovered_chdb_parity(monkeypatch: pytest.MonkeyPatch) -> None:
    from backend import config as svcconfig

    chdb = pytest.importorskip("chdb")
    monkeypatch.setattr(svcconfig, "load_config", lambda _sid: {"service_id": _SVC})
    monkeypatch.setattr(
        svcconfig,
        "active_log_field_ids",
        lambda _cfg: ["url", "cache", "ttl", "resp_header_content_encoding", "resp_bytes", "status"],
    )
    events = (
        *_sample_events(),
        {
            "timestamp": "2026-12-20T10:04:15Z",
            "url": "/assets/gap-four.js",
            "cache": "MISS",
            "status": "200",
            "resp_bytes": "22000",
            "resp_header_content_encoding": "",
            "ttl": "90",
            "pop": "SFO",
            "country": "US",
        },
        {
            "timestamp": "2026-12-20T10:05:25Z",
            "url": "/assets/gap-five.css",
            "cache": "MISS",
            "status": "200",
            "resp_bytes": "18000",
            "resp_header_content_encoding": "",
            "ttl": "45",
            "pop": "LAX",
            "country": "US",
        },
        {
            "timestamp": "2026-12-20T10:06:10Z",
            "url": "/assets/edge-six.js",
            "cache": "MISS",
            "status": "200",
            "resp_bytes": "14000",
            "resp_header_content_encoding": "",
            "ttl": "120",
            "pop": "SFO",
            "country": "US",
        },
        {
            "timestamp": "2026-12-20T10:08:15Z",
            "url": "/assets/tail-eight.js",
            "cache": "MISS",
            "status": "200",
            "resp_bytes": "15000",
            "resp_header_content_encoding": "",
            "ttl": "120",
            "pop": "SFO",
            "country": "US",
        },
    )
    sess = chdb.session.Session()
    _init_chdb_schema(sess)
    monkeypatch.setenv("HIGH_SCALE_ASSETS_ROLLUP_WRITE", "1")
    # Omit assets_minute_dims for 10:02 (keeping assets_minute_hotspots intact) and 10:04-10:05 (both tables).
    _seed_chdb(
        sess,
        events,
        skip_dim_minutes=frozenset({"2026-12-20T10:02", "2026-12-20T10:04", "2026-12-20T10:05"}),
        skip_hotspot_minutes=frozenset({"2026-12-20T10:04", "2026-12-20T10:05"}),
    )
    client = _ChdbRealClient(sess)
    svc = make_ch_test_service(client, _SVC, b"")

    for start, end in (
        ("2026-12-20T10:01:00Z", "2026-12-20T10:09:00Z"),
        ("2026-12-20T10:00:30Z", "2026-12-20T10:09:30Z"),
    ):
        _clear_assets_memo()
        monkeypatch.delenv("HIGH_SCALE_ASSETS_ROLLUP_READ", raising=False)
        client.calls.clear()
        raw_res = hs_service.assets_aggregates(svc, AssetsRequest(filters={}), start, end)
        assert any("assets:combined" in s for s in client.calls)

        _clear_assets_memo()
        monkeypatch.setenv("HIGH_SCALE_ASSETS_ROLLUP_READ", "1")
        client.calls.clear()
        rollup_res = hs_service.assets_aggregates(svc, AssetsRequest(filters={}), start, end)
        combined_sql = next(s for s in client.calls if "assets:rollup_combined" in s)
        assert not any("assets:combined" in s for s in client.calls)
        assert "Array(" not in combined_sql
        assert "AND NOT (" in combined_sql
        assert "toDateTime('2026-12-20 10:02:00', 'UTC')" in combined_sql
        assert "toDateTime('2026-12-20 10:04:00', 'UTC')" in combined_sql
        assert "toDateTime('2026-12-20 10:06:00', 'UTC')" in combined_sql
        assert "10:05:00" not in combined_sql
        assert "toDateTime64('2026-12-20 10:02:00.000', 3, 'UTC')" in combined_sql
        assert "toDateTime64('2026-12-20 10:04:00.000', 3, 'UTC')" in combined_sql
        assert "toDateTime64('2026-12-20 10:06:00.000', 3, 'UTC')" in combined_sql
        assert _normalized_payload(rollup_res) == _normalized_payload(raw_res)

    # Window with >50% uncovered minutes (3/5 = 60%) falls back to assets:combined with exact parity.
    _clear_assets_memo()
    monkeypatch.delenv("HIGH_SCALE_ASSETS_ROLLUP_READ", raising=False)
    raw_over = hs_service.assets_aggregates(
        svc, AssetsRequest(filters={}), "2026-12-20T10:01:00Z", "2026-12-20T10:06:00Z"
    )
    _clear_assets_memo()
    monkeypatch.setenv("HIGH_SCALE_ASSETS_ROLLUP_READ", "1")
    client.calls.clear()
    fallback_over = hs_service.assets_aggregates(
        svc, AssetsRequest(filters={}), "2026-12-20T10:01:00Z", "2026-12-20T10:06:00Z"
    )
    assert any("assets:combined" in s for s in client.calls)
    assert not any("assets:rollup_combined" in s for s in client.calls)
    assert _normalized_payload(fallback_over) == _normalized_payload(raw_over)

    # All-uncovered subwindow (dim_rows == 0, uncovered_minutes > 0) falls back cleanly.
    _clear_assets_memo()
    monkeypatch.delenv("HIGH_SCALE_ASSETS_ROLLUP_READ", raising=False)
    raw_empty_dims = hs_service.assets_aggregates(
        svc, AssetsRequest(filters={}), "2026-12-20T10:04:00Z", "2026-12-20T10:06:00Z"
    )
    _clear_assets_memo()
    monkeypatch.setenv("HIGH_SCALE_ASSETS_ROLLUP_READ", "1")
    client.calls.clear()
    fallback_empty_dims = hs_service.assets_aggregates(
        svc, AssetsRequest(filters={}), "2026-12-20T10:04:00Z", "2026-12-20T10:06:00Z"
    )
    assert any("assets:combined" in s for s in client.calls)
    assert not any("assets:rollup_combined" in s for s in client.calls)
    assert _normalized_payload(fallback_empty_dims) == _normalized_payload(raw_empty_dims)


def test_assets_rollup_uncovered_cap_and_fail_closed(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("HIGH_SCALE_ASSETS_ROLLUP_READ", "1")
    start_dt = datetime.fromisoformat("2026-12-20T10:00:00+00:00")
    end_dt = datetime.fromisoformat("2026-12-20T14:00:00+00:00")
    cap = hs_service._ASSETS_MAX_UNCOVERED_MINUTES
    cap_buckets = [(start_dt + timedelta(minutes=i)).strftime("%Y-%m-%dT%H:%M:%SZ") for i in range(cap)]

    def _run_cov(cov_row: dict[str, Any]) -> tuple[Any, list[str]]:
        calls: list[str] = []

        def _handler(sql: str, _params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            calls.append(sql)
            if "assets:rollup_coverage" in sql:
                return [cov_row]
            return []

        client = SimpleNamespace(execute=_handler, _http=SimpleNamespace(_transport=object()))
        svc = make_ch_test_service(client, _SVC, b"")
        return hs_service._assets_rollup_rows(svc, start_dt, end_dt), calls

    ok_res, ok_calls = _run_cov(
        {
            "dim_rows": 10,
            "dim_legacy": 0,
            "hs_legacy": 0,
            "pending_hotspots": 0,
            "uncovered_minutes": cap,
            "uncovered_buckets": cap_buckets,
        }
    )
    assert ok_res == ([], [])
    assert any("assets:rollup_combined" in s for s in ok_calls)
    assert f"groupArrayIf({cap + 1})(" in ok_calls[0]

    for bad_cov in (
        {
            "dim_rows": 10,
            "dim_legacy": 0,
            "hs_legacy": 0,
            "pending_hotspots": 0,
            "uncovered_minutes": cap + 1,
            "uncovered_buckets": cap_buckets,
        },
        {
            "dim_rows": 0,
            "dim_legacy": 0,
            "hs_legacy": 0,
            "pending_hotspots": 0,
            "uncovered_minutes": 1,
            "uncovered_buckets": cap_buckets[:1],
        },
        {
            "dim_rows": 10,
            "dim_legacy": 1,
            "hs_legacy": 0,
            "pending_hotspots": 0,
            "uncovered_minutes": 1,
            "uncovered_buckets": cap_buckets[:1],
        },
        {
            "dim_rows": 10,
            "dim_legacy": 0,
            "hs_legacy": 1,
            "pending_hotspots": 0,
            "uncovered_minutes": 1,
            "uncovered_buckets": cap_buckets[:1],
        },
        {
            "dim_rows": 10,
            "dim_legacy": 0,
            "hs_legacy": 0,
            "pending_hotspots": 1,
            "uncovered_minutes": 1,
            "uncovered_buckets": cap_buckets[:1],
        },
        {
            "dim_rows": 10,
            "dim_legacy": 0,
            "hs_legacy": 0,
            "pending_hotspots": 0,
            "uncovered_minutes": 1,
            "uncovered_buckets": [],
        },
        {
            "dim_rows": 10,
            "dim_legacy": 0,
            "hs_legacy": 0,
            "pending_hotspots": 0,
            "uncovered_minutes": 1,
            "uncovered_buckets": ["not-a-timestamp"],
        },
        {
            "dim_rows": 10,
            "dim_legacy": 0,
            "hs_legacy": 0,
            "pending_hotspots": 0,
            "uncovered_minutes": 1,
            "uncovered_buckets": ["2026-12-20T10:01:30Z"],
        },
        {
            "dim_rows": 10,
            "dim_legacy": 0,
            "hs_legacy": 0,
            "pending_hotspots": 0,
            "uncovered_minutes": 1,
            "uncovered_buckets": ["2026-12-20T09:59:00Z"],
        },
        {
            "dim_rows": 10,
            "dim_legacy": 0,
            "hs_legacy": 0,
            "pending_hotspots": 0,
            "uncovered_minutes": 2,
            "uncovered_buckets": [cap_buckets[0], cap_buckets[0]],
        },
    ):
        res, calls = _run_cov(bad_cov)
        assert res is None
        assert not any("assets:rollup_combined" in s for s in calls)


def test_assets_rollup_excludes_pending_hotspot_buckets_instead_of_full_fallback(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("HIGH_SCALE_ASSETS_ROLLUP_READ", "1")
    start_dt = datetime(2026, 12, 20, 10, 0, tzinfo=UTC)
    end_dt = datetime(2026, 12, 20, 11, 0, tzinfo=UTC)
    pending_min = "2026-12-20T10:15:00Z"
    uncovered_min = "2026-12-20T10:16:00Z"

    def _run_cov(cov_row: dict[str, Any]) -> tuple[Any, list[str]]:
        calls: list[str] = []

        def _handler(sql: str, _params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            calls.append(sql)
            if "assets:rollup_coverage" in sql:
                return [cov_row]
            return []

        client = SimpleNamespace(execute=_handler, _http=SimpleNamespace(_transport=object()))
        svc = make_ch_test_service(client, _SVC, b"")
        return hs_service._assets_rollup_rows(svc, start_dt, end_dt), calls

    ok_res, ok_calls = _run_cov(
        {
            "dim_rows": 10,
            "dim_legacy": 0,
            "hs_legacy": 0,
            "uncovered_minutes": 1,
            "uncovered_buckets": [uncovered_min],
            "pending_hotspot_buckets": [pending_min],
        }
    )
    assert ok_res == ([], [])
    cov_sql = next(s for s in ok_calls if "assets:rollup_coverage" in s)
    assert "PREWHERE updated_at >= now() - INTERVAL 300 SECOND" in cov_sql
    assert "hs_dirty_buckets" in cov_sql
    assert cov_sql.count(ASSETS_HOTSPOTS_TABLE) == 1
    combined = next(s for s in ok_calls if "assets:rollup_combined" in s)
    assert "2026-12-20 10:15:00" in combined
    assert "2026-12-20 10:17:00" in combined

    cap = hs_service._ASSETS_MAX_UNCOVERED_MINUTES
    cap_buckets = [(start_dt + timedelta(minutes=i)).strftime("%Y-%m-%dT%H:%M:%SZ") for i in range(cap + 1)]
    too_many_res, too_many_calls = _run_cov(
        {
            "dim_rows": 10,
            "dim_legacy": 0,
            "hs_legacy": 0,
            "uncovered_minutes": 1,
            "uncovered_buckets": [cap_buckets[0]],
            "pending_hotspot_buckets": cap_buckets[1:],
        }
    )
    assert too_many_res is None
    assert not any("assets:rollup_combined" in s for s in too_many_calls)


def test_assets_rollup_large_gap_single_legacy_and_mixed_chdb_parity(monkeypatch: pytest.MonkeyPatch) -> None:
    from backend import config as svcconfig

    chdb = pytest.importorskip("chdb")
    monkeypatch.setattr(svcconfig, "load_config", lambda _sid: {"service_id": _SVC})
    monkeypatch.setattr(
        svcconfig,
        "active_log_field_ids",
        lambda _cfg: ["url", "cache", "ttl", "resp_header_content_encoding", "resp_bytes", "status"],
    )

    def _insert_fact(
        sess: Any, bid: str, ts: datetime, url: str, resp_bytes: int, ttl: int = 120, enc: str = ""
    ) -> None:
        ts_str = ts.strftime("%Y-%m-%d %H:%M:%S.000")
        cf = (
            f"map('status', '200', 'cache', 'MISS', 'resp_bytes', '{resp_bytes}', 'ttl', '{ttl}', "
            f"'resp_header_content_encoding', '{enc}', '_fla_encoding_captured_v1', '1')"
        )
        sess.query(
            "INSERT INTO request_facts ("
            "service_id, event_id, event_timestamp, ingest_timestamp, source_object_key, source_object_version, "
            "line_ordinal, transform_version, country, client_ip, url, custom_fields, cmcd, capture_v1, batch_id, "
            "publication_state, _cf_cache, _cf_status, _cf_resp_bytes, _cf_ttl, _cf_resp_header_content_encoding, "
            "_cf__fla_encoding_captured_v1"
            f") VALUES ('{_SVC}', '{uuid4()}', toDateTime64('{ts_str}', 3, 'UTC'), "
            f"toDateTime64('{ts_str}', 3, 'UTC'), 'obj', 'v1', 0, 'v1', 'US', '198.51.100.1', '{url}', "
            f"{cf}, map(), {ALL_CAPTURED}, '{bid}', 'visible', 'MISS', '200', '{resp_bytes}', '{ttl}', '{enc}', '1')"
        )

    def _reset_and_init() -> tuple[Any, _ChdbRealClient, Any]:
        sess = chdb.session.Session()
        _init_chdb_schema(sess)
        client = _ChdbRealClient(sess)
        svc = make_ch_test_service(client, _SVC, b"")
        return sess, client, svc

    def _assert_rollup_matches_raw(
        svc: Any, client: _ChdbRealClient, start_iso: str, end_iso: str, *, expect_rollup: bool
    ) -> tuple[Any, list[str]]:
        _clear_assets_memo()
        monkeypatch.delenv("HIGH_SCALE_ASSETS_ROLLUP_READ", raising=False)
        raw_res = hs_service.assets_aggregates(svc, AssetsRequest(filters={}), start_iso, end_iso)
        _clear_assets_memo()
        monkeypatch.setenv("HIGH_SCALE_ASSETS_ROLLUP_READ", "1")
        client.calls.clear()
        rollup_res = hs_service.assets_aggregates(svc, AssetsRequest(filters={}), start_iso, end_iso)
        if expect_rollup:
            assert any("assets:rollup_speculative" in s or "assets:rollup_combined" in s for s in client.calls)
        else:
            assert not any("assets:rollup_combined" in s for s in client.calls)
        assert any("assets:combined" in s for s in client.calls) is (not expect_rollup)
        assert _normalized_payload(rollup_res) == _normalized_payload(raw_res)
        return rollup_res, list(client.calls)

    # Anchor relative to UTC today so rows stay inside the tables' 30-day TTL on any date.
    start_30d = datetime.now(UTC).replace(hour=0, minute=0, second=0, microsecond=0) - timedelta(days=29)
    end_30d = start_30d + timedelta(days=30)
    base_24h = start_30d + timedelta(days=20)
    end_24h = base_24h + timedelta(days=1)

    # 1. >120-minute contiguous gap (150 minutes) in 24h overflows minutes -> uses hour buckets -> 1 span.
    sess, client, svc = _reset_and_init()
    req_bid, agg_bid, dim_bid, hs_bid = (str(uuid4()) for _ in range(4))
    for bid, dom in (
        (req_bid, "request"),
        (agg_bid, "request_aggregate"),
        (dim_bid, "assets_dims"),
        (hs_bid, "assets_hotspots"),
    ):
        _insert_publication(sess, bid, dom)
    d_cov_24h = base_24h + timedelta(hours=1)
    _insert_fact(sess, req_bid, d_cov_24h + timedelta(seconds=10), "/covered.js", 15000)
    _insert_fact(sess, req_bid, base_24h + timedelta(hours=2, minutes=10, seconds=10), "/gap-150.js", 25000)
    sess.query(
        "INSERT INTO assets_minute_dims (service_id, bucket_start, asset_type, cache_status, "
        "content_encoding_norm, is_compressed, is_compressible, requests, bytes, missing_ttl, "
        "missing_encoding, capture_v1, semantic_version, batch_id, publication_state) VALUES "
        f"('{_SVC}', toDateTime('{d_cov_24h:%Y-%m-%d %H:%M:%S}', 'UTC'), 'JavaScript/CSS', 'MISS', 'uncompressed', "
        f"0, 1, 1, 15000, 0, 0, {ALL_CAPTURED}, 1, '{dim_bid}', 'visible')"
    )
    sess.query(
        "INSERT INTO assets_minute_hotspots (service_id, bucket_start, kind, url, status, asset_type, "
        "requests, bytes, ttl_sum, ttl_count, semantic_version, batch_id, publication_state) VALUES "
        f"('{_SVC}', toDateTime('{d_cov_24h:%Y-%m-%d %H:%M:%S}', 'UTC'), 'large', '/covered.js', 200, "
        f"'JavaScript/CSS', 1, 15000, 0.0, 0, 1, '{hs_bid}', 'visible'), "
        f"('{_SVC}', toDateTime('{d_cov_24h:%Y-%m-%d %H:%M:%S}', 'UTC'), 'low_ttl', '/covered.js', 200, "
        f"'JavaScript/CSS', 1, 0, 120.0, 1, 1, '{hs_bid}', 'visible')"
    )
    agg_vals = ", ".join(
        f"('{_SVC}', toDateTime('{(base_24h + timedelta(hours=2, minutes=m)):%Y-%m-%d %H:%M:%S}', 'UTC'), "
        f"'status', '200', 1, '{agg_bid}', 'visible')"
        for m in range(150)
    )
    sess.query(
        "INSERT INTO request_aggregates (service_id, bucket_start, dimension, value, request_count, batch_id, publication_state) VALUES "
        + agg_vals
    )
    _, calls_150 = _assert_rollup_matches_raw(
        svc, client, base_24h.strftime("%Y-%m-%dT%H:%M:%SZ"), end_24h.strftime("%Y-%m-%dT%H:%M:%SZ"), expect_rollup=True
    )
    comb_150 = next(s for s in calls_150 if "assets:rollup_combined" in s)
    assert f"toDateTime('{(base_24h + timedelta(hours=2)):%Y-%m-%d %H:%M:%S}', 'UTC')" in comb_150
    assert f"toDateTime('{(base_24h + timedelta(hours=5)):%Y-%m-%d %H:%M:%S}', 'UTC')" in comb_150

    # 2. Single legacy dim row + single legacy hotspot row in 30d stays on rollup with fused hotspot scan.
    sess, client, svc = _reset_and_init()
    req_bid, agg_bid, dim_bid, hs_bid, leg_d_bid, leg_h_bid = (str(uuid4()) for _ in range(6))
    for bid, dom in (
        (req_bid, "request"),
        (agg_bid, "request_aggregate"),
        (dim_bid, "assets_dims"),
        (hs_bid, "assets_hotspots"),
        (leg_d_bid, "assets_dims"),
        (leg_h_bid, "assets_hotspots"),
    ):
        _insert_publication(sess, bid, dom)
    d_ok = start_30d + timedelta(days=1, minutes=5)
    d_leg_dim = start_30d + timedelta(days=5, minutes=10)
    d_leg_hs = start_30d + timedelta(days=12, minutes=15)
    _insert_fact(sess, req_bid, d_ok, "/ok.js", 12000)
    _insert_fact(sess, req_bid, d_leg_dim, "/leg-dim.js", 16000)
    _insert_fact(sess, req_bid, d_leg_hs, "/leg-hs.js", 18000)
    sess.query(
        "INSERT INTO assets_minute_dims (service_id, bucket_start, asset_type, cache_status, "
        "content_encoding_norm, is_compressed, is_compressible, requests, bytes, missing_ttl, "
        "missing_encoding, capture_v1, semantic_version, batch_id, publication_state) VALUES "
        f"('{_SVC}', toDateTime('{d_ok:%Y-%m-%d %H:%M:%S}', 'UTC'), 'JavaScript/CSS', 'MISS', 'uncompressed', "
        f"0, 1, 1, 12000, 0, 0, {ALL_CAPTURED}, 1, '{dim_bid}', 'visible'), "
        f"('{_SVC}', toDateTime('{d_leg_dim:%Y-%m-%d %H:%M:%S}', 'UTC'), 'API/Dynamic', 'MISS', 'uncompressed', "
        f"0, 0, 9, 99999, 0, 0, 0, 0, '{leg_d_bid}', 'visible')"
    )
    sess.query(
        "INSERT INTO assets_minute_hotspots (service_id, bucket_start, kind, url, status, asset_type, "
        "requests, bytes, ttl_sum, ttl_count, semantic_version, batch_id, publication_state) VALUES "
        f"('{_SVC}', toDateTime('{d_ok:%Y-%m-%d %H:%M:%S}', 'UTC'), 'large', '/ok.js', 200, "
        f"'JavaScript/CSS', 1, 12000, 0.0, 0, 1, '{hs_bid}', 'visible'), "
        f"('{_SVC}', toDateTime('{d_ok:%Y-%m-%d %H:%M:%S}', 'UTC'), 'low_ttl', '/ok.js', 200, "
        f"'JavaScript/CSS', 1, 0, 120.0, 1, 1, '{hs_bid}', 'visible'), "
        f"('{_SVC}', toDateTime('{d_leg_hs:%Y-%m-%d %H:%M:%S}', 'UTC'), 'large', '/old.js', 200, "
        f"'JavaScript/CSS', 5, 50000, 0.0, 0, 0, '{leg_h_bid}', 'visible')"
    )
    start_30d_iso = start_30d.strftime("%Y-%m-%dT%H:%M:%SZ")
    end_30d_iso = end_30d.strftime("%Y-%m-%dT%H:%M:%SZ")
    res_30d, calls_30d = _assert_rollup_matches_raw(svc, client, start_30d_iso, end_30d_iso, expect_rollup=True)
    cov_30d = next(s for s in calls_30d if "assets:rollup_coverage" in s)
    assert cov_30d.count(ASSETS_HOTSPOTS_TABLE) == 1
    assert all(r.url != "/old.js" for r in res_30d.large_uncompressed_assets)

    # 3. >120 distinct dirty hours across 10 days in 30d overflows hour list -> uses day buckets (10/30 <= 50%).
    agg_125_vals = ", ".join(
        f"('{_SVC}', toDateTime('{(start_30d + timedelta(days=h // 13, hours=h % 13)):%Y-%m-%d %H:%M:%S}', 'UTC'), "
        f"'status', '200', 1, '{agg_bid}', 'visible')"
        for h in range(125)
    )
    sess.query(
        "INSERT INTO request_aggregates (service_id, bucket_start, dimension, value, request_count, batch_id, publication_state) VALUES "
        + agg_125_vals
    )
    _assert_rollup_matches_raw(svc, client, start_30d_iso, end_30d_iso, expect_rollup=True)

    # 4. Mixed rollup + raw: uncovered + legacy dim + legacy hotspot + recent pending + abandoned pending + edges.
    pend_bid = str(uuid4())
    stale_bid = str(uuid4())
    sess.query(
        f"INSERT INTO high_scale_batch_publications VALUES ('{pend_bid}', '{_SVC}', 'assets_hotspots', "
        "'1', 'dg', 1, 0, 0, 'pending', 1, now()), "
        f"('{stale_bid}', '{_SVC}', 'assets_hotspots', '1', 'dg', 1, 0, 0, 'pending', 1, now() - INTERVAL 600 SECOND)"
    )
    d_pend = start_30d + timedelta(days=15, minutes=20)
    _insert_fact(sess, req_bid, start_30d + timedelta(seconds=30), "/edge-start.js", 14000)
    _insert_fact(sess, req_bid, d_pend, "/pend.js", 19000)
    sess.query(
        "INSERT INTO assets_minute_hotspots (service_id, bucket_start, kind, url, status, asset_type, "
        "requests, bytes, ttl_sum, ttl_count, semantic_version, batch_id, publication_state) VALUES "
        f"('{_SVC}', toDateTime('{d_pend:%Y-%m-%d %H:%M:%S}', 'UTC'), 'large', '/inflight.js', 200, "
        f"'JavaScript/CSS', 3, 30000, 0.0, 0, 1, '{pend_bid}', 'visible'), "
        f"('{_SVC}', toDateTime('{d_ok:%Y-%m-%d %H:%M:%S}', 'UTC'), 'large', '/abandoned.js', 200, "
        f"'JavaScript/CSS', 3, 30000, 0.0, 0, 1, '{stale_bid}', 'visible')"
    )
    res_mixed, _ = _assert_rollup_matches_raw(
        svc,
        client,
        (start_30d + timedelta(seconds=15)).strftime("%Y-%m-%dT%H:%M:%SZ"),
        end_30d_iso,
        expect_rollup=True,
    )
    mixed_urls = {r.url for r in res_mixed.large_uncompressed_assets}
    assert "/edge-start.js" in mixed_urls and "/pend.js" in mixed_urls
    assert "/inflight.js" not in mixed_urls and "/abandoned.js" not in mixed_urls

    # 5. >50% dirty days in 30d (16/30) falls back to full-window raw assets:combined with exact parity.
    agg_16d_vals = ", ".join(
        f"('{_SVC}', toDateTime('{(start_30d + timedelta(days=14 + d, hours=1)):%Y-%m-%d %H:%M:%S}', 'UTC'), "
        f"'status', '200', 1, '{agg_bid}', 'visible')"
        for d in range(16)
    )
    sess.query(
        "INSERT INTO request_aggregates (service_id, bucket_start, dimension, value, request_count, batch_id, publication_state) VALUES "
        + agg_16d_vals
    )
    _assert_rollup_matches_raw(svc, client, start_30d_iso, end_30d_iso, expect_rollup=False)


def test_assets_rollup_speculative_parallel_and_stitch_fallback(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("HIGH_SCALE_ASSETS_ROLLUP_READ", "1")
    start_dt = datetime(2026, 12, 20, 10, 0, tzinfo=UTC)
    end_dt = datetime(2026, 12, 20, 10, 10, tzinfo=UTC)

    # 1. Clean full-minute window runs coverage and speculative combined concurrently and reuses speculative rows.
    barrier = threading.Barrier(2, timeout=3.0)
    calls: list[str] = []
    calls_lock = threading.Lock()
    dim_row = {"kind": "dim", "asset_type": "JavaScript/CSS", "requests": 5}
    hs_row = {"kind": "large", "url": "/a.js", "requests": 5, "bytes": 100000}

    def _clean_handler(sql: str, _params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        with calls_lock:
            calls.append(sql)
        if "assets:rollup_coverage" in sql:
            barrier.wait()
            return [{"dim_rows": 5, "uncovered_minutes": 0, "hs_dirty_minutes": 0}]
        if "assets:rollup_speculative" in sql:
            barrier.wait()
            return [dim_row, hs_row]
        raise AssertionError(f"unexpected SQL: {sql[:80]}")

    svc = make_ch_test_service(
        SimpleNamespace(execute=_clean_handler, _http=SimpleNamespace(_transport=object())), _SVC, b""
    )
    assert hs_service._assets_rollup_rows(svc, start_dt, end_dt) == ([dim_row], [hs_row])
    assert any("assets:rollup_coverage" in s for s in calls)
    assert any("assets:rollup_speculative" in s for s in calls)
    assert not any("assets:rollup_combined" in s for s in calls)

    # 2. Uncovered minute discards speculative result (even if it fails) and stitches via assets:rollup_combined.
    calls.clear()
    stitched_row = {"kind": "dim", "asset_type": "Image", "requests": 7}

    def _gap_handler(sql: str, _params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        with calls_lock:
            calls.append(sql)
        if "assets:rollup_coverage" in sql:
            return [{"dim_rows": 5, "uncovered_minutes": 1, "uncovered_buckets": ["2026-12-20T10:02:00Z"]}]
        if "assets:rollup_speculative" in sql:
            raise RuntimeError("speculative boom")
        if "assets:rollup_combined" in sql:
            assert "2026-12-20 10:02:00" in sql
            return [stitched_row]
        raise AssertionError(f"unexpected SQL: {sql[:80]}")

    svc_gap = make_ch_test_service(
        SimpleNamespace(execute=_gap_handler, _http=SimpleNamespace(_transport=object())), _SVC, b""
    )
    assert hs_service._assets_rollup_rows(svc_gap, start_dt, end_dt) == ([stitched_row], [])
    assert any("assets:rollup_combined" in s for s in calls)

    # 3. Partial-minute edge skips speculative query and runs assets:rollup_combined with raw edge leg.
    calls.clear()

    def _edge_handler(sql: str, _params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        calls.append(sql)
        if "assets:rollup_coverage" in sql:
            return [{"dim_rows": 5, "uncovered_minutes": 0, "hs_dirty_minutes": 0}]
        if "assets:rollup_combined" in sql:
            assert "edge_end" in sql
            return [dim_row]
        raise AssertionError(f"unexpected SQL: {sql[:80]}")

    svc_edge = make_ch_test_service(
        SimpleNamespace(execute=_edge_handler, _http=SimpleNamespace(_transport=object())), _SVC, b""
    )
    assert hs_service._assets_rollup_rows(svc_edge, start_dt, end_dt + timedelta(seconds=30)) == ([dim_row], [])
    assert not any("assets:rollup_speculative" in s for s in calls)
    assert any("assets:rollup_combined" in s for s in calls)

    # 4. Coverage error propagates cleanly after discarding speculative query.
    def _cov_err_handler(sql: str, _params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        if "assets:rollup_coverage" in sql:
            raise RuntimeError("cov down")
        return [dim_row]

    svc_cov_err = make_ch_test_service(
        SimpleNamespace(execute=_cov_err_handler, _http=SimpleNamespace(_transport=object())), _SVC, b""
    )
    with pytest.raises(RuntimeError, match="cov down"):
        hs_service._assets_rollup_rows(svc_cov_err, start_dt, end_dt)

    # 5. Speculative error propagates when coverage confirms the window is clean.
    def _spec_err_handler(sql: str, _params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        if "assets:rollup_coverage" in sql:
            return [{"dim_rows": 5, "uncovered_minutes": 0, "hs_dirty_minutes": 0}]
        raise RuntimeError("spec down")

    svc_spec_err = make_ch_test_service(
        SimpleNamespace(execute=_spec_err_handler, _http=SimpleNamespace(_transport=object())), _SVC, b""
    )
    with pytest.raises(RuntimeError, match="spec down"):
        hs_service._assets_rollup_rows(svc_spec_err, start_dt, end_dt)
