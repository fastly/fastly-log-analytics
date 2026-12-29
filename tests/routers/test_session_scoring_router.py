from __future__ import annotations

import json
import re
from contextlib import contextmanager
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock, patch

import pytest
from fastapi import FastAPI, HTTPException, Request
from fastapi.testclient import TestClient

import backend.routers.session_scoring as _admin
import backend.routers.session_scoring as _ssa
import backend.scoring as _labels
from backend import config as svcconfig
from backend.core.request_context import build_request_context
from backend.core.share_db import apply_pii_policy
from backend.main import app
from backend.models.analytics import ScoringL2EnforceBody
from backend.routers import session_scoring as _ss
from backend.routers.session_scoring import _build_l2_enforce_block
from backend.routers.session_scoring import router as scoring_router
from backend.routers.session_scoring.scoring_analytics import _SCORING_COLUMNS
from backend.scoring import EvaluationResult, MatrixStats, TransitionMatrix
from backend.utils.date_utils import parse_iso_utc
from backend.utils.remote_access import _is_blocked_path
from tests._helpers.config_fakes import mutate_via_save
from tests.conftest import MOCK_SERVICE_ID, override_request_context

LOG_SVC = "TestScoringRouterSvc"
_SHIPPED = "backend.provision.session_scoring_orchestrator.shipped_scorer_identity"
_LABEL_PII_KEYS = ("notes", "flagged_by", "sample_ip", "sample_ua", "sample_url")
_LABEL_SAFE_KEYS = ("id", "service_id", "sid", "label", "created_at", "updated_at")
_ANALYST_COMPOSITE_KEYS = {"top_flagged", "score_distribution", "compliance_breakdown", "latency_timeseries", "health"}
_ADMIN_ONLY_COMPOSITE_KEYS = {"evaluation", "evaluation_per_reason"}


@pytest.fixture
def _clear_analytics_cache_between_tests(monkeypatch):
    monkeypatch.setattr("backend.provision.fastly_api.service_has_scoring_pragmas", lambda *a, **kw: True)
    for cache in (
        _ss._analytics_cache,
        _ss._inflight,
        _ss._scoring_svc_version_cache,
        _ss._scoring_pragma_cache,
        _ss._scoring_pragma_missing_cache,
    ):
        cache.clear()
    yield
    for cache in (
        _ss._analytics_cache,
        _ss._inflight,
        _ss._scoring_svc_version_cache,
        _ss._scoring_pragma_cache,
        _ss._scoring_pragma_missing_cache,
    ):
        cache.clear()


def _parse_sse(resp) -> list[dict]:
    return [json.loads(line[len("data: ") :]) for line in resp.text.splitlines() if line.startswith("data: ")]


def _patch_run_with_events(
    events=({"type": "status", "message": "fake"},),
    *,
    capture_token: dict | None = None,
    on_done=None,
    raise_exc: Exception | None = None,
):
    def _fake(func, *args, **kwargs):
        if capture_token is not None:
            capture_token["t"] = args[1]
        yield from events
        if raise_exc is not None:
            raise raise_exc
        if on_done is not None:
            on_done()

    return patch("backend.provision.orchestrator.run_with_events", side_effect=_fake)


@contextmanager
def _patch_labels(labels: list[dict], counts: dict[str, int]):
    with (
        patch("backend.scoring.list_labels", return_value=labels),
        patch("backend.scoring.counts_by_label", return_value=counts),
    ):
        yield


@contextmanager
def _capture_fastly_and_audit(*, get_handler=None):
    fastly_calls: list[tuple] = []
    audit_calls: list[tuple] = []

    def fake_fastly(method, path, body=None, *args, **kwargs):
        if method == "GET" and get_handler is not None:
            return get_handler(path)
        fastly_calls.append((method, path, body))
        return {}

    def fake_audit(service_id, action, *, actor="operator", details=None):
        audit_calls.append((service_id, action, details))

    with (
        patch("backend.core.fastly.client.fastly", side_effect=fake_fastly),
        patch("backend.core.metadata.record_scoring_audit", side_effect=fake_audit),
    ):
        yield fastly_calls, audit_calls


def _health_row(**overrides) -> dict:
    return {
        "total_edge_rows": 1000,
        "scored_rows": 200,
        "distinct_sids": 50,
        "avg_score": 10.0,
        "p50_score": 0.0,
        "p95_score": 0.0,
        "max_score": 100,
        "scorer_errors": 0,
        "top_reasons": [],
        "l2_evaluated": 100,
        "l2_high_count": 5,
        **overrides,
    }


def _enabled_cfg(**scoring) -> dict:
    return {"service_id": LOG_SVC, "scoring": {"enabled": True, "scoring_service_id": "scoring_drift", **scoring}}


def _enforce_cfg(**scoring) -> dict:
    return {
        "service_id": LOG_SVC,
        "fastly_api_key": "TOKEN",
        "scoring": {"enabled": True, "scoring_config_store_id": "cs_abc123", **scoring},
    }


def _capture_cfg_save(monkeypatch) -> dict:
    saved: dict = {}

    def save_fn(sid, cfg):
        saved.update(sid=sid, cfg=cfg)

    monkeypatch.setattr("backend.config.save_config", save_fn)
    monkeypatch.setattr("backend.config.mutate_config", mutate_via_save(save_fn))
    return saved


def _patch_query_logs(rows: list[dict]):
    return patch("backend.routers.session_scoring.scoring_analytics.query_logs", return_value=rows)


def _fake_request(analyst_session):
    return SimpleNamespace(state=SimpleNamespace(analyst_session=analyst_session))


def _assert_analyst_projected(row: dict, *, check_safe: bool = False) -> None:
    for k in _LABEL_PII_KEYS:
        assert k not in row, f"analyst response should NOT include {k!r}"
    if check_safe:
        for k in _LABEL_SAFE_KEYS:
            assert k in row, f"analyst response should include {k!r}"


@pytest.mark.usefixtures("_clear_analytics_cache_between_tests")
@pytest.mark.parametrize(
    ("cfg", "expected_enabled", "expected_id"),
    [
        ({"service_id": LOG_SVC}, False, None),
        ({"service_id": LOG_SVC, "scoring": {"enabled": False}}, False, None),
        (
            {
                "service_id": LOG_SVC,
                "scoring": {
                    "enabled": True,
                    "scoring_service_id": "scoring_xyz",
                    "scoring_service_name": f"Session Scoring Service for {LOG_SVC}",
                    "scoring_domain": f"fos-{LOG_SVC.lower()}-session-scorer.edgecompute.app",
                    "aes_key_hex": "secret-never-show",
                },
            },
            True,
            "scoring_xyz",
        ),
    ],
)
def test_status_variants(client, with_config, cfg, expected_enabled, expected_id):
    with_config[LOG_SVC] = cfg
    r = client.get(f"/api/services/{LOG_SVC}/scoring/status")
    assert r.status_code == 200
    body = r.json()
    assert body["enabled"] is expected_enabled
    if expected_id:
        assert body["scoring_service_id"] == expected_id
    assert "secret-never-show" not in r.text
    assert "aes_key_hex" not in body


@pytest.mark.usefixtures("_clear_analytics_cache_between_tests")
def test_status_surfaces_preflight_pragmas_ready_when_disabled_and_token_present(client, with_config):
    with_config[LOG_SVC] = {"service_id": LOG_SVC, "fastly_api_key": "tok_123", "scoring": {"enabled": False}}
    with patch("backend.provision.fastly_api.service_has_scoring_pragmas", return_value=False) as mock_probe:
        r1 = client.get(f"/api/services/{LOG_SVC}/scoring/status")
        assert r1.status_code == 200 and r1.json()["enabled"] is False
        assert r1.json()["preflight_pragmas_ready"] is False
        r1b = client.get(f"/api/services/{LOG_SVC}/scoring/config")
        assert r1b.json()["status"]["preflight_pragmas_ready"] is False
        assert mock_probe.call_count == 1

    _ss._scoring_pragma_missing_cache.clear()
    with patch("backend.provision.fastly_api.service_has_scoring_pragmas", return_value=True) as mock_probe2:
        r2 = client.get(f"/api/services/{LOG_SVC}/scoring/status")
        r3 = client.get(f"/api/services/{LOG_SVC}/scoring/status")
        assert r2.json()["preflight_pragmas_ready"] is True
        assert r3.json()["preflight_pragmas_ready"] is True
        assert mock_probe2.call_count == 1


@pytest.mark.usefixtures("_clear_analytics_cache_between_tests")
@pytest.mark.parametrize(
    ("token", "info_return", "info_exc", "expect_version"),
    [
        (
            "tok_abc123",
            {"number": 42, "updated_at": "2026-06-17T18:41:04Z", "created_at": "2026-06-17T18:40:00Z"},
            None,
            42,
        ),
        (None, None, None, None),
        ("tok_abc123", None, RuntimeError("fastly down"), None),
    ],
)
def test_status_active_version_lookup(client, with_config, token, info_return, info_exc, expect_version):
    cfg = {"service_id": LOG_SVC, "scoring": {"enabled": True, "scoring_service_id": "scoring_svc"}}
    if token:
        cfg["fastly_api_key"] = token
    with_config[LOG_SVC] = cfg
    kwargs = {"side_effect": info_exc} if info_exc else {"return_value": info_return}
    with patch("backend.core.fastly.client.get_active_version_info", **kwargs) as mock_info:
        r = client.get(f"/api/services/{LOG_SVC}/scoring/status")
    assert r.status_code == 200
    body = r.json()
    if expect_version is not None:
        assert body["scoring_active_version"] == expect_version
        assert body["scoring_activated_at"] == "2026-06-17T18:41:04Z"
        mock_info.assert_called_once_with("scoring_svc", token)
    else:
        assert "scoring_active_version" not in body
        if not token:
            mock_info.assert_not_called()


@pytest.mark.usefixtures("_clear_analytics_cache_between_tests")
@pytest.mark.parametrize(
    ("deployed", "shipped", "shipped_exc", "expect_drift", "expect_detail"),
    [
        (
            {"deployed_package_sha": "old_pkg", "deployed_vcl_sha": "vcl1"},
            {"package_sha": "new_pkg", "vcl_sha": "vcl1"},
            None,
            True,
            "wasm",
        ),
        (
            {"deployed_package_sha": "pkg1", "deployed_vcl_sha": "old_vcl"},
            {"package_sha": "pkg1", "vcl_sha": "new_vcl"},
            None,
            True,
            "vcl",
        ),
        (
            {"deployed_package_sha": "old_pkg", "deployed_vcl_sha": "old_vcl"},
            {"package_sha": "new_pkg", "vcl_sha": "new_vcl"},
            None,
            True,
            "wasm+vcl",
        ),
        (
            {"deployed_package_sha": "pkg1", "deployed_vcl_sha": "vcl1"},
            {"package_sha": "pkg1", "vcl_sha": "vcl1"},
            None,
            False,
            None,
        ),
        ({}, {"package_sha": "anything", "vcl_sha": "anything"}, None, False, None),
        ({"deployed_package_sha": "pkg1", "deployed_vcl_sha": "vcl1"}, None, RuntimeError("hash boom"), False, None),
    ],
)
def test_status_scorer_drift(client, with_config, deployed, shipped, shipped_exc, expect_drift, expect_detail):
    with_config[LOG_SVC] = _enabled_cfg(**deployed)
    kwargs = {"side_effect": shipped_exc} if shipped_exc else {"return_value": shipped}
    with patch(_SHIPPED, **kwargs):
        r = client.get(f"/api/services/{LOG_SVC}/scoring/status")
    assert r.status_code == 200
    body = r.json()
    assert body["scorer_drift"] is expect_drift
    assert body["drift_detail"] == expect_detail


@pytest.mark.usefixtures("_clear_analytics_cache_between_tests")
def test_status_and_admin_service_id_validation(client, with_config):
    assert client.get("/api/services/does-not-exist/scoring/status").status_code == 404
    assert client.get("/api/services/no-such-service/scoring/audit").status_code == 404
    for bad_svc in ("svc;DROP", "svc.dot"):
        assert client.get(f"/api/services/{bad_svc}/scoring/threshold").status_code == 422


@pytest.mark.usefixtures("_clear_analytics_cache_between_tests")
def test_enable_token_resolution(client, with_config):
    with_config[LOG_SVC] = {"service_id": LOG_SVC, "fastly_api_key": ""}
    r400 = client.post(f"/api/services/{LOG_SVC}/scoring/enable")
    assert r400.status_code == 400 and "token" in r400.json()["detail"]["error"].lower()

    with_config[LOG_SVC] = {"service_id": LOG_SVC, "fastly_api_key": "FROM_CONFIG"}
    cap: dict = {}
    with _patch_run_with_events(capture_token=cap):
        assert client.post(f"/api/services/{LOG_SVC}/scoring/enable").status_code == 200
    assert cap["t"] == "FROM_CONFIG"

    with _patch_run_with_events(capture_token=cap):
        assert client.post(f"/api/services/{LOG_SVC}/scoring/enable", json={"token": "FROM_QUERY"}).status_code == 200
    assert cap["t"] == "FROM_QUERY"


@pytest.mark.usefixtures("_clear_analytics_cache_between_tests")
def test_enable_and_disable_sse_streams(client, with_config):
    cfg = {"service_id": LOG_SVC, "fastly_api_key": "TOKEN"}
    with_config[LOG_SVC] = cfg
    enabled_cfg = {**cfg, "scoring": {"enabled": True, "scoring_service_id": "scoring_xyz"}}

    with _patch_run_with_events(
        [{"type": "status", "message": "step 1"}, {"type": "status", "message": "step 2"}],
        on_done=lambda: with_config.__setitem__(LOG_SVC, enabled_cfg),
    ):
        r = client.post(f"/api/services/{LOG_SVC}/scoring/enable", json={"token": "TOKEN"})
    assert r.status_code == 200 and r.headers["content-type"].startswith("text/event-stream")
    events = _parse_sse(r)
    types = [e["type"] for e in events]
    assert "status" in types and types[-1] == "done"
    assert events[-1]["scoring"]["scoring_service_id"] == "scoring_xyz"

    with _patch_run_with_events(
        [{"type": "status", "message": "got partway"}],
        raise_exc=RuntimeError("boom — validation failed at step 7"),
    ):
        r_err = client.post(f"/api/services/{LOG_SVC}/scoring/enable", json={"token": "TOKEN"})
    err_events = _parse_sse(r_err)
    assert "error" in [e["type"] for e in err_events] and "done" not in [e["type"] for e in err_events]
    assert "validation" in next(e for e in err_events if e["type"] == "error")["message"].lower()

    with _patch_run_with_events([{"type": "status", "message": "tearing down"}]):
        r_dis = client.post(f"/api/services/{LOG_SVC}/scoring/disable", json={"token": "TOKEN"})
    assert r_dis.status_code == 200 and any(e["type"] == "done" for e in _parse_sse(r_dis))


@pytest.mark.usefixtures("_clear_analytics_cache_between_tests")
def test_enable_blocked_when_preflight_pragmas_missing(client, with_config, monkeypatch):
    with_config[LOG_SVC] = {"service_id": LOG_SVC, "fastly_api_key": "TOKEN", "scoring": {"enabled": False}}
    mutated = {"called": False}
    monkeypatch.setattr("backend.config.mutate_config", lambda *a, **kw: mutated.__setitem__("called", True))

    with (
        patch("backend.provision.fastly_api.service_has_scoring_pragmas", return_value=False),
        patch("backend.provision.orchestrator.run_with_events") as mock_run,
    ):
        r = client.post(f"/api/services/{LOG_SVC}/scoring/enable", json={"token": "TOKEN"})

    assert r.status_code == 200 and mutated["called"] is False
    mock_run.assert_not_called()
    events = _parse_sse(r)
    assert len(events) == 1 and events[0]["type"] == "error" and events[0]["code"] == "missing_scoring_pragmas"
    msg = events[0]["message"]
    assert "account team" in msg.lower()
    for internal in ("fix_unsent_body_drain", "no_body_if_bereq_is_get_or_head", "hctl"):
        assert internal not in msg


def _post_label(client, **payload):
    return client.post(f"/api/services/{LOG_SVC}/scoring/labels", json=payload)


def _patch_label(client, label_id: str, **payload):
    return client.patch(f"/api/services/{LOG_SVC}/scoring/labels/{label_id}", json=payload)


@pytest.mark.usefixtures("_clear_analytics_cache_between_tests")
def test_labels_crud_and_validation(client):
    r = _post_label(client, sid="deadbeef1234", label="bad", notes="scraper", sample_ip="1.2.3.4")
    assert r.status_code == 200 and r.json()["sid"] == "deadbeef1234" and r.json()["label"] == "bad"

    listing = client.get(f"/api/services/{LOG_SVC}/scoring/labels").json()
    assert "deadbeef1234" in [row["sid"] for row in listing["labels"]]
    assert listing["counts"]["bad"] >= 1

    assert _post_label(client, label="bad").status_code == 400
    assert _post_label(client, sid="abc", label="ugly").status_code == 400
    assert _post_label(client, sid="uncertain1", label="neutral").json()["label"] == "neutral"

    r1 = _post_label(client, sid="samesid01", label="bad")
    r2 = _post_label(client, sid="samesid01", label="good", notes="actually fine")
    assert r1.json()["id"] == r2.json()["id"] and r2.json()["label"] == "good"
    matches = [
        row
        for row in client.get(f"/api/services/{LOG_SVC}/scoring/labels").json()["labels"]
        if row["sid"] == "samesid01"
    ]
    assert len(matches) == 1

    created = _post_label(client, sid="patchme", label="bad", notes="initial").json()
    rp = _patch_label(client, created["id"], notes="revised")
    assert rp.status_code == 200 and rp.json()["notes"] == "revised" and rp.json()["label"] == "bad"
    assert _patch_label(client, created["id"], label="ugly").status_code == 400

    del_id = _post_label(client, sid="deleteme", label="bad").json()["id"]
    assert client.delete(f"/api/services/{LOG_SVC}/scoring/labels/{del_id}").status_code == 200
    assert client.delete(f"/api/services/{LOG_SVC}/scoring/labels/{del_id}").status_code == 200


@pytest.mark.usefixtures("_clear_analytics_cache_between_tests")
def test_labels_analyst_pii_projection_and_write_protection(client, monkeypatch):
    full = {
        "id": "abc",
        "service_id": "svc",
        "sid": "sid1",
        "label": "bad",
        "created_at": "2026-01-01T00:00:00Z",
        "updated_at": "2026-01-01T00:00:00Z",
        "notes": "user@example.com",
        "flagged_by": "analyst@example.com",
        "sample_ip": "1.2.3.4",
        "sample_ua": "Mozilla/5.0",
        "sample_url": "/admin/super-secret-path",
    }
    _assert_analyst_projected(_ss._project_label_for_analyst(full), check_safe=True)

    created = _post_label(
        client,
        sid="admin-pii-test",
        label="bad",
        notes="admin-original",
        sample_ip="9.9.9.9",
        sample_ua="ua",
        sample_url="/x",
    ).json()
    admin_row = next(
        r
        for r in client.get(f"/api/services/{LOG_SVC}/scoring/labels").json()["labels"]
        if r["sid"] == "admin-pii-test"
    )
    for k in _LABEL_PII_KEYS:
        assert k in admin_row

    monkeypatch.setattr(_ss, "_is_analyst_request", lambda req: True)
    analyst_row = next(
        r
        for r in client.get(f"/api/services/{LOG_SVC}/scoring/labels").json()["labels"]
        if r["sid"] == "admin-pii-test"
    )
    _assert_analyst_projected(analyst_row, check_safe=True)

    r_post = _post_label(
        client,
        sid="analyst-write-pii",
        label="bad",
        notes="injected",
        flagged_by="spoofed-operator",
        sample_ip="9.9.9.9",
        sample_ua="evil-agent",
        sample_url="/admin/secret",
    )
    assert r_post.status_code == 200
    _assert_analyst_projected(r_post.json())
    stored = next(row for row in _labels.list_labels(LOG_SVC) if row["sid"] == "analyst-write-pii")
    assert stored["label"] == "bad" and stored["notes"] == "" and stored["flagged_by"] == "admin"
    assert stored["sample_ip"] == "" and stored["sample_ua"] == "" and stored["sample_url"] == ""

    r_patch = _patch_label(client, created["id"], label="good", notes="analyst-overwrite")
    assert r_patch.status_code == 200
    _assert_analyst_projected(r_patch.json())
    stored_patched = next(row for row in _labels.list_labels(LOG_SVC) if row["sid"] == "admin-pii-test")
    assert stored_patched["notes"] == "admin-original" and stored_patched["label"] == "good"


def _patch_composite_subcalls(monkeypatch, *, eval_raises=False):
    monkeypatch.setattr(_ss, "scoring_top_flagged", lambda **kw: {"rows": []})
    monkeypatch.setattr(_ss, "scoring_score_distribution", lambda **kw: {"rows": []})
    monkeypatch.setattr(_ss, "scoring_compliance_breakdown", lambda **kw: {"rows": []})
    monkeypatch.setattr(_ss, "scoring_latency_timeseries", lambda **kw: {"rows": [], "has_latency": False})
    monkeypatch.setattr(_ss, "scoring_health", lambda **kw: {"ok": True})
    if eval_raises:

        def _boom(**kw):
            raise RuntimeError("scoring_evaluation must not be called on the analyst path")

        monkeypatch.setattr(_ss, "scoring_evaluation", _boom)
        monkeypatch.setattr(_admin, "scoring_evaluation_per_reason", _boom)
    else:
        monkeypatch.setattr(_ss, "scoring_evaluation", lambda **kw: {"score": 0.5})
        monkeypatch.setattr(_admin, "scoring_evaluation_per_reason", lambda **kw: {"reasons": []})


@pytest.mark.usefixtures("_clear_analytics_cache_between_tests")
def test_analytics_composite_admin_vs_analyst(client, monkeypatch):
    _patch_composite_subcalls(monkeypatch)
    r_admin = client.get(f"/api/services/{LOG_SVC}/scoring/analytics?since_hours=24")
    assert r_admin.status_code == 200
    assert (_ANALYST_COMPOSITE_KEYS | _ADMIN_ONLY_COMPOSITE_KEYS).issubset(r_admin.json().keys())

    _ss._analytics_cache.clear()
    _patch_composite_subcalls(monkeypatch, eval_raises=True)
    monkeypatch.setattr(_ss, "_is_analyst_request", lambda req: True)
    r_analyst = client.get(f"/api/services/{LOG_SVC}/scoring/analytics?since_hours=24")
    assert r_analyst.status_code == 200
    keys = set(r_analyst.json().keys())
    assert _ANALYST_COMPOSITE_KEYS.issubset(keys)
    assert keys.isdisjoint(_ADMIN_ONLY_COMPOSITE_KEYS)


@pytest.mark.usefixtures("_clear_analytics_cache_between_tests")
def test_scoring_list_endpoints_and_bounds(client):
    with _patch_query_logs(
        [{"timestamp": "2026-06-01 10:00:00", "edge_sid": "aaa", "edge_score": 95, "ip": "1.1.1.1"}]
    ):
        r = client.get(f"/api/services/{LOG_SVC}/scoring/top-flagged?since_hours=24&limit=10")
        assert r.status_code == 200 and r.json()["since_hours"] == 24 and r.json()["rows"][0]["edge_sid"] == "aaa"
        assert client.get(f"/api/services/{LOG_SVC}/scoring/top-flagged?since_hours=0").status_code == 422
        assert client.get(f"/api/services/{LOG_SVC}/scoring/top-flagged?since_hours=999").status_code == 422

    with _patch_query_logs([{"hour": "2026-06-01 10:00:00", "bucket": "75-100", "count": 5}]):
        r_dist = client.get(f"/api/services/{LOG_SVC}/scoring/score-distribution")
        assert r_dist.status_code == 200 and r_dist.json()["rows"][0]["bucket"] == "75-100"

    with _patch_query_logs([{"hour": "2026-06-01 10:00:00", "compliance": "ok", "count": 200}]):
        r_comp = client.get(f"/api/services/{LOG_SVC}/scoring/compliance-breakdown")
        assert r_comp.status_code == 200 and r_comp.json()["rows"][0]["compliance"] == "ok"


@pytest.mark.usefixtures("_clear_analytics_cache_between_tests")
@pytest.mark.parametrize("has_latency_cols", [True, False])
def test_health_and_latency_timeseries_columns(client, monkeypatch, has_latency_cols):
    cols = {"edge_score", "edge_score_reason"}
    if has_latency_cols:
        cols |= {"edge_score_l2", "edge_cookie_compliance", "edge_sid", "edge_score_rtt_us", "edge_score_exec_us"}
    monkeypatch.setattr(_ss, "_table_columns", lambda sid: cols)

    h_row = (
        _health_row(
            rtt_p50_us=8000, rtt_p95_us=42000, rtt_p99_us=91000, rtt_max_us=100000, exec_p50_us=540, exec_p95_us=880
        )
        if has_latency_cols
        else _health_row()
    )
    with _patch_query_logs([h_row]):
        rh = client.get(f"/api/services/{LOG_SVC}/scoring/health?since_hours=24")
    assert rh.status_code == 200
    lat = rh.json()["latency"]
    assert lat["available"] is has_latency_cols
    assert lat["rtt_p95_us"] == (42000 if has_latency_cols else None)

    ts_row = {"hour": "2026-06-17 10:00:00", "scored_count": 500, "fail_open_count": 30, "total_count": 530}
    if has_latency_cols:
        ts_row.update(rtt_p50_us=8000, rtt_p95_us=45000, rtt_p99_us=95000, exec_p50_us=540, exec_p95_us=900)
    with _patch_query_logs([ts_row]):
        rts = client.get(f"/api/services/{LOG_SVC}/scoring/latency-timeseries?since_hours=24")
    assert rts.status_code == 200
    assert rts.json()["has_latency"] is has_latency_cols
    assert rts.json()["rows"][0]["fail_open_count"] == 30


@pytest.mark.usefixtures("_clear_analytics_cache_between_tests")
def test_latency_timeseries_buckets_by_minute_for_1h_window(client, monkeypatch):
    monkeypatch.setattr(_ss, "_table_columns", lambda sid: {"edge_score", "edge_score_reason"})
    captured: dict[str, str] = {}

    def _fake_query_logs(*args, **kwargs):
        captured["sql"] = next((a for a in [*args, *kwargs.values()] if isinstance(a, str) and "toStartOf" in a), "")
        return [{"hour": "2026-06-17 10:00:00", "scored_count": 1, "fail_open_count": 0}]

    with patch("backend.routers.session_scoring.scoring_analytics.query_logs", side_effect=_fake_query_logs):
        for hours, gran in ((1, "minute"), (24, "hour")):
            _ss._analytics_cache.clear()
            r = client.get(f"/api/services/{LOG_SVC}/scoring/latency-timeseries?since_hours={hours}")
            assert r.status_code == 200 and r.json()["granularity"] == gran
            fn_name = "toStartOfMinute(" if gran == "minute" else "toStartOfHour("
            assert fn_name in captured["sql"]


@pytest.mark.usefixtures("_clear_analytics_cache_between_tests")
def test_analytics_cache_bust_and_inflight_cleanup():
    _ss._analytics_cache.clear()
    _ss._analytics_cache[("top-flagged", "svc-a", 24, 50)] = (12345.0, {"rows": [1]})
    _ss._analytics_cache[("score-distribution", "svc-a", 24)] = (12345.0, {"rows": [2]})
    _ss._analytics_cache[("top-flagged", "svc-b", 24, 50)] = (12345.0, {"rows": [3]})

    _ss._bust_analytics_cache("svc-a")
    assert list(_ss._analytics_cache.keys()) == [("top-flagged", "svc-b", 24, 50)]

    _ss._bust_analytics_cache(None)
    assert len(_ss._analytics_cache) == 0

    key = ("test_endpoint", "svc-test", 24)
    _ss._cached(key, lambda: {"foo": 1})
    assert key not in _ss._inflight
    produced = {"flag": False}
    _ss._cached(key, lambda: produced.__setitem__("flag", True) or {"foo": 999})
    assert produced["flag"] is False and key not in _ss._inflight


@pytest.mark.usefixtures("_clear_analytics_cache_between_tests")
@pytest.mark.parametrize(
    ("path", "flag_key"),
    [
        ("evaluation", "has_min_samples"),
        ("curves", "has_min_samples"),
        ("evaluation/per-reason", "has_min_samples_overall"),
    ],
)
def test_min_samples_cta_under_threshold(client, with_config, path, flag_key):
    with_config[LOG_SVC] = {"service_id": LOG_SVC, "scoring": {"enabled": True, "matrix_version": "2026-06-01-a"}}
    with _patch_labels([], {"good": 1, "bad": 0, "neutral": 0}):
        r = client.get(f"/api/services/{LOG_SVC}/scoring/{path}")
    assert r.status_code == 200
    body = r.json()
    assert body[flag_key] is False
    assert "auc" not in body


@pytest.mark.usefixtures("_clear_analytics_cache_between_tests")
def test_evaluation_and_curves_when_min_samples_met(client, with_config):
    with_config[LOG_SVC] = {"service_id": LOG_SVC, "scoring": {"enabled": True, "matrix_version": "2026-06-01-a"}}
    fake_labels = [{"sid": f"good{i}", "label": "good"} for i in range(3)] + [
        {"sid": f"bad{i}", "label": "bad"} for i in range(3)
    ]
    fake_counts = {"good": 3, "bad": 3, "neutral": 0}
    reconstructed = [({"session_id": f"good{i}", "events": [], "max_edge_score": i * 10}, "good") for i in range(3)] + [
        ({"session_id": f"bad{i}", "events": [], "max_edge_score": 75 + i * 5}, "bad") for i in range(3)
    ]
    fake_result = EvaluationResult(auc=0.85, pass_threshold=0.85, passed=True, n_good=3, n_bad=3)

    with (
        _patch_labels(fake_labels, fake_counts),
        patch("backend.routers.session_scoring._load_matrix", return_value={"transitions": {}}),
        patch(
            "backend.routers.session_scoring.scoring_analytics._reconstruct_labeled_sessions",
            return_value=reconstructed,
        ),
        patch("backend.scoring.evaluate_from_persisted_scores", return_value=fake_result),
    ):
        r_eval = client.get(f"/api/services/{LOG_SVC}/scoring/evaluation")
        r_curves = client.get(f"/api/services/{LOG_SVC}/scoring/curves")

    assert r_eval.status_code == 200 and r_eval.json()["auc"] == 0.85 and r_eval.json()["passed"] is True
    c_body = r_curves.json()
    assert c_body["has_min_samples"] is True and c_body["auc"] == 1.0
    assert len(c_body["roc"]) == 101 and len(c_body["pr"]) == 101

    _ss._analytics_cache.clear()
    with (
        _patch_labels(fake_labels, fake_counts),
        patch("backend.routers.session_scoring._load_matrix", return_value=None),
    ):
        r_missing = client.get(f"/api/services/{LOG_SVC}/scoring/evaluation")
    assert (
        r_missing.status_code == 200 and "matrix" in r_missing.json()["error"].lower() and "auc" not in r_missing.json()
    )


@pytest.mark.usefixtures("_clear_analytics_cache_between_tests")
def test_threshold_preview_bucketing_and_extremes(client, with_config):
    with_config[LOG_SVC] = {"service_id": LOG_SVC, "scoring": {"enabled": True}}
    hist_rows = [
        {"score_bin": 10, "cnt": 1, "good_cnt": 1, "bad_cnt": 0},
        {"score_bin": 30, "cnt": 1, "good_cnt": 0, "bad_cnt": 1},
        {"score_bin": 50, "cnt": 1, "good_cnt": 1, "bad_cnt": 0},
        {"score_bin": 80, "cnt": 2, "good_cnt": 0, "bad_cnt": 2},
        {"score_bin": 90, "cnt": 1, "good_cnt": 0, "bad_cnt": 0},
    ]
    fake_labels = [{"sid": f"bad{i}", "label": "bad"} for i in (1, 2, 3)] + [
        {"sid": f"good{i}", "label": "good"} for i in (1, 2)
    ]

    with (
        _patch_query_logs(hist_rows),
        _patch_labels(fake_labels, {"good": 2, "bad": 3, "neutral": 0}),
        patch("backend.routers.session_scoring._bust_analytics_cache"),
    ):
        r = client.get(f"/api/services/{LOG_SVC}/scoring/threshold-preview?threshold=50&since_hours=24")
    body = r.json()
    assert body["threshold"] == 50 and body["flagged"] == {"bad": 2, "good": 1, "unlabeled": 1, "total": 4}
    assert body["passed"]["good"] == 1 and body["passed"]["bad"] == 1
    assert abs(body["precision"] - 2 / 3) < 0.01 and abs(body["recall"] - 2 / 3) < 0.01

    call_count = {"n": 0}

    def _route_query(_service_id, sql, *_args, **_kwargs):
        call_count["n"] += 1
        return [
            {"score_bin": 0, "cnt": 1},
            {"score_bin": 100, "cnt": 1},
        ]

    with (
        patch("backend.routers.session_scoring.scoring_analytics.query_logs", side_effect=_route_query),
        _patch_labels([], {"good": 0, "bad": 0, "neutral": 0}),
    ):
        _ss._analytics_cache.clear()
        r_low = client.get(f"/api/services/{LOG_SVC}/scoring/threshold-preview?threshold=0")
        r_high = client.get(f"/api/services/{LOG_SVC}/scoring/threshold-preview?threshold=100")

    assert call_count["n"] == 1
    assert r_low.json()["flagged"]["total"] == 2
    assert r_high.json()["flagged"]["total"] == 1 and r_high.json()["passed"]["unlabeled"] == 1


@pytest.mark.usefixtures("_clear_analytics_cache_between_tests")
def test_retrain_smoke(client, with_config, tmp_path):
    with_config[LOG_SVC] = {
        "service_id": LOG_SVC,
        "scoring": {"enabled": True, "scoring_service_id": "scorer-x", "scoring_matrix_store_id": "MATRIX_STORE"},
    }
    fake_matrix = TransitionMatrix()
    fake_matrix.session_count = 5
    fake_matrix.transition_count = 12
    fake_matrix.vocab = {"/", "/login"}
    fake_stats = MatrixStats(
        sessions_in=10,
        sessions_dropped_short=3,
        sessions_dropped_fast=2,
        sessions_kept=5,
        transitions=12,
        routes_seen=2,
    )
    fake_hs = SimpleNamespace(client=SimpleNamespace(execute=lambda *a, **kw: []))

    with (
        patch("backend.core.fos_client.get_source_for_service", return_value={"name": LOG_SVC}),
        patch(
            "backend.high_scale.ingest_controller.get_high_scale_service_registry",
            return_value=SimpleNamespace(resolve=lambda _sid: fake_hs),
        ),
        patch("backend.scoring.build_matrix", return_value=(fake_matrix, fake_stats)),
        _patch_labels([], {"good": 0, "bad": 0, "neutral": 0}),
        patch("backend.provision.session_scoring_orchestrator._MATRIX_PATH", tmp_path / "matrix.json"),
        patch("backend.core.metadata.base.publish_matrix_to_fos"),
        patch("backend.routers.session_scoring.resolve_fastly_token", return_value="tok"),
        patch("backend.core.fastly.client.fastly_raw") as mock_raw,
    ):
        r = client.post(f"/api/services/{LOG_SVC}/scoring/retrain?since_days=7")
    assert r.status_code == 200
    body = r.json()
    assert body["ok"] is True and body["sessions_trained_on"] == 5 and body["transitions"] == 12
    assert body["local_matrix_saved"] is True and body["matrix_kv_written"] is True
    assert mock_raw.call_args.args[1] == "/resources/stores/kv/MATRIX_STORE/keys/matrix"


@pytest.mark.usefixtures("_clear_analytics_cache_between_tests")
def test_session_events_timeline_and_empty(client, with_config):
    with_config[LOG_SVC] = {"service_id": LOG_SVC, "scoring": {"enabled": True}}
    base_ev = {
        "edge_sid": "abc123",
        "status": 200,
        "ip": "1.1.1.1",
        "ua": "browser",
        "edge_cookie_compliance": "ok",
        "edge_score_reason": "",
    }
    canned = [
        {**base_ev, "ts": "2026-06-02T20:00:00", "url": "/", "edge_score": 0},
        {**base_ev, "ts": "2026-06-02T20:00:05", "url": "/login", "edge_score": 10},
    ]
    with _patch_query_logs(canned):
        r = client.get(f"/api/services/{LOG_SVC}/scoring/sessions/abc123/events")
    assert r.status_code == 200 and r.json()["event_count"] == 2 and r.json()["events"][1]["edge_score"] == 10

    with _patch_query_logs([]):
        r_empty = client.get(f"/api/services/{LOG_SVC}/scoring/sessions/nosuch/events")
    assert r_empty.status_code == 200 and r_empty.json()["event_count"] == 0


@pytest.mark.usefixtures("_clear_analytics_cache_between_tests")
def test_scoring_health_wire_shape_and_fail_open_breakdown(client, with_config):
    with_config[LOG_SVC] = {"service_id": LOG_SVC, "scoring": {"enabled": True}}
    canned = [
        _health_row(
            avg_score=45.5,
            p50_score=50.0,
            p95_score=75.0,
            scorer_errors=7,
            top_reasons=[{"reason": "cookie-missing", "count": 10}],
            fail_open_breakdown=[
                {"reason": "compute-unavailable-503", "count": 5},
                {"reason": "compute-unavailable-500", "count": 1},
                {"reason": "internal-error-keys", "count": 1},
            ],
        )
    ]
    with _patch_query_logs(canned):
        r = client.get(f"/api/services/{LOG_SVC}/scoring/health?since_hours=24")
    body = r.json()
    assert body["fire_rate_pct"] == 20.0 and body["distinct_sids"] == 50
    assert body["top_reasons"][0]["reason"] == "cookie-missing"
    assert body["matrix_staleness"]["is_stale"] is False
    assert body["fail_open_breakdown"][0] == {"reason": "compute-unavailable-503", "count": 5}
    assert body["fail_open_rate_pct"] == 0.7
    assert body["l2_enforce"]["available"] is False

    _ss._analytics_cache.clear()
    with _patch_query_logs([{"total_edge_rows": 10, "scored_rows": 10, "top_reasons": []}]):
        r_empty = client.get(f"/api/services/{LOG_SVC}/scoring/health?since_hours=24")
    assert r_empty.json()["fail_open_breakdown"] == []


@pytest.mark.usefixtures("_clear_analytics_cache_between_tests")
def test_scoring_threshold_get_and_put(client, with_config, monkeypatch):
    with_config[LOG_SVC] = {"service_id": LOG_SVC, "scoring": {"enabled": True}}
    r_get = client.get(f"/api/services/{LOG_SVC}/scoring/threshold")
    assert r_get.status_code == 200 and r_get.json()["threshold"] is None and r_get.json()["enforced"] is False

    saved = _capture_cfg_save(monkeypatch)
    r_put = client.put(f"/api/services/{LOG_SVC}/scoring/threshold", json={"threshold": 80})
    assert (
        r_put.status_code == 200
        and r_put.json()["threshold"] == 80
        and saved["cfg"]["scoring"]["operator_threshold"] == 80
    )

    assert client.put(f"/api/services/{LOG_SVC}/scoring/threshold", json={"threshold": 150}).status_code == 400

    with_config[LOG_SVC] = {"service_id": LOG_SVC, "scoring": {"enabled": True, "operator_threshold": 80}}
    r_clear = client.put(f"/api/services/{LOG_SVC}/scoring/threshold", json={"threshold": None})
    assert r_clear.status_code == 200 and r_clear.json()["threshold"] is None
    assert "operator_threshold" not in saved["cfg"]["scoring"]


@pytest.mark.usefixtures("_clear_analytics_cache_between_tests")
def test_matrix_versions_list_and_restore(client, with_config, monkeypatch, tmp_path):
    with_config[LOG_SVC] = {"service_id": LOG_SVC}
    with patch("backend.core.metadata.base.list_scoring_matrix_versions", return_value=[]):
        r0 = client.get(f"/api/services/{LOG_SVC}/scoring/matrix-versions").json()
    assert r0["versions"] == [] and r0["current_version"] is None

    with_config[LOG_SVC] = {
        "service_id": LOG_SVC,
        "scoring": {"enabled": True, "matrix_version": "2026-06-03-c", "scoring_matrix_store_id": "MATRIX_STORE"},
    }
    fake_versions = [
        {
            "version": v,
            "key": f"meta/scoring_matrix_history/{v}.json",
            "size_bytes": 4000,
            "last_modified": f"{v[:10]}T10:00:00+00:00",
        }
        for v in ("2026-06-03-c", "2026-06-02-b", "2026-06-01-a")
    ]
    with patch("backend.core.metadata.base.list_scoring_matrix_versions", return_value=fake_versions):
        r_list = client.get(f"/api/services/{LOG_SVC}/scoring/matrix-versions").json()
    assert len(r_list["versions"]) == 3 and r_list["current_version"] == "2026-06-03-c"

    with patch("backend.core.metadata.base.restore_scoring_matrix_version") as mock_restore:
        assert client.post(f"/api/services/{LOG_SVC}/scoring/matrix-versions/2026-06-01-a/restore").status_code == 400
        assert client.post(
            f"/api/services/{LOG_SVC}/scoring/matrix-versions/..%2Fetc%2Fpasswd/restore?confirm=true"
        ).status_code in (404, 405, 422)
        assert (
            client.post(f"/api/services/{LOG_SVC}/scoring/matrix-versions/bad;rm-rf/restore?confirm=true").status_code
            == 422
        )
        assert (
            client.post(f"/api/services/{LOG_SVC}/scoring/matrix-versions/{'a' * 65}/restore?confirm=true").status_code
            == 422
        )
        mock_restore.assert_not_called()

    with patch("backend.core.metadata.base.restore_scoring_matrix_version", return_value=None):
        assert (
            client.post(
                f"/api/services/{LOG_SVC}/scoring/matrix-versions/no-such-version/restore?confirm=true"
            ).status_code
            == 404
        )

    no_reraise_client = TestClient(app, raise_server_exceptions=False)
    with patch("backend.core.metadata.base.restore_scoring_matrix_version", side_effect=RuntimeError("S3 reset")):
        assert (
            no_reraise_client.post(
                f"/api/services/{LOG_SVC}/scoring/matrix-versions/2026-06-01-a/restore?confirm=true"
            ).status_code
            == 500
        )

    saved = _capture_cfg_save(monkeypatch)
    fake_shared_path = tmp_path / "matrix.json"
    fake_matrix_path = tmp_path / f"matrix_{LOG_SVC}.json"
    fake_matrix_path.write_text('{"transitions": {}}')
    audit_calls: list = []
    with (
        patch(
            "backend.core.metadata.base.restore_scoring_matrix_version",
            return_value={"version": "2026-06-01-a", "restored_at": "2026-06-03T11:00:00+00:00"},
        ),
        patch("backend.provision.session_scoring_orchestrator._MATRIX_PATH", fake_shared_path),
        patch(
            "backend.core.metadata.record_scoring_audit",
            side_effect=lambda svc, action, details=None: audit_calls.append((svc, action, details)),
        ),
        patch("backend.routers.session_scoring.resolve_fastly_token", return_value="tok"),
        patch("backend.provision.session_scoring_orchestrator._write_matrix_to_kv") as mock_kv,
    ):
        r_ok = client.post(f"/api/services/{LOG_SVC}/scoring/matrix-versions/2026-06-01-a/restore?confirm=true")
    assert (
        r_ok.status_code == 200
        and r_ok.json()["restored_version"] == "2026-06-01-a"
        and r_ok.json()["matrix_kv_written"] is True
    )
    mock_kv.assert_called_once_with("MATRIX_STORE", LOG_SVC, "tok")
    assert not fake_matrix_path.exists()
    assert saved["cfg"]["scoring"]["matrix_version"] == "2026-06-01-a"
    assert any(a == "matrix_restored" for _, a, _ in audit_calls)


@pytest.mark.usefixtures("_clear_analytics_cache_between_tests")
def test_audit_readout_and_params(client, with_config):
    with_config[LOG_SVC] = {"service_id": LOG_SVC, "scoring": {"enabled": True}}
    captured: dict = {}

    def fake_list(service_id, *, limit, since=None):
        captured.update(service_id=service_id, limit=limit, since=since)
        return [
            {
                "id": 3,
                "timestamp": "2026-06-03T10:00:00",
                "action": "threshold_committed",
                "actor": "operator",
                "details": {"new_threshold": 80},
            }
        ]

    with patch("backend.core.metadata.list_scoring_audit", side_effect=fake_list):
        r = client.get(f"/api/services/{LOG_SVC}/scoring/audit?since=2026-06-03T09:00:00")
    assert r.status_code == 200 and r.json()["limit"] == 100 and r.json()["audit"][0]["id"] == 3
    assert captured == {"service_id": LOG_SVC, "limit": 100, "since": "2026-06-03T09:00:00"}

    with patch("backend.core.metadata.list_scoring_audit", return_value=[]):
        assert client.get(f"/api/services/{LOG_SVC}/scoring/audit?limit=1000").status_code == 200
        assert client.get(f"/api/services/{LOG_SVC}/scoring/audit?limit=1001").status_code == 422


@pytest.mark.usefixtures("_clear_analytics_cache_between_tests")
def test_enforce_threshold_get_and_put(client, with_config):
    with_config[LOG_SVC] = {"service_id": LOG_SVC}
    assert client.get(f"/api/services/{LOG_SVC}/scoring/enforce-threshold").status_code == 400
    assert (
        client.put(
            f"/api/services/{LOG_SVC}/scoring/enforce-threshold?confirm=true", json={"threshold": 75}
        ).status_code
        == 400
    )

    from backend.utils.bounded_cache import CacheRegistry

    with_config[LOG_SVC] = _enforce_cfg()
    with patch("backend.core.fastly.client.fastly", side_effect=RuntimeError("Fastly API 404: not found")):
        r404 = client.get(f"/api/services/{LOG_SVC}/scoring/enforce-threshold").json()
    assert r404["threshold"] is None and r404["enforced"] is False

    CacheRegistry.clear_all()
    with patch("backend.core.fastly.client.fastly", return_value={"item_key": "enforce_threshold", "item_value": "75"}):
        r_set = client.get(f"/api/services/{LOG_SVC}/scoring/enforce-threshold").json()
    assert r_set["threshold"] == 75 and r_set["enforced"] is True

    CacheRegistry.clear_all()
    with patch("backend.core.fastly.client.fastly", side_effect=RuntimeError("Fastly API 503: unavailable")):
        assert client.get(f"/api/services/{LOG_SVC}/scoring/enforce-threshold").status_code == 502

    assert client.put(f"/api/services/{LOG_SVC}/scoring/enforce-threshold", json={"threshold": 75}).status_code == 400
    for bad in (150, -5):
        assert (
            client.put(
                f"/api/services/{LOG_SVC}/scoring/enforce-threshold?confirm=true", json={"threshold": bad}
            ).status_code
            == 400
        )

    with _capture_fastly_and_audit() as (fastly_calls, audit_calls):
        r_put = client.put(f"/api/services/{LOG_SVC}/scoring/enforce-threshold?confirm=true", json={"threshold": 75})
    assert r_put.status_code == 200 and r_put.json()["threshold"] == 75 and r_put.json()["enforced"] is True
    assert fastly_calls[0][2]["item_value"] == "75"
    assert audit_calls == [(LOG_SVC, "threshold_enforced", {"threshold": 75})]

    with _capture_fastly_and_audit() as (fastly_calls_clr, audit_calls_clr):
        r_clr = client.put(f"/api/services/{LOG_SVC}/scoring/enforce-threshold?confirm=true", json={"threshold": None})
    assert r_clr.status_code == 200 and r_clr.json()["threshold"] is None and r_clr.json()["enforced"] is False
    assert fastly_calls_clr[0][2]["item_value"] == ""
    assert audit_calls_clr == [(LOG_SVC, "threshold_enforce_disabled", {"threshold": None})]


@pytest.mark.usefixtures("_clear_analytics_cache_between_tests")
def test_build_l2_enforce_block_ramp_math():
    day = 86_400
    now = 1_000_000_000
    b = _build_l2_enforce_block(
        scoring_enabled_at_raw=str(now - 10 * day),
        l2_enforce_raw="1",
        l2_enabled_at_raw=str(now - int(1.5 * day)),
        now_epoch=now,
    )
    assert b["available"] is True and b["enabled"] is True and b["ready"] is True and b["fully_ramped"] is False
    assert b["ramp_progress"] == pytest.approx(0.5, abs=1e-6)

    off = _build_l2_enforce_block(
        scoring_enabled_at_raw=str(now - 30 * day),
        l2_enforce_raw="0",
        l2_enabled_at_raw=str(now - 30 * day),
        now_epoch=now,
    )
    assert off["enabled"] is False and off["fully_ramped"] is True and off["ready"] is True

    fresh = _build_l2_enforce_block(
        scoring_enabled_at_raw=str(now - 2 * day), l2_enforce_raw="1", l2_enabled_at_raw=str(now), now_epoch=now
    )
    assert fresh["ramp_progress"] == 0.0 and fresh["fully_ramped"] is False and fresh["ready"] is False

    none = _build_l2_enforce_block(
        scoring_enabled_at_raw=None, l2_enforce_raw=None, l2_enabled_at_raw=None, now_epoch=now
    )
    assert none["enabled"] is False and none["days_since_optin"] is None and none["ready"] is False
    assert ScoringL2EnforceBody().enabled is False and ScoringL2EnforceBody(enabled=True).enabled is True


def _get_l2_saturated(path: str) -> dict:
    if path.endswith("/item/l2_enforce_enabled"):
        return {"item_value": "1"}
    if path.endswith(("/item/l2_enabled_at", "/item/scoring_enabled_at")):
        return {"item_value": "1700000000"}
    raise AssertionError(f"unexpected GET {path}")


@pytest.mark.usefixtures("_clear_analytics_cache_between_tests")
def test_l2_enforce_get_and_put(client, with_config):
    with_config[LOG_SVC] = {"service_id": LOG_SVC}
    assert client.get(f"/api/services/{LOG_SVC}/scoring/l2-enforce").status_code == 400

    with_config[LOG_SVC] = _enforce_cfg()
    with _capture_fastly_and_audit(get_handler=_get_l2_saturated):
        r_get = client.get(f"/api/services/{LOG_SVC}/scoring/l2-enforce").json()
    assert r_get["available"] is True and r_get["enabled"] is True and r_get["fully_ramped"] is True

    with (
        _patch_query_logs([_health_row(total_edge_rows=100, scored_rows=50, l2_evaluated=0, l2_high_count=0)]),
        _capture_fastly_and_audit(get_handler=_get_l2_saturated),
    ):
        rh = client.get(f"/api/services/{LOG_SVC}/scoring/health?since_hours=24").json()
    assert rh["l2_enforce"]["available"] is True and rh["l2_enforce"]["enabled"] is True

    assert client.put(f"/api/services/{LOG_SVC}/scoring/l2-enforce", json={"enabled": True}).status_code == 400

    with _capture_fastly_and_audit(
        get_handler=lambda _: (_ for _ in ()).throw(RuntimeError("Fastly API 404: not found"))
    ) as (writes, audits):
        r_en = client.put(f"/api/services/{LOG_SVC}/scoring/l2-enforce?confirm=true", json={"enabled": True}).json()
    assert r_en["enabled"] is True and isinstance(r_en["l2_enabled_at"], int)
    assert any((p or {}).get("item_value") == "1" for _, _, p in writes)
    assert audits[0][1] == "l2_enforce_enabled"

    with _capture_fastly_and_audit(get_handler=_get_l2_saturated) as (writes_on, _):
        r_on = client.put(f"/api/services/{LOG_SVC}/scoring/l2-enforce?confirm=true", json={"enabled": True}).json()
    assert r_on["l2_enabled_at"] == r_en["l2_enabled_at"]
    assert not any(
        path.endswith("/item/l2_enabled_at") or (p or {}).get("item_key") == "l2_enabled_at" for _, path, p in writes_on
    )

    with_config[LOG_SVC] = _enforce_cfg()
    with _capture_fastly_and_audit(get_handler=_get_l2_saturated) as (writes_legacy, _):
        r_legacy = client.put(f"/api/services/{LOG_SVC}/scoring/l2-enforce?confirm=true", json={"enabled": True}).json()
    assert r_legacy["l2_enabled_at"] == 1700000000
    assert not any(
        path.endswith("/item/l2_enabled_at") or (p or {}).get("item_key") == "l2_enabled_at"
        for _, path, p in writes_legacy
    )

    with _capture_fastly_and_audit(
        get_handler=lambda _: (_ for _ in ()).throw(RuntimeError("Fastly API 404: not found"))
    ) as (writes_off, audits_off):
        r_off = client.put(f"/api/services/{LOG_SVC}/scoring/l2-enforce?confirm=true", json={"enabled": False}).json()
    assert r_off["enabled"] is False and audits_off[0][1] == "l2_enforce_disabled"


@pytest.mark.usefixtures("_clear_analytics_cache_between_tests")
def test_enforce_status_code_get_and_put(client, with_config):
    with_config[LOG_SVC] = _enforce_cfg()
    r_def = client.get(f"/api/services/{LOG_SVC}/scoring/enforce-status-code").json()
    assert r_def["current"] is None and r_def["effective"] == 429 and r_def["is_default"] is True

    with_config[LOG_SVC] = _enforce_cfg(enforce_status_code=403)
    r_ovr = client.get(f"/api/services/{LOG_SVC}/scoring/enforce-status-code").json()
    assert r_ovr["current"] == 403 and r_ovr["effective"] == 403 and r_ovr["is_default"] is False

    assert (
        client.put(f"/api/services/{LOG_SVC}/scoring/enforce-status-code", json={"status_code": 403}).status_code == 400
    )
    for bad in (399, 600, 200, 0, -1):
        assert (
            client.put(
                f"/api/services/{LOG_SVC}/scoring/enforce-status-code?confirm=true", json={"status_code": bad}
            ).status_code
            == 400
        )
    assert (
        client.put(
            f"/api/services/{LOG_SVC}/scoring/enforce-status-code?confirm=true", json={"status_code": "not-an-int"}
        ).status_code
        == 422
    )

    with_config[LOG_SVC] = {"service_id": LOG_SVC}
    assert (
        client.put(
            f"/api/services/{LOG_SVC}/scoring/enforce-status-code?confirm=true", json={"status_code": 403}
        ).status_code
        == 400
    )

    with_config[LOG_SVC] = _enforce_cfg()
    with (
        patch(
            "backend.provision.session_scoring_orchestrator.update_enforce_status_code",
            side_effect=lambda sid, tok, *, new_status_code: {
                "effective_status_code": new_status_code or 429,
                "is_default": new_status_code is None,
                "logging_service_active_version": 42,
            },
        ),
        _capture_fastly_and_audit() as (_, audit_calls),
    ):
        r_set = client.put(
            f"/api/services/{LOG_SVC}/scoring/enforce-status-code?confirm=true", json={"status_code": 451}
        ).json()
        r_rst = client.put(
            f"/api/services/{LOG_SVC}/scoring/enforce-status-code?confirm=true", json={"status_code": None}
        ).json()

    assert r_set["effective_status_code"] == 451 and r_set["is_default"] is False
    assert r_rst["effective_status_code"] == 429 and r_rst["is_default"] is True
    assert audit_calls[0][1] == "scoring_enforce_status_code_changed"


@pytest.mark.usefixtures("_clear_analytics_cache_between_tests")
def test_scoring_time_window_and_endpoint_clamping(monkeypatch):
    pred_admin, disc_admin = _ss._scoring_time_window(_fake_request(None), 24)
    assert pred_admin == "timestamp >= now() - INTERVAL 24 HOUR" and disc_admin is None

    session = SimpleNamespace(
        query_window_hours=1, query_start_time=None, query_end_time=None, pii_policy={"mask_ips": True}
    )
    pred, disc = _ss._scoring_time_window(_fake_request(session), 168)
    assert "INTERVAL" not in pred and disc is not None
    lits = re.findall(r"parseDateTime64BestEffort\('([^']+)'", pred)
    span_h = (parse_iso_utc(lits[1]) - parse_iso_utc(lits[0])).total_seconds() / 3600
    assert 0.9 <= span_h <= 1.1

    captured: dict = {}
    monkeypatch.setattr(
        "backend.routers.session_scoring.scoring_analytics.query_logs",
        lambda sid, sql, params=(): (
            captured.__setitem__("sql", sql) or [{"ip": "1.2.3.4", "ua": "Mozilla", "url": "/secret", "edge_score": 91}]
        ),
    )
    out_analyst = _ss.scoring_top_flagged(request=_fake_request(session), service_id="svc", since_hours=168, limit=50)
    assert "parseDateTime64BestEffort" in captured["sql"] and out_analyst["rows"][0]["url"] == "/secret"

    out_admin = _ss.scoring_top_flagged(request=_fake_request(None), service_id="svc", since_hours=24, limit=50)
    assert "INTERVAL 24 HOUR" in captured["sql"] and out_admin["rows"][0]["url"] == "/secret"

    monkeypatch.setattr(
        _admin,
        "_fetch_session_events",
        lambda sid, sids, since_days=30, limit_per_sid=500, *, ts_predicate=None: (
            captured.__setitem__("ts_predicate", ts_predicate)
            or {sids[0]: [{"ts": "t", "url": "/secret", "status": 200, "ip": "1.2.3.4", "ua": "Mozilla"}]}
        ),
    )
    with pytest.raises(HTTPException) as exc_info:
        _admin.scoring_session_events(request=_fake_request(session), service_id="svc", sid="abc", since_days=90)
    assert exc_info.value.status_code == 403 and exc_info.value.detail["error"] == "pii_policy_violation"
    unmasked_session = SimpleNamespace(
        query_window_hours=1, query_start_time=None, query_end_time=None, pii_policy={"mask_ips": False}
    )
    _admin.scoring_session_events(request=_fake_request(unmasked_session), service_id="svc", sid="abc", since_days=90)
    assert captured["ts_predicate"] is not None and "parseDateTime64BestEffort" in captured["ts_predicate"]
    _admin.scoring_session_events(request=_fake_request(None), service_id="svc", sid="abc", since_days=90)
    assert captured["ts_predicate"] is None


@pytest.mark.usefixtures("_clear_analytics_cache_between_tests")
def test_scoring_source_and_pre_enablement_degradation(monkeypatch):
    src = _ss._scoring_source("logs_x", {"edge", "timestamp", "ip"})
    assert src.startswith("(SELECT ") and src.endswith(")")
    assert "FROM request_facts" in src and "publication_state='visible'" in src
    for col in _SCORING_COLUMNS:
        assert f"AS {col}" in src

    monkeypatch.setattr("backend.routers.session_scoring.scoring_analytics.query_logs", lambda sid, sql, params=(): [])
    monkeypatch.setattr(_ss, "_table_columns", lambda sid: set())
    req = _fake_request(None)
    assert _ss.scoring_top_flagged(request=req, service_id="noscore", since_hours=24, limit=50)["rows"] == []
    assert _ss.scoring_score_distribution(request=req, service_id="noscore", since_hours=24)["rows"] == []
    assert _ss.scoring_compliance_breakdown(request=req, service_id="noscore", since_hours=24)["rows"] == []
    assert _ss.scoring_latency_timeseries(request=req, service_id="noscore", since_hours=24)["has_latency"] is False
    assert (
        _ss.scoring_threshold_preview(request=req, service_id="noscore", threshold=75, since_hours=24)[
            "total_scored_sessions"
        ]
        == 0
    )
    health = _ss.scoring_health(request=req, service_id="noscore", since_hours=24)
    assert health["scored_rows"] == 0 and health["fire_rate_pct"] == 0.0 and health["top_reasons"] == []


SVC = "TestScoringAdminSvc"


@pytest.fixture
def _reset_scoring_caches():
    _ss._analytics_cache.clear()
    _ss._inflight.clear()
    _ss._scoring_svc_version_cache.clear()
    _ssa._enforce_threshold_cache.clear()
    _ssa._l2_enforce_cache.clear()
    yield
    _ss._analytics_cache.clear()
    _ss._inflight.clear()
    _ss._scoring_svc_version_cache.clear()
    _ssa._enforce_threshold_cache.clear()
    _ssa._l2_enforce_cache.clear()


def _make_app(*, analyst: bool = False) -> FastAPI:
    app = FastAPI()
    if analyst:

        @app.middleware("http")
        async def _inject_analyst(request: Request, call_next):
            request.state.analyst_session = MagicMock(session_id="sess-analyst-scoring")
            return await call_next(request)

    app.include_router(scoring_router)
    return app


def _admin_enabled_cfg(**scoring_overrides: Any) -> dict[str, Any]:
    scoring = {
        "enabled": True,
        "scoring_service_id": "compute_svc_123",
        "scoring_service_name": f"Session Scoring Service for {SVC}",
        "scoring_domain": "fos-test-scorer.edgecompute.app",
        "scoring_config_store_id": "cfg_store_123",
        "scoring_keys_store_id": "keys_store_123",
        "scoring_matrix_store_id": "matrix_store_123",
        "matrix_version": "2026-10-18",
        "deployed_package_sha": "pkg_sha_1",
        "deployed_vcl_sha": "vcl_sha_1",
        "operator_threshold": 75,
        "operator_threshold_set_at": "2026-10-18T12:00:00Z",
        "request_secret": "do-not-leak-secret",
    }
    scoring.update(scoring_overrides)
    return {
        "service_id": SVC,
        "fastly_api_key": "tok_admin_123",
        "scoring": scoring,
    }


@pytest.mark.usefixtures("_reset_scoring_caches")
class TestSessionScoringStatusAndComposites:
    @pytest.mark.parametrize("prefix", ["scoring"])
    def test_status_returns_enabled_state_and_strips_secrets(self, prefix: str):
        cfg = _admin_enabled_cfg()
        client = TestClient(_make_app(analyst=False))
        with (
            patch("backend.config.load_config", return_value=cfg),
            patch(
                "backend.provision.session_scoring_orchestrator.shipped_scorer_identity",
                return_value={"package_sha": "pkg_sha_1", "vcl_sha": "vcl_sha_1"},
            ),
            patch(
                "backend.core.fastly.client.get_active_version_info",
                return_value={"number": 7, "updated_at": "2026-10-18T12:00:00Z"},
            ),
        ):
            res = client.get(f"/api/services/{SVC}/{prefix}/status")

        assert res.status_code == 200
        body = res.json()
        assert body["enabled"] is True
        assert body["scoring_service_id"] == "compute_svc_123"
        assert body["scoring_active_version"] == 7
        assert body["scorer_drift"] is False
        assert "request_secret" not in body
        assert "do-not-leak-secret" not in res.text

    @pytest.mark.parametrize("prefix", ["scoring"])
    def test_config_composite_returns_bundled_controls(self, prefix: str):
        cfg = _admin_enabled_cfg()
        client = TestClient(_make_app(analyst=False))
        with (
            patch("backend.config.load_config", return_value=cfg),
            patch(
                "backend.provision.session_scoring_orchestrator.shipped_scorer_identity",
                return_value={"package_sha": "pkg_sha_1", "vcl_sha": "vcl_sha_1"},
            ),
            patch(
                "backend.core.fastly.client.get_active_version_info",
                return_value={"number": 7, "updated_at": "2026-10-18T12:00:00Z"},
            ),
        ):
            res = client.get(f"/api/services/{SVC}/{prefix}/config")

        assert res.status_code == 200
        body = res.json()
        assert body["status"]["enabled"] is True
        assert body["threshold"]["threshold"] == 75
        assert body["enforce_status_code"]["effective"] == 429
        assert body["exclude_regex"]["is_default"] is True


@pytest.mark.usefixtures("_reset_scoring_caches")
class TestSessionScoringThresholdAndEnforcement:
    @pytest.mark.parametrize("prefix", ["scoring"])
    def test_operator_threshold_get_and_put(self, prefix: str):
        cfg = _admin_enabled_cfg(operator_threshold=70)
        client = TestClient(_make_app(analyst=False))
        with (
            patch("backend.config.load_config", return_value=cfg),
            patch("backend.config.mutate_config") as mock_save,
            patch("backend.core.metadata.record_scoring_audit") as mock_audit,
        ):
            get_res = client.get(f"/api/services/{SVC}/{prefix}/threshold")
            assert get_res.status_code == 200
            assert get_res.json()["threshold"] == 70

            put_res = client.put(f"/api/services/{SVC}/{prefix}/threshold", json={"threshold": 85})
            assert put_res.status_code == 200
            assert put_res.json()["threshold"] == 85
            assert put_res.json()["enforced"] is False
            mock_save.assert_called_once()
            mock_audit.assert_called_once()

    @pytest.mark.parametrize("prefix", ["scoring"])
    def test_enforce_threshold_requires_confirm_and_updates_config_store(self, prefix: str):
        cfg = _admin_enabled_cfg()
        client = TestClient(_make_app(analyst=False))
        with (
            patch("backend.config.load_config", return_value=cfg),
            patch("backend.core.fastly.client.fastly", return_value={"item_value": "80"}) as mock_fastly,
            patch("backend.core.metadata.record_scoring_audit") as mock_audit,
        ):
            unconfirmed = client.put(f"/api/services/{SVC}/{prefix}/enforce-threshold", json={"threshold": 80})
            assert unconfirmed.status_code == 400

            confirmed = client.put(
                f"/api/services/{SVC}/{prefix}/enforce-threshold?confirm=true",
                json={"threshold": 80},
            )
            assert confirmed.status_code == 200
            body = confirmed.json()
            assert body["ok"] is True
            assert body["threshold"] == 80
            assert body["enforced"] is True
            mock_fastly.assert_called_once()
            mock_audit.assert_called_once()

    @pytest.mark.parametrize("prefix", ["scoring"])
    def test_l2_enforce_requires_confirm_and_updates_config_store(self, prefix: str):
        cfg = _admin_enabled_cfg()
        client = TestClient(_make_app(analyst=False))
        with (
            patch("backend.config.load_config", return_value=cfg),
            patch("backend.core.fastly.client.fastly", return_value={"item_value": "1"}),
            patch("backend.core.metadata.record_scoring_audit") as mock_audit,
        ):
            unconfirmed = client.put(f"/api/services/{SVC}/{prefix}/l2-enforce", json={"enabled": True})
            assert unconfirmed.status_code == 400

            confirmed = client.put(
                f"/api/services/{SVC}/{prefix}/l2-enforce?confirm=true",
                json={"enabled": True},
            )
            assert confirmed.status_code == 200
            body = confirmed.json()
            assert body["ok"] is True
            assert body["enabled"] is True
            mock_audit.assert_called_once()

    @pytest.mark.parametrize("prefix", ["scoring"])
    def test_exclude_regex_get_validate_and_put(self, prefix: str):
        cfg = _admin_enabled_cfg()
        client = TestClient(_make_app(analyst=False))
        with patch("backend.config.load_config", return_value=cfg):
            get_res = client.get(f"/api/services/{SVC}/{prefix}/exclude-regex")
            assert get_res.status_code == 200
            assert get_res.json()["is_default"] is True

        with patch.dict("os.environ", {"SCORING_REQUIRE_FALCO": "0"}):
            val_res = client.post(
                f"/api/services/{SVC}/{prefix}/exclude-regex/validate",
                json={"regex": r"\.(css|js|png)$"},
            )
            assert val_res.status_code == 200
            assert val_res.json()["ok"] is True

            with (
                patch("backend.config.load_config", return_value=cfg),
                patch(
                    "backend.provision.session_scoring_orchestrator.update_recv_exclusion_regex",
                    return_value={
                        "current": r"\.(css|js|png)$",
                        "effective_regex": r"\.(css|js|png)$",
                        "is_default": False,
                        "logging_service_active_version": 12,
                    },
                ),
                patch("backend.core.metadata.record_scoring_audit") as mock_audit,
            ):
                put_res = client.put(
                    f"/api/services/{SVC}/{prefix}/exclude-regex?confirm=true",
                    json={"regex": r"\.(css|js|png)$"},
                )
                assert put_res.status_code == 200
                assert put_res.json()["ok"] is True
                assert put_res.json()["is_default"] is False
                mock_audit.assert_called_once()

    @pytest.mark.parametrize("prefix", ["scoring"])
    def test_enforce_status_code_get_and_put(self, prefix: str):
        cfg = _admin_enabled_cfg()
        client = TestClient(_make_app(analyst=False))
        with patch("backend.config.load_config", return_value=cfg):
            get_res = client.get(f"/api/services/{SVC}/{prefix}/enforce-status-code")
            assert get_res.status_code == 200
            assert get_res.json()["effective"] == 429

            bad_res = client.put(
                f"/api/services/{SVC}/{prefix}/enforce-status-code?confirm=true",
                json={"status_code": 200},
            )
            assert bad_res.status_code == 400

            with (
                patch(
                    "backend.provision.session_scoring_orchestrator.update_enforce_status_code",
                    return_value={
                        "current": 403,
                        "effective_status_code": 403,
                        "is_default": False,
                        "logging_service_active_version": 13,
                    },
                ),
                patch("backend.core.metadata.record_scoring_audit") as mock_audit,
            ):
                put_res = client.put(
                    f"/api/services/{SVC}/{prefix}/enforce-status-code?confirm=true",
                    json={"status_code": 403},
                )
                assert put_res.status_code == 200
                assert put_res.json()["ok"] is True
                assert put_res.json()["effective_status_code"] == 403
                mock_audit.assert_called_once()


@pytest.mark.usefixtures("_reset_scoring_caches")
class TestSessionScoringMatrixAuditAndOperations:
    @pytest.mark.parametrize("prefix", ["scoring"])
    def test_matrix_versions_list_and_restore(self, prefix: str):
        cfg = _admin_enabled_cfg()
        client = TestClient(_make_app(analyst=False))
        with (
            patch("backend.config.load_config", return_value=cfg),
            patch(
                "backend.core.metadata.base.list_scoring_matrix_versions",
                return_value=[{"version": "2026-10-17", "saved_at": "2026-10-17T00:00:00Z", "size_bytes": 512}],
            ),
        ):
            list_res = client.get(f"/api/services/{SVC}/{prefix}/matrix-versions")
            assert list_res.status_code == 200
            assert list_res.json()["current_version"] == "2026-10-18"
            assert len(list_res.json()["versions"]) == 1

        with (
            patch("backend.config.load_config", return_value=cfg),
            patch("backend.config.mutate_config", return_value=cfg),
            patch(
                "backend.core.metadata.base.restore_scoring_matrix_version",
                return_value={"restored_version": "2026-10-17", "restored_at": "2026-10-19T08:00:00Z"},
            ),
            patch("backend.provision.session_scoring_orchestrator._write_matrix_to_kv"),
            patch("backend.core.metadata.record_scoring_audit") as mock_audit,
        ):
            restore_res = client.post(f"/api/services/{SVC}/{prefix}/matrix-versions/2026-10-17/restore?confirm=true")
            assert restore_res.status_code == 200
            body = restore_res.json()
            assert body["ok"] is True
            assert body["restored_version"] == "2026-10-17"
            assert body["matrix_kv_written"] is True
            mock_audit.assert_called_once()

    @pytest.mark.parametrize("prefix", ["scoring"])
    def test_rotate_key_and_audit_list(self, prefix: str):
        cfg = _admin_enabled_cfg()
        client = TestClient(_make_app(analyst=False))
        with (
            patch("backend.config.load_config", return_value=cfg),
            patch(
                "backend.provision.session_scoring_orchestrator.rotate_aes_key",
                return_value={"rotated_at": "2026-10-19T08:00:00Z", "previous_key_hex": "deadbeef"},
            ),
            patch("backend.core.metadata.record_scoring_audit") as mock_audit,
        ):
            rot_res = client.post(f"/api/services/{SVC}/{prefix}/rotate-key")
            assert rot_res.status_code == 200
            body = rot_res.json()
            assert body["ok"] is True
            assert body["previous_key_grace"] is True
            assert "deadbeef" not in rot_res.text
            mock_audit.assert_called_once()

        with (
            patch("backend.config.load_config", return_value=cfg),
            patch(
                "backend.core.metadata.list_scoring_audit",
                return_value=[
                    {
                        "id": 1,
                        "service_id": SVC,
                        "timestamp": "2026-10-19T08:00:00Z",
                        "action": "key_rotated",
                        "actor": "operator",
                        "details": {"previous_key_grace": True},
                    }
                ],
            ),
        ):
            audit_res = client.get(f"/api/services/{SVC}/{prefix}/audit?limit=50")
            assert audit_res.status_code == 200
            assert len(audit_res.json()["audit"]) == 1
            assert audit_res.json()["audit"][0]["action"] == "key_rotated"


@pytest.mark.usefixtures("_reset_scoring_caches")
class TestSessionScoringAdminRbacEnforcement:
    @pytest.mark.parametrize("prefix", ["scoring"])
    @pytest.mark.parametrize(
        ("method", "suffix", "payload"),
        [
            ("GET", "status", None),
            ("GET", "config", None),
            ("GET", "threshold", None),
            ("PUT", "threshold", {"threshold": 75}),
            ("GET", "enforce-threshold", None),
            ("PUT", "enforce-threshold", {"threshold": 80}),
            ("GET", "l2-enforce", None),
            ("PUT", "l2-enforce", {"enabled": True}),
            ("GET", "exclude-regex", None),
            ("PUT", "exclude-regex", {"regex": ""}),
            ("POST", "exclude-regex/validate", {"regex": ""}),
            ("GET", "enforce-status-code", None),
            ("PUT", "enforce-status-code", {"status_code": 429}),
            ("GET", "matrix-versions", None),
            ("POST", "matrix-versions/2026-10-18/restore", None),
            ("POST", "retrain", None),
            ("POST", "rotate-key", None),
            ("GET", "audit", None),
            ("GET", "evaluation/per-reason", None),
            ("POST", "enable", {"token": "tok"}),
            ("POST", "disable", {"token": "tok"}),
        ],
    )
    def test_analyst_blocked_at_middleware_and_route_dependency(
        self,
        prefix: str,
        method: str,
        suffix: str,
        payload: dict[str, Any] | None,
    ):
        path = f"/api/services/{SVC}/{prefix}/{suffix}"
        assert _is_blocked_path(path) is True

        client = TestClient(_make_app(analyst=True))
        if method == "GET":
            res = client.get(path)
        elif method == "PUT":
            res = client.put(path, json=payload)
        else:
            res = client.post(path, json=payload)

        assert res.status_code == 403
        assert res.json()["detail"]["error"] == "admin_only"


_SERVICE_ID = "svc-exclude-regex-test"


@pytest.fixture
def seeded_service(tmp_path, monkeypatch):
    """Per-test sandboxed configs dir with scoring enabled.

    The root conftest's ``isolate_metadata_db`` autouse fixture already
    creates ``tmp_path/configs`` and points svcconfig.CONFIGS_DIR there,
    so we just reuse that directory (mkdir would EEXIST otherwise).
    """
    cfg_dir = tmp_path / "configs"
    cfg_dir.mkdir(exist_ok=True)
    monkeypatch.setattr(svcconfig, "CONFIGS_DIR", cfg_dir)
    svcconfig.save_config(
        _SERVICE_ID,
        {
            "service_id": _SERVICE_ID,
            "name": "Test svc",
            "fastly_api_key": "stored-test-key",
            "fos_bucket": "test-bucket",
            "fos_region": "us-east-1",
            "scoring": {
                "enabled": True,
                "scoring_service_id": "sc-svc",
                "scoring_keys_store_id": "ks",
                "scoring_config_store_id": "cs",
                "request_secret": "test_secret_abc",
                "scoring_domain": "scorer.example.com",
                "scoring_service_name": "Test scoring service",
            },
        },
    )
    return cfg_dir


def test_get_returns_default_when_no_override(seeded_service):
    with TestClient(app) as c:
        r = c.get(f"/api/services/{_SERVICE_ID}/scoring/exclude-regex")
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["is_default"] is True
    assert body["current"] == ""
    assert body["default"]
    assert body["effective"] == body["default"]


def test_get_returns_override_when_persisted(seeded_service):
    cfg = svcconfig.load_config(_SERVICE_ID)
    cfg["scoring"]["exclude_url_regex"] = r"\.(css|js)$"
    svcconfig.save_config(_SERVICE_ID, cfg)

    with TestClient(app) as c:
        r = c.get(f"/api/services/{_SERVICE_ID}/scoring/exclude-regex")
    assert r.status_code == 200
    body = r.json()
    assert body["is_default"] is False
    assert body["current"] == r"\.(css|js)$"
    assert body["effective"] == r"\.(css|js)$"


def test_validate_returns_ok_for_clean_regex(seeded_service):
    """Dry-run validator with a syntactically valid + policy-clean regex
    returns ok=True. Drives the admin UI's on-blur lint affordance — no
    cfg writes, no Fastly calls."""
    with (
        TestClient(app) as c,
        patch.dict("os.environ", {"SCORING_REQUIRE_FALCO": "0"}),
    ):
        r = c.post(
            f"/api/services/{_SERVICE_ID}/scoring/exclude-regex/validate",
            json={"regex": r"\.(css|js)$"},
        )
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["ok"] is True
    assert isinstance(body["lint_warnings"], list)


def test_validate_returns_error_for_invalid_regex(seeded_service):
    """Operator typing an unbalanced regex sees ok=False with a structured
    reason — same shape the publish flow surfaces, so the on-blur UI can
    use one error renderer for both code paths."""
    with (
        TestClient(app) as c,
        patch.dict("os.environ", {"SCORING_REQUIRE_FALCO": "0"}),
    ):
        r = c.post(
            f"/api/services/{_SERVICE_ID}/scoring/exclude-regex/validate",
            json={"regex": "(unclosed"},
        )
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["ok"] is False
    assert body["reason"] == "invalid_regex"
    assert "error" in body and isinstance(body["error"], str)


def test_validate_returns_error_for_disallowed_quote(seeded_service):
    """Input-policy layer (length / quotes / control chars) fires before
    the regex compile and before falco — exercise that path too."""
    with (
        TestClient(app) as c,
        patch("backend.core.log_fields.shutil.which", return_value=None),
        patch.dict("os.environ", {"SCORING_REQUIRE_FALCO": "0"}),
    ):
        r = c.post(
            f"/api/services/{_SERVICE_ID}/scoring/exclude-regex/validate",
            json={"regex": 'foo"bar'},
        )
    assert r.status_code == 200
    body = r.json()
    assert body["ok"] is False
    assert body["reason"] == "disallowed_char"


def test_validate_does_not_persist_to_cfg(seeded_service):
    cfg_before = svcconfig.load_config(_SERVICE_ID)
    stored_before = (cfg_before.get("scoring") or {}).get("exclude_url_regex")

    with (
        TestClient(app) as c,
        patch.dict("os.environ", {"SCORING_REQUIRE_FALCO": "0"}),
    ):
        r = c.post(
            f"/api/services/{_SERVICE_ID}/scoring/exclude-regex/validate",
            json={"regex": r"^/healthz$"},
        )
    assert r.status_code == 200
    assert r.json()["ok"] is True

    cfg_after = svcconfig.load_config(_SERVICE_ID)
    stored_after = (cfg_after.get("scoring") or {}).get("exclude_url_regex")
    assert stored_after == stored_before, "validate must be read-only — cfg.scoring.exclude_url_regex changed"


def test_validate_rejects_non_string_body(seeded_service):
    """body.regex must be a string — int / null / array → 422 from the
    Pydantic body validator, matching the body/query validation
    classification (see commit 3c036cf)."""
    with TestClient(app) as c:
        r = c.post(
            f"/api/services/{_SERVICE_ID}/scoring/exclude-regex/validate",
            json={"regex": 42},
        )
    assert r.status_code == 422
    # Pydantic envelope is a list of error objects under detail; pin the
    # field name + the string-input expectation so a future schema change
    # surfaces here rather than masquerading as a generic 422.
    errors = r.json()["detail"]
    assert any(e.get("loc", [])[-1] == "regex" for e in errors)
    assert any("string" in e.get("msg", "").lower() for e in errors)


def test_get_reports_is_default_when_literal_default_stored(seeded_service):
    """enable_scoring persists the literal DEFAULT_ASSET_EXT_REGEX into
    cfg on first turn-on so the admin UI's textarea is pre-populated with
    something to edit (the previous null sentinel produced an empty box).
    The GET must still report ``is_default=True`` in that case, otherwise
    the UI would mislabel a fresh-from-enable service as
    "currently custom override" the moment scoring is turned on."""
    from backend.provision.session_scoring_orchestrator import DEFAULT_ASSET_EXT_REGEX

    cfg = svcconfig.load_config(_SERVICE_ID)
    cfg["scoring"]["exclude_url_regex"] = DEFAULT_ASSET_EXT_REGEX
    svcconfig.save_config(_SERVICE_ID, cfg)

    with TestClient(app) as c:
        r = c.get(f"/api/services/{_SERVICE_ID}/scoring/exclude-regex")
    assert r.status_code == 200
    body = r.json()
    assert body["is_default"] is True, "stored value equals the bundled default → must report is_default=True"
    assert body["current"] == DEFAULT_ASSET_EXT_REGEX
    assert body["effective"] == DEFAULT_ASSET_EXT_REGEX


def test_put_without_confirm_rejected(seeded_service):
    with TestClient(app) as c:
        r = c.put(
            f"/api/services/{_SERVICE_ID}/scoring/exclude-regex",
            params={"token": "stored-test-key"},
            json={"regex": r"\.css$"},
        )
    assert r.status_code == 400
    assert "confirm=true" in r.json()["detail"]["error"]


def test_put_without_token_rejected(seeded_service):
    cfg = svcconfig.load_config(_SERVICE_ID)
    cfg.pop("fastly_api_key", None)
    svcconfig.save_config(_SERVICE_ID, cfg)

    with (
        TestClient(app) as c,
        patch("backend.provision.session_scoring_orchestrator.update_recv_exclusion_regex") as mock_upd,
    ):
        r = c.put(
            f"/api/services/{_SERVICE_ID}/scoring/exclude-regex",
            params={"confirm": "true"},
            json={"regex": r"\.css$"},
        )
    assert r.status_code == 400
    assert "token" in r.json()["detail"]["error"].lower()
    mock_upd.assert_not_called()


def test_put_uses_stored_token_fallback_when_token_omitted(seeded_service):
    fake_result = {
        "effective_regex": r"\.css$",
        "is_default": False,
        "logging_service_active_version": 9,
    }
    with (
        TestClient(app) as c,
        patch.dict("os.environ", {"SCORING_REQUIRE_FALCO": "0"}),
        patch(
            "backend.provision.session_scoring_orchestrator.update_recv_exclusion_regex",
            return_value=fake_result,
        ) as mock_upd,
        patch("backend.core.metadata.record_scoring_audit"),
    ):
        r = c.put(
            f"/api/services/{_SERVICE_ID}/scoring/exclude-regex",
            params={"confirm": "true"},
            json={"regex": r"\.css$"},
        )
    assert r.status_code == 200, r.text
    mock_upd.assert_called_once()
    assert (
        mock_upd.call_args.kwargs.get("fastly_api_key") == "stored-test-key"
        or "stored-test-key" in mock_upd.call_args.args
    )


def test_put_with_disallowed_quote_rejected(seeded_service):
    with (
        TestClient(app) as c,
        patch("backend.core.log_fields.shutil.which", return_value=None),
        # Disable falco-required so validation flows on its input-layer reject.
        patch.dict("os.environ", {"SCORING_REQUIRE_FALCO": "0"}),
    ):
        r = c.put(
            f"/api/services/{_SERVICE_ID}/scoring/exclude-regex",
            params={"token": "stored-test-key", "confirm": "true"},
            json={"regex": 'foo"bar'},
        )
    assert r.status_code == 400
    body = r.json()
    assert body["detail"]["reason"] == "disallowed_char"


def test_put_with_invalid_regex_rejected(seeded_service):
    with (
        TestClient(app) as c,
        patch.dict("os.environ", {"SCORING_REQUIRE_FALCO": "0"}),
    ):
        r = c.put(
            f"/api/services/{_SERVICE_ID}/scoring/exclude-regex",
            params={"token": "stored-test-key", "confirm": "true"},
            json={"regex": "(unclosed"},
        )
    assert r.status_code == 400
    assert r.json()["detail"]["reason"] == "invalid_regex"


def test_put_when_scoring_disabled_rejected(seeded_service):
    cfg = svcconfig.load_config(_SERVICE_ID)
    cfg["scoring"]["enabled"] = False
    svcconfig.save_config(_SERVICE_ID, cfg)

    with TestClient(app) as c:
        r = c.put(
            f"/api/services/{_SERVICE_ID}/scoring/exclude-regex",
            params={"token": "stored-test-key", "confirm": "true"},
            json={"regex": r"\.css$"},
        )
    assert r.status_code == 400
    assert "not enabled" in r.json()["detail"]["error"]


def test_put_happy_path_with_stubbed_orchestrator(seeded_service):
    """Full pipeline: input validation passes, validator passes (falco
    skipped via env), orchestrator stubbed → audit log entry written →
    200 OK."""
    fake_result = {
        "effective_regex": r"\.css$",
        "is_default": False,
        "logging_service_active_version": 42,
    }
    with (
        TestClient(app) as c,
        patch.dict("os.environ", {"SCORING_REQUIRE_FALCO": "0"}),
        patch(
            "backend.provision.session_scoring_orchestrator.update_recv_exclusion_regex",
            return_value=fake_result,
        ) as stub_update,
        patch("backend.core.metadata.record_scoring_audit") as stub_audit,
    ):
        r = c.put(
            f"/api/services/{_SERVICE_ID}/scoring/exclude-regex",
            params={"token": "stored-test-key", "confirm": "true"},
            json={"regex": r"\.css$"},
        )
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["ok"] is True
    assert body["is_default"] is False
    assert body["effective_regex"] == r"\.css$"
    assert body["logging_service_active_version"] == 42
    stub_update.assert_called_once()
    stub_audit.assert_called_once()
    call = stub_audit.call_args
    assert call.args[1] == "scoring_exclude_regex_changed"


def test_put_reset_to_default(seeded_service):
    cfg = svcconfig.load_config(_SERVICE_ID)
    cfg["scoring"]["exclude_url_regex"] = r"\.(prior|custom)$"
    svcconfig.save_config(_SERVICE_ID, cfg)

    fake_result = {
        "effective_regex": "...DEFAULT...",
        "is_default": True,
        "logging_service_active_version": 43,
    }
    with (
        TestClient(app) as c,
        patch.dict("os.environ", {"SCORING_REQUIRE_FALCO": "0"}),
        patch(
            "backend.provision.session_scoring_orchestrator.update_recv_exclusion_regex",
            return_value=fake_result,
        ),
        patch("backend.core.metadata.record_scoring_audit"),
    ):
        r = c.put(
            f"/api/services/{_SERVICE_ID}/scoring/exclude-regex",
            params={"token": "stored-test-key", "confirm": "true"},
            json={"regex": ""},
        )
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["is_default"] is True
    assert "Reset to default" in body["message"]


def test_scoring_vcl_excludes_query_params():
    import re

    from backend.provision.session_scoring_orchestrator import DEFAULT_ASSET_EXT_REGEX

    pattern = re.compile(DEFAULT_ASSET_EXT_REGEX, re.IGNORECASE)

    assert pattern.search("/static/logo.png")
    assert pattern.search("/assets/styles.css")
    assert pattern.search("/js/app.js?v=1.2")

    assert not pattern.search("/api/v1/login?file=.png")
    assert not pattern.search("/api/v1/user?bypass=.css")
    assert not pattern.search("/index.html?extension=.js")


@pytest.mark.security_regression
def test_validate_rejects_vcl_control_chars(seeded_service):
    """Control characters (\\x00-\\x08, \\x0a-\\x1f, \\x7f) are disallowed
    because they can break VCL string literals or confuse Fastly's VCL
    compiler. The double-quote case is covered by the existing
    ``test_validate_returns_error_for_disallowed_quote``; this test
    covers the remaining metacharacters."""
    with (
        TestClient(app) as c,
        patch.dict("os.environ", {"SCORING_REQUIRE_FALCO": "0"}),
    ):
        for ch, label in [
            ("\x00", "null byte"),
            ("\n", "newline"),
            ("\x7f", "DEL"),
        ]:
            r = c.post(
                f"/api/services/{_SERVICE_ID}/scoring/exclude-regex/validate",
                json={"regex": f"foo{ch}bar"},
            )
            assert r.status_code == 200, f"{label}: unexpected status {r.status_code}"
            body = r.json()
            assert body["ok"] is False, f"{label}: should be rejected"
            assert body["reason"] == "disallowed_char", f"{label}: wrong reason {body.get('reason')}"


@pytest.mark.security_regression
def test_put_rejects_vcl_control_char_injection(seeded_service):
    with (
        TestClient(app) as c,
        patch.dict("os.environ", {"SCORING_REQUIRE_FALCO": "0"}),
    ):
        r = c.put(
            f"/api/services/{_SERVICE_ID}/scoring/exclude-regex",
            params={"token": "stored-test-key", "confirm": "true"},
            json={"regex": "foo\nbar"},
        )
    assert r.status_code == 400
    assert r.json()["detail"]["reason"] == "disallowed_char"


@pytest.mark.security_regression
def test_validate_rejects_catastrophic_backtracking_vector(seeded_service):
    """Classic ReDoS patterns like ``(a+)+$`` must be rejected offline even when falco is absent."""
    with (
        TestClient(app) as c,
        patch.dict("os.environ", {"SCORING_REQUIRE_FALCO": "0"}),
    ):
        r = c.post(
            f"/api/services/{_SERVICE_ID}/scoring/exclude-regex/validate",
            json={"regex": "(a+)+$"},
        )
    assert r.status_code == 200
    body = r.json()
    assert body["ok"] is False
    assert body["reason"] == "redos"


def test_rotate_key_happy_path(seeded_service):
    fake_result = {
        "rotated_at": "2026-07-08T12:00:00Z",
        "previous_key_hex": "deadbeef",
    }
    with (
        TestClient(app) as c,
        patch(
            "backend.provision.session_scoring_orchestrator.rotate_aes_key",
            return_value=fake_result,
        ) as stub_rotate,
        patch("backend.core.metadata.record_scoring_audit") as stub_audit,
    ):
        r = c.post(
            f"/api/services/{_SERVICE_ID}/scoring/rotate-key",
            headers={"token": "stored-test-key"},
        )
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["ok"] is True
    assert body["rotated_at"] == "2026-07-08T12:00:00Z"
    assert body["previous_key_grace"] is True
    assert "message" in body
    stub_rotate.assert_called_once()
    stub_audit.assert_called_once()
    assert stub_audit.call_args.args[1] == "key_rotated"


def test_rotate_key_when_scoring_disabled(seeded_service):
    cfg = svcconfig.load_config(_SERVICE_ID)
    cfg["scoring"]["enabled"] = False
    svcconfig.save_config(_SERVICE_ID, cfg)

    with TestClient(app) as c:
        r = c.post(
            f"/api/services/{_SERVICE_ID}/scoring/rotate-key",
            headers={"token": "stored-test-key"},
        )
    assert r.status_code == 400
    assert "not enabled" in r.json()["detail"]["error"]


_HDR = {"x-fastly-service-id": MOCK_SERVICE_ID}


def _install_sessions_high_scale(monkeypatch, source, *, ip: str, n: int, start_dt: datetime, end_dt: datetime):
    from backend.utils.bounded_cache import CacheRegistry

    CacheRegistry.clear_all()
    start_ts = start_dt.strftime("%Y-%m-%dT%H:%M:%S+00:00")
    end_ts = end_dt.strftime("%Y-%m-%dT%H:%M:%S+00:00")

    def _execute(sql, params=None):
        p = params or {}
        if "/* sessions:page */" in sql:
            return [
                {
                    "ip": ip,
                    "ja4": "",
                    "session_start": start_ts,
                    "session_end": end_ts,
                    "req_count": n,
                    "unique_urls": 1,
                    "reqs_4xx": 0,
                    "reqs_5xx": 0,
                    "total_bytes": 1000,
                    "edge_count": n,
                    "shield_count": 0,
                    "flagged": False,
                    "is_streaming": False,
                    "total_sessions": 1,
                }
            ]
        if "/* sessions:detail */" in sql:
            q_start = p.get("start_time")
            q_end = p.get("end_time")
            if (
                p.get("ip") == ip
                and isinstance(q_start, datetime)
                and isinstance(q_end, datetime)
                and q_start <= start_dt <= q_end
            ):
                return [
                    {
                        "ip": ip,
                        "ja4": "",
                        "timestamp": start_ts,
                        "country": "US",
                        "url": "/",
                        "status": 200,
                        "method": "GET",
                        "protocol": "HTTP/2",
                        "resp_bytes": 200,
                        "tcp_rtt": 10.0,
                        "edge": "1",
                        "edge_sid": "sid1",
                        "ua": "Mozilla",
                        "asn": 15169,
                    }
                ]
            return []
        return []

    svc = SimpleNamespace(
        service_id=source["service_id"],
        client=SimpleNamespace(execute=_execute),
    )
    monkeypatch.setattr(
        "backend.high_scale.ingest_controller.get_high_scale_service_registry",
        lambda: SimpleNamespace(resolve=lambda sid: svc if sid == source["service_id"] else None),
    )
    return start_ts


def _seed(monkeypatch, source, ip="10.0.0.1", n=10):
    now = datetime.now(UTC).replace(microsecond=0)
    _install_sessions_high_scale(
        monkeypatch,
        source,
        ip=ip,
        n=n,
        start_dt=now - timedelta(minutes=40),
        end_dt=now - timedelta(minutes=30),
    )


def _seed_zero_width(monkeypatch, source, ip="10.0.0.9", n=5):
    """Seed a single-request session: every log shares ONE timestamp so the
    aggregated session has session_start == session_end (a zero-width window).
    Returns the pinned timestamp."""
    pinned_dt = (datetime.now(UTC) - timedelta(minutes=30)).replace(microsecond=0)
    return _install_sessions_high_scale(
        monkeypatch,
        source,
        ip=ip,
        n=n,
        start_dt=pinned_dt,
        end_dt=pinned_dt,
    )


def _window():
    now = datetime.now(UTC)
    return (now - timedelta(hours=2)).isoformat(), now.isoformat()


def _use_analyst(source, *, mask_ips: bool):
    """Re-point build_request_context to inject an analyst session into ctx.
    (The local TestClient socket path classifies as admin in the middleware, so
    we exercise the router's analyst branch via the injected ctx.analyst_session.)"""
    session = SimpleNamespace(service_ids=[source["service_id"]], pii_policy={"mask_ips": mask_ips})
    app.dependency_overrides[build_request_context] = override_request_context(source=source, session=session)


def _list_first_token(client):
    r = client.post("/api/sessions", headers=_HDR, json={})
    assert r.status_code == 200, r.text
    sessions = r.json()["sessions"]
    assert sessions, "expected at least one session row from seeded data"
    return sessions[0]


def test_list_attaches_session_token(client, monkeypatch, test_service_source):
    _seed(monkeypatch, test_service_source)
    row = _list_first_token(client)
    assert row.get("session_token"), "session_token missing/empty on list row"
    assert "10.0.0.1" not in row["session_token"]


def test_token_resolves_detail(client, monkeypatch, test_service_source):
    _seed(monkeypatch, test_service_source)
    row = _list_first_token(client)
    r = client.post("/api/sessions/detail", headers=_HDR, json={"session_token": row["session_token"]})
    assert r.status_code == 200, r.text
    body = r.json()
    assert body["data"], "token-keyed detail returned no rows"


def test_invalid_token_returns_400(client, monkeypatch, test_service_source):
    _seed(monkeypatch, test_service_source)
    r = client.post("/api/sessions/detail", headers=_HDR, json={"session_token": "garbage.token"})
    assert r.status_code == 400, r.text
    assert r.json()["detail"]["error"] == "session_token_invalid"


def test_zero_width_session_detail_via_token(client, monkeypatch, test_service_source):
    """A single-request session (session_start == session_end) must still
    resolve detail rows. Previously the time clamp rejected the zero-width
    window with 400 'time_range_empty' and the modal showed 'No results'.
    The detail handler clamps a narrow window before restoring the exact instant."""
    _seed_zero_width(monkeypatch, test_service_source)
    row = _list_first_token(client)
    assert row["session_start"] == row["session_end"], "fixture should produce a zero-width session"
    r = client.post("/api/sessions/detail", headers=_HDR, json={"session_token": row["session_token"]})
    assert r.status_code == 200, r.text
    assert r.json()["data"], "zero-width session detail returned no rows"


def test_zero_width_session_detail_via_raw_ip(client, monkeypatch, test_service_source):
    """Zero-width details also work with raw IPs, not just tokens."""
    _seed_zero_width(monkeypatch, test_service_source)
    row = _list_first_token(client)
    r = client.post(
        "/api/sessions/detail",
        headers=_HDR,
        json={"ip": row["ip"], "start_time": row["session_start"], "end_time": row["session_end"]},
    )
    assert r.status_code == 200, r.text
    assert r.json()["data"], "zero-width session detail (raw ip) returned no rows"


@pytest.mark.security_regression
@pytest.mark.parametrize("raw_ip", ["10.0.0.1", "10.0.0.xxx"])
def test_masking_analyst_raw_ip_rejected(client, monkeypatch, test_service_source, raw_ip):
    """A masking analyst supplying a raw OR masked top-level ip (no token) is
    rejected with 403 — accepting it would be a presence oracle (the masked
    value can never match; a raw value would probe for a guessed real IP)."""
    _seed(monkeypatch, test_service_source)
    _use_analyst(test_service_source, mask_ips=True)
    start, end = _window()
    r = client.post(
        "/api/sessions/detail",
        headers=_HDR,
        json={"ip": raw_ip, "start_time": start, "end_time": end},
    )
    assert r.status_code == 403, r.text
    assert r.json()["detail"]["error"] == "pii_policy_violation"


@pytest.mark.security_regression
def test_masking_analyst_token_returns_rows(client, monkeypatch, test_service_source):
    _seed(monkeypatch, test_service_source)
    _use_analyst(test_service_source, mask_ips=True)
    row = _list_first_token(client)
    r = client.post("/api/sessions/detail", headers=_HDR, json={"session_token": row["session_token"]})
    assert r.status_code == 200, r.text
    assert r.json()["data"], "masking analyst token-keyed detail returned no rows"


@pytest.mark.security_regression
def test_non_masking_analyst_raw_ip_allowed(client, monkeypatch, test_service_source):
    _seed(monkeypatch, test_service_source)
    _use_analyst(test_service_source, mask_ips=False)
    start, end = _window()
    r = client.post(
        "/api/sessions/detail",
        headers=_HDR,
        json={"ip": "10.0.0.1", "start_time": start, "end_time": end},
    )
    assert r.status_code == 200, r.text
    assert r.json()["data"], "non-masking analyst raw-ip detail returned no rows"


@pytest.mark.security_regression
def test_detail_body_ip_column_is_masked_by_policy():
    """Pins that the detail response shape ({"data":[{"ip":...}], "columns":[...]})
    is caught by apply_pii_policy's key-name masking — the invariant that keeps
    raw IPs out of a masking analyst's detail body once rows are returned. If a
    future change aliases the ip column out of IP_FAMILY_KEYS this fails."""
    body = {
        "columns": ["ip", "url"],
        "data": [
            {"ip": "203.0.113.45", "url": "/a"},
            {"ip": "198.51.100.7", "url": "/b"},
        ],
    }
    masked = apply_pii_policy(body, {"mask_ips": True})
    assert [r["ip"] for r in masked["data"]] == ["203.0.113.xxx", "198.51.100.xxx"]
    assert [r["url"] for r in masked["data"]] == ["/a", "/b"]


@pytest.mark.security_regression
def test_detail_body_cookie_session_is_redacted_by_policy():
    """Phase-4 Track C added `cookie_session` — a hashed per-client session id
    captured at the edge. It is client PII, so a mask_ips analyst viewing raw
    /logs or /query rows must NOT see the hash. apply_pii_policy redacts the
    cookie_session column (SESSION_ID_KEYS) wholesale; if a future change drops
    it from the masked set this fails."""
    body = {
        "columns": ["ip", "cookie_session", "url"],
        "data": [
            {"ip": "203.0.113.45", "cookie_session": "a1b2c3d4deadbeef", "url": "/a"},
            {"ip": "198.51.100.7", "cookie_session": "", "url": "/b"},
        ],
    }
    masked = apply_pii_policy(body, {"mask_ips": True})
    assert [r["cookie_session"] for r in masked["data"]] == ["[redacted]", ""]
    assert all("deadbeef" not in str(r.get("cookie_session")) for r in masked["data"])
    assert [r["ip"] for r in masked["data"]] == ["203.0.113.xxx", "198.51.100.xxx"]
    assert [r["url"] for r in masked["data"]] == ["/a", "/b"]


@pytest.mark.security_regression
def test_aggregates_topn_cookie_session_value_is_redacted_by_policy():
    """/api/dashboard/aggregates top-N panels carry the dimension value under a
    generic ``value`` key nested as ``data[<field>]["top"][i]["value"]`` — the
    field name is the PARENT key, not the cell key. Pins that apply_pii_policy
    threads that field context so a cookie_session top-N cell is redacted (a
    mask_ips analyst must not read raw session hashes off the Top card) while
    the IP top-N cell stays masked (unchanged) and url stays verbatim."""
    body = {
        "data": {
            "ip": {"top": [{"value": "203.0.113.45", "count": 9}], "total": 9},
            "cookie_session": {
                "top": [{"value": "a1b2c3d4deadbeef", "count": 7}, {"value": "", "count": 1}],
                "total": 8,
            },
            "url": {"top": [{"value": "/login", "count": 5}], "total": 5},
        }
    }
    masked = apply_pii_policy(body, {"mask_ips": True})
    cs_top = masked["data"]["cookie_session"]["top"]
    assert [c["value"] for c in cs_top] == ["[redacted]", ""]
    assert "deadbeef" not in str(masked["data"]["cookie_session"])
    assert masked["data"]["ip"]["top"][0]["value"] == "203.0.113.xxx"
    assert masked["data"]["url"]["top"][0]["value"] == "/login"


@pytest.mark.security_regression
def test_field_values_cookie_session_is_redacted_by_policy():
    """/api/dashboard/field-values names its column in a SIBLING ``field`` key
    (``{"field": "cookie_session", "values": [{"value": <hash>}]}``), not the
    parent key. Pins that apply_pii_policy resolves that sibling so the distinct
    cookie_session values are redacted — otherwise a mask_ips analyst could
    enumerate every raw session hash via the value picker."""
    body = {
        "field": "cookie_session",
        "values": [
            {"value": "a1b2c3d4deadbeef", "count": 12},
            {"value": "", "count": 3},
        ],
    }
    masked = apply_pii_policy(body, {"mask_ips": True})
    assert [v["value"] for v in masked["values"]] == ["[redacted]", ""]
    assert "deadbeef" not in str(masked)
    assert masked["field"] == "cookie_session"


@pytest.mark.security_regression
def test_field_values_ip_is_masked_by_policy():
    """/api/dashboard/field-values with field=ip names the column in the SIBLING
    ``field`` key, so the raw distinct IP ``value`` cells slipped past the
    key-name masker — a mask_ips analyst could enumerate every raw client IP via
    the value picker. Pins that apply_pii_policy resolves the sibling ``field``
    for IP columns too and value-shape masks the cells (non-IP values verbatim)."""
    body = {
        "field": "ip",
        "values": [
            {"value": "203.0.113.45", "count": 12},
            {"value": "198.51.100.7", "count": 3},
        ],
    }
    masked = apply_pii_policy(body, {"mask_ips": True})
    assert [v["value"] for v in masked["values"]] == ["203.0.113.xxx", "198.51.100.xxx"]
    url_body = {"field": "url", "values": [{"value": "/a"}, {"value": "1.2.3.4"}]}
    assert [v["value"] for v in apply_pii_policy(url_body, {"mask_ips": True})["values"]] == ["/a", "1.2.3.4"]


def test_sessions_with_range_token(client, monkeypatch, test_service_source):
    _seed(monkeypatch, test_service_source, ip="10.0.0.42", n=5)
    r = client.post(
        "/api/sessions",
        headers=_HDR,
        json={"range_token": "1h"},
    )
    assert r.status_code == 200, r.text
    data = r.json()
    assert "sessions" in data
    assert any(s["ip"] == "10.0.0.42" for s in data["sessions"])


def test_sessions_telemetry_attribution(client, test_service_source, monkeypatch):
    captured_contexts = []
    import backend.routers.session_scoring.scoring_analytics as sess_mod

    orig_scope = sess_mod.process_context_scope

    def mock_scope(ctx_name):
        captured_contexts.append(ctx_name)
        return orig_scope(ctx_name)

    monkeypatch.setattr(sess_mod, "process_context_scope", mock_scope)
    _seed(monkeypatch, test_service_source, ip="10.0.0.55", n=5)

    r = client.post("/api/sessions", headers=_HDR, json={"range_token": "1h"})
    assert r.status_code == 200
    assert "sessions:list" in captured_contexts

    row = r.json()["sessions"][0]
    token = row["session_token"]
    r_detail = client.post("/api/sessions/detail", headers=_HDR, json={"session_token": token})
    assert r_detail.status_code == 200
    assert "sessions:detail" in captured_contexts


def test_sessions_stale_view_retry_wrapped(client, test_service_source, monkeypatch):
    import backend.high_scale.sessions as hs_sess_mod

    called = []
    orig_sessions = hs_sess_mod.sessions_endpoint

    def mock_hs_sessions(service, req, start_time, end_time):
        called.append(True)
        return orig_sessions(service, req, start_time, end_time)

    monkeypatch.setattr(hs_sess_mod, "sessions_endpoint", mock_hs_sessions)
    _seed(monkeypatch, test_service_source, ip="10.0.0.99", n=2)
    r = client.post("/api/sessions", headers=_HDR, json={})
    assert r.status_code == 200
    assert called, "backend.high_scale.sessions.sessions_endpoint should be called by sessions_endpoint"


def test_scoring_health_cache_does_not_leak_l2_enforce_across_roles(monkeypatch):
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from backend.routers.session_scoring import router as scoring_router

    app = FastAPI()
    app.include_router(scoring_router)

    current_analyst = {"session": None}

    @app.middleware("http")
    async def _inject_role(request, call_next):
        request.state.analyst_session = current_analyst["session"]
        return await call_next(request)

    sample_row = {
        "total_edge_rows": 100,
        "scored_rows": 80,
        "distinct_sids": 20,
        "avg_score": 15.0,
        "p50_score": 10.0,
        "p95_score": 40.0,
        "max_score": 80,
        "scorer_errors": 0,
        "l2_evaluated": 50,
        "l2_high_count": 5,
        "top_reasons": [],
        "fail_open_breakdown": [],
    }
    l2_stub = {
        "available": True,
        "enabled": True,
        "l2_enabled_at": 1700000000,
        "days_since_optin": 5.0,
        "ramp_progress": 1.0,
        "fully_ramped": True,
        "warmup_days_remaining": 0.0,
        "scoring_enabled_at": 1699000000,
        "deployment_age_days": 15.0,
        "ready": True,
        "ramp_days": 3.0,
        "readiness_days": 7.0,
    }
    monkeypatch.setattr(
        "backend.routers.session_scoring.scoring_analytics._enforce_scoring_service_scope",
        lambda *_a, **_kw: None,
    )
    monkeypatch.setattr("backend.routers.session_scoring.scoring_analytics._table_columns", lambda _sid: set())
    monkeypatch.setattr(
        "backend.routers.session_scoring.scoring_analytics.query_logs",
        lambda _sid, _sql, *_a, **_kw: [sample_row],
    )
    monkeypatch.setattr(
        "backend.routers.session_scoring.scoring_analytics.l2_enforce_readiness_block",
        lambda _sid: l2_stub,
    )

    with TestClient(app) as c:
        r_admin = c.get(
            "/api/services/svc1/scoring/health", params={"since_hours": 1, "end_time": "2026-12-08T12:00:00Z"}
        )
        assert r_admin.status_code == 200
        assert r_admin.json()["l2_enforce"] == l2_stub

        analyst_stub = SimpleNamespace(
            role="analyst",
            service_ids=["svc1"],
            query_start_time=None,
            query_end_time=None,
            query_window_hours=None,
        )
        current_analyst["session"] = analyst_stub
        r_analyst = c.get(
            "/api/services/svc1/scoring/health", params={"since_hours": 1, "end_time": "2026-12-08T12:00:00Z"}
        )
        assert r_analyst.status_code == 200
        assert r_analyst.json()["l2_enforce"] is None

        # Also verify the reverse direction (analyst first, then admin).
        current_analyst["session"] = analyst_stub
        r_analyst2 = c.get(
            "/api/services/svc1/scoring/health", params={"since_hours": 2, "end_time": "2026-12-08T12:00:00Z"}
        )
        assert r_analyst2.status_code == 200 and r_analyst2.json()["l2_enforce"] is None

        current_analyst["session"] = None
        r_admin2 = c.get(
            "/api/services/svc1/scoring/health", params={"since_hours": 2, "end_time": "2026-12-08T12:00:00Z"}
        )
        assert r_admin2.status_code == 200 and r_admin2.json()["l2_enforce"] == l2_stub


@pytest.mark.no_postgres
@pytest.mark.usefixtures("_clear_analytics_cache_between_tests")
def test_scoring_health_runs_snapshot_reasons_and_l2_enforce_concurrently(monkeypatch):
    import threading

    _ss._analytics_cache.clear()
    barrier = threading.Barrier(3, timeout=2.0)

    def _fake_query_logs(_sid: str, sql: str, _params=()):
        if "ARRAY JOIN" in sql:
            barrier.wait()
            return [{"reason": "cookie-missing", "count": 5}]
        barrier.wait()
        return [
            {
                "total_edge_rows": 100,
                "scored_rows": 40,
                "distinct_sids": 10,
                "avg_score": 30.0,
                "p50_score": 25.0,
                "p95_score": 80.0,
                "max_score": 95,
                "scorer_errors": 0,
                "l2_evaluated": 20,
                "l2_high_count": 2,
            }
        ]

    def _fake_l2(_sid: str):
        barrier.wait()
        return {"available": True, "enabled": False}

    from backend.routers.session_scoring import scoring_analytics as _sa

    monkeypatch.setattr(_sa, "_enforce_scoring_service_scope", lambda *_a, **_kw: None)
    monkeypatch.setattr(_sa, "_table_columns", lambda _sid: set())
    monkeypatch.setattr(_sa, "query_logs", _fake_query_logs)
    monkeypatch.setattr(_sa, "l2_enforce_readiness_block", _fake_l2)

    out = _ss.scoring_health(request=_fake_request(None), service_id="svc-par-health", since_hours=24)
    assert out["scored_rows"] == 40
    assert out["top_reasons"] == [{"reason": "cookie-missing", "count": 5}]
    assert out["l2_enforce"] == {"available": True, "enabled": False}

    _ss._analytics_cache.clear()

    def _failing_reason_query(_sid: str, sql: str, _params=()):
        if "ARRAY JOIN" in sql:
            raise RuntimeError("reason query failed")
        return [
            {
                "total_edge_rows": 10,
                "scored_rows": 5,
                "distinct_sids": 2,
                "avg_score": 10.0,
                "p50_score": 10.0,
                "p95_score": 10.0,
                "max_score": 10,
                "scorer_errors": 0,
                "l2_evaluated": 0,
                "l2_high_count": 0,
            }
        ]

    monkeypatch.setattr(_sa, "query_logs", _failing_reason_query)
    monkeypatch.setattr(_sa, "l2_enforce_readiness_block", lambda _sid: {"available": False})
    with pytest.raises(RuntimeError, match="reason query failed"):
        _ss.scoring_health(request=_fake_request(None), service_id="svc-par-health", since_hours=24)


@pytest.mark.no_postgres
@pytest.mark.usefixtures("_clear_analytics_cache_between_tests")
def test_scoring_analytics_composite_coalesces_aggregates_and_runs_concurrently(monkeypatch):
    import threading

    _ss._analytics_cache.clear()
    _ss._reconstruct_labeled_sessions_cache.clear()
    sql_calls: list[str] = []
    session_event_calls = 0
    barrier = threading.Barrier(2, timeout=2.0)

    def _fake_query_logs(_sid: str, sql: str, _params=()):
        nonlocal session_event_calls
        sql_calls.append(sql)
        if "scoring:composite" in sql:
            barrier.wait()
            return [
                {
                    "g_dist": 0,
                    "g_comp": 1,
                    "g_lat": 1,
                    "hour": "2026-12-11 10:00:00",
                    "bucket": "75-100",
                    "compliance": None,
                    "dist_count": 12,
                },
                {
                    "g_dist": 1,
                    "g_comp": 0,
                    "g_lat": 1,
                    "hour": "2026-12-11 10:00:00",
                    "bucket": None,
                    "compliance": "ok",
                    "comp_count": 15,
                },
                {
                    "g_dist": 1,
                    "g_comp": 1,
                    "g_lat": 0,
                    "lat_bucket": "2026-12-11 10:00:00",
                    "scored_count": 12,
                    "fail_open_count": 1,
                    "total_count": 20,
                },
                {
                    "g_dist": 1,
                    "g_comp": 1,
                    "g_lat": 1,
                    "lat_bucket": None,
                    "total_edge_rows": 20,
                    "scored_rows": 12,
                    "distinct_sids": 4,
                    "avg_score": 55.0,
                    "p50_score": 50.0,
                    "p95_score": 90.0,
                    "max_score": 95,
                    "scorer_errors": 1,
                    "l2_evaluated": 10,
                    "l2_high_count": 2,
                    "reason_map": [["cookie-missing"], [4]],
                },
            ]
        if "ORDER BY edge_score DESC" in sql:
            return [{"timestamp": "2026-12-11 10:00:00", "edge_sid": "s1", "edge_score": 95}]
        if "WHERE edge_sid IN" in sql:
            session_event_calls += 1
            barrier.wait()
            return [
                {
                    "edge_sid": f"{lbl}{i}",
                    "ts": "2026-12-11 10:00:00",
                    "url": "/",
                    "status": 200,
                    "ip": "198.51.100.1",
                    "ua": "Mozilla/5.0",
                    "edge_score": 10 if lbl == "good" else 90,
                    "edge_cookie_compliance": "ok",
                    "edge_score_reason": "cookie-missing",
                }
                for lbl in ("good", "bad")
                for i in range(3)
            ]
        raise AssertionError(f"Unexpected SQL call: {sql}")

    fake_labels = [{"id": i, "sid": f"good{i}", "label": "good"} for i in range(3)] + [
        {"id": 10 + i, "sid": f"bad{i}", "label": "bad"} for i in range(3)
    ]

    from backend.routers.session_scoring import scoring_analytics as _sa

    monkeypatch.setattr(_sa, "_enforce_scoring_service_scope", lambda *_a, **_kw: None)
    monkeypatch.setattr(_sa, "_table_columns", lambda _sid: set())
    monkeypatch.setattr(_sa, "query_logs", _fake_query_logs)
    monkeypatch.setattr(_sa, "l2_enforce_readiness_block", lambda _sid: {"available": False})
    monkeypatch.setattr(_sa, "_load_matrix", lambda _sid: {"version": "v-test", "transitions": {}})
    monkeypatch.setattr("backend.config.load_config", lambda _sid: {"scoring": {"matrix_version": "v-test"}})

    with _patch_labels(fake_labels, {"good": 3, "bad": 3, "neutral": 0}):
        result = _ss.scoring_analytics_composite(request=_fake_request(None), service_id="svc-comp", since_hours=24)

    assert len(sql_calls) == 3
    assert session_event_calls == 1
    assert result["top_flagged"]["rows"][0]["edge_sid"] == "s1"
    assert result["score_distribution"]["rows"] == [{"hour": "2026-12-11 10:00:00", "bucket": "75-100", "count": 12}]
    assert result["compliance_breakdown"]["rows"] == [{"hour": "2026-12-11 10:00:00", "compliance": "ok", "count": 15}]
    assert result["latency_timeseries"]["rows"][0]["fail_open_count"] == 1
    assert result["health"]["scored_rows"] == 12
    assert result["health"]["top_reasons"] == [{"reason": "cookie-missing", "count": 4}]
    assert "reason_map" not in result["health"]
    assert result["evaluation"]["has_min_samples"] is True

    # Individual endpoints must hit the populated analytics cache without issuing extra CH queries.
    sql_calls.clear()
    with _patch_labels(fake_labels, {"good": 3, "bad": 3, "neutral": 0}):
        assert _ss.scoring_score_distribution(request=_fake_request(None), service_id="svc-comp", since_hours=24)[
            "rows"
        ] == [{"hour": "2026-12-11 10:00:00", "bucket": "75-100", "count": 12}]
        assert (
            _ss.scoring_health(request=_fake_request(None), service_id="svc-comp", since_hours=24)["scored_rows"] == 12
        )
    assert sql_calls == []

    # Worker exception must propagate cleanly.
    _ss._analytics_cache.clear()
    _ss._reconstruct_labeled_sessions_cache.clear()

    def _boom(_sid: str, sql: str, _params=()):
        if "scoring:composite" in sql:
            raise RuntimeError("composite ch failed")
        return []

    monkeypatch.setattr(_sa, "query_logs", _boom)
    with _patch_labels(fake_labels, {"good": 3, "bad": 3, "neutral": 0}):
        with pytest.raises(RuntimeError, match="composite ch failed"):
            _ss.scoring_analytics_composite(request=_fake_request(None), service_id="svc-comp", since_hours=24)

    # Guard fail_open_count with _is_edge, fuse reasons via sumMap (no ARRAY JOIN), and keep narrow top-flagged.
    _ss._analytics_cache.clear()
    _ss._reconstruct_labeled_sessions_cache.clear()
    sql_calls.clear()
    monkeypatch.setattr(_sa, "query_logs", _fake_query_logs)
    with _patch_labels(fake_labels, {"good": 3, "bad": 3, "neutral": 0}):
        _ss.scoring_analytics_composite(request=_fake_request(None), service_id="svc-comp", since_hours=24)
    comp_sqls = [s for s in sql_calls if "/* scoring:composite */" in s]
    top_sqls = [s for s in sql_calls if "ORDER BY edge_score DESC" in s]
    reason_sqls = [s for s in sql_calls if "ARRAY JOIN" in s]
    assert len(comp_sqls) == 1
    assert "GROUP BY lat_bucket" in comp_sqls[0]
    assert "GROUP BY GROUPING SETS (" not in comp_sqls[0]
    assert "UNION ALL" not in comp_sqls[0]
    assert "countIf(_is_edge AND _is_unavail) AS _fail_open_count" in comp_sqls[0]
    assert "uniqExactIfState(" in comp_sqls[0] and "uniqExactIfMerge(" in comp_sqls[0]
    assert "quantilesIfState(" in comp_sqls[0] and "quantilesIfMerge(" in comp_sqls[0]
    assert "sumMapState(_reasons," in comp_sqls[0]
    assert "sumMapMerge(_reason_st) AS reason_map" in comp_sqls[0]
    assert "if(_comp_raw != '', transform(" in comp_sqls[0]
    assert "PREWHERE " in comp_sqls[0]
    assert "custom_fields['edge_score'] != ''" in comp_sqls[0]
    assert "custom_fields['edge_cookie_compliance'] != ''" in comp_sqls[0]
    assert "lower(custom_fields['edge']) IN ('1', 'true')" in comp_sqls[0]
    assert not any("scoring:composite_" in s for s in sql_calls)
    assert not reason_sqls
    assert top_sqls and "PREWHERE " in top_sqls[0] and "custom_fields['edge_score'] != ''" in top_sqls[0]
    assert "edge_score_rtt_us" not in top_sqls[0] and "edge_score_exec_us" not in top_sqls[0]

    # Drop dist/comp/lat cache entries while keeping scoring-health cached: sumMap reasons must be skipped.
    for prefix in ("score-distribution", "compliance-breakdown", "latency-timeseries"):
        for k in [k for k in list(_ss._analytics_cache.keys()) if k and k[0] == prefix]:
            del _ss._analytics_cache[k]
    warm_sql_calls: list[str] = []

    def _warm_health_query_logs(_sid: str, sql: str, _params=()):
        warm_sql_calls.append(sql)
        if "scoring:composite" in sql:
            return [{"g_dist": 1, "g_comp": 1, "g_lat": 1, "total_edge_rows": 12, "scored_rows": 12}]
        return []

    monkeypatch.setattr(_sa, "query_logs", _warm_health_query_logs)
    with _patch_labels(fake_labels, {"good": 3, "bad": 3, "neutral": 0}):
        _ss.scoring_analytics_composite(request=_fake_request(None), service_id="svc-comp", since_hours=24)
    warm_comp_sqls = [s for s in warm_sql_calls if "scoring:composite" in s]
    assert warm_comp_sqls and "reason_map" not in warm_comp_sqls[0]
    assert not any("ARRAY JOIN" in s for s in warm_sql_calls)

    # When agg reports scored_rows == 0, Q1 (top_flagged) must be skipped completely.
    _ss._analytics_cache.clear()
    _ss._reconstruct_labeled_sessions_cache.clear()
    zero_sql_calls: list[str] = []

    def _zero_scored_query_logs(_sid: str, sql: str, _params=()):
        zero_sql_calls.append(sql)
        if "scoring:composite" in sql:
            return [{"g_dist": 1, "g_comp": 1, "g_lat": 1, "total_edge_rows": 10, "scored_rows": 0}]
        return []

    monkeypatch.setattr(_sa, "query_logs", _zero_scored_query_logs)
    with _patch_labels([], {"good": 0, "bad": 0, "neutral": 0}):
        zero_res = _ss.scoring_analytics_composite(request=_fake_request(None), service_id="svc-comp", since_hours=24)
    assert zero_res["top_flagged"]["rows"] == []
    assert len([s for s in zero_sql_calls if "scoring:composite" in s]) == 1
    assert not any("ORDER BY edge_score DESC" in s for s in zero_sql_calls)
    assert not any("ARRAY JOIN" in s for s in zero_sql_calls)


@pytest.mark.no_postgres
@pytest.mark.usefixtures("_clear_analytics_cache_between_tests")
def test_scoring_analytics_composite_deduplicates_eval_and_records_timings(monkeypatch):
    from backend.routers.session_scoring import scoring_analytics as _sa

    fake_labels = [{"id": i, "sid": f"good{i}", "label": "good"} for i in range(3)] + [
        {"id": 10 + i, "sid": f"bad{i}", "label": "bad"} for i in range(3)
    ]
    fake_counts = {"good": 3, "bad": 3, "neutral": 0}
    reconstruct_rows = [
        {
            "edge_sid": f"{lbl}{i}",
            "ts": "2026-12-11 10:00:00",
            "url": "/",
            "status": 200,
            "ip": "198.51.100.1",
            "ua": "Mozilla/5.0",
            "edge_score": 10 if lbl == "good" else 90,
            "edge_cookie_compliance": "ok",
            "edge_score_reason": "cookie-missing",
        }
        for lbl in ("good", "bad")
        for i in range(3)
    ]
    counts = {"counts_by_label": 0, "list_labels": 0, "reconstruct": 0, "ch_reconstruct": 0, "load_matrix": 0}
    real_reconstruct = _sa._reconstruct_labeled_sessions

    def _counting_counts(_sid: str) -> dict[str, int]:
        counts["counts_by_label"] += 1
        return dict(fake_counts)

    def _counting_list(_sid: str, limit: int = 500) -> list[dict]:
        counts["list_labels"] += 1
        return list(fake_labels)

    def _counting_reconstruct(service_id: str, labels: list[dict]):
        counts["reconstruct"] += 1
        return real_reconstruct(service_id, labels)

    def _counting_matrix(_sid: str) -> dict:
        counts["load_matrix"] += 1
        return {"version": "v-dedup", "transitions": {}}

    def _fake_query_logs(_sid: str, sql: str, _params=()):
        if "WHERE edge_sid IN" in sql:
            counts["ch_reconstruct"] += 1
            return list(reconstruct_rows)
        if "scoring:composite" in sql:
            return [
                {
                    "g_dist": 1,
                    "g_comp": 1,
                    "g_lat": 1,
                    "total_edge_rows": 6,
                    "scored_rows": 6,
                    "reason_map": [["cookie-missing"], [6]],
                }
            ]
        if "ORDER BY edge_score DESC" in sql:
            return []
        raise AssertionError(f"Unexpected SQL: {sql}")

    def _strip_meta(payload: dict) -> dict:
        return {k: v for k, v in payload.items() if not k.startswith("_")}

    monkeypatch.setattr(_sa, "_enforce_scoring_service_scope", lambda *_a, **_kw: None)
    monkeypatch.setattr(_sa, "_table_columns", lambda _sid: set())
    monkeypatch.setattr(_sa, "query_logs", _fake_query_logs)
    monkeypatch.setattr(_sa, "l2_enforce_readiness_block", lambda _sid: {"available": False})
    monkeypatch.setattr(_sa, "_load_matrix", _counting_matrix)
    monkeypatch.setattr(_sa, "_reconstruct_labeled_sessions", _counting_reconstruct)
    monkeypatch.setattr("backend.config.load_config", lambda _sid: {"scoring": {"matrix_version": "v-dedup"}})

    with (
        patch("backend.scoring.counts_by_label", side_effect=_counting_counts),
        patch("backend.scoring.list_labels", side_effect=_counting_list),
    ):
        _ss._analytics_cache.clear()
        _ss._reconstruct_labeled_sessions_cache.clear()
        comp = _ss.scoring_analytics_composite(request=_fake_request(None), service_id="svc-dedup", since_hours=24)

        assert counts == {
            "counts_by_label": 1,
            "list_labels": 1,
            "reconstruct": 1,
            "ch_reconstruct": 1,
            "load_matrix": 1,
        }
        assert comp["health"]["top_reasons"] == [{"reason": "cookie-missing", "count": 6}]

        comp_sections = {t["section"] for t in comp["_section_timings"]}
        assert {
            "top_flagged",
            "agg",
            "l2_enforce",
            "evaluation_pair",
            "scoring-eval:label-counts",
            "scoring-eval:load-matrix",
            "scoring-eval:list-labels",
            "scoring-eval:reconstruct",
            "scoring-eval:compute-overall",
            "scoring-eval:compute-per-reason",
        }.issubset(comp_sections)
        assert "reasons" not in comp_sections
        assert {t["section"] for t in comp["evaluation"]["_section_timings"]} >= {
            "scoring-eval:label-counts",
            "scoring-eval:load-matrix",
            "scoring-eval:list-labels",
            "scoring-eval:reconstruct",
            "scoring-eval:compute-overall",
            "scoring-evaluation",
        }
        assert {t["section"] for t in comp["evaluation_per_reason"]["_section_timings"]} >= {
            "scoring-eval:label-counts",
            "scoring-eval:list-labels",
            "scoring-eval:reconstruct",
            "scoring-eval:compute-per-reason",
            "scoring-evaluation-per-reason",
        }

        # Exact parity with standalone endpoints.
        _ss._analytics_cache.clear()
        _ss._reconstruct_labeled_sessions_cache.clear()
        standalone_eval = _ss.scoring_evaluation(request=_fake_request(None), service_id="svc-dedup")
        _ss._analytics_cache.clear()
        _ss._reconstruct_labeled_sessions_cache.clear()
        standalone_reason = _ss.scoring_evaluation_per_reason(service_id="svc-dedup")
        assert _strip_meta(comp["evaluation"]) == _strip_meta(standalone_eval)
        assert _strip_meta(comp["evaluation_per_reason"]) == _strip_meta(standalone_reason)

        # Warm evaluation + cold per-reason skips _load_matrix.
        for k in list(counts):
            counts[k] = 0
        _ss._analytics_cache.clear()
        _ss._reconstruct_labeled_sessions_cache.clear()
        _ss.scoring_evaluation(request=_fake_request(None), service_id="svc-dedup")
        for k in list(counts):
            counts[k] = 0
        _ss._reconstruct_labeled_sessions_cache.clear()
        monkeypatch.setattr(_sa, "scoring_score_distribution", lambda **_kw: {"rows": []})
        monkeypatch.setattr(_sa, "scoring_compliance_breakdown", lambda **_kw: {"rows": []})
        monkeypatch.setattr(_sa, "scoring_latency_timeseries", lambda **_kw: {"rows": [], "has_latency": False})
        monkeypatch.setattr(_sa, "scoring_health", lambda **_kw: {"since_hours": 24})
        partial = _ss.scoring_analytics_composite(request=_fake_request(None), service_id="svc-dedup", since_hours=24)
        assert counts["load_matrix"] == 0
        assert counts["list_labels"] == 1
        assert counts["reconstruct"] == 1
        assert counts["ch_reconstruct"] == 1
        assert _strip_meta(partial["evaluation"]) == _strip_meta(standalone_eval)
        assert _strip_meta(partial["evaluation_per_reason"]) == _strip_meta(standalone_reason)

        # Cold evaluation with missing matrix + warm per-reason skips list_labels and reconstruct.
        _ss._analytics_cache.clear()
        _ss._reconstruct_labeled_sessions_cache.clear()
        _ss.scoring_evaluation_per_reason(service_id="svc-dedup")
        for k in list(counts):
            counts[k] = 0
        monkeypatch.setattr(_sa, "_load_matrix", lambda _sid: None)
        missing = _ss.scoring_analytics_composite(request=_fake_request(None), service_id="svc-dedup", since_hours=24)
        assert counts["list_labels"] == 0
        assert counts["reconstruct"] == 0
        assert counts["ch_reconstruct"] == 0
        assert "matrix" in missing["evaluation"]["error"].lower()
        assert _strip_meta(missing["evaluation_per_reason"]) == _strip_meta(standalone_reason)


@pytest.mark.no_postgres
def test_scoring_composite_single_scan_and_partial_flags_in_chdb(monkeypatch) -> None:
    import json

    chdb = pytest.importorskip("chdb")
    from backend.core.clickhouse.client import rewrite_materialized_cf_sql
    from backend.routers.session_scoring import scoring_analytics as _sa

    src = _sa._scoring_source(
        "t",
        set(),
        ts_predicate=(
            "timestamp >= toDateTime64('2026-12-01 00:00:00', 3, 'UTC') "
            "AND timestamp < toDateTime64('2026-12-01 06:00:00', 3, 'UTC')"
        ),
    )
    captured: list[str] = []
    monkeypatch.setattr(_sa, "query_logs", lambda _sid, sql, _params=(): (captured.append(sql), [])[1])

    sess = chdb.session.Session()
    sess.query(
        "CREATE TABLE high_scale_batch_publications ("
        "service_id String, domain String, generation UInt64, batch_id UUID, "
        "publication_state String, manifest_version UInt64"
        ") ENGINE = MergeTree() ORDER BY (service_id, domain, generation, batch_id)"
    )
    sess.query(
        "CREATE TABLE request_facts ("
        "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
        "publication_state Enum8('pending' = 1, 'visible' = 2), url String, custom_fields Map(String, String), "
        "capture_v1 UInt32 DEFAULT 0, _cf_edge LowCardinality(String) DEFAULT '', "
        "_cf_edge_cookie_compliance LowCardinality(String) DEFAULT '', _cf_edge_score String DEFAULT '', "
        "_cf_edge_score_exec_us String DEFAULT '', _cf_edge_score_l2 String DEFAULT '', "
        "_cf_edge_score_reason LowCardinality(String) DEFAULT '', _cf_edge_score_rtt_us String DEFAULT '', "
        "_cf_edge_sid LowCardinality(String) DEFAULT ''"
        ") ENGINE = MergeTree() ORDER BY (service_id, toStartOfHour(event_timestamp), event_timestamp)"
    )
    bid = "11111111-1111-1111-1111-111111111111"
    sess.query(f"INSERT INTO high_scale_batch_publications VALUES ('svc1', 'request', 1, '{bid}', 'visible', 1)")
    sess.query(
        "INSERT INTO request_facts VALUES "
        f"('svc1', '2026-12-01 01:00:00', '{bid}', 'visible', '/a', map(), 31, '1', 'missin', '80', '120', '60', 'compute-unavailable', '500', 's1'), "
        f"('svc1', '2026-12-01 01:05:00', '{bid}', 'visible', '/b', map(), 31, '1', 'ok', '10', '80', '20', 'ok-reason', '300', 's2'), "
        f"('svc1', '2026-12-01 01:10:00', '{bid}', 'visible', '/c', map(), 31, '1', '', '', '90', '', 'compute-unavailable', '700', 's3'), "
        f"('svc1', '2026-12-01 01:15:00', '{bid}', 'visible', '/d', map(), 0, '', 'tamper', '', '', '', '', '', ''), "
        f"('svc1', '2026-12-01 01:20:00', '{bid}', 'visible', '/e', map(), 31, '0', 'expire', 'bad', '', '', 'compute-unavailable', '999', '')"
    )

    assert (
        _sa._composite_aggregates_rows(
            "svc1", src, "ts", "hour", True, True, need_dist=False, need_comp=False, need_lat_health=False
        )
        == []
    )
    assert captured == []

    for bucket in ("hour", "minute"):
        for nd, nc, nlh in ((True, True, True), (True, True, False), (False, False, True)):
            for hr, he in ((False, False), (True, True)):
                captured.clear()
                _sa._composite_aggregates_rows(
                    "svc1", src, "ts", bucket, hr, he, need_dist=nd, need_comp=nc, need_lat_health=nlh
                )
                assert len(captured) == 1
                sql = rewrite_materialized_cf_sql(captured[0]).replace("{service_id:String}", "'svc1'")
                assert "custom_fields[" not in sql
                assert "UNION ALL" not in sql
                if nlh:
                    assert "quantilesIfState(" in sql and "quantilesIfMerge(" in sql
                    assert "uniqExactIfState(" in sql and "uniqExactIfMerge(" in sql
                    assert "GROUP BY lat_bucket" in sql and "GROUPING SETS" not in sql
                    assert "quantileIf(" not in sql
                if not nlh:
                    assert "`_cf_edge`" not in sql and "lat_bucket" not in sql
                if not nc:
                    assert "_cf_edge_cookie_compliance" not in sql
                else:
                    assert "if(_comp_raw != '', transform(" in sql
                explain = str(sess.query("EXPLAIN actions = 0 " + sql, "TSV"))
                assert explain.count("ReadFromMergeTree (") == 1
                assert re.search(r"ReadFromMergeTree \([^()\s]+\.request_facts\)", explain)
                raw_rows = [json.loads(line) for line in str(sess.query(sql, "JSONEachRow")).splitlines() if line]
                rows = (
                    _sa._unpack_composite_staged_row(
                        raw_rows[0],
                        need_dist=nd,
                        need_comp=nc,
                        need_lat_health=nlh,
                        need_reasons=False,
                        has_rtt=hr,
                        has_exec=he,
                    )
                    if raw_rows and any(k in raw_rows[0] for k in ("_lat_rows", "_dist_rows", "_comp_rows"))
                    else raw_rows
                )
                if bucket == "hour" and nd and nc and nlh and hr and he:
                    tot = next(
                        r for r in rows if int(r["g_dist"]) == 1 and int(r["g_comp"]) == 1 and int(r["g_lat"]) == 1
                    )
                    assert not any(k.endswith("_q") for k in tot)
                    assert int(tot["total_edge_rows"]) == 3 and int(tot["scored_rows"]) == 2
                    assert int(tot["distinct_sids"]) == 2 and int(tot["scorer_errors"]) == 1
                    assert int(tot["l2_evaluated"]) == 2 and int(tot["l2_high_count"]) == 1
                    assert float(tot["p50_score"]) == pytest.approx(45.0)
                    assert float(tot["p95_score"]) == pytest.approx(76.5)
                    assert int(tot["rtt_p50_us"]) == 500
                    assert int(tot["rtt_p95_us"]) == 679
                    assert int(tot["rtt_p99_us"]) == 696
                    assert int(tot["rtt_max_us"]) == 700
                    assert int(tot["exec_p50_us"]) == 100
                    assert int(tot["exec_p95_us"]) == 118
                    lat = next(
                        r for r in rows if int(r["g_dist"]) == 1 and int(r["g_comp"]) == 1 and int(r["g_lat"]) == 0
                    )
                    assert int(lat["fail_open_count"]) == 2 and int(lat["total_count"]) == 3
                    assert int(lat["rtt_p50_us"]) == 500
                    assert int(lat["lat_exec_p50_us"]) == 90
                    assert int(lat["lat_exec_p95_us"]) == 117
                    comp = {
                        r["compliance"]: int(r["comp_count"])
                        for r in rows
                        if int(r["g_dist"]) == 1
                        and int(r["g_comp"]) == 0
                        and int(r["comp_count"]) > 0
                        and r["compliance"]
                    }
                    assert comp == {"missing": 1, "ok": 1, "tampered": 1, "expired": 1}
                    dist = {
                        r["bucket"]: int(r["dist_count"])
                        for r in rows
                        if int(r["g_dist"]) == 0 and int(r["dist_count"]) > 0
                    }
                    assert dist == {"0-25": 1, "75-100": 1}

    # Empty-set quantilesIf unpacking must return NULL (never nan or ClickHouse Code 70).
    empty_src = _sa._scoring_source(
        "t",
        set(),
        ts_predicate=(
            "timestamp >= toDateTime64('2026-12-02 00:00:00', 3, 'UTC') "
            "AND timestamp < toDateTime64('2026-12-02 06:00:00', 3, 'UTC')"
        ),
    )
    captured.clear()
    _sa._composite_aggregates_rows(
        "svc1", empty_src, "ts", "hour", True, True, need_dist=True, need_comp=True, need_lat_health=True
    )
    empty_sql = rewrite_materialized_cf_sql(captured[0]).replace("{service_id:String}", "'svc1'")
    empty_rows = [json.loads(line) for line in str(sess.query(empty_sql, "JSONEachRow")).splitlines() if line]
    empty_tot = next(r for r in empty_rows if int(r["g_dist"]) == 1 and int(r["g_comp"]) == 1 and int(r["g_lat"]) == 1)
    for col in (
        "avg_score",
        "max_score",
        "p50_score",
        "p95_score",
        "rtt_p50_us",
        "rtt_p95_us",
        "rtt_p99_us",
        "rtt_max_us",
        "exec_p50_us",
        "exec_p95_us",
    ):
        assert empty_tot[col] is None


@pytest.mark.no_postgres
def test_scoring_composite_fused_reasons_and_narrow_top_flagged_parity_in_chdb(monkeypatch) -> None:
    import json

    chdb = pytest.importorskip("chdb")
    from backend.core.clickhouse.client import rewrite_materialized_cf_sql
    from backend.routers.session_scoring import scoring_analytics as _sa

    ts_pred = (
        "timestamp >= toDateTime64('2026-12-01 00:00:00', 3, 'UTC') "
        "AND timestamp < toDateTime64('2026-12-01 06:00:00', 3, 'UTC')"
    )
    bid = "22222222-2222-2222-2222-222222222222"

    for is_v2 in (False, True):
        sess = chdb.session.Session()
        sess.query("DROP TABLE IF EXISTS high_scale_batch_publications")
        sess.query("DROP TABLE IF EXISTS request_facts")
        sess.query("DROP TABLE IF EXISTS request_facts_v2")
        sess.query(
            "CREATE TABLE high_scale_batch_publications ("
            "service_id String, domain String, generation UInt64, batch_id UUID, "
            "publication_state String, manifest_version UInt64"
            ") ENGINE = MergeTree() ORDER BY (service_id, domain, generation, batch_id)"
        )
        sess.query(f"INSERT INTO high_scale_batch_publications VALUES ('svc1', 'request', 1, '{bid}', 'visible', 1)")
        if is_v2:
            monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
            sess.query(
                "CREATE TABLE request_facts_v2 ("
                "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
                "client_ip Nullable(IPv6), url String, country LowCardinality(String), "
                "custom_fields Map(String, String), capture_v1 UInt32 DEFAULT 0, "
                "_cf_ua String DEFAULT '', _cf_status Nullable(UInt16), _cf_edge Nullable(UInt8), "
                "_cf_edge_cookie_compliance LowCardinality(String) DEFAULT '', "
                "_cf_edge_score Nullable(Float64), _cf_edge_score_exec_us Nullable(Int64), "
                "_cf_edge_score_l1 Nullable(Float64), _cf_edge_score_l2 Nullable(Float64), "
                "_cf_edge_score_reason LowCardinality(String) DEFAULT '', "
                "_cf_edge_score_rtt_us Nullable(Int64), _cf_edge_sid String DEFAULT ''"
                ") ENGINE = MergeTree() ORDER BY (service_id, toStartOfHour(event_timestamp), event_timestamp)"
            )
            sess.query(
                "INSERT INTO request_facts_v2 VALUES "
                f"('svc1', '2026-12-01 01:00:00.000', '{bid}', toIPv6('198.51.100.1'), '/a', 'US', map(), 31, 'ua1', 200, 1, 'missin', 80.0, 120, 40.0, 60.0, 'cookie-missing, , cookie-missing, compute-unavailable-503 ', 500, 's1'), "
                f"('svc1', '2026-12-01 01:05:00.000', '{bid}', toIPv6('198.51.100.2'), '/b', 'CA', map(), 31, 'ua2', 403, 1, 'tamper', 80.0, 80, 30.0, 50.0, 'internal-error-keys, cookie-missing', 300, 's2'), "
                f"('svc1', '2026-12-01 01:10:00.000', '{bid}', toIPv6('198.51.100.3'), '/c', 'GB', map(), 31, 'ua3', 200, 1, 'expire', 95.0, 90, 50.0, 45.0, '   ', 700, 's3'), "
                f"('svc1', '2026-12-01 01:15:00.000', '{bid}', toIPv6('198.51.100.4'), '/d', 'DE', map(), 31, 'ua4', 200, 1, 'ok', NULL, NULL, NULL, NULL, 'should-ignore-unscored', 400, 's4')"
            )
        else:
            monkeypatch.delenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", raising=False)
            sess.query(
                "CREATE TABLE request_facts ("
                "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
                "publication_state Enum8('pending' = 1, 'visible' = 2), client_ip String, url String, "
                "country LowCardinality(String), custom_fields Map(String, String), capture_v1 UInt32 DEFAULT 0, "
                "_cf_ua LowCardinality(String) DEFAULT '', _cf_status LowCardinality(String) DEFAULT '', "
                "_cf_edge LowCardinality(String) DEFAULT '', "
                "_cf_edge_cookie_compliance LowCardinality(String) DEFAULT '', "
                "_cf_edge_score String DEFAULT '', _cf_edge_score_exec_us String DEFAULT '', "
                "_cf_edge_score_l1 String DEFAULT '', _cf_edge_score_l2 String DEFAULT '', "
                "_cf_edge_score_reason LowCardinality(String) DEFAULT '', "
                "_cf_edge_score_rtt_us String DEFAULT '', _cf_edge_sid LowCardinality(String) DEFAULT ''"
                ") ENGINE = MergeTree() ORDER BY (service_id, toStartOfHour(event_timestamp), event_timestamp)"
            )
            sess.query(
                "INSERT INTO request_facts VALUES "
                f"('svc1', '2026-12-01 01:00:00.000', '{bid}', 'visible', '198.51.100.1', '/a', 'US', map(), 31, 'ua1', '200', '1', 'missin', '80', '120', '40', '60', 'cookie-missing, , cookie-missing, compute-unavailable-503 ', '500', 's1'), "
                f"('svc1', '2026-12-01 01:05:00.000', '{bid}', 'visible', '198.51.100.2', '/b', 'CA', map(), 31, 'ua2', '403', '1', 'tamper', '80', '80', '30', '50', 'internal-error-keys, cookie-missing', '300', 's2'), "
                f"('svc1', '2026-12-01 01:10:00.000', '{bid}', 'visible', '198.51.100.3', '/c', 'GB', map(), 31, 'ua3', '200', '1', 'expire', '95', '90', '50', '45', '   ', '700', 's3'), "
                f"('svc1', '2026-12-01 01:15:00.000', '{bid}', 'visible', '198.51.100.4', '/d', 'DE', map(), 31, 'ua4', '200', '1', 'ok', '', '', '', '', 'should-ignore-unscored', '400', 's4')"
            )

        def _exec(_sid: str, sql: str, _params=()):
            rewritten = rewrite_materialized_cf_sql(sql).replace("{service_id:String}", "'svc1'")
            assert "custom_fields[" not in rewritten
            return [json.loads(line) for line in str(sess.query(rewritten, "JSONEachRow")).splitlines() if line]

        monkeypatch.setattr(_sa, "query_logs", _exec)
        src = _sa._scoring_source("t", set(), ts_predicate=ts_pred)

        # Fused Q2+Q3 matches _build_reason_sql exactly and uses a single ReadFromMergeTree scan.
        comp_captured: list[str] = []
        monkeypatch.setattr(
            _sa,
            "query_logs",
            lambda sid, sql, params=(): (comp_captured.append(sql), _exec(sid, sql, params))[1],
        )
        comp_rows = _sa._composite_aggregates_rows("svc1", src, ts_pred, "hour", True, True, need_reasons=True)
        comp_sql = rewrite_materialized_cf_sql(comp_captured[0]).replace("{service_id:String}", "'svc1'")
        target_tbl = "request_facts_v2" if is_v2 else "request_facts"
        explain = str(sess.query("EXPLAIN actions = 0 " + comp_sql, "TSV"))
        assert explain.count("ReadFromMergeTree (") == 1
        assert re.search(rf"ReadFromMergeTree \([^()\s]+\.{re.escape(target_tbl)}\)", explain)
        tot = next(r for r in comp_rows if int(r["g_dist"]) == 1 and int(r["g_comp"]) == 1 and int(r["g_lat"]) == 1)
        fused_reasons = _sa._reason_rows_from_map(tot.get("reason_map"))
        legacy_reasons = _exec("svc1", _sa._build_reason_sql(src, ts_pred))
        legacy_sorted = sorted(
            [{"reason": r["reason"], "count": int(r["count"])} for r in legacy_reasons],
            key=lambda r: (-r["count"], r["reason"]),
        )
        assert (
            fused_reasons
            == legacy_sorted
            == [
                {"reason": "cookie-missing", "count": 3},
                {"reason": "compute-unavailable-503", "count": 1},
                {"reason": "internal-error-keys", "count": 1},
            ]
        )
        health_stub: dict[str, Any] = {}
        _sa._apply_reason_rows(health_stub, fused_reasons)
        assert health_stub["fail_open_breakdown"] == [
            {"reason": "compute-unavailable-503", "count": 1},
            {"reason": "internal-error-keys", "count": 1},
        ]

        # Narrowed _top_flagged_rows preserves score DESC, timestamp DESC tie-breaking, and alias normalization.
        top = _sa._top_flagged_rows("svc1", src, ts_pred, 2)
        assert [r["edge_sid"] for r in top] == ["s3", "s2"]
        assert [r["edge_cookie_compliance"] for r in top] == ["expired", "tampered"]
        assert top[0]["ip"] == "198.51.100.3"
        assert top[1]["status"] == 403
        all_top = _sa._top_flagged_rows("svc1", src, ts_pred, 10)
        assert [r["edge_sid"] for r in all_top] == ["s3", "s2", "s1"]
        assert all_top[2]["edge_cookie_compliance"] == "missing"

        # _fetch_session_events pushes edge_sid IN (...) into PREWHERE so rewrite hits _cf_edge_sid / skip index.
        evt_captured: list[tuple[str, dict]] = []

        def _exec_evts(_sid: str, sql: str, params=()):
            bound = dict(params) if isinstance(params, dict) else {}
            evt_captured.append((sql, bound))
            rewritten = rewrite_materialized_cf_sql(sql, bound).replace("{service_id:String}", "'svc1'")
            for k, v in bound.items():
                rewritten = rewritten.replace(f"{{{k}:String}}", f"'{v}'")
            assert "custom_fields[" not in rewritten
            assert "PREWHERE " in rewritten and "`_cf_edge_sid` IN (" in rewritten
            return [json.loads(line) for line in str(sess.query(rewritten, "JSONEachRow")).splitlines() if line]

        monkeypatch.setattr(_sa, "query_logs", _exec_evts)
        monkeypatch.setattr(_sa, "_table_columns", lambda _sid: set())
        grouped = _sa._fetch_session_events("svc1", ["s1", "s3"], ts_predicate=ts_pred)
        assert sorted(grouped.keys()) == ["s1", "s3"]
        assert evt_captured and "PREWHERE " in evt_captured[0][0]
        assert "custom_fields['edge_sid'] IN ({sid_0:String}, {sid_1:String})" in evt_captured[0][0]

    monkeypatch.delenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", raising=False)


@pytest.mark.no_postgres
def test_scoring_sql_drops_redundant_nullif_inside_ornull() -> None:
    from backend.routers.session_scoring import scoring_analytics as _sa

    src = _sa._scoring_source("t", set(), ts_predicate="timestamp >= now() - INTERVAL 24 HOUR")
    assert "toFloat64OrNull(nullIf(" not in src
    assert "toInt64OrNull(nullIf(" not in src
    assert "toFloat64OrNull(custom_fields['edge_score'])" in src
    assert "toInt64OrNull(custom_fields['edge_score_rtt_us'])" in src
    assert "toInt64OrNull(custom_fields['edge_score_exec_us'])" in src


@pytest.mark.no_postgres
@pytest.mark.usefixtures("_clear_analytics_cache_between_tests")
def test_scoring_threshold_preview_skips_list_labels_when_zero_and_splits_cache_key(monkeypatch) -> None:
    from backend.routers.session_scoring import scoring_analytics as _sa

    monkeypatch.setattr(_sa, "_enforce_scoring_service_scope", lambda *_a, **_kw: None)
    monkeypatch.setattr(_sa, "_table_columns", lambda _sid: set())
    monkeypatch.setattr(
        _sa,
        "query_logs",
        lambda _sid, _sql, _params=(): [
            {"score_bin": 20, "cnt": 6, "good_cnt": 1, "bad_cnt": 1},
            {"score_bin": 60, "cnt": 4, "good_cnt": 1, "bad_cnt": 2},
        ],
    )
    list_calls = 0

    def _counting_list_labels(_sid: str, limit: int = 500):
        nonlocal list_calls
        list_calls += 1
        return [{"sid": "s1", "label": "bad"}]

    monkeypatch.setattr("backend.scoring.list_labels", _counting_list_labels)
    monkeypatch.setattr("backend.scoring.counts_by_label", lambda _sid: {"good": 0, "bad": 0, "neutral": 5})

    res_zero = _ss.scoring_threshold_preview(
        request=_fake_request(None), service_id="svc-tp", threshold=50, since_hours=24
    )
    assert list_calls == 0
    assert res_zero["flagged"]["unlabeled"] == 4

    # (n_good=1, n_bad=2) and (n_good=2, n_bad=1) share the same sum (3) but must not share label cache entries.
    _ss._analytics_cache.clear()
    ch_calls = 0

    def _counting_query(_sid: str, _sql: str, _params=()):
        nonlocal ch_calls
        ch_calls += 1
        return [{"score_bin": 80, "cnt": 4, "good_cnt": 0, "bad_cnt": ch_calls}, {"score_bin": 10, "cnt": 6}]

    monkeypatch.setattr(_sa, "query_logs", _counting_query)
    monkeypatch.setattr("backend.scoring.counts_by_label", lambda _sid: {"good": 1, "bad": 2, "neutral": 0})
    first = _ss.scoring_threshold_preview(
        request=_fake_request(None), service_id="svc-tp-key", threshold=50, since_hours=24
    )
    monkeypatch.setattr("backend.scoring.counts_by_label", lambda _sid: {"good": 2, "bad": 1, "neutral": 0})
    second = _ss.scoring_threshold_preview(
        request=_fake_request(None), service_id="svc-tp-key", threshold=50, since_hours=24
    )
    # Slider drag with warm histogram + labels must hit neither ClickHouse nor list_labels.
    drag = _ss.scoring_threshold_preview(
        request=_fake_request(None), service_id="svc-tp-key", threshold=75, since_hours=24
    )
    assert ch_calls == 2
    assert list_calls == 2
    assert first["flagged"]["bad"] == 1
    assert second["flagged"]["bad"] == 2
    assert drag["flagged"]["bad"] == 2 and drag["_is_cached"] is True


@pytest.mark.no_postgres
@pytest.mark.usefixtures("_clear_analytics_cache_between_tests")
def test_scoring_analytics_composite_promotes_debug_queries(monkeypatch) -> None:
    from backend.routers.session_scoring import scoring_analytics as _sa
    from backend.utils.telemetry.metrics import _QUERIES

    monkeypatch.setattr(_sa, "_enforce_scoring_service_scope", lambda *_a, **_kw: None)
    monkeypatch.setattr(_sa, "_table_columns", lambda _sid: set())
    monkeypatch.setattr(_sa, "l2_enforce_readiness_block", lambda _sid: {"available": False})
    monkeypatch.setattr("backend.scoring.counts_by_label", lambda _sid: {"good": 0, "bad": 0, "neutral": 0})

    def _fake_client_exec(sql: str, _params=None):
        if "scoring:composite" in sql:
            return [
                {
                    "g_dist": 1,
                    "g_comp": 1,
                    "g_lat": 1,
                    "total_edge_rows": 5,
                    "scored_rows": 2,
                    "reason_map": [["cookie-missing"], [2]],
                }
            ]
        if "ORDER BY edge_score DESC" in sql:
            return [{"timestamp": "2026-12-11 10:00:00", "edge_sid": "s1", "edge_score": 90}]
        return []

    fake_hs = SimpleNamespace(client=SimpleNamespace(execute=_fake_client_exec))
    monkeypatch.setattr(_sa, "get_source_for_service", lambda _sid: {"name": _sid})
    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr(
        "backend.high_scale.ingest_controller.get_high_scale_service_registry",
        lambda: SimpleNamespace(resolve=lambda _sid: fake_hs),
    )

    monkeypatch.setenv("DEBUG_RESPONSES", "1")
    _QUERIES.set([])
    _ss._analytics_cache.clear()
    res = _ss.scoring_analytics_composite(request=_fake_request(None), service_id="svc-dbg", since_hours=24)
    promoted = res.get("_debug_queries")
    assert isinstance(promoted, list) and len(promoted) == 2
    comp_hits = [q for q in promoted if "scoring:composite" in q["sql"]]
    top_hits = [q for q in promoted if "ORDER BY edge_score DESC" in q["sql"]]
    assert len(comp_hits) == 1
    assert len(top_hits) == 1
    assert res["health"]["_debug_queries"] == comp_hits

    # Partial warm cache promotes only newly executed queries and never replays stale cached child queries.
    for prefix in ("score-distribution", "compliance-breakdown", "latency-timeseries"):
        for k in [k for k in list(_ss._analytics_cache.keys()) if k and k[0] == prefix]:
            del _ss._analytics_cache[k]
    _QUERIES.set([])
    warm_res = _ss.scoring_analytics_composite(request=_fake_request(None), service_id="svc-dbg", since_hours=24)
    warm_promoted = warm_res.get("_debug_queries")
    assert isinstance(warm_promoted, list)
    assert any("scoring:composite" in q["sql"] for q in warm_promoted)
    assert not any("ORDER BY edge_score DESC" in q["sql"] for q in warm_promoted)
    assert "_debug_queries" not in warm_res["top_flagged"]

    # Full warm cache hit omits replayed _debug_queries so page_query_ms stays 0ms.
    _QUERIES.set([])
    full_warm = _ss.scoring_analytics_composite(request=_fake_request(None), service_id="svc-dbg", since_hours=24)
    assert full_warm.get("_debug_queries") == []
    assert full_warm["health"]["_is_cached"] is True
    assert "_debug_queries" not in full_warm["health"]

    # Disabled DEBUG_RESPONSES must omit _debug_queries from the composite response.
    monkeypatch.delenv("DEBUG_RESPONSES", raising=False)
    _ss._analytics_cache.clear()
    _QUERIES.set([])
    no_dbg = _ss.scoring_analytics_composite(request=_fake_request(None), service_id="svc-dbg", since_hours=24)
    assert "_debug_queries" not in no_dbg


@pytest.mark.no_postgres
def test_query_logs_does_not_double_record_clickhouse_client_telemetry(monkeypatch):
    from backend.core.clickhouse import ClickHouseClient
    from backend.routers.session_scoring import scoring_analytics as _sa
    from backend.utils.telemetry import clear_queries, get_queries, track_query

    monkeypatch.setattr(_sa, "_enforce_scoring_service_scope", lambda *_a, **_kw: None)
    monkeypatch.setattr(_sa, "get_source_for_service", lambda _sid: {"name": _sid})

    class _RealLikeCH(ClickHouseClient):
        def __init__(self) -> None:
            pass

        def execute(self, sql: str, params=None, *, settings=None, rewrite_cf=True):
            track_query({"sql": sql, "time_ms": 12.5, "engine": "ClickHouse", "clickhouse": {"source": "fact"}})
            return [{"ok": 1}]

    clear_queries()
    monkeypatch.setattr(
        "backend.high_scale.ingest_controller.get_high_scale_service_registry",
        lambda: SimpleNamespace(resolve=lambda _sid: SimpleNamespace(client=_RealLikeCH())),
    )
    assert _sa.query_logs("svc-ch", "SELECT 1") == [{"ok": 1}]
    assert len(get_queries()) == 1
    assert get_queries()[0]["clickhouse"]["source"] == "fact"

    # Non-CH client that tracks itself also does not double-append.
    clear_queries()
    monkeypatch.setattr(
        "backend.high_scale.ingest_controller.get_high_scale_service_registry",
        lambda: SimpleNamespace(
            resolve=lambda _sid: SimpleNamespace(
                client=SimpleNamespace(
                    execute=lambda sql, _p=None: (
                        track_query({"sql": sql, "time_ms": 3.0, "engine": "ClickHouse"}),
                        [{"ok": 2}],
                    )[1]
                )
            )
        ),
    )
    assert _sa.query_logs("svc-ch", "SELECT 2") == [{"ok": 2}]
    assert len(get_queries()) == 1

    # Non-CH fake without track_query keeps the fallback append.
    clear_queries()
    monkeypatch.setattr(
        "backend.high_scale.ingest_controller.get_high_scale_service_registry",
        lambda: SimpleNamespace(
            resolve=lambda _sid: SimpleNamespace(client=SimpleNamespace(execute=lambda _s, _p=None: [{"ok": 3}]))
        ),
    )
    assert _sa.query_logs("svc-ch", "SELECT 3") == [{"ok": 3}]
    assert len(get_queries()) == 1


@pytest.mark.no_postgres
@pytest.mark.usefixtures("_clear_analytics_cache_between_tests")
def test_scoring_threshold_preview_histogram_chdb_parity(monkeypatch) -> None:
    import json

    chdb = pytest.importorskip("chdb")
    from backend.core.clickhouse.client import rewrite_materialized_cf_sql
    from backend.routers.session_scoring import scoring_analytics as _sa

    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
    sess = chdb.session.Session()
    bid = "33333333-3333-3333-3333-333333333333"
    sess.query("DROP TABLE IF EXISTS high_scale_batch_publications")
    sess.query("DROP TABLE IF EXISTS request_facts_v2")
    try:
        sess.query(
            "CREATE TABLE high_scale_batch_publications ("
            "service_id String, domain String, generation UInt64, batch_id UUID, "
            "publication_state String, manifest_version UInt64"
            ") ENGINE = MergeTree() ORDER BY (service_id, domain, generation, batch_id)"
        )
        sess.query(f"INSERT INTO high_scale_batch_publications VALUES ('svc1', 'request', 1, '{bid}', 'visible', 1)")
        sess.query(
            "CREATE TABLE request_facts_v2 ("
            "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
            "client_ip Nullable(IPv6), url String, country LowCardinality(String), "
            "custom_fields Map(String, String), capture_v1 UInt32 DEFAULT 0, "
            "_cf_ua String DEFAULT '', _cf_status Nullable(UInt16), _cf_edge Nullable(UInt8), "
            "_cf_edge_cookie_compliance LowCardinality(String) DEFAULT '', "
            "_cf_edge_score Nullable(Float64), _cf_edge_score_exec_us Nullable(Int64), "
            "_cf_edge_score_l1 Nullable(Float64), _cf_edge_score_l2 Nullable(Float64), "
            "_cf_edge_score_reason LowCardinality(String) DEFAULT '', "
            "_cf_edge_score_rtt_us Nullable(Int64), _cf_edge_sid String DEFAULT ''"
            ") ENGINE = MergeTree() ORDER BY (service_id, toStartOfHour(event_timestamp), event_timestamp)"
        )
        sess.query(
            "INSERT INTO request_facts_v2 "
            "(service_id, event_timestamp, batch_id, client_ip, url, country, custom_fields, capture_v1, "
            "_cf_edge_score, _cf_edge_sid) VALUES "
            f"('svc1', '2026-12-01 01:00:00', '{bid}', toIPv6('198.51.100.1'), '/a', 'US', map(), 31, 49.99, 's-frac'), "
            f"('svc1', '2026-12-01 01:01:00', '{bid}', toIPv6('198.51.100.1'), '/b', 'US', map(), 31, 50.0, 's-50'), "
            f"('svc1', '2026-12-01 01:02:00', '{bid}', toIPv6('198.51.100.1'), '/c', 'US', map(), 31, -5.2, 's-neg'), "
            f"('svc1', '2026-12-01 01:03:00', '{bid}', toIPv6('198.51.100.1'), '/d', 'US', map(), 31, 105.5, 's-high'), "
            f"('svc1', '2026-12-01 01:04:00', '{bid}', toIPv6('198.51.100.1'), '/e', 'US', map(), 31, 0.0, 's-zero'), "
            f"('svc1', '2026-12-01 01:05:00', '{bid}', toIPv6('198.51.100.1'), '/f', 'US', map(), 31, nan, 's-nan')"
        )
        ts_pred = (
            "timestamp >= toDateTime64('2026-12-01 00:00:00', 3, 'UTC') "
            "AND timestamp < toDateTime64('2026-12-01 06:00:00', 3, 'UTC')"
        )

        def _exec(_sid: str, sql: str, params=()):
            bound = dict(params) if isinstance(params, dict) else {}
            rw = rewrite_materialized_cf_sql(sql, bound).replace("{service_id:String}", "'svc1'")
            for k, v in bound.items():
                rw = rw.replace(f"{{{k}:String}}", f"'{v}'")
            assert "custom_fields[" not in rw
            return [json.loads(line) for line in str(sess.query(rw, "JSONEachRow")).splitlines() if line]

        monkeypatch.setattr(_sa, "query_logs", _exec)
        src = _sa._scoring_source("t", set(), ts_predicate=ts_pred)
        pairs = [
            ("s-frac", "good"),
            ("s-50", "bad"),
            ("s-neg", "good"),
            ("s-high", "bad"),
            ("s-zero", "good"),
            ("s-nan", "good"),
        ]
        hist = _sa._fetch_threshold_hist("svc1", src, ts_pred, pairs)
        label_hist = _sa._fetch_threshold_hist("svc1", src, ts_pred, pairs, labels_only=True)
        assert label_hist["good_bins"] == hist["good_bins"]
        assert label_hist["bad_bins"] == hist["bad_bins"]
        assert _sa._fetch_threshold_hist("svc1", src, ts_pred, [("s-zero", "neutral")], labels_only=True) == {
            "good_bins": [0] * 102,
            "bad_bins": [0] * 102,
        }
        expected_scores = [
            (49.99, "good"),
            (50.0, "bad"),
            (-5.2, "good"),
            (105.5, "bad"),
            (0.0, "good"),
            (float("nan"), "good"),
        ]
        for t in (0, 49, 50, 75, 99, 100):
            got = _sa._slice_threshold_hist(
                hist["total_bins"], hist["nan_total"], hist["good_bins"], hist["bad_bins"], t
            )
            assert got == {
                "total": len(expected_scores),
                "flagged_total": sum(1 for x, _ in expected_scores if x >= t),
                "flagged_good": sum(1 for x, lbl in expected_scores if x >= t and lbl == "good"),
                "flagged_bad": sum(1 for x, lbl in expected_scores if x >= t and lbl == "bad"),
                "passed_good": sum(1 for x, lbl in expected_scores if x < t and lbl == "good"),
                "passed_bad": sum(1 for x, lbl in expected_scores if x < t and lbl == "bad"),
            }
    finally:
        sess.query("DROP TABLE IF EXISTS request_facts_v2")
        sess.query("DROP TABLE IF EXISTS high_scale_batch_publications")
    monkeypatch.delenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", raising=False)


@pytest.mark.no_postgres
@pytest.mark.usefixtures("_clear_analytics_cache_between_tests")
def test_scoring_analytics_and_threshold_preview_share_empty_histogram(monkeypatch) -> None:
    from backend.routers.session_scoring import scoring_analytics as _sa

    monkeypatch.setattr(_sa, "_enforce_scoring_service_scope", lambda *_a, **_kw: None)
    monkeypatch.setattr(_sa, "_table_columns", lambda _sid: set())
    monkeypatch.setattr(_sa, "l2_enforce_readiness_block", lambda _sid: {"available": False})
    monkeypatch.setattr("backend.scoring.counts_by_label", lambda _sid: {"good": 2, "bad": 3, "neutral": 0})
    list_calls = 0

    def _counting_labels(_sid: str, limit: int = 500):
        nonlocal list_calls
        list_calls += 1
        return [{"sid": "s1", "label": "bad"}]

    monkeypatch.setattr("backend.scoring.list_labels", _counting_labels)
    sql_calls: list[str] = []

    def _zero_scored_query(_sid: str, sql: str, _params=()):
        sql_calls.append(sql)
        if "scoring:composite" in sql:
            return [{"g_dist": 1, "g_comp": 1, "g_lat": 1, "total_edge_rows": 4, "scored_rows": 0, "distinct_sids": 0}]
        return []

    monkeypatch.setattr(_sa, "query_logs", _zero_scored_query)
    _ss.scoring_analytics_composite(request=_fake_request(None), service_id="svc-share-0", since_hours=24)
    sql_calls.clear()
    tp0 = _ss.scoring_threshold_preview(
        request=_fake_request(None), service_id="svc-share-0", threshold=50, since_hours=24
    )
    assert sql_calls == []
    assert list_calls == 0
    assert tp0["total_scored_sessions"] == 0
    assert tp0["flagged"] == {"total": 0, "good": 0, "bad": 0, "unlabeled": 0}
    assert tp0["passed"] == {"good": 0, "bad": 0, "unlabeled": 0}

    # Different window (since_hours=12) must remain isolated and query ClickHouse.
    _ss.scoring_threshold_preview(request=_fake_request(None), service_id="svc-share-0", threshold=50, since_hours=12)
    assert len(sql_calls) == 1
    assert list_calls == 1

    # scored_rows > 0 with distinct_sids == 0 still runs top_flagged yet shares the empty histogram.
    _ss._analytics_cache.clear()
    sql_calls.clear()
    list_calls = 0

    def _sidless_scored_query(_sid: str, sql: str, _params=()):
        sql_calls.append(sql)
        if "scoring:composite" in sql:
            return [{"g_dist": 1, "g_comp": 1, "g_lat": 1, "total_edge_rows": 5, "scored_rows": 5, "distinct_sids": 0}]
        return []

    monkeypatch.setattr(_sa, "query_logs", _sidless_scored_query)
    _ss.scoring_analytics_composite(request=_fake_request(None), service_id="svc-share-nosid", since_hours=24)
    assert any("ORDER BY edge_score DESC" in s for s in sql_calls)
    sql_calls.clear()
    tp_nosid = _ss.scoring_threshold_preview(
        request=_fake_request(None), service_id="svc-share-nosid", threshold=50, since_hours=24
    )
    assert sql_calls == []
    assert list_calls == 0
    assert tp_nosid["total_scored_sessions"] == 0

    # Standalone analyst scoring-health with scored_rows=0 short-circuits admin threshold-preview.
    _ss._analytics_cache.clear()
    rt = _sa.request_facts_read_table()
    _sa._store_cached_entry(("scoring-health", "svc-share-h", 24, None, True, rt), {"scored_rows": 0})
    sql_calls.clear()
    list_calls = 0
    tp_h = _ss.scoring_threshold_preview(
        request=_fake_request(None), service_id="svc-share-h", threshold=50, since_hours=24
    )
    assert sql_calls == []
    assert list_calls == 0
    assert tp_h["total_scored_sessions"] == 0

    # Partial health entry missing distinct_sids must NOT falsely short-circuit threshold-preview.
    _ss._analytics_cache.clear()
    _sa._store_cached_entry(("scoring-health", "svc-share-partial", 24, None, False, rt), {"scored_rows": 12})
    monkeypatch.setattr(
        _sa,
        "query_logs",
        lambda _sid, sql, _params=(): (
            sql_calls.append(sql) or [{"score_bin": 80, "cnt": 2, "good_cnt": 0, "bad_cnt": 1}]
        ),
    )
    tp_p = _ss.scoring_threshold_preview(
        request=_fake_request(None), service_id="svc-share-partial", threshold=50, since_hours=24
    )
    assert len(sql_calls) == 1
    assert tp_p["total_scored_sessions"] == 2


@pytest.mark.no_postgres
@pytest.mark.usefixtures("_clear_analytics_cache_between_tests")
def test_scoring_v2_uses_materialized_edge_columns_while_v1_preserves_map(monkeypatch) -> None:
    from backend.routers.session_scoring import scoring_analytics as _sa

    ts_pred = "timestamp >= now() - INTERVAL 24 HOUR"
    captured: list[str] = []

    def _capture_query(_sid: str, sql: str, _params=()) -> list[dict]:
        captured.append(sql)
        return []

    monkeypatch.setattr(_sa, "query_logs", _capture_query)

    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
    v2_src = _sa._scoring_source("t", set(), ts_predicate=ts_pred)
    captured.clear()
    _sa._composite_aggregates_rows(
        "svc1",
        v2_src,
        ts_pred,
        "hour",
        True,
        True,
        need_dist=True,
        need_comp=True,
        need_lat_health=True,
        need_reasons=True,
    )
    _sa._fetch_threshold_hist("svc1", v2_src, ts_pred, [("sid-1", "bad")], labels_only=False)
    _sa._fetch_threshold_hist("svc1", v2_src, ts_pred, [("sid-1", "bad")], labels_only=True)
    assert len(captured) == 3
    v2_comp_sql, v2_hist_sql, v2_label_sql = captured

    assert "/* scoring:composite */" in v2_comp_sql
    assert "FROM request_facts_v2 PREWHERE " in v2_comp_sql
    assert "custom_fields[" not in v2_comp_sql
    for col in (
        "`_cf_edge_sid`",
        "`_cf_edge_cookie_compliance`",
        "`_cf_edge_score_reason`",
        "isNotNull(`_cf_edge_score`)",
    ):
        assert col in v2_comp_sql
    assert "`_cf_edge_cookie_compliance` != ''" in v2_comp_sql

    for sql in (v2_hist_sql, v2_label_sql):
        assert "FROM request_facts_v2 PREWHERE " in sql
        assert "custom_fields['edge_" not in sql
        for col in (
            "`_cf_edge_sid`",
            "`_cf_edge_cookie_compliance`",
            "`_cf_edge_score_reason`",
            "isNotNull(`_cf_edge_score`)",
        ):
            assert col in sql
    assert "`_cf_edge_sid` != ''" in v2_hist_sql
    assert "`_cf_edge_sid` IN ({bad_sid_0:String})" in v2_label_sql

    monkeypatch.delenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", raising=False)
    v1_src = _sa._scoring_source("t", set(), ts_predicate=ts_pred)
    captured.clear()
    _sa._composite_aggregates_rows(
        "svc1",
        v1_src,
        ts_pred,
        "hour",
        True,
        True,
        need_dist=True,
        need_comp=True,
        need_lat_health=True,
        need_reasons=True,
    )
    _sa._fetch_threshold_hist("svc1", v1_src, ts_pred, [("sid-1", "bad")], labels_only=False)
    _sa._fetch_threshold_hist("svc1", v1_src, ts_pred, [("sid-1", "bad")], labels_only=True)
    assert len(captured) == 3
    v1_comp_sql, v1_hist_sql, v1_label_sql = captured

    assert "FROM request_facts PREWHERE " in v1_comp_sql
    for expr in (
        "custom_fields['edge_sid']",
        "custom_fields['edge_cookie_compliance']",
        "custom_fields['edge_score_reason']",
        "custom_fields['edge_score'] != ''",
    ):
        assert expr in v1_comp_sql
    for col in ("`_cf_edge_sid`", "`_cf_edge_cookie_compliance`", "`_cf_edge_score_reason`"):
        assert col not in v1_comp_sql
        assert col not in v1_hist_sql
        assert col not in v1_label_sql
    assert "custom_fields['edge_sid'] != ''" in v1_hist_sql
    assert "custom_fields['edge_sid'] IN ({bad_sid_0:String})" in v1_label_sql
    for sql in (v1_hist_sql, v1_label_sql):
        assert "custom_fields['edge_cookie_compliance']" in sql
        assert "custom_fields['edge_score_reason']" in sql
        assert "custom_fields['edge_score'] != ''" in sql


@pytest.mark.no_postgres
def test_with_src_prewhere_orders_cheap_predicates_before_batch_fence() -> None:
    from backend.routers.session_scoring import scoring_analytics as _sa

    src = (
        "(SELECT event_timestamp AS timestamp FROM request_facts "
        "WHERE service_id={service_id:String} AND publication_state='visible' "
        "AND batch_id NOT IN (SELECT batch_id FROM high_scale_batch_publications))"
    )
    out = _sa._with_src_prewhere(src, "custom_fields['edge_score'] != ''", "custom_fields['edge_sid'] != ''")
    assert out.index("service_id={service_id:String}") < out.index("custom_fields['edge_score'] != ''")
    assert out.index("custom_fields['edge_sid'] != ''") < out.index("batch_id NOT IN")


@pytest.mark.no_postgres
@pytest.mark.usefixtures("_clear_analytics_cache_between_tests")
def test_threshold_preview_waits_for_inflight_composite_and_skips_scan(monkeypatch) -> None:
    import threading

    from backend.routers.session_scoring import scoring_analytics as _sa

    monkeypatch.setattr(_sa, "_enforce_scoring_service_scope", lambda *_a, **_kw: None)
    monkeypatch.setattr(_sa, "_table_columns", lambda _sid: set())
    monkeypatch.setattr("backend.scoring.counts_by_label", lambda _sid: {"good": 1, "bad": 1, "neutral": 0})
    monkeypatch.setattr("backend.scoring.list_labels", lambda _sid, limit=500: [{"sid": "s1", "label": "bad"}])

    rt = _sa.request_facts_read_table()
    key = ("svc-inflight", 24, None, rt)
    ev = threading.Event()
    _sa._composite_inflight[key] = ev
    sql_calls: list[str] = []
    monkeypatch.setattr(_sa, "query_logs", lambda _sid, sql, _params=(): sql_calls.append(sql) or [])

    def _finish_composite() -> None:
        _sa._store_cached_entry(
            _sa._threshold_total_cache_key("svc-inflight", 24, None, rt),
            _sa._empty_threshold_total_hist(),
        )
        _sa._composite_inflight.pop(key, None)
        ev.set()

    timer = threading.Timer(0.05, _finish_composite)
    timer.start()
    try:
        res = _sa.scoring_threshold_preview(
            request=_fake_request(None), service_id="svc-inflight", threshold=50, since_hours=24
        )
    finally:
        timer.cancel()
        _sa._composite_inflight.pop(key, None)
        ev.set()
    assert sql_calls == []
    assert res["total_scored_sessions"] == 0


@pytest.mark.no_postgres
@pytest.mark.usefixtures("_clear_analytics_cache_between_tests")
def test_composite_fast_path_skips_heavy_states_when_scoring_columns_empty(monkeypatch) -> None:
    from backend.routers.session_scoring import scoring_analytics as _sa

    monkeypatch.delenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", raising=False)
    monkeypatch.setattr(_sa, "_is_real_scoring_ch", lambda _sid: True)
    ts_pred = "timestamp >= now() - INTERVAL 24 HOUR"
    src = _sa._scoring_source("t", set(), ts_predicate=ts_pred)

    calls: list[str] = []

    def _fake_empty(_sid: str, sql: str, _params=()):
        calls.append(sql)
        if "scoring:composite_probe" in sql:
            return [{"s_cnt": 0, "c_cnt": 0, "r_cnt": 0, "rtt_cnt": 0, "exec_cnt": 0}]
        return [{"lat_bucket": "2026-12-28 05:00:00", "total_count": 42}]

    monkeypatch.setattr(_sa, "query_logs", _fake_empty)
    rows = _sa._composite_aggregates_rows(
        "svc-empty",
        src,
        ts_pred,
        "hour",
        True,
        True,
        need_dist=True,
        need_comp=True,
        need_lat_health=True,
        need_reasons=True,
    )
    assert len(calls) == 2
    assert "scoring:composite_probe" in calls[0]
    assert "sumMapIf" not in calls[1]
    assert "quantilesIfState" not in calls[1]
    assert "splitByChar" not in calls[1]
    assert rows[0]["g_lat"] == 0 and rows[0]["total_count"] == 42 and rows[0]["rtt_p50_us"] is None
    assert rows[1]["g_lat"] == 1 and rows[1]["total_edge_rows"] == 42 and rows[1]["scored_rows"] == 0
    assert rows[1]["reason_map"] == ([], [])

    # Any non-zero scoring column (including rtt_cnt alone) must run the full composite SQL.
    calls.clear()

    def _fake_rtt_only(_sid: str, sql: str, _params=()):
        calls.append(sql)
        if "scoring:composite_probe" in sql:
            return [{"s_cnt": 0, "c_cnt": 0, "r_cnt": 0, "rtt_cnt": 1, "exec_cnt": 0}]
        return []

    monkeypatch.setattr(_sa, "query_logs", _fake_rtt_only)
    _sa._composite_aggregates_rows(
        "svc-empty",
        src,
        ts_pred,
        "hour",
        True,
        True,
        need_dist=True,
        need_comp=True,
        need_lat_health=True,
        need_reasons=True,
    )
    assert len(calls) == 2
    assert "scoring:composite_probe" in calls[0]
    assert "quantilesIfState" in calls[1]


@pytest.mark.no_postgres
@pytest.mark.usefixtures("_clear_analytics_cache_between_tests")
def test_composite_fast_path_fences_probe_and_uses_aggregates_with_exact_edges(monkeypatch) -> None:
    from backend.routers.session_scoring import scoring_analytics as _sa

    monkeypatch.delenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", raising=False)
    monkeypatch.delenv("HIGH_SCALE_AGG_V2_READ", raising=False)
    monkeypatch.setattr(_sa, "_is_real_scoring_ch", lambda _sid: True)
    monkeypatch.setattr(_sa, "_resolve_scoring_ch_client", lambda _sid: None)
    ts_pred = (
        "timestamp >= parseDateTime64BestEffort('2026-12-28T05:00:15+00:00', 3, 'UTC') "
        "AND timestamp < parseDateTime64BestEffort('2026-12-28T06:00:45+00:00', 3, 'UTC')"
    )
    src = _sa._scoring_source("t", set(), ts_predicate=ts_pred)

    calls: list[tuple[str, dict]] = []

    def _fake_empty(_sid: str, sql: str, params=()):
        calls.append((sql, dict(params or {})))
        if "scoring:composite_probe" in sql:
            return [{"s_cnt": 0, "c_cnt": 0, "r_cnt": 0, "rtt_cnt": 0, "exec_cnt": 0}]
        return [{"lat_bucket": "2026-12-28 05:00:00", "total_count": 42}]

    monkeypatch.setattr(_sa, "query_logs", _fake_empty)
    rows = _sa._composite_aggregates_rows(
        "svc-empty",
        src,
        ts_pred,
        "hour",
        True,
        True,
        need_dist=True,
        need_comp=True,
        need_lat_health=True,
        need_reasons=True,
    )
    assert len(calls) == 2
    probe_sql = calls[0][0]
    edge_sql, edge_params = calls[1]
    assert "scoring:composite_probe" in probe_sql
    assert "publication_state='visible'" in probe_sql
    assert "high_scale_batch_publications" in probe_sql
    assert "FROM request_aggregates " in edge_sql
    assert "dimension = 'edge' AND lower(value) IN ('1', 'true')" in edge_sql
    assert "UNION ALL" in edge_sql
    assert "FROM request_facts " in edge_sql
    assert "edge_0_s" in edge_params and "edge_1_e" in edge_params
    assert rows[0]["total_count"] == 42 and rows[1]["total_edge_rows"] == 42


@pytest.mark.no_postgres
@pytest.mark.usefixtures("_clear_analytics_cache_between_tests")
def test_composite_probe_prewhere_short_circuits_and_fences_pending_in_chdb(monkeypatch, tmp_path) -> None:
    chdb = pytest.importorskip("chdb")
    from backend.high_scale.aggregate_query import _HourlyRollupPlan
    from backend.routers.session_scoring import scoring_analytics as _sa

    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
    monkeypatch.setenv("HIGH_SCALE_AGG_V2_READ", "1")
    monkeypatch.setattr(_sa, "_is_real_scoring_ch", lambda _sid: True)
    monkeypatch.setattr(_sa, "_resolve_scoring_ch_client", lambda _sid: None)
    monkeypatch.setattr(
        "backend.high_scale.aggregate_query._resolve_hourly_rollup_plan",
        lambda *_a, **_kw: _HourlyRollupPlan(clean_pairs=(), dirty_spans=()),
    )

    sess = chdb.session.Session(str(tmp_path / "chdb"))
    try:
        sess.query(
            "CREATE TABLE high_scale_batch_publications ("
            "service_id String, domain String, generation UInt64, batch_id UUID, "
            "publication_state String, manifest_version UInt64"
            ") ENGINE = MergeTree() ORDER BY (service_id, domain, generation, batch_id)"
        )
        sess.query(
            "CREATE TABLE request_facts_v2 ("
            "service_id LowCardinality(String), event_timestamp DateTime64(3, 'UTC'), batch_id UUID, "
            "`_cf_edge` Nullable(UInt8), `_cf_edge_score` Nullable(Float64), "
            "`_cf_edge_cookie_compliance` LowCardinality(String) DEFAULT '', "
            "`_cf_edge_score_reason` LowCardinality(String) DEFAULT '', "
            "`_cf_edge_score_rtt_us` Nullable(Int64), `_cf_edge_score_exec_us` Nullable(Int64), "
            "`_cf_edge_sid` String DEFAULT '', `_cf_edge_score_l2` Nullable(Float64)"
            ") ENGINE = MergeTree() ORDER BY (service_id, toStartOfHour(event_timestamp), event_timestamp)"
        )
        sess.query(
            "CREATE TABLE request_aggregates_v2 ("
            "service_id LowCardinality(String), bucket_start DateTime('UTC'), dimension LowCardinality(String), "
            "value String, request_count UInt64, batch_id UUID, publication_state Enum8('pending' = 1, 'visible' = 2), "
            "w_request_count Float64 DEFAULT 0"
            ") ENGINE = MergeTree() ORDER BY (service_id, dimension, bucket_start, value, batch_id)"
        )
        vis_bid = "11111111-1111-1111-1111-111111111111"
        pend_bid = "22222222-2222-2222-2222-222222222222"
        vis_agg = "33333333-3333-3333-3333-333333333333"
        pend_agg = "44444444-4444-4444-4444-444444444444"
        sess.query(
            "INSERT INTO high_scale_batch_publications VALUES "
            f"('svc1', 'request', 1, '{vis_bid}', 'visible', 1), "
            f"('svc1', 'request', 2, '{pend_bid}', 'pending', 1), "
            f"('svc1', 'request_aggregate', 1, '{vis_agg}', 'visible', 1), "
            f"('svc1', 'request_aggregate', 2, '{pend_agg}', 'pending', 1)"
        )
        # Only the pending batch carries scoring columns; visible rows are unscored edge hits.
        sess.query(
            "INSERT INTO request_facts_v2 VALUES "
            f"('svc1', '2026-12-28 05:00:30.000', '{vis_bid}', 1, NULL, '', '', NULL, NULL, '', NULL), "
            f"('svc1', '2026-12-28 05:00:40.000', '{pend_bid}', 1, 91.0, 'missin', 'bot', 500, 100, 'pend-sid', 80.0), "
            f"('svc1', '2026-12-28 06:00:15.000', '{vis_bid}', 1, NULL, '', '', NULL, NULL, '', NULL), "
            f"('svc1', '2026-12-28 06:00:20.000', '{pend_bid}', 1, NULL, '', '', NULL, NULL, '', NULL)"
        )
        sess.query(
            "INSERT INTO request_aggregates_v2 VALUES "
            f"('svc1', '2026-12-28 05:01:00', 'edge', '1', 10, '{vis_agg}', 'visible', 10), "
            f"('svc1', '2026-12-28 05:01:00', 'edge', '1', 99, '{pend_agg}', 'pending', 99)"
        )

        import json
        from datetime import datetime as _dt

        def _bind(sql: str, params: dict) -> str:
            out = sql.replace("{service_id:String}", "'svc1'")
            for k, v in params.items():
                if isinstance(v, _dt):
                    lit = f"toDateTime64('{v.strftime('%Y-%m-%d %H:%M:%S.%f')[:-3]}', 3, 'UTC')"
                    out = out.replace(f"{{{k}:DateTime64(3)}}", lit)
            return out

        calls: list[str] = []

        def _exec(_sid: str, sql: str, params=()):
            calls.append(sql)
            raw = str(sess.query(_bind(sql, dict(params or {})), "JSONEachRow"))
            return [json.loads(line) for line in raw.splitlines() if line.strip()]

        monkeypatch.setattr(_sa, "query_logs", _exec)
        ts_pred = (
            "timestamp >= parseDateTime64BestEffort('2026-12-28T05:00:15+00:00', 3, 'UTC') "
            "AND timestamp < parseDateTime64BestEffort('2026-12-28T06:00:45+00:00', 3, 'UTC')"
        )
        src = _sa._scoring_source("t", set(), ts_predicate=ts_pred)
        rows = _sa._composite_aggregates_rows(
            "svc1",
            src,
            ts_pred,
            "hour",
            True,
            True,
            need_dist=True,
            need_comp=True,
            need_lat_health=True,
            need_reasons=True,
        )
        assert len(calls) == 2
        probe_sql, edge_sql = calls
        assert "scoring:composite_probe" in probe_sql
        assert "SELECT 1 AS has_scoring" in probe_sql
        assert "LIMIT 1" in probe_sql
        pre_part, where_part = probe_sql.split(" WHERE ", 1)
        assert "isNotNull(`_cf_edge_score`)" in pre_part
        assert "`_cf_edge_cookie_compliance` != ''" in pre_part
        assert "`_cf_edge_score_reason` != ''" in pre_part
        assert "isNotNull(`_cf_edge_score_rtt_us`)" in pre_part
        assert "isNotNull(`_cf_edge_score_exec_us`)" in pre_part
        assert "high_scale_batch_publications" in where_part
        assert "sumMapIf" not in edge_sql
        buckets = {r["lat_bucket"][:19]: r["total_count"] for r in rows if r["g_lat"] == 0}
        summary = next(r for r in rows if r["g_lat"] == 1)
        assert buckets == {"2026-12-28 05:00:00": 11, "2026-12-28 06:00:00": 1}
        assert summary["total_edge_rows"] == 12
        assert summary["scored_rows"] == 0

        # Once a visible scored row exists, probe returns 1 and full composite SQL runs.
        sess.query(
            "INSERT INTO request_facts_v2 VALUES "
            f"('svc1', '2026-12-28 05:02:00.000', '{vis_bid}', 1, 77.0, 'ok', 'r1', 250, 50, 'vis-sid', 10.0)"
        )
        calls.clear()
        rows_scored = _sa._composite_aggregates_rows(
            "svc1",
            src,
            ts_pred,
            "hour",
            True,
            True,
            need_dist=True,
            need_comp=True,
            need_lat_health=True,
            need_reasons=True,
        )
        assert len(calls) == 2
        assert "scoring:composite_probe" in calls[0]
        assert "quantilesIfState" in calls[1]
        summary_scored = next(r for r in rows_scored if r["g_dist"] == 1 and r["g_comp"] == 1 and r["g_lat"] == 1)
        assert summary_scored["scored_rows"] == 1
    finally:
        sess.close()


@pytest.mark.no_postgres
@pytest.mark.usefixtures("_clear_analytics_cache_between_tests")
def test_composite_fast_path_resolves_relative_window_and_pins_hourly_plan(monkeypatch) -> None:
    from datetime import UTC
    from datetime import datetime as _dt

    from backend.high_scale.aggregate_query import _HourlyRollupPlan
    from backend.routers.session_scoring import scoring_analytics as _sa

    class _FakeDatetime(_dt):
        fixed_now = _dt(2026, 12, 28, 12, 34, 56, 789123, tzinfo=UTC)

        @classmethod
        def now(cls, tz=None):
            return cls.fixed_now if tz is None else cls.fixed_now.astimezone(tz)

    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
    monkeypatch.setenv("HIGH_SCALE_AGG_V2_READ", "1")
    monkeypatch.setattr(_sa, "_is_real_scoring_ch", lambda _sid: True)
    monkeypatch.setattr(_sa, "_resolve_scoring_ch_client", lambda _sid: object())
    monkeypatch.setattr(_sa, "datetime", _FakeDatetime)
    monkeypatch.setattr(
        "backend.high_scale.aggregate_query.can_use_hourly_rollup",
        lambda _c, _d, hs, he: (
            _dt(2026, 12, 27, 13, 0, 0, tzinfo=UTC),
            _dt(2026, 12, 28, 12, 0, 0, tzinfo=UTC),
        ),
    )
    monkeypatch.setattr(
        "backend.high_scale.aggregate_query._resolve_hourly_rollup_plan",
        lambda *_a, **_kw: _HourlyRollupPlan(
            clean_pairs=((1798376400, 100),),
            dirty_spans=(),
        ),
    )

    ts_pred = "timestamp >= now() - INTERVAL 24 HOUR"
    src = _sa._scoring_source("t", set(), ts_predicate=ts_pred)
    calls: list[tuple[str, dict]] = []

    def _fake_empty(_sid: str, sql: str, params=()):
        calls.append((sql, dict(params or {})))
        if "scoring:composite_probe" in sql:
            return []
        return [{"lat_bucket": "2026-12-28 12:00:00", "total_count": 7}]

    monkeypatch.setattr(_sa, "query_logs", _fake_empty)
    rows = _sa._composite_aggregates_rows(
        "svc-rel",
        src,
        ts_pred,
        "hour",
        True,
        True,
        need_dist=True,
        need_comp=True,
        need_lat_health=True,
        need_reasons=True,
    )
    assert len(calls) == 2
    edge_sql, edge_params = calls[1]
    assert "request_aggregates_1h_v2 " in edge_sql
    assert "bucket_start = toDateTime(1798376400, 'UTC') AND generation = toUInt64(100)" in edge_sql
    assert "arrayJoin" not in edge_sql
    assert "request_aggregates_1h_v2_marker" not in edge_sql
    assert "request_aggregates_1h_v2_dirty" not in edge_sql
    assert "NOT IN (SELECT bucket_start FROM _clean_pairs)" not in edge_sql
    assert "edge_0_s" in edge_params and "edge_0_e" in edge_params
    assert "edge_1_s" in edge_params and "edge_1_e" not in edge_params
    assert edge_params["edge_1_s"] == _dt(2026, 12, 28, 12, 34, 0, tzinfo=UTC)
    assert rows[0]["total_count"] == 7 and rows[1]["total_edge_rows"] == 7

    # Exact whole-minute relative now still attaches an open-ended trailing edge for in-flight rows.
    _FakeDatetime.fixed_now = _dt(2026, 12, 28, 12, 34, 0, 0, tzinfo=UTC)
    calls.clear()
    _sa._composite_aggregates_rows(
        "svc-rel", src, ts_pred, "hour", False, False, need_dist=False, need_comp=False, need_lat_health=True
    )
    edge_sql_exact, edge_params_exact = calls[1]
    assert "FROM request_facts_v2 PREWHERE " in edge_sql_exact
    assert "edge_0_s" in edge_params_exact and "edge_0_e" not in edge_params_exact
    assert edge_params_exact["edge_0_s"] == _dt(2026, 12, 28, 12, 34, 0, tzinfo=UTC)

    # When no sealed hours exist, omit WITH _clean_pairs and query request_aggregates_v2 once.
    _FakeDatetime.fixed_now = _dt(2026, 12, 28, 12, 34, 56, 0, tzinfo=UTC)
    monkeypatch.setattr(
        "backend.high_scale.aggregate_query._resolve_hourly_rollup_plan",
        lambda *_a, **_kw: _HourlyRollupPlan(
            clean_pairs=(),
            dirty_spans=((1798376400, 1798459200),),
        ),
    )
    calls.clear()
    _sa._composite_aggregates_rows(
        "svc-rel", src, ts_pred, "hour", False, False, need_dist=False, need_comp=False, need_lat_health=True
    )
    no_hourly_sql, no_hourly_params = calls[1]
    assert "WITH _clean_pairs" not in no_hourly_sql
    assert "request_aggregates_1h_v2" not in no_hourly_sql
    assert no_hourly_sql.count("FROM request_aggregates_v2 ") == 1
    assert "int_start" in no_hourly_params and "int_end" in no_hourly_params

    # Sub-minute explicit window falls back to raw scan with time + edge in PREWHERE and fence in WHERE.
    short_ts = (
        "timestamp >= parseDateTime64BestEffort('2026-12-28T12:34:10+00:00', 3, 'UTC') "
        "AND timestamp < parseDateTime64BestEffort('2026-12-28T12:34:40+00:00', 3, 'UTC')"
    )
    short_src = _sa._scoring_source("t", set(), ts_predicate=short_ts)
    calls.clear()
    _sa._composite_aggregates_rows(
        "svc-rel", short_src, short_ts, "minute", False, False, need_dist=False, need_comp=False, need_lat_health=True
    )
    short_sql = calls[1][0]
    short_pre, short_where = short_sql.split(" WHERE ", 1)
    assert "ifNull(`_cf_edge` = 1, 0)" in short_pre
    assert "event_timestamp" in short_pre
    assert "high_scale_batch_publications" in short_where
