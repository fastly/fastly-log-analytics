"""Cross-edition contract tests validating High-Scale /api/usage/* against shared/usage_contract_spec.json."""

from __future__ import annotations

import json
import re
from pathlib import Path
from types import SimpleNamespace
from typing import Any

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from backend import config as svcconfig
from backend.core import metadata as metadata_db
from backend.core.metadata import fos_usage
from backend.core.request_context import get_source, require_admin
from backend.high_scale import postgres_control
from backend.high_scale import rum as hs_rum
from backend.repositories.utils.response_cache import invalidate_service_cache
from backend.routers import usage

_REPO_ROOT = Path(__file__).resolve().parents[2]
_SPEC_PATH = _REPO_ROOT / "shared" / "usage_contract_spec.json"
_SPEC: dict[str, Any] = json.loads(_SPEC_PATH.read_text(encoding="utf-8"))
_UTC_Z_RE = re.compile(_SPEC["timestamps"]["rfc3339_utc_z_regex"])
_DATE_RE = re.compile(_SPEC["timestamps"]["date_utc_regex"])

_HOUR0 = 1766224800  # 2025-12-20T10:00:00Z
_HOUR1 = _HOUR0 + 3600
_RANGE = {"start": "2025-12-20T10:00:00Z", "end": "2025-12-20T12:00:00Z"}
_COMPUTE_RANGE = {"start_time": "2025-12-20T10:00:00Z", "end_time": "2025-12-20T12:00:00Z"}


def _clear_usage_caches(service_id: str) -> None:
    invalidate_service_cache(service_id)
    usage._STORAGE_INSPECTION_CACHE.clear()
    usage._FASTLY_STATS_CACHE.clear()
    usage._PREFILL_META_CACHE.clear()
    usage._PREFILL_LOG_SIZE_CACHE.clear()
    usage._EDGE_RATIO_CACHE.clear()
    usage._RUM_BREAKDOWN_CACHE.clear()


def _make_client(source: dict[str, Any]) -> TestClient:
    app = FastAPI()
    app.include_router(usage.usage_router)
    app.dependency_overrides[require_admin] = lambda: None
    app.dependency_overrides[get_source] = lambda: source
    return TestClient(app)


def _assert_contract(endpoint: str, body: dict[str, Any], *, granularity: str | None = None) -> None:
    ep_spec = _SPEC["endpoints"][endpoint]

    for field in _SPEC["envelope"]["required_boolean_fields"]:
        assert field in body and isinstance(body[field], bool), f"{endpoint}: {field}={body.get(field)!r}"
    for legacy in _SPEC["envelope"]["forbidden_legacy_fields"]:
        assert legacy not in body, f"{endpoint}: unexpected legacy key {legacy}"

    if ep_spec.get("storage_sum_invariant"):
        sb_spec = _SPEC["storage_billing"]
        total = body.get(sb_spec["total_field"])
        components = [body.get(name) for name in sb_spec["component_fields"]]
        if total is not None and all(v is not None for v in components):
            assert abs(float(total) - sum(float(v) for v in components)) <= sb_spec["tolerance"], (
                f"{endpoint}: total={total} != sum({components})"
            )

    for ts_field in ep_spec.get("utc_z_fields", []):
        value = body.get(ts_field)
        if value is not None:
            assert isinstance(value, str) and _UTC_Z_RE.fullmatch(value), f"{endpoint}: {ts_field}={value!r}"

    bucket_key = ep_spec.get("bucket_array")
    ts_key = ep_spec.get("bucket_timestamp_field")
    if bucket_key and ts_key:
        rows = body.get(bucket_key)
        optional_missing = (
            ep_spec.get("bucket_array_optional_when_unavailable")
            and body.get("source") == "unavailable"
            and bucket_key not in body
        )
        if not optional_missing:
            assert isinstance(rows, list), f"{endpoint}: {bucket_key} is not a list"
            effective_gran = granularity if granularity is not None else body.get("granularity")
            for row in rows:
                ts = row.get(ts_key)
                assert isinstance(ts, str), f"{endpoint}: {ts_key}={ts!r}"
                if ep_spec.get("daily_date_only"):
                    assert _DATE_RE.fullmatch(ts), f"{endpoint}: {ts_key}={ts!r}"
                elif effective_gran == "day":
                    assert _DATE_RE.fullmatch(ts), f"{endpoint}: daily {ts_key}={ts!r}"
                else:
                    assert _UTC_Z_RE.fullmatch(ts), f"{endpoint}: {ts_key}={ts!r}"

    if ep_spec.get("incomplete_requires_reason") and body.get("complete") is False:
        reason = body.get("reason")
        assert isinstance(reason, str) and len(reason) > 0, f"{endpoint}: incomplete missing reason ({reason!r})"

    if ep_spec.get("unavailable_source_requires_reason") and body.get("source") == "unavailable":
        reason = body.get("reason")
        assert isinstance(reason, str) and len(reason) > 0, f"{endpoint}: unavailable missing reason ({reason!r})"

    if ep_spec.get("availability_field"):
        avail = body.get("availability")
        avail_spec = _SPEC["availability"]
        assert isinstance(avail, dict), f"{endpoint}: missing availability object"
        assert avail.get("status") in avail_spec["statuses"], f"{endpoint}: bad status {avail.get('status')!r}"
        assert isinstance(avail.get("complete"), bool), f"{endpoint}: availability.complete must be bool"
        provenance = avail.get("provenance")
        assert isinstance(provenance, list) and all(isinstance(p, str) for p in provenance), (
            f"{endpoint}: availability.provenance={provenance!r}"
        )
        if avail["status"] == avail_spec["ok_status"]:
            assert avail["complete"] is True, f"{endpoint}: ok availability must be complete"
            assert avail.get("reason") is None, f"{endpoint}: ok availability must have null reason"
        else:
            assert avail["complete"] is False, f"{endpoint}: {avail['status']} availability must not be complete"
            reason = avail.get("reason")
            assert isinstance(reason, str) and len(reason) > 0, (
                f"{endpoint}: {avail['status']} availability missing reason ({reason!r})"
            )


def _mock_base_config(monkeypatch: pytest.MonkeyPatch, cfg: dict[str, Any] | None = None) -> None:
    monkeypatch.delenv("DEBUG_RESPONSES", raising=False)
    monkeypatch.setattr(svcconfig, "load_config", lambda _sid: cfg if cfg is not None else {})
    monkeypatch.setattr(svcconfig, "get_status", lambda _sid: {})
    monkeypatch.setattr(svcconfig, "load_usage_logging_config", lambda: {})
    monkeypatch.setattr(svcconfig, "get_fastly_logging_service_id", lambda: "")
    monkeypatch.setattr(svcconfig, "active_log_field_ids", lambda _src: set())


@pytest.mark.no_postgres
def test_spec_covers_all_eight_usage_endpoints() -> None:
    route_paths = {route.path for route in usage.usage_router.routes}
    assert set(_SPEC["endpoints"]) == route_paths
    assert len(route_paths) == 8


@pytest.mark.no_postgres
@pytest.mark.parametrize(
    ("case", "billing_complete", "fail_reads", "expected_status"),
    [
        ("complete", True, False, "ok"),
        ("incomplete", False, False, "partial"),
        ("unavailable", False, True, "unavailable"),
    ],
)
def test_current_storage_contract(
    monkeypatch: pytest.MonkeyPatch,
    case: str,
    billing_complete: bool,
    fail_reads: bool,
    expected_status: str,
) -> None:
    sid = f"contract-storage-{case}"
    _clear_usage_caches(sid)
    _mock_base_config(monkeypatch)
    monkeypatch.setattr(
        usage,
        "get_high_scale_service_registry",
        lambda: SimpleNamespace(resolve=lambda s: SimpleNamespace(service_id=s)),
    )
    monkeypatch.setattr(
        "backend.core.metadata.ingest_log.get_quarantine_storage_total",
        lambda _n: (_ for _ in ()).throw(RuntimeError("quarantine down")) if fail_reads else 0,
    )

    class _FakePG:
        def source_storage_window(self, _sid: str, _start: Any, _end: Any) -> dict[str, int]:
            return {"files": 2, "bytes": 400, "rum_bytes": 50}

        def archive_storage_summary(self, _sid: str) -> dict[str, int]:
            if fail_reads:
                raise RuntimeError("archive down")
            return {"live_bytes": 1000, "live_objects": 3, "expired_30d_bytes": 100, "live_rum_bytes": 200}

        def storage_billing_summary(
            self, _sid: str, _start: Any, _end: Any, *, minimum_days: int = 30
        ) -> tuple[float, float, float, bool, list[str]]:
            if fail_reads:
                raise RuntimeError("pg down")
            return (1.25, 0.5, 2.75, billing_complete, ["high-scale:archive_manifests"])

    monkeypatch.setattr(postgres_control, "PostgresControlPlane", _FakePG)
    client = _make_client({"name": sid, "service_id": sid, "bucket": "b", "prefix": ""})
    try:
        resp = client.get("/api/usage/current-storage", params=_RANGE)
        assert resp.status_code == 200, resp.text
        body = resp.json()
        _assert_contract("/api/usage/current-storage", body)
        assert body["availability"]["status"] == expected_status
        assert body["storage_billing_complete"] is (billing_complete and not fail_reads)
        if not fail_reads:
            assert body["total_billed_gb_hours"] == pytest.approx(4.5, abs=1e-9)
    finally:
        _clear_usage_caches(sid)


@pytest.mark.no_postgres
@pytest.mark.parametrize("by", ["hour", "day"])
def test_operations_contract_complete_partial_and_unavailable(monkeypatch: pytest.MonkeyPatch, by: str) -> None:
    sid = f"contract-ops-{by}"
    _clear_usage_caches(sid)
    _mock_base_config(monkeypatch)
    naive_bucket = "2025-12-20T10:00" if by == "hour" else "2025-12-20"
    monkeypatch.setattr(
        fos_usage,
        "get_usage_operation_buckets",
        lambda *_a, **_kw: {
            "data": [{"date": naive_bucket, "class_a": 10, "class_b": 4}],
            "total_class_a": 10,
            "total_class_b": 4,
        },
    )
    client = _make_client({"name": sid, "service_id": sid})
    try:
        ok_resp = client.get("/api/usage/operations", params={**_RANGE, "by": by})
        assert ok_resp.status_code == 200, ok_resp.text
        ok_body = ok_resp.json()
        _assert_contract("/api/usage/operations", ok_body, granularity=by)
        assert ok_body["availability"]["status"] == "ok"

        sid_partial = f"contract-ops-partial-{by}"
        _clear_usage_caches(sid_partial)
        monkeypatch.setattr(svcconfig, "load_config", lambda _s: {"scoring": {"scoring_service_id": "scorer-1"}})
        monkeypatch.setattr(usage, "get_fastly_api_key", lambda _s: "tok-ops")
        monkeypatch.setattr(usage, "api_key_or_mock", lambda k: k)
        monkeypatch.setattr(
            usage,
            "_fastly_api",
            lambda *_a, **_kw: (_ for _ in ()).throw(RuntimeError("kv boom")),
        )
        partial_resp = _make_client({"name": sid_partial, "service_id": sid_partial}).get(
            "/api/usage/operations", params={**_RANGE, "by": by}
        )
        assert partial_resp.status_code == 200, partial_resp.text
        partial_body = partial_resp.json()
        _assert_contract("/api/usage/operations", partial_body, granularity=by)
        assert partial_body["complete"] is False
        assert partial_body["availability"]["status"] == "partial"

        sid_down = f"contract-ops-down-{by}"
        _clear_usage_caches(sid_down)
        monkeypatch.setattr(
            fos_usage,
            "get_usage_operation_buckets",
            lambda *_a, **_kw: (_ for _ in ()).throw(RuntimeError("ledger down")),
        )
        down_resp = _make_client({"name": sid_down, "service_id": sid_down}).get(
            "/api/usage/operations", params={**_RANGE, "by": by}
        )
        assert down_resp.status_code == 200, down_resp.text
        down_body = down_resp.json()
        _assert_contract("/api/usage/operations", down_body, granularity=by)
        assert down_body["complete"] is False
        assert down_body["availability"]["status"] == "unavailable"
    finally:
        _clear_usage_caches(sid)
        _clear_usage_caches(f"contract-ops-partial-{by}")
        _clear_usage_caches(f"contract-ops-down-{by}")


@pytest.mark.no_postgres
@pytest.mark.parametrize("by", ["minute", "hour", "day"])
def test_bandwidth_contract_complete_and_incomplete(monkeypatch: pytest.MonkeyPatch, by: str) -> None:
    sid = f"contract-bw-{by}"
    _clear_usage_caches(sid)
    _mock_base_config(monkeypatch)
    monkeypatch.setattr(usage, "get_fastly_api_key", lambda _s: "tok-bw")
    monkeypatch.setattr(usage, "api_key_or_mock", lambda k: k)
    monkeypatch.setattr(
        usage,
        "_fastly_api",
        lambda *_a, **_kw: {"data": [{"start_time": _HOUR0, "bandwidth": 2048, "requests": 12}]},
    )
    try:
        resp = _make_client(
            {"name": sid, "service_id": sid, "logging_service_id": "log-1", "cdn_service_id": "cdn-1"}
        ).get("/api/usage/bandwidth", params={**_RANGE, "by": by})
        assert resp.status_code == 200, resp.text
        body = resp.json()
        _assert_contract("/api/usage/bandwidth", body, granularity=by)
        assert body["complete"] is True
        assert body["availability"]["status"] == "ok"

        sid_missing = f"contract-bw-missing-{by}"
        _clear_usage_caches(sid_missing)
        miss_resp = _make_client(
            {"name": sid_missing, "service_id": sid_missing, "logging_service_id": "log-1", "cdn_service_id": ""}
        ).get("/api/usage/bandwidth", params={**_RANGE, "by": by})
        assert miss_resp.status_code == 200, miss_resp.text
        miss_body = miss_resp.json()
        _assert_contract("/api/usage/bandwidth", miss_body, granularity=by)
        assert miss_body["complete"] is False
        assert miss_body["availability"]["status"] == "unavailable"

        sid_auth = f"contract-bw-auth-{by}"
        _clear_usage_caches(sid_auth)
        monkeypatch.setattr(
            usage,
            "_fastly_api",
            lambda *_a, **_kw: (_ for _ in ()).throw(RuntimeError("HTTP 401 Unauthorized")),
        )
        auth_resp = _make_client(
            {"name": sid_auth, "service_id": sid_auth, "logging_service_id": "log-1", "cdn_service_id": "cdn-1"}
        ).get("/api/usage/bandwidth", params={**_RANGE, "by": by})
        assert auth_resp.status_code == 200, auth_resp.text
        auth_body = auth_resp.json()
        _assert_contract("/api/usage/bandwidth", auth_body, granularity=by)
        assert auth_body["complete"] is False
        assert auth_body["availability"]["status"] == "unavailable"
    finally:
        _clear_usage_caches(sid)
        _clear_usage_caches(f"contract-bw-missing-{by}")
        _clear_usage_caches(f"contract-bw-auth-{by}")


@pytest.mark.no_postgres
@pytest.mark.parametrize("by", ["minute", "hour", "day"])
def test_log_activity_contract(monkeypatch: pytest.MonkeyPatch, by: str) -> None:
    sid = f"contract-act-{by}"
    _clear_usage_caches(sid)
    _mock_base_config(monkeypatch)
    naive = "2025-12-20T10:05" if by == "minute" else "2025-12-20T10" if by == "hour" else "2025-12-20"
    monkeypatch.setattr(
        usage,
        "_get_log_activity",
        lambda *_a: {
            "data": [{"time": naive, "row_count": 5, "bytes": 500}],
            "total_rows": 5,
            "total_bytes": 500,
            "granularity": by,
        },
    )
    monkeypatch.setattr(usage, "get_fastly_api_key", lambda _s: "tok-act")
    monkeypatch.setattr(usage, "api_key_or_mock", lambda k: k)
    monkeypatch.setattr(
        usage,
        "_fastly_api",
        lambda *_a, **_kw: {"data": [{"start_time": _HOUR0, "requests": 9, "log": 5}]},
    )
    try:
        resp = _make_client({"name": sid, "service_id": sid, "logging_service_id": "log-1"}).get(
            "/api/usage/log-activity", params={**_RANGE, "by": by}
        )
        assert resp.status_code == 200, resp.text
        body = resp.json()
        _assert_contract("/api/usage/log-activity", body, granularity=by)
        assert body["availability"]["status"] == "ok"

        sid_nokey = f"contract-act-nokey-{by}"
        _clear_usage_caches(sid_nokey)
        monkeypatch.setattr(usage, "get_fastly_api_key", lambda _s: None)
        partial_resp = _make_client({"name": sid_nokey, "service_id": sid_nokey, "logging_service_id": "log-1"}).get(
            "/api/usage/log-activity", params={**_RANGE, "by": by}
        )
        assert partial_resp.status_code == 200, partial_resp.text
        partial_body = partial_resp.json()
        _assert_contract("/api/usage/log-activity", partial_body, granularity=by)
        assert partial_body["availability"]["status"] == "partial"
    finally:
        _clear_usage_caches(sid)
        _clear_usage_caches(f"contract-act-nokey-{by}")


@pytest.mark.no_postgres
@pytest.mark.parametrize(
    ("case", "scoring", "metrics", "logged", "expected_source", "expected_status"),
    [
        (
            "fastly",
            {"scoring_service_id": "scorer-1"},
            [{"start_time": _HOUR0, "compute_requests": 100, "compute_execution_time_ms": 500}],
            [],
            "fastly",
            "ok",
        ),
        (
            "logged",
            {"scoring_service_id": "scorer-1"},
            RuntimeError("metrics down"),
            [(_HOUR0, 42), (_HOUR1, 18)],
            "logged",
            "partial",
        ),
        (
            "unavailable",
            {"scoring_service_id": "scorer-1"},
            [],
            [],
            "unavailable",
            "unavailable",
        ),
        (
            "not_applicable",
            None,
            [],
            [],
            "not_applicable",
            "ok",
        ),
    ],
)
def test_compute_contract(
    monkeypatch: pytest.MonkeyPatch,
    case: str,
    scoring: dict[str, Any] | None,
    metrics: Any,
    logged: list[tuple[int, int]],
    expected_source: str,
    expected_status: str,
) -> None:
    cfg: dict[str, Any] = {"provisioning": {"sample_rate": 100}}
    if scoring is not None:
        cfg["scoring"] = scoring
    _mock_base_config(monkeypatch, cfg)
    monkeypatch.setattr(metadata_db, "list_audit", lambda *_a, **_kw: ())
    monkeypatch.setattr(usage, "get_fastly_api_key", lambda _s: "tok-compute")
    monkeypatch.setattr(usage, "api_key_or_mock", lambda k: k)

    def _fake_api(*_a: Any, **_kw: Any) -> dict[str, Any]:
        if isinstance(metrics, Exception):
            raise metrics
        return {"data": metrics}

    monkeypatch.setattr(usage, "_fastly_api", _fake_api)
    monkeypatch.setattr(usage, "_logged_scorer_hours", lambda *_a: logged)

    resp = _make_client({"name": f"contract-compute-{case}", "service_id": f"contract-compute-{case}"}).get(
        "/api/usage/compute", params=_COMPUTE_RANGE
    )
    assert resp.status_code == 200, resp.text
    body = resp.json()
    _assert_contract("/api/usage/compute", body)
    assert body["source"] == expected_source
    assert body["availability"]["status"] == expected_status


@pytest.mark.no_postgres
def test_prefill_rates_and_prefill_contract(monkeypatch: pytest.MonkeyPatch) -> None:
    sid = "contract-prefill"
    _clear_usage_caches(sid)
    _mock_base_config(monkeypatch, {"service_id": sid, "log_period": 60, "provisioning": {"sample_rate": 50}})
    monkeypatch.setattr(metadata_db, "get_node_count_avg", lambda _s: 2)
    monkeypatch.setattr(metadata_db, "get_rum_beacons_avg_per_day", lambda _s: 10)
    monkeypatch.setattr(usage, "get_fastly_api_key", lambda _s: "tok-prefill")
    monkeypatch.setattr(usage, "api_key_or_mock", lambda k: k)
    monkeypatch.setattr(
        usage,
        "_fastly_api",
        lambda *_a, **_kw: {"data": [{"start_time": _HOUR0, "requests": 1000, "edge_requests": 800}]},
    )
    client = _make_client({"name": sid, "service_id": sid, "logging_service_id": "log-1"})
    try:
        rates_resp = client.get("/api/usage/prefill/rates")
        assert rates_resp.status_code == 200, rates_resp.text
        _assert_contract("/api/usage/prefill/rates", rates_resp.json())

        prefill_resp = client.get("/api/usage/prefill")
        assert prefill_resp.status_code == 200, prefill_resp.text
        _assert_contract("/api/usage/prefill", prefill_resp.json())
    finally:
        _clear_usage_caches(sid)


@pytest.mark.no_postgres
def test_rum_breakdown_contract_ok_partial_and_unavailable(monkeypatch: pytest.MonkeyPatch) -> None:
    _mock_base_config(monkeypatch)
    monkeypatch.setattr(svcconfig, "load_usage_logging_config", lambda: {"class_a_rate_per_1k": 0.0025})
    monkeypatch.setattr(
        usage,
        "get_high_scale_service_registry",
        lambda: SimpleNamespace(resolve=lambda s: SimpleNamespace(service_id=s)),
    )
    monkeypatch.setattr(hs_rum, "rum_beacons_by_date", lambda *_a, **_kw: {"2025-12-20": (100, 2)})

    sid_ok = "contract-rum-ok"
    sid_trunc = "contract-rum-trunc"
    sid_err = "contract-rum-err"
    try:
        ok_resp = _make_client({"name": sid_ok, "service_id": sid_ok}).get(
            "/api/usage/rum-breakdown",
            params={"start": "2026-12-20T00:00:00Z", "end": "2026-12-21T00:00:00Z", "by": "day"},
        )
        assert ok_resp.status_code == 200, ok_resp.text
        ok_body = ok_resp.json()
        _assert_contract("/api/usage/rum-breakdown", ok_body, granularity="day")
        assert ok_body["availability"]["status"] == "ok"

        trunc_resp = _make_client({"name": sid_trunc, "service_id": sid_trunc}).get(
            "/api/usage/rum-breakdown",
            params={"start": "2025-01-01T00:00:00Z", "end": "2026-12-21T00:00:00Z", "by": "day"},
        )
        assert trunc_resp.status_code == 200, trunc_resp.text
        trunc_body = trunc_resp.json()
        _assert_contract("/api/usage/rum-breakdown", trunc_body, granularity="day")
        assert trunc_body["availability"]["status"] == "partial"

        monkeypatch.setattr(usage, "get_high_scale_service_registry", lambda: SimpleNamespace(resolve=lambda _s: None))
        monkeypatch.setattr(
            metadata_db,
            "get_rum_beacons_by_date",
            lambda *_a, **_kw: (_ for _ in ()).throw(RuntimeError("rum db down")),
        )
        err_resp = _make_client({"name": sid_err, "service_id": sid_err}).get(
            "/api/usage/rum-breakdown",
            params={"start": "2026-12-20T00:00:00Z", "end": "2026-12-21T00:00:00Z", "by": "day"},
        )
        assert err_resp.status_code == 200, err_resp.text
        err_body = err_resp.json()
        _assert_contract("/api/usage/rum-breakdown", err_body, granularity="day")
        assert err_body["availability"]["status"] == "unavailable"
    finally:
        for sid in (sid_ok, sid_trunc, sid_err):
            _clear_usage_caches(sid)
