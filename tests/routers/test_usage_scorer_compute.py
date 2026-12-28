import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from backend.core.request_context import get_source, require_admin
from backend.models.admin.operations import UsageComputeResponse
from backend.routers import usage

RANGE = {"start_time": "2026-01-01T00:00:00Z", "end_time": "2026-01-01T02:00:00Z"}
HOUR0 = 1767225600
HOUR1 = HOUR0 + 3600
SENTINEL = "-".join(["scorer", "sentinel", "4242"])


def _client(monkeypatch, scoring, metrics=None, token=SENTINEL, logged=None, sample_rate=100, audit=()):
    calls = []
    logged_calls = []

    def fake_api(entity_id, granularity, from_epoch, to_epoch, fields, api_key, group_by=None):
        calls.append({"entity_id": entity_id, "granularity": granularity, "fields": fields, "api_key": api_key})
        if isinstance(metrics, Exception):
            raise metrics
        return {"data": metrics or []}

    def fake_logged(service_id, start_epoch, end_epoch):
        logged_calls.append((service_id, start_epoch, end_epoch))
        if isinstance(logged, Exception):
            raise logged
        return [(hour, count) for hour, count in logged or [] if start_epoch <= hour < end_epoch]

    cfg = {"provisioning": {"sample_rate": sample_rate}}
    if scoring is not None:
        cfg["scoring"] = scoring
    monkeypatch.setattr(usage, "_fastly_api", fake_api)
    monkeypatch.setattr(usage, "_logged_scorer_hours", fake_logged)
    monkeypatch.setattr(usage, "get_fastly_api_key", lambda _sid: token)
    monkeypatch.setattr(usage, "api_key_or_mock", lambda value: value)
    monkeypatch.setattr("backend.config.load_config", lambda _sid: cfg)
    monkeypatch.setattr("backend.core.metadata.list_audit", lambda *a, **kw: audit)

    app = FastAPI()
    app.include_router(usage.usage_router)
    app.dependency_overrides[require_admin] = lambda: None
    app.dependency_overrides[get_source] = lambda: {"name": "svc", "service_id": "svc-logging"}
    return TestClient(app), calls, logged_calls


@pytest.mark.no_postgres
def test_scorer_compute_reads_platform_metrics_for_the_scoring_service(monkeypatch):
    rows = [
        {
            "start_time": HOUR0,
            "compute_requests": 200_000,
            "compute_execution_time_ms": 50_000.5,
            "compute_request_time_billed_ms": 900_000,
            "kv_store_class_a_operations": 3,
            "kv_store_class_b_operations": 150_000,
            "bandwidth": 1_000_000_000,
        },
        {
            "start_time": HOUR1,
            "compute_requests": 150_000,
            "compute_execution_time_ms": 25_000,
            "compute_request_time_billed_ms": 600_000,
            "kv_store_class_a_operations": 1,
            "kv_store_class_b_operations": 100_000,
            "bandwidth": 500_000_000,
        },
    ]
    client, calls, logged_calls = _client(monkeypatch, {"enabled": True, "scoring_service_id": "svc-scorer"}, rows)

    resp = client.get("/api/usage/compute", params=RANGE)

    assert resp.status_code == 200
    body = UsageComputeResponse.model_validate(resp.json())
    assert body.source == "fastly"
    assert body.scope == "scorer"
    assert body.availability is not None
    assert body.availability.status == "ok"
    assert body.availability.complete is True
    assert body.availability.reason is None
    assert body.availability.provenance == ["fastly:platform-metrics"]
    assert body.requests == 350_000
    assert body.app_requests == 350_000
    assert body.worker_requests == 0
    assert body.vcpu_ms == pytest.approx(75_000.5)
    assert body.billed_ms == pytest.approx(1_500_000)
    assert body.kv_class_a == 4
    assert body.kv_class_b == 250_000
    assert body.bandwidth_bytes == 1_500_000_000
    assert [p.app_requests for p in body.data] == [200_000, 150_000]
    assert body.data[0].time == "2026-01-01T00:00:00Z"
    assert body.covered_from == "2026-01-01T00:00:00Z"
    assert body.covered_to == "2026-01-01T02:00:00Z"
    assert [c["entity_id"] for c in calls] == ["svc-scorer"]
    assert calls[0]["granularity"] == "hour"
    assert "kv_store_class_b_operations" in calls[0]["fields"]
    assert "bandwidth" in calls[0]["fields"]
    assert logged_calls == []
    assert SENTINEL not in resp.text


@pytest.mark.no_postgres
def test_scorer_compute_treats_sparse_missing_bandwidth_as_zero(monkeypatch):
    rows = [{"start_time": HOUR0, "compute_requests": 1}, {"start_time": HOUR1, "bandwidth": 5}]
    client, _, _ = _client(monkeypatch, {"scoring_service_id": "svc-scorer"}, rows)
    body = client.get("/api/usage/compute", params=RANGE).json()
    assert body["bandwidth_bytes"] == 5


@pytest.mark.no_postgres
def test_scorer_compute_leaves_bandwidth_unavailable_without_hourly_data(monkeypatch):
    client, _, _ = _client(monkeypatch, {"scoring_service_id": "svc-scorer"}, [])
    body = client.get("/api/usage/compute", params=RANGE).json()
    assert body["source"] == "unavailable"
    assert body["scope"] == "scorer"
    assert body["bandwidth_bytes"] is None


@pytest.mark.no_postgres
def test_scorer_compute_is_not_applicable_without_session_scoring(monkeypatch):
    client, calls, logged_calls = _client(monkeypatch, None)

    body = UsageComputeResponse.model_validate(client.get("/api/usage/compute", params=RANGE).json())

    assert body.source == "not_applicable"
    assert calls == [] and logged_calls == []


@pytest.mark.no_postgres
def test_scorer_compute_counts_logged_preflights_when_metrics_fail(monkeypatch):
    client, _, logged_calls = _client(
        monkeypatch,
        {"scoring_service_id": "svc-scorer"},
        RuntimeError(f"boom {SENTINEL}"),
        logged=[(HOUR0, 1_200), (HOUR1, 800)],
    )

    resp = client.get("/api/usage/compute", params=RANGE)
    body = UsageComputeResponse.model_validate(resp.json())

    assert body.source == "logged"
    assert body.scope == "scorer"
    assert body.reason == "request_failed"
    assert body.availability is not None
    assert body.availability.status == "partial"
    assert body.availability.complete is False
    assert body.availability.reason == "request_failed"
    assert body.availability.provenance == ["high-scale:request_facts"]
    assert body.requests == 2_000
    assert body.app_requests == 2_000
    assert body.vcpu_ms == 0 and body.kv_class_a == 0 and body.kv_class_b == 0
    assert [(p.time, p.app_requests) for p in body.data] == [
        ("2026-01-01T00:00:00Z", 1_200),
        ("2026-01-01T01:00:00Z", 800),
    ]
    assert logged_calls == [("svc-logging", HOUR0, HOUR1 + 3600)]
    assert SENTINEL not in resp.text


@pytest.mark.no_postgres
def test_scorer_compute_scales_logged_preflights_by_the_sample_rate(monkeypatch):
    client, calls, _ = _client(
        monkeypatch, {"scoring_service_id": "svc-scorer"}, [], token="", logged=[(HOUR0, 250)], sample_rate=25
    )

    body = UsageComputeResponse.model_validate(client.get("/api/usage/compute", params=RANGE).json())

    assert body.source == "logged"
    assert body.reason == "missing_token"
    assert body.sample_rate == 25
    assert body.requests == 1_000
    assert body.data[0].app_requests == 1_000
    assert calls == []


@pytest.mark.no_postgres
@pytest.mark.parametrize("change_at", ["2026-01-01T00:45:00Z", "2026-01-01T01:00:00Z"])
def test_logged_scorer_only_scales_whole_hours_after_rate_change(monkeypatch, change_at):
    client, _, _ = _client(
        monkeypatch,
        {"scoring_service_id": "svc-scorer"},
        token="",
        logged=[(HOUR0, 200), (HOUR1, 250)],
        sample_rate=25,
        audit=[
            {
                "event_type": "logging_settings_update",
                "timestamp": change_at,
                "details": {"sample_rate": {"from": 100, "to": 25}},
            }
        ],
    )
    body = UsageComputeResponse.model_validate(client.get("/api/usage/compute", params=RANGE).json())
    assert body.source == "logged"
    assert body.requests == 1000
    assert body.covered_from == "2026-01-01T01:00:00Z"


@pytest.mark.no_postgres
def test_logged_scorer_does_not_apply_later_settings_to_earlier_range(monkeypatch):
    client, _, logged_calls = _client(
        monkeypatch,
        {"scoring_service_id": "svc-scorer"},
        token="",
        logged=[(HOUR0, 25)],
        sample_rate=25,
        audit=[
            {
                "event_type": "logging_settings_update",
                "timestamp": "2026-01-02T00:00:00Z",
                "details": {"sample_rate": {"from": 100, "to": 25}},
            }
        ],
    )
    body = UsageComputeResponse.model_validate(client.get("/api/usage/compute", params=RANGE).json())
    assert body.source == "unavailable"
    assert body.sample_rate is None and not body.data
    assert logged_calls == []


@pytest.mark.no_postgres
def test_scorer_compute_reports_unavailable_when_metrics_and_logs_fail(monkeypatch):
    client, _, _ = _client(
        monkeypatch,
        {"scoring_service_id": "svc-scorer"},
        RuntimeError("metrics down"),
        logged=RuntimeError(f"clickhouse down {SENTINEL}"),
    )

    resp = client.get("/api/usage/compute", params=RANGE)
    body = UsageComputeResponse.model_validate(resp.json())

    assert body.source == "unavailable"
    assert body.scope == "scorer"
    assert body.reason == "request_failed"
    assert body.availability is not None
    assert body.availability.status == "unavailable"
    assert body.availability.complete is False
    assert body.availability.reason == "request_failed:logged_count_failed"
    assert SENTINEL not in resp.text


@pytest.mark.no_postgres
def test_logged_scorer_hours_counts_only_preflighted_visible_rows(monkeypatch):
    from datetime import UTC, datetime

    executed = []

    class FakeClient:
        def execute(self, sql, params):
            executed.append((sql, params))
            return [{"hour": HOUR0, "requests": 7}, {"hour": HOUR1, "requests": "3"}]

    class Registry:
        def resolve(self, _sid):
            return type("HS", (), {"client": FakeClient()})()

    monkeypatch.setattr(usage, "get_high_scale_service_registry", lambda: Registry())
    monkeypatch.setattr(usage, "visible_publication_fence_sql", lambda *a, **k: "FENCE_PREDICATE")

    assert usage._logged_scorer_hours("svc-logging", HOUR0, HOUR1 + 3600) == [(HOUR0, 7), (HOUR1, 3)]

    sql, params = executed[0]
    assert "isNotNull(toFloat64OrNull(nullIf(custom_fields['edge_score'], '')))" in sql
    assert "FENCE_PREDICATE" in sql
    assert "toStartOfHour(event_timestamp)" in sql
    assert params == {
        "service_id": "svc-logging",
        "start_time": datetime.fromtimestamp(HOUR0, UTC),
        "end_time": datetime.fromtimestamp(HOUR1 + 3600, UTC),
    }


@pytest.mark.no_postgres
def test_logged_scorer_hours_uses_request_facts_v2_and_matching_fence(monkeypatch):
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
    executed = []

    class FakeClient:
        def execute(self, sql, params):
            executed.append((sql, params))
            return [{"hour": HOUR0, "requests": 11}]

    class Registry:
        def resolve(self, _sid):
            return type("HS", (), {"client": FakeClient()})()

    monkeypatch.setattr(usage, "get_high_scale_service_registry", lambda: Registry())

    assert usage._logged_scorer_hours("svc-logging", HOUR0, HOUR1) == [(HOUR0, 11)]
    sql, _ = executed[0]
    assert "FROM request_facts_v2 " in sql
    assert "isNotNull(`_cf_edge_score`)" in sql
    assert "publication_state='visible'" not in sql
    assert "batch_id IN (SELECT batch_id FROM high_scale_batch_publications" in sql
