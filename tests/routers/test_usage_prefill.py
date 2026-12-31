import asyncio

import pytest

from backend import config
from backend.core import metadata
from backend.core.fastly import client as fastly_client
from backend.routers import usage


@pytest.mark.no_postgres
def test_prefill_uses_recent_high_scale_request_file_sizes(monkeypatch):
    from backend.high_scale import postgres_control

    source = {"name": "selected", "service_id": "selected"}
    monkeypatch.setattr(
        usage,
        "_compute_prefill_rates",
        lambda *args, **kwargs: ({"rum_retention_days": 30, "estimated_bytes_per_line": 500}, {}),
    )
    monkeypatch.setattr(usage, "_compute_prefill_metadata_averages", lambda *args, **kwargs: (None, None))
    monkeypatch.setattr(usage, "get_fastly_api_key", lambda *args: None)
    monkeypatch.setattr(usage, "api_key_or_mock", lambda key: key)
    monkeypatch.setattr(config, "get_status", lambda *args: {"edge_ratio": 80})
    monkeypatch.setattr(
        usage,
        "get_high_scale_service_registry",
        lambda: type(
            "Registry",
            (),
            {
                "resolve": lambda self, service_id: object() if service_id == "selected" else None,
            },
        )(),
    )
    monkeypatch.setattr(
        postgres_control,
        "PostgresControlPlane",
        lambda: type(
            "Control",
            (),
            {
                "request_log_size_sample": lambda self, service_id: (2400, 400, 2),
            },
        )(),
    )

    result = asyncio.run(usage.prefill(source))
    assert result.measured_bytes_per_line == 1200
    assert result.measured_compressed_bytes_per_line == 200
    assert result.estimated_bytes_per_line == 500


@pytest.mark.parametrize(("requests", "edge"), [(1000, None), (1000, 0), (1000, 800), (0, 0)])
@pytest.mark.parametrize("include_logging_id", [True, False])
def test_prefill_measures_selected_logging_service_without_inventing_missing_edges(
    monkeypatch, requests, edge, include_logging_id
):
    source = config.config_to_source({"service_id": "selected-service", "cdn_service_id": "archive-delivery-service"})
    if not include_logging_id:
        source.pop("logging_service_id")
    row = {"start_time": 1767225600, "requests": requests}
    if edge is not None:
        row["edge_requests"] = edge

    def stats(entity_id, granularity, from_ts, to_ts, metrics, api_key):
        if entity_id == "selected-service":
            return {"data": [row]}
        return {"data": [{"start_time": 1767225600, "requests": 50, "edge_requests": 0}]}

    monkeypatch.setattr(usage, "get_fastly_api_key", lambda service_id: "test-token")
    monkeypatch.setattr(usage, "api_key_or_mock", lambda key: key)
    monkeypatch.setattr(usage, "_fastly_api", stats)
    monkeypatch.setattr(fastly_client, "get_active_version", lambda *args: None)
    monkeypatch.setattr(config, "load_config", lambda *args: None)
    monkeypatch.setattr(config, "get_status", lambda *args: {"edge_ratio": 80})
    monkeypatch.setattr(config, "load_usage_logging_config", lambda: {})
    monkeypatch.setattr(config, "get_fastly_logging_service_id", lambda: "other-service")
    monkeypatch.setattr(metadata, "get_node_count_avg", lambda *args: None)
    monkeypatch.setattr(metadata, "get_rum_beacons_avg_per_day", lambda *args: None)
    result = asyncio.run(usage.prefill(source))
    assert result.requests_per_day == requests
    assert result.edge_requests_per_day == edge


def test_usage_historical_consumers_select_platform_metrics_fields(monkeypatch):
    source = {
        "name": "svc",
        "service_id": "svc",
        "logging_service_id": "logging-svc",
        "cdn_service_id": "cdn-svc",
    }
    calls = []

    def stats(*args):
        calls.append(args)
        metrics = args[4]
        if "object_storage_class_a_operations_count" in metrics:
            return {
                "data": [
                    {
                        "start_time": 1767225600,
                        "object_storage_class_a_operations_count": 5,
                        "object_storage_class_b_operations_count": 2,
                    }
                ]
            }
        return {"data": [{"start_time": 1767225600, "requests": 9, "bandwidth": 99, "log": 7}]}

    monkeypatch.setattr(usage, "get_fastly_api_key", lambda service_id: "test-token")
    monkeypatch.setattr(usage, "api_key_or_mock", lambda key: key)
    monkeypatch.setattr(usage, "_fastly_api", stats)
    monkeypatch.setattr(
        usage,
        "_get_log_activity",
        lambda *_args: {"data": [], "total_rows": 0, "total_bytes": 0, "granularity": "hour"},
    )

    ops = usage.usage_operations(
        start="2026-01-01T00:00:00Z",
        end="2026-01-01T02:00:00Z",
        by="hour",
        source=source,
    )
    bandwidth = usage.usage_bandwidth(
        start="2026-01-01T00:00:00Z",
        end="2026-01-01T02:00:00Z",
        by="hour",
        source=source,
    )
    usage.usage_log_activity(
        source=source,
        start="2026-01-01T00:00:00Z",
        end="2026-01-01T02:00:00Z",
        by="hour",
    )

    assert ops.source == "local"
    assert bandwidth.total_bytes == 99
    assert calls[0][0] == "cdn-svc" and calls[0][4] == ("bandwidth", "requests")
    assert calls[1][0] == "logging-svc"
    assert calls[1][4] == ("requests", *fastly_client.FASTLY_LOG_FIELDS)


@pytest.mark.no_postgres
def test_fastly_log_fields_only_requests_valid_log_metric(monkeypatch):
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from backend.core.request_context import get_source, require_admin

    assert fastly_client.FASTLY_LOG_FIELDS == ("log",)
    usage._USAGE_RESPONSE_MEMO.cache.clear()
    usage._USAGE_LOG_ACTIVITY_CACHE.clear()
    usage._USAGE_ROLLING_LOG_ACTIVITY_CACHE.clear()
    calls = []

    def fake_fastly_api(*args):
        calls.append(args)
        return {"data": [{"start_time": 1767225600, "requests": 9, "log": 7}]}

    monkeypatch.setattr(usage, "get_fastly_api_key", lambda _sid: "test-token")
    monkeypatch.setattr(usage, "api_key_or_mock", lambda key: key)
    monkeypatch.setattr(usage, "_fastly_api", fake_fastly_api)
    monkeypatch.setattr(
        usage,
        "_get_log_activity",
        lambda *_args: {"data": [], "total_rows": 0, "total_bytes": 0, "granularity": "hour"},
    )

    app = FastAPI()
    app.include_router(usage.usage_router)
    app.dependency_overrides[require_admin] = lambda: None
    app.dependency_overrides[get_source] = lambda: {
        "name": "svc-log-fields",
        "service_id": "svc-log-fields",
        "logging_service_id": "logging-svc",
    }

    resp = TestClient(app).get(
        "/api/usage/log-activity",
        params={"start": "2026-01-01T00:00:00Z", "end": "2026-01-01T02:00:00Z", "by": "hour"},
    )
    assert resp.status_code == 200, resp.text
    body = resp.json()
    assert calls[0][4] == ("requests", "log")
    assert body["total_api_requests"] == 9
    assert body["total_fastly_log_records"] == 7
    assert body["data"][0]["api_requests"] == 9
    assert body["data"][0]["fastly_log_records"] == 7


@pytest.mark.no_postgres
def test_prefill_rates_carry_scorer_compute_and_kv_rates(monkeypatch):
    source = config.config_to_source({"service_id": "rate-svc"})
    monkeypatch.setattr(config, "load_config", lambda *args: None)
    monkeypatch.setattr(usage, "get_fastly_api_key", lambda service_id: None)

    monkeypatch.setattr(config, "load_usage_logging_config", lambda: {})
    defaults = usage.prefill_rates(source)
    assert defaults.log_retention_days == 30
    assert defaults.rum_retention_days == 30
    assert defaults.cdn_request_rate_per_10k == pytest.approx(0.01)
    assert defaults.compute_request_rate_per_million == pytest.approx(0.5)
    assert defaults.compute_vcpu_free_ms_per_request == pytest.approx(20)
    assert defaults.compute_vcpu_excess_rate_per_second == pytest.approx(0.00005)
    assert defaults.compute_vcpu_rounding_ms == pytest.approx(10)
    assert defaults.kv_class_a_rate_per_million == pytest.approx(6.5)
    assert defaults.kv_class_b_rate_per_million == pytest.approx(0.55)

    monkeypatch.setattr(config, "load_usage_logging_config", lambda: {"kv_class_a_rate_per_million": 7.25})
    assert usage.prefill_rates(source).kv_class_a_rate_per_million == pytest.approx(7.25)


@pytest.mark.no_postgres
def test_prefill_rates_and_prefill_include_snapshot_interval_minutes(monkeypatch):
    source = config.config_to_source({"service_id": "snap-svc", "cdn_service_id": "cdn-svc"})
    monkeypatch.setattr(config, "load_usage_logging_config", lambda: {})
    monkeypatch.setattr(config, "get_status", lambda *args: {"edge_ratio": 75})
    monkeypatch.setattr(metadata, "get_node_count_avg", lambda *args: None)
    monkeypatch.setattr(metadata, "get_rum_beacons_avg_per_day", lambda *args: None)
    monkeypatch.setattr(usage, "get_fastly_api_key", lambda service_id: None)

    monkeypatch.setattr(config, "load_config", lambda *args: None)
    rates_default = usage.prefill_rates(source)
    assert rates_default.snapshot_interval_minutes == 5
    full_default = asyncio.run(usage.prefill(source))
    assert full_default.snapshot_interval_minutes == 5

    monkeypatch.setattr(
        config,
        "load_config",
        lambda *args: {
            "service_id": "snap-svc",
            "provisioning": {"cron_sync": {"snapshot_interval_minutes": 60, "delete_after": True}},
        },
    )
    rates_custom = usage.prefill_rates(source)
    assert rates_custom.snapshot_interval_minutes == 60
    full_custom = asyncio.run(usage.prefill(source))
    assert full_custom.snapshot_interval_minutes == 60


@pytest.mark.no_postgres
@pytest.mark.parametrize(
    "cfg",
    [
        None,
        "bad",
        {"provisioning": None},
        {"provisioning": "bad"},
        {"provisioning": {"cron_sync": None}},
        {"provisioning": {"cron_sync": "bad"}},
        *[
            {"provisioning": {"cron_sync": {"snapshot_interval_minutes": v}}}
            for v in (
                float("inf"),
                float("-inf"),
                float("nan"),
                True,
                False,
                15.9,
                60.5,
                1440.1,
                0,
                -5,
                10,
                "5m",
                [],
                {},
            )
        ],
    ],
)
def test_resolve_snapshot_interval_minutes_handles_malformed_configs_and_numerics(cfg):
    assert config.resolve_snapshot_interval_minutes(cfg) == 5


@pytest.mark.no_postgres
def test_resolve_snapshot_interval_minutes_requested_edge_and_valid_values():
    for bad in (float("inf"), float("-inf"), float("nan"), True, False, 15.9, 60.5):
        assert config.resolve_snapshot_interval_minutes({}, requested=bad) == 5  # type: ignore[arg-type]

    for valid, expected in ((5, 5), (15, 15), (30, 30), (60, 60), (360, 360), (1440, 1440), (15.0, 15), ("30", 30)):
        assert config.resolve_snapshot_interval_minutes({}, requested=valid) == expected  # type: ignore[arg-type]


@pytest.mark.no_postgres
@pytest.mark.parametrize(
    "bad_cfg",
    [
        {
            "service_id": "s",
            "log_period": 60,
            "provisioning": {"cron_sync": {"snapshot_interval_minutes": float("inf")}},
        },
        {"service_id": "s", "log_period": 60, "provisioning": None},
    ],
)
def test_prefill_rates_survives_inf_and_null_provisioning_blocks(monkeypatch, bad_cfg):
    source = config.config_to_source({"service_id": "s", "cdn_service_id": "cdn-svc"})
    monkeypatch.setattr(config, "load_config", lambda *args: bad_cfg)
    monkeypatch.setattr(config, "get_status", lambda *args: {})
    monkeypatch.setattr(config, "load_usage_logging_config", lambda: {})
    monkeypatch.setattr(metadata, "get_node_count_avg", lambda *args: None)
    monkeypatch.setattr(metadata, "get_rum_beacons_avg_per_day", lambda *args: None)

    rates = usage.prefill_rates(source)
    assert rates.snapshot_interval_minutes == 5
    assert rates.log_period_seconds == 60


@pytest.mark.no_postgres
@pytest.mark.parametrize(
    ("fos_region", "global_rates", "expected_zone", "expected_rate"),
    [
        ("us-east-1", {}, "MBZ200", 0.12),
        ("eu-central-1", {}, "MBZ200", 0.12),
        ("uk-east-1", {}, "MBZ200", 0.12),
        ("jp-central-1", {}, "MBZ200", 0.12),
        ("au-east-1", {}, "MBZ200", 0.12),
        ("us-east-1", {"billing_zone": "Global", "cdn_egress_rate_per_gb": 0.18}, "Global", 0.18),
    ],
)
def test_prefill_rates_preserve_configured_billing_zone_independently_of_fos_region(
    monkeypatch, fos_region, global_rates, expected_zone, expected_rate
):
    source = config.config_to_source({"service_id": "s", "cdn_service_id": "cdn-svc"})
    monkeypatch.setattr(config, "load_config", lambda *args: {"service_id": "s", "fos_region": fos_region})
    monkeypatch.setattr(config, "get_status", lambda *args: {})
    monkeypatch.setattr(config, "load_usage_logging_config", lambda: global_rates)
    monkeypatch.setattr(metadata, "get_node_count_avg", lambda *args: None)
    monkeypatch.setattr(metadata, "get_rum_beacons_avg_per_day", lambda *args: None)

    rates = usage.prefill_rates(source)
    assert rates.fos_region == fos_region
    assert rates.billing_zone == expected_zone
    assert rates.cdn_egress_rate_per_gb == pytest.approx(expected_rate)


@pytest.mark.no_postgres
def test_usage_compute_endpoint_and_optional_cloud_models(monkeypatch):
    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from backend.core.request_context import get_source, require_admin
    from backend.models.admin.operations import (
        CloudMeasuredEstimate,
        CurrentStorageResponse,
        IncurredCostSummary,
        PrefillResponse,
        UsageComputeResponse,
    )

    app = FastAPI()
    app.include_router(usage.usage_router)
    app.dependency_overrides[require_admin] = lambda: None
    app.dependency_overrides[get_source] = lambda: {"name": "svc", "service_id": "svc"}

    client = TestClient(app)
    resp = client.get(
        "/api/usage/compute", params={"start_time": "2026-01-01T00:00:00Z", "end_time": "2026-01-01T01:00:00Z"}
    )
    assert resp.status_code == 200
    parsed = UsageComputeResponse.model_validate(resp.json())
    assert parsed.source == "not_applicable"
    assert parsed.data == []

    storage = CurrentStorageResponse(
        live_bytes=0,
        live_files=0,
        deleted_bytes=0,
        total_billed_bytes=0,
        total_files=0,
        total_bytes=0,
        start="2026-01-01T00:00:00Z",
        end="2026-01-01T01:00:00Z",
        incurred=IncurredCostSummary(total=1.25, lines=[]),
    )
    assert storage.incurred is not None and storage.incurred.total == pytest.approx(1.25)

    prefill = PrefillResponse(cloud_measured=CloudMeasuredEstimate(inputs={"requestsPerDay": 100}))
    assert prefill.cloud_measured is not None


@pytest.mark.no_postgres
@pytest.mark.parametrize("v2_facts", [False, True])
def test_prefill_edge_ratio_uses_request_aggregates_and_matching_v2_fence(monkeypatch, v2_facts):
    if v2_facts:
        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
    else:
        monkeypatch.delenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", raising=False)
    monkeypatch.delenv("HIGH_SCALE_AGG_V2_READ", raising=False)
    usage._EDGE_RATIO_CACHE.clear()
    executed: list[tuple[str, dict]] = []

    class _Client:
        enable_hourly_rollups = True

        def execute(self, sql, params):
            executed.append((sql, dict(params)))
            return [{"edge_ratio": 75.5}]

    source = config.config_to_source({"service_id": "svc-edge-ratio", "active_log_field_ids": ["edge"]})
    monkeypatch.setattr(usage, "_compute_prefill_rates", lambda *a, **kw: ({"rum_retention_days": 30}, {}))
    monkeypatch.setattr(usage, "_compute_prefill_metadata_averages", lambda *a, **kw: (None, None))
    monkeypatch.setattr(usage, "get_fastly_api_key", lambda *a: None)
    monkeypatch.setattr(usage, "api_key_or_mock", lambda key: key)
    monkeypatch.setattr(config, "get_status", lambda *a: {})
    monkeypatch.setattr(
        usage,
        "get_high_scale_service_registry",
        lambda: type("R", (), {"resolve": lambda self, _sid: type("HS", (), {"client": _Client()})()})(),
    )

    result = asyncio.run(usage.prefill(source))
    assert result.edge_ratio == 75.5
    assert len(executed) == 1
    sql, params = executed[0]
    assert "request_aggregates_1h_v2" in sql
    assert "dimension = 'edge'" in sql
    assert "h_start" in params and "h_end" in params
    if v2_facts:
        assert "FROM request_facts_v2 " in sql
        assert "`_cf_edge`" in sql
        assert "FROM request_facts " not in sql
    else:
        assert "FROM request_facts " in sql
        assert "publication_state='visible'" in sql


@pytest.mark.no_postgres
def test_compute_prefill_rates_loads_service_config_once(monkeypatch):
    calls: list[str] = []
    cfg_data = {
        "service_id": "svc-once",
        "provisioning": {"sample_rate": 50},
        "status": {
            "avg_log_size_kb": 12.345,
            "earliest_log_at": "2026-12-01T00:00:00Z",
            "latest_log_at": "2026-12-05T00:00:00Z",
        },
    }

    def _load(sid: str):
        calls.append(sid)
        return cfg_data

    monkeypatch.setattr(config, "load_config", _load)
    monkeypatch.setattr(config, "load_usage_logging_config", lambda: {})

    rates, _prov = usage._compute_prefill_rates(
        {"name": "svc-once", "service_id": "svc-once"}, include_metadata_averages=False
    )
    assert calls == ["svc-once"]
    assert rates["sample_rate"] == 50
    assert rates["avg_log_file_size_kb"] == 12.35
    assert rates["data_days"] == 5

    # get_status keeps backwards compatibility and accepts config= directly.
    assert config.get_status("svc-once", config=cfg_data)["avg_log_size_kb"] == 12.345
    assert calls == ["svc-once"]
    assert config.get_status("svc-once")["avg_log_size_kb"] == 12.345
    assert calls == ["svc-once", "svc-once"]
