from __future__ import annotations

from datetime import UTC, datetime, timedelta
from typing import Any
from unittest.mock import patch

import pytest

from backend.core.cache_state import ch_ratio
from backend.models.common.bootstrap_alerts import (
    Alert,
    AlertEvaluateData,
    AlertEvaluateResponse,
    AlertPreviewData,
    AlertPreviewResponse,
)
from backend.repositories import assets as assets_repo
from backend.routers import alerts as alerts_mod


class _ScriptedClickHouseClient:
    def __init__(self, handler: Any) -> None:
        self._handler = handler
        self.calls: list[tuple[str, dict[str, Any] | None]] = []

    def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        self.calls.append((sql, params))
        return self._handler(sql, params)


def _make_alert(**overrides: Any) -> Alert:
    base: dict[str, Any] = {
        "id": "alert-1",
        "service_id": "svc-123",
        "name": "High 5xx",
        "category": "reliability",
        "metric": "5xx",
        "evaluation_type": "absolute",
        "evaluation_scope": "all",
        "operator": ">",
        "threshold": 10.0,
        "window_min": 5.0,
        "enabled": True,
    }
    base.update(overrides)
    return Alert(**base)


@pytest.mark.parametrize(
    ("metric", "status_codes", "expected_fragment"),
    [
        ("requests", None, "count()"),
        ("5xx", None, "countIf(toInt32OrZero(custom_fields['status']) >= 500)"),
        ("5xx_rate", None, "* 100.0 / count()"),
        ("4xx", None, ">= 400 AND toInt32OrZero(custom_fields['status']) <= 499"),
        ("4xx_rate", None, "* 100.0 / count()"),
        ("specific_status", [502, 503], "IN (502, 503)"),
        ("specific_status", None, "0"),
        ("specific_status_rate", [429], "IN (429)"),
        ("specific_status_rate", None, "0.0"),
        ("p95_latency", None, "quantile(0.95)(toFloat64OrNull(custom_fields['elapsed'])) / 1000.0"),
        ("latency_p95", None, "quantile(0.95)(toFloat64OrNull(custom_fields['elapsed'])) / 1000.0"),
        ("hit_rate", None, ch_ratio("hit_ratio", "custom_fields['cache']", scale=100.0)),
        ("bandwidth", None, "sum(toFloat64OrZero(custom_fields['resp_bytes']))"),
        ("throughput", None, "sum(toFloat64OrZero(custom_fields['resp_bytes']))"),
        ("ttfb", None, "quantile(0.95)(toFloat64OrNull(custom_fields['ottfb'])) / 1000.0"),
        ("req_size", None, "custom_fields['req_bytes']"),
    ],
)
def test_ch_metric_expr_covers_all_alert_metrics(
    metric: str, status_codes: list[int] | None, expected_fragment: str
) -> None:
    expr = alerts_mod._ch_metric_expr(metric, status_codes)
    assert expected_fragment in expr


@pytest.mark.parametrize(
    ("scope", "expected"),
    [
        ("all", ""),
        ("edge", " AND lower(custom_fields['edge']) IN ('true', '1')"),
        ("origin", " AND lower(custom_fields['edge']) IN ('false', '0')"),
    ],
)
def test_ch_scope_clause_contract(scope: str, expected: str) -> None:
    assert alerts_mod._ch_scope_clause(scope) == expected


def test_evaluate_alert_absolute_triggers_and_formats_webhook_snapshot() -> None:
    now = datetime.now(UTC).replace(microsecond=0)

    def handler(sql: str, params: dict[str, Any] | None) -> list[dict[str, Any]]:
        if "SELECT max(bucket_start)" in sql:
            return [{"max_ts": now - timedelta(minutes=1), "cnt": 100}]
        return [{"val": 25.0, "req_count": 100}]

    client = _ScriptedClickHouseClient(handler)
    alert_dict = _make_alert(webhook_url="https://hooks.example.com/alert").model_dump()

    with (
        patch.object(alerts_mod, "_resolve_ch_client", return_value=client),
        patch.object(alerts_mod, "visible_publication_fence_sql", return_value="1=1"),
    ):
        fired, wh_url, payload, max_ts = alerts_mod._evaluate_alert(
            "svc-123", {"name": "prod-cdn"}, alert_dict, display_name="Prod CDN"
        )

    assert fired is True
    assert wh_url == "https://hooks.example.com/alert"
    assert max_ts == (now - timedelta(minutes=1)).isoformat()
    assert payload == {
        "text": (
            "🚨 *Fastly Alert Triggered*\n"
            "*Name:* High 5xx\n"
            "*Metric:* 5xx is 25.00 (Threshold: > 10.0)\n"
            "*Service:* Prod CDN\n"
            "*Manage:* https://manage.fastly.com/configure/services/svc-123\n"
            "*Window:* Last 5.0 minutes"
        )
    }


def test_evaluate_alert_guards_stale_data_cooldown_and_min_requests() -> None:
    now = datetime.now(UTC).replace(microsecond=0)

    def stale_handler(sql: str, _params: dict[str, Any] | None) -> list[dict[str, Any]]:
        return [{"max_ts": now - timedelta(minutes=31), "cnt": 100}]

    with (
        patch.object(alerts_mod, "_resolve_ch_client", return_value=_ScriptedClickHouseClient(stale_handler)),
        patch.object(alerts_mod, "visible_publication_fence_sql", return_value="1=1"),
    ):
        assert alerts_mod._evaluate_alert("svc-123", {"name": "prod"}, _make_alert().model_dump()) == (
            False,
            None,
            None,
            None,
        )

    def fresh_handler(sql: str, _params: dict[str, Any] | None) -> list[dict[str, Any]]:
        if "SELECT max(bucket_start)" in sql:
            return [{"max_ts": now - timedelta(minutes=1), "cnt": 100}]
        return [{"val": 25.0, "req_count": 100}]

    cooldown_alert = _make_alert(last_triggered_at=(now - timedelta(minutes=20)).isoformat()).model_dump()
    with (
        patch.object(alerts_mod, "_resolve_ch_client", return_value=_ScriptedClickHouseClient(fresh_handler)),
        patch.object(alerts_mod, "visible_publication_fence_sql", return_value="1=1"),
    ):
        assert alerts_mod._evaluate_alert("svc-123", {"name": "prod"}, cooldown_alert) == (
            False,
            None,
            None,
            None,
        )

    def low_vol_rel_handler(sql: str, params: dict[str, Any] | None) -> list[dict[str, Any]]:
        if "SELECT max(bucket_start)" in sql:
            return [{"max_ts": now - timedelta(minutes=1), "cnt": 100}]
        if params and params["end"] < now - timedelta(minutes=10):
            return [{"val": 10.0, "req_count": 20}]
        return [{"val": 30.0, "req_count": 20}]

    rel_alert = _make_alert(
        evaluation_type="relative_increase",
        comparison_period_min=60.0,
        threshold=50.0,
    ).model_dump()
    with (
        patch.object(alerts_mod, "_resolve_ch_client", return_value=_ScriptedClickHouseClient(low_vol_rel_handler)),
        patch.object(alerts_mod, "visible_publication_fence_sql", return_value="1=1"),
    ):
        assert alerts_mod._evaluate_alert("svc-123", {"name": "prod"}, rel_alert) == (False, None, None, None)


def test_evaluate_alert_zscore_triggers_and_validates_wire_model() -> None:
    now = datetime.now(UTC).replace(microsecond=0)

    def zscore_handler(sql: str, _params: dict[str, Any] | None) -> list[dict[str, Any]]:
        if "SELECT max(bucket_start)" in sql:
            return [{"max_ts": now - timedelta(minutes=1), "cnt": 200}]
        if "stddevSamp(val)" in sql:
            return [{"mean_val": 10.0, "stddev_val": 2.0}]
        return [{"val": 20.0, "req_count": 100}]

    zs_alert = _make_alert(
        evaluation_type="anomaly_zscore",
        baseline_period_days=7,
        zscore_threshold=3.0,
        webhook_url="https://hooks.example.com/zs",
    ).model_dump()

    with (
        patch.object(alerts_mod, "_resolve_ch_client", return_value=_ScriptedClickHouseClient(zscore_handler)),
        patch.object(alerts_mod, "visible_publication_fence_sql", return_value="1=1"),
    ):
        fired, wh_url, payload, max_ts = alerts_mod._evaluate_alert("svc-123", {"name": "prod"}, zs_alert)

    assert fired is True
    assert wh_url == "https://hooks.example.com/zs"
    assert max_ts is not None
    assert payload is not None and "5.00 (Threshold: > 3.0)" in payload["text"]

    resp = AlertEvaluateResponse.with_telemetry(
        data=AlertEvaluateData(
            service_id="svc-123",
            evaluated=1,
            triggered=1,
            results=[
                {
                    "id": "alert-1",
                    "name": "High 5xx",
                    "metric": "5xx",
                    "triggered": fired,
                    "last_triggered_at": max_ts,
                }
            ],
            evaluated_at=now.isoformat(),
        )
    )
    assert resp.data.triggered == 1


@pytest.mark.no_postgres
def test_disabled_origin_ttfb_blocks_cached_preview_and_evaluation(monkeypatch) -> None:
    from starlette.requests import Request

    alert = _make_alert(metric="ttfb", category="performance")
    src = {"name": "prod"}
    monkeypatch.delenv("PYTEST_CURRENT_TEST")
    monkeypatch.setattr(alerts_mod.svcconfig, "get_status", lambda sid: {})
    monkeypatch.setattr(alerts_mod, "get_source_for_service", lambda sid: src)
    monkeypatch.setattr(alerts_mod.svcconfig, "load_config", lambda sid: {"active_log_field_ids": ["ttfb"]})
    key = alerts_mod._alert_preview_cache_key(src, "logs_prod", alert, 4)
    with patch.object(alerts_mod, "_resolve_ch_client", side_effect=AssertionError("unexpected query")) as resolve:
        cached = {"times": [], "values": [], "type": "absolute"}
        monkeypatch.setitem(alerts_mod._ALERT_PREVIEW_CACHE, key, cached)
        assert alerts_mod.get_cached_alert_preview(src, "logs_prod", alert, 4) == cached
        assert alerts_mod._evaluate_alert("svc-123", src, alert.model_dump()) == (False, None, None, None)
        response = alerts_mod.preview_alert(alert, Request({"type": "http", "headers": []}), 4)
        assert response.data is None
        assert "ottfb" in (response.error or "")
        resolve.assert_not_called()


def test_preview_alert_series_relative_naive_datetime_alignment_and_contract() -> None:
    t0 = datetime(2026, 11, 18, 12, 0, 0)
    t1 = datetime(2026, 11, 18, 12, 15, 0)
    comp_period = 60.0

    call_idx = {"n": 0}

    def handler(sql: str, _params: dict[str, Any] | None) -> list[dict[str, Any]]:
        call_idx["n"] += 1
        if call_idx["n"] == 1:
            return [{"ts": t0, "val": 12.0}, {"ts": t1, "val": 18.0}]
        return [
            {"ts": t0 - timedelta(minutes=comp_period), "val": 4.0},
            {"ts": t1 - timedelta(minutes=comp_period), "val": 6.0},
        ]

    alert = _make_alert(evaluation_type="relative_increase", comparison_period_min=comp_period)
    with (
        patch.object(alerts_mod, "_resolve_ch_client", return_value=_ScriptedClickHouseClient(handler)),
        patch.object(alerts_mod, "visible_publication_fence_sql", return_value="1=1"),
        patch.object(alerts_mod.svcconfig, "get_status", return_value={"latest_log_at": "2026-11-18T12:15:00Z"}),
    ):
        res = alerts_mod._preview_alert_series("svc-123", {"name": "prod"}, "prod", alert, 4)

    assert res == {
        "times": ["2026-11-18T12:00:00Z", "2026-11-18T12:15:00Z"],
        "values": [12.0, 18.0],
        "type": "relative",
        "hist_values": [4.0, 6.0],
    }
    validated = AlertPreviewResponse.with_telemetry(data=AlertPreviewData(**res))
    assert validated.data is not None and validated.data.hist_values == [4.0, 6.0]


def test_assets_repository_shim_and_evaluate_hook() -> None:
    import backend.repositories as repos_pkg

    assert assets_repo.evaluate_alert is None
    assert getattr(repos_pkg, "alerts", None) is assets_repo
    assert getattr(repos_pkg, "usage", None) is assets_repo


def test_evaluate_alert_shares_max_ts_across_tick_and_caches_zscore_baseline() -> None:
    now = datetime.now(UTC).replace(microsecond=0)
    queries: list[str] = []

    def handler(sql: str, _params: dict[str, Any] | None) -> list[dict[str, Any]]:
        queries.append(sql)
        if "SELECT max(bucket_start)" in sql:
            return [{"max_ts": now - timedelta(minutes=1), "cnt": 200}]
        if "stddevSamp(val)" in sql:
            return [{"mean_val": 10.0, "stddev_val": 2.0}]
        return [{"val": 12.0, "req_count": 100}]

    client = _ScriptedClickHouseClient(handler)
    a1 = _make_alert(evaluation_type="anomaly_zscore", baseline_period_days=7, zscore_threshold=3.0).model_dump()
    a2 = _make_alert(evaluation_type="anomaly_zscore", baseline_period_days=7, zscore_threshold=3.0).model_dump()
    tick_state: dict[str, Any] = {}
    with (
        patch.object(alerts_mod, "_resolve_ch_client", return_value=client),
        patch.object(alerts_mod, "visible_publication_fence_sql", return_value="1=1"),
    ):
        alerts_mod._evaluate_alert("svc-zs-cache", {"name": "prod"}, a1, _tick_state=tick_state)
        alerts_mod._evaluate_alert("svc-zs-cache", {"name": "prod"}, a2, _tick_state=tick_state)
    assert sum(1 for sql in queries if "SELECT max(bucket_start)" in sql) == 1
    assert sum(1 for sql in queries if "stddevSamp(val)" in sql) == 1


@pytest.mark.no_postgres
def test_preview_alert_series_slo_burn_uses_request_aggregates(monkeypatch: pytest.MonkeyPatch) -> None:
    anchor = datetime(2026, 11, 18, 12, 10, 0, tzinfo=UTC)
    queries: list[str] = []

    def handler(sql: str, _params: dict[str, Any] | None) -> list[dict[str, Any]]:
        queries.append(sql)
        if "AS max_ts" in sql:
            return [{"max_ts": anchor}]
        return [
            {"ts": anchor - timedelta(minutes=5), "val": 0.5},
            {"ts": anchor, "val": 2.0},
        ]

    alert = Alert(
        service_id="svc-123",
        name="SLO 99.9",
        alert_type="slo_burn",
        config={"slo_objective": 0.999, "min_requests": 100},
    )
    monkeypatch.setenv("HIGH_SCALE_AGG_V2_READ", "1")
    with patch.object(alerts_mod, "_resolve_ch_client", return_value=_ScriptedClickHouseClient(handler)):
        res = alerts_mod._preview_alert_series("svc-123", {"name": "prod"}, "prod", alert, 4)

    assert len(queries) == 2
    assert all("FROM request_aggregates_v2" in q for q in queries)
    assert all("dimension = 'status'" in q for q in queries)
    assert all("domain='request_aggregate'" in q for q in queries)
    assert all("slo_burn_5m" not in q for q in queries)
    assert res["times"] == ["2026-11-18T12:05:00+00:00", "2026-11-18T12:10:00+00:00"]
    assert res["values"] == [0.5, 2.0]
    assert res["threshold_values"] == [pytest.approx(1.44), pytest.approx(1.44)]


@pytest.mark.no_postgres
@pytest.mark.parametrize(
    ("metric", "status_codes"),
    [
        ("requests", None),
        ("5xx", None),
        ("5xx_rate", None),
        ("4xx", None),
        ("4xx_rate", None),
        ("specific_status", [502, 503]),
        ("specific_status_rate", [429]),
    ],
)
def test_alert_rollup_routing_for_eligible_metrics(
    monkeypatch: pytest.MonkeyPatch, metric: str, status_codes: list[int] | None
) -> None:
    now = datetime.now(UTC).replace(second=0, microsecond=0)
    monkeypatch.setenv("HIGH_SCALE_AGG_V2_READ", "1")
    queries: list[str] = []

    def handler(sql: str, _params: dict[str, Any] | None) -> list[dict[str, Any]]:
        queries.append(sql)
        if "SELECT max(bucket_start)" in sql:
            return [{"max_ts": now - timedelta(minutes=1), "cnt": 100}]
        return [{"val": 12.0, "req_count": 100}]

    alert = _make_alert(metric=metric, status_codes=status_codes, evaluation_scope="all", window_min=5.0)
    with patch.object(alerts_mod, "_resolve_ch_client", return_value=_ScriptedClickHouseClient(handler)):
        alerts_mod._evaluate_alert("svc-rollup", {"name": "prod"}, alert.model_dump())

    assert len(queries) == 2
    assert all("FROM request_aggregates_v2" in q for q in queries)
    assert all("domain='request_aggregate'" in q for q in queries)
    assert all("dimension='status'" in q for q in queries)
    assert all("request_facts" not in q for q in queries)


@pytest.mark.no_postgres
@pytest.mark.parametrize(
    ("metric", "eval_scope", "window_min"),
    [
        ("p95_latency", "all", 5.0),
        ("bandwidth", "all", 5.0),
        ("ttfb", "all", 5.0),
        ("5xx", "edge", 5.0),
        ("5xx", "origin", 5.0),
        ("requests", "all", 0.5),
    ],
)
def test_alert_keeps_request_facts_for_non_rollup_metrics_scopes_and_subminute(
    metric: str, eval_scope: str, window_min: float
) -> None:
    now = datetime.now(UTC).replace(second=0, microsecond=0)
    queries: list[str] = []

    def handler(sql: str, _params: dict[str, Any] | None) -> list[dict[str, Any]]:
        queries.append(sql)
        if "SELECT max(event_timestamp)" in sql:
            return [{"max_ts": now - timedelta(minutes=1), "cnt": 100}]
        return [{"val": 12.0, "req_count": 100}]

    alert_dict = _make_alert(metric=metric, evaluation_scope=eval_scope).model_dump()
    alert_dict["window_min"] = window_min
    with (
        patch.object(alerts_mod, "_resolve_ch_client", return_value=_ScriptedClickHouseClient(handler)),
        patch.object(alerts_mod.svcconfig, "load_config", return_value=None),
    ):
        alerts_mod._evaluate_alert("svc-raw", {"name": "prod"}, alert_dict)

    assert len(queries) == 2
    assert all("FROM request_facts" in q for q in queries)


@pytest.mark.no_postgres
def test_alert_hourly_rollup_for_multiday_baselines_and_long_previews(monkeypatch: pytest.MonkeyPatch) -> None:
    import json

    from chdb.session import Session

    class _HourlyClient:
        enable_hourly_rollups = True

        def __init__(self, db: Any) -> None:
            self._db = db
            self.calls: list[tuple[str, dict[str, Any]]] = []

        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            bound = dict(params or {})
            self.calls.append((sql, bound))
            rendered = sql
            for key, val in bound.items():
                if isinstance(val, datetime):
                    lit = f"toDateTime64('{val.astimezone(UTC).strftime('%Y-%m-%d %H:%M:%S.%f')}', 3, 'UTC')"
                    rendered = rendered.replace(f"{{{key}:DateTime64(3)}}", lit)
                elif isinstance(val, int):
                    rendered = rendered.replace(f"{{{key}:UInt8}}", str(val))
                else:
                    rendered = rendered.replace(f"{{{key}:String}}", f"'{val}'")
            raw = str(self._db.query(rendered, "JSONEachRow")).strip()
            rows = [json.loads(line) for line in raw.splitlines() if line]
            for row in rows:
                if isinstance(row.get("ts"), str):
                    row["ts"] = datetime.fromisoformat(row["ts"]).replace(tzinfo=UTC)
            return rows

    monkeypatch.setenv("HIGH_SCALE_AGG_V2_READ", "1")
    anchor = datetime(2026, 12, 20, 12, 0, 0, tzinfo=UTC)
    batch = "00000000-0000-0000-0000-000000000099"
    with Session() as db:
        db.query(
            "CREATE TABLE high_scale_batch_publications "
            "(service_id String, domain String, generation String, batch_id UUID, "
            "publication_state String, manifest_version UInt64) "
            "ENGINE=ReplacingMergeTree(manifest_version) ORDER BY (service_id, domain, generation, batch_id)"
        )
        db.query(
            "CREATE TABLE request_aggregates_v2 "
            "(service_id String, bucket_start DateTime('UTC'), dimension String, value String, "
            "request_count UInt64, batch_id UUID, publication_state String) "
            "ENGINE=MergeTree ORDER BY (service_id, dimension, bucket_start)"
        )
        db.query(
            "CREATE TABLE request_aggregates_1h_v2 "
            "(service_id String, bucket_start DateTime('UTC'), dimension String, value String, "
            "request_count UInt64, generation UInt64) "
            "ENGINE=MergeTree ORDER BY (service_id, dimension, bucket_start, generation)"
        )
        db.query(
            "CREATE TABLE request_aggregates_1h_v2_marker "
            "(service_id String, bucket_start DateTime('UTC'), generation UInt64, built_at UInt64) "
            "ENGINE=MergeTree ORDER BY (service_id, bucket_start, generation)"
        )
        db.query(
            "CREATE TABLE request_aggregates_1h_v2_dirty "
            "(service_id String, bucket_start DateTime('UTC'), dirty_at UInt64) "
            "ENGINE=MergeTree ORDER BY (service_id, bucket_start)"
        )
        db.query(
            f"INSERT INTO high_scale_batch_publications VALUES "
            f"('svc-alert-chdb','request_aggregate','1','{batch}','visible',1)"
        )
        # Day 18 12:00 (sealed): 100 total, 10 5xx (minute table holds stale 999)
        # Day 19 12:00 (dirty): 100 total, 20 5xx (rollup holds stale 999)
        # Day 20 12:00 (open edge): 100 total, 5 5xx (minute table only)
        db.query(
            f"INSERT INTO request_aggregates_v2 VALUES "
            f"('svc-alert-chdb','2026-12-18 12:10:00','status','500',999,'{batch}','visible'),"
            f"('svc-alert-chdb','2026-12-19 12:10:00','status','200',80,'{batch}','visible'),"
            f"('svc-alert-chdb','2026-12-19 12:10:00','status','500',20,'{batch}','visible'),"
            f"('svc-alert-chdb','2026-12-20 12:00:00','status','200',95,'{batch}','visible'),"
            f"('svc-alert-chdb','2026-12-20 12:00:00','status','502',5,'{batch}','visible')"
        )
        db.query(
            "INSERT INTO request_aggregates_1h_v2 VALUES "
            "('svc-alert-chdb','2026-12-18 12:00:00','status','200',90,1),"
            "('svc-alert-chdb','2026-12-18 12:00:00','status','500',10,1),"
            "('svc-alert-chdb','2026-12-19 12:00:00','status','500',999,1)"
        )
        db.query(
            "INSERT INTO request_aggregates_1h_v2_marker VALUES "
            "('svc-alert-chdb','2026-12-18 12:00:00',1,100),"
            "('svc-alert-chdb','2026-12-19 12:00:00',1,100)"
        )
        db.query("INSERT INTO request_aggregates_1h_v2_dirty VALUES ('svc-alert-chdb','2026-12-19 12:00:00',200)")
        db.query("ALTER TABLE request_aggregates_v2 ADD COLUMN IF NOT EXISTS w_request_count Float64 DEFAULT 0")
        db.query("ALTER TABLE request_aggregates_1h_v2 ADD COLUMN IF NOT EXISTS w_request_count Float64 DEFAULT 0")

        client = _HourlyClient(db)
        preview_alert = _make_alert(
            metric="5xx_rate",
            evaluation_type="anomaly_zscore",
            baseline_period_days=3,
            zscore_threshold=2.0,
        )
        with (
            patch.object(alerts_mod, "_resolve_ch_client", return_value=client),
            patch.object(alerts_mod.svcconfig, "get_status", return_value={"latest_log_at": anchor.isoformat()}),
        ):
            res = alerts_mod._preview_alert_series("svc-alert-chdb", {"name": "prod"}, "prod", preview_alert, 72)

        assert len(client.calls) == 2
        assert all("request_aggregates_1h_v2" in sql for sql, _ in client.calls)
        assert all("request_facts" not in sql for sql, _ in client.calls)
        assert res["values"] == [pytest.approx(10.0), pytest.approx(20.0), pytest.approx(5.0)]
        assert res["hist_values"] == [pytest.approx(15.0), pytest.approx(15.0), pytest.approx(15.0)]

        # Also verify specific_status_rate and 4xx preview execute cleanly on chdb with exact math.
        client.calls.clear()
        spec_alert = _make_alert(metric="specific_status_rate", status_codes=[502], evaluation_type="absolute")
        with (
            patch.object(alerts_mod, "_resolve_ch_client", return_value=client),
            patch.object(alerts_mod.svcconfig, "get_status", return_value={"latest_log_at": anchor.isoformat()}),
        ):
            spec_res = alerts_mod._preview_alert_series("svc-alert-chdb", {"name": "prod"}, "prod", spec_alert, 72)
        assert spec_res["values"] == [0.0, 0.0, pytest.approx(5.0)]
        assert "request_aggregates_1h_v2" in client.calls[0][0]


@pytest.mark.no_postgres
def test_alert_hit_rate_uses_request_aggregates_cache_dimension(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("HIGH_SCALE_AGG_V2_READ", "1")
    now = datetime.now(UTC).replace(second=0, microsecond=0)
    queries: list[str] = []

    def handler(sql: str, _params: dict[str, Any] | None) -> list[dict[str, Any]]:
        queries.append(sql)
        if "SELECT max(bucket_start)" in sql:
            return [{"max_ts": now - timedelta(minutes=1), "cnt": 100}]
        return [{"val": 75.0, "req_count": 100}]

    alert = _make_alert(metric="hit_rate", operator="<", threshold=80.0, evaluation_scope="all")
    with (
        patch.object(alerts_mod, "_resolve_ch_client", return_value=_ScriptedClickHouseClient(handler)),
        patch.object(alerts_mod, "visible_publication_fence_sql", return_value="1=1"),
    ):
        fired, _, _, _ = alerts_mod._evaluate_alert("svc-hit", {"name": "prod"}, alert.model_dump())

    assert fired is True
    assert len(queries) == 2
    assert all("FROM request_aggregates_v2" in q for q in queries)
    assert all("dimension='cache'" in q for q in queries)
    assert all("request_facts" not in q for q in queries)

    queries.clear()
    with (
        patch.object(alerts_mod, "_resolve_ch_client", return_value=_ScriptedClickHouseClient(handler)),
        patch.object(alerts_mod, "visible_publication_fence_sql", return_value="1=1"),
        patch.object(
            alerts_mod.svcconfig, "get_status", return_value={"latest_log_at": (now - timedelta(minutes=1)).isoformat()}
        ),
    ):
        alerts_mod._preview_alert_series("svc-hit", {"name": "prod"}, "prod", alert, 2)
    assert queries and all("FROM request_aggregates_v2" in q and "dimension='cache'" in q for q in queries)
