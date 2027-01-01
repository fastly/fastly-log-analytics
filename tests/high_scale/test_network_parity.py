from __future__ import annotations

import json
import re
import sqlite3
from concurrent.futures import Future
from contextlib import closing
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any

import pytest

from backend.core.cache_state import ch_ratio_predicates
from backend.high_scale.capture import captured_sources
from backend.high_scale.ingest_controller import HighScaleService
from backend.high_scale.network import (
    _network_approximation,
    _network_json_cache,
    _network_memo,
    _network_model_cache,
    _pop_rollup_cache,
    network_health,
)
from backend.models.analytics import NetworkHealthRequest
from backend.repositories.utils.response_shaping import (
    compute_network_global_summary,
    compute_network_health_score,
)


class _RecordingClient:
    def __init__(self, responder):
        self._responder = responder
        self.calls: list[tuple[str, dict[str, Any]]] = []
        self._http = SimpleNamespace(_transport=SimpleNamespace())

    def execute(self, sql: str, params: dict[str, Any] | None = None):
        self.calls.append((sql, dict(params or {})))
        return self._responder(sql, params or {})

    def matching(self, needle: str) -> list[tuple[str, dict[str, Any]]]:
        return [(s, p) for s, p in self.calls if needle in s]


class _CountIf:
    def __init__(self) -> None:
        self.count = 0

    def step(self, value: Any) -> None:
        self.count += int(bool(value))

    def finalize(self) -> int:
        return self.count


class _TransportSQLiteClient:
    def __init__(self, rows: list[dict[str, Any]], *, legacy: bool = False) -> None:
        from backend.high_scale.archive.clickhouse_batch import (
            _DOMAIN_COLUMNS,
            HighScaleBatch,
            _extract_custom_fields,
            _rows_for_domain,
        )

        if rows and "event_id" in rows[0]:
            batch = HighScaleBatch("transport", "svc-tr-coverage", "request", "1", rows)
            projected = _rows_for_domain(batch, batch.batch_id)
            columns = _DOMAIN_COLUMNS["request"]
            self.rows = [
                (row, fact[columns.index("custom_fields")], fact[columns.index("capture_v1")])
                for row, fact in zip(rows, projected, strict=True)
            ]
        else:
            self.rows = [
                (row, _extract_custom_fields(row), captured_sources(row, verify_retrans=not legacy)) for row in rows
            ]

    def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
        if "AS proto_clean" in sql:
            return []

        def as_float(value: str) -> float | None:
            try:
                return float(value)
            except ValueError:
                return None

        with closing(sqlite3.connect(":memory:")) as db:
            db.row_factory = sqlite3.Row
            db.create_aggregate("countIf", 1, _CountIf)
            db.create_aggregate(
                "argMax",
                2,
                type(
                    "_ArgMax",
                    (),
                    {
                        "__init__": lambda s: setattr(s, "_best", None),
                        "step": lambda s, v, k: (
                            setattr(s, "_best", (k, v)) if s._best is None or k >= s._best[0] else None
                        ),
                        "finalize": lambda s: s._best[1] if s._best is not None else None,
                    },
                ),
            )
            db.create_function("toFloat64OrNull", 1, as_float)
            db.create_function("trimBoth", 1, str.strip)
            db.create_function("bitAnd", 2, int.__and__)
            db.create_function("toInt64OrZero", 1, lambda value: int(value) if value.isdigit() else 0)
            db.execute(
                "CREATE TABLE request_facts (service_id TEXT, event_timestamp TEXT, country TEXT, "
                "batch_id TEXT, publication_state TEXT, custom_fields TEXT, capture_v1 INTEGER)"
            )
            db.execute(
                "CREATE TABLE high_scale_batch_publications "
                "(service_id TEXT, domain TEXT, generation TEXT, publication_state TEXT, "
                "batch_id TEXT, manifest_version INTEGER)"
            )
            db.execute(
                "INSERT INTO high_scale_batch_publications VALUES ('svc-tr-coverage', 'request', '1', 'visible', 'b', 1)"
            )
            db.executemany(
                "INSERT INTO request_facts VALUES (?, ?, ?, 'b', 'visible', ?, ?)",
                [
                    (
                        "svc-tr-coverage",
                        datetime.fromisoformat(row.get("event_timestamp", "2026-09-14T12:00:00Z")).isoformat(),
                        row.get("country", ""),
                        json.dumps(fields),
                        captured,
                    )
                    for row, fields, captured in self.rows
                ],
            )
            sql = re.sub(r"custom_fields\['(\w+)'\]", r"coalesce(json_extract(custom_fields, '$.\1'), '')", sql)
            sql = re.sub(r"quantile\(0\.\d+\)\(.*?\) / 1000\.0", "NULL", sql)
            sql = re.sub(r"\bif\(", "iif(", sql)
            sql = sql.replace(" FINAL ", " ")
            sql = re.sub(r"\{(\w+):[^}]+\}", r":\1", sql)
            sql_params = {k: v.isoformat() if isinstance(v, datetime) else v for k, v in (params or {}).items()}
            return [dict(row) for row in db.execute(sql, sql_params)]


def _clear_network_caches() -> None:
    _network_memo.cache.clear()
    _network_model_cache.clear()
    _network_json_cache.clear()
    _pop_rollup_cache.clear()


@pytest.mark.no_postgres
@pytest.mark.parametrize(
    ("rows", "expected"),
    [
        ([{"transport": "tcp", "retrans": 2}, {"transport": "tcp", "retrans": 0}], 50.0),
        ([{"transport": "tcp", "retrans": 0}, {"transport": "tcp", "retrans": 0}], 0.0),
        ([{"transport": "tcp", "retrans": 0.5}, {"transport": "tcp", "retrans": 0}], None),
        ([{"transport": "tcp", "retrans": 2}, {"transport": "tcp", "retrans": None}], None),
        ([{"transport": "tcp", "retrans": 0}, {"transport": "tcp"}], None),
        ([{"transport": "tcp", "retrans": 2}, {"transport": "quic"}], 100.0),
        ([{"transport": "tcp", "retrans": 0}, {"transport": "quic", "retrans": 2}], 0.0),
        ([{"transport": "quic"}], None),
        ([{"retrans": 2}, {"retrans": 0}], None),
        ([{"transport": "tcp", "retrans": 2}, {"retrans": 0}], None),
        ([{"retrans": 2}, {}], None),
        ([{"transport": "tcp", "retrans": "invalid"}], None),
        ([{"transport": "tcp", "retrans": "0.99999999999999999"}], None),
        ([{"transport": "tcp", "retrans": "-0.00000000000000001"}], None),
        ([{"transport": "tcp", "retrans": "+2"}], None),
        ([{"transport": "tcp", "retrans": "2.000"}], 100.0),
        ([{"transport": "tcp", "retrans": " 0002.000 "}], 100.0),
        ([{"transport": "tcp", "retrans": "9223372036854775807"}], 100.0),
        ([{"transport": "tcp", "retrans": "9223372036854775808"}], None),
        ([{"transport": "tcp", "retrans": "2\n"}], None),
        ([{"transport": "tcp", "custom_fields": {"retrans_verified": 1, "retrans": "-1"}}], None),
        ([{"transport": "tcp", "custom_fields": {"retrans": "2.0"}}], 100.0),
        ([{"transport": "tcp", "tcpi_total_retrans": "2"}], None),
        ([{"transport": "tcp", "retrans": "-1"}], None),
        ([{"transport": "tcp", "retrans": "inf"}], None),
        ([{"transport": "tcp", "retrans": "NaN"}], None),
        ([], None),
    ],
)
def test_transport_retransmission_requires_complete_tcp_observations(
    rows: list[dict[str, Any]], expected: float | None
) -> None:
    from backend.high_scale.network import get_transport_metrics

    client = _TransportSQLiteClient(rows)
    svc = HighScaleService(service_id="svc-tr-coverage", client=client, cursor_secret=b"secret", request_watermark=None)
    response = get_transport_metrics(svc, "2026-09-14T12:00:00Z", "2026-09-14T13:00:00Z")
    assert response.retrans_rate_pct == expected


@pytest.mark.no_postgres
def test_transport_retransmission_uses_selected_window_and_country() -> None:
    from backend.high_scale.network import get_transport_metrics

    rows = [
        {"event_timestamp": "2026-09-14T12:00:10Z", "country": "US", "transport": "tcp", "retrans": 2},
        {"event_timestamp": "2026-09-14T12:00:20Z", "country": "US", "transport": "tcp", "retrans": 0},
        {"event_timestamp": "2026-09-14T12:00:10Z", "country": "CA", "transport": "tcp", "retrans": 0},
    ]
    svc = HighScaleService(
        service_id="svc-tr-coverage",
        client=_TransportSQLiteClient(rows),
        cursor_secret=b"secret",
        request_watermark=None,
    )
    us = {"country": {"mode": "include", "values": ["US"]}}
    ca = {"country": {"mode": "include", "values": ["CA"]}}
    end = "2026-09-14T12:00:30Z"
    assert get_transport_metrics(svc, "2026-09-14T12:00:00Z", end, us).retrans_rate_pct == 50.0
    assert get_transport_metrics(svc, "2026-09-14T12:00:15Z", end, us).retrans_rate_pct == 0.0
    assert get_transport_metrics(svc, "2026-09-14T12:00:00Z", end, ca).retrans_rate_pct == 0.0


@pytest.mark.no_postgres
@pytest.mark.parametrize(
    ("retrans", "expected"),
    [(0, 0.0), (0.0, 0.0), (2, 100.0), (2.0, 100.0), (0.5, None), (-0.5, None), (1.5, None), (True, None)],
)
def test_retransmission_coverage_preserves_ingested_numeric_values(retrans: Any, expected: float | None) -> None:
    from backend.high_scale.archive import ArchiveSourceObject
    from backend.high_scale.archive.manifests import event_digest
    from backend.high_scale.network import get_transport_metrics
    from backend.high_scale.query import decode_source_object

    source = ArchiveSourceObject("svc-tr-coverage", "request", "raw/request/test.json", "sha256:test", 100)
    payload = json.dumps(
        {"timestamp": "2026-09-14T12:00:10Z", "ip": "192.0.2.1", "transport": "tcp", "retrans": retrans}
    ).encode()
    decoded = decode_source_object(source, payload, transform_version="normalize.v1")
    assert decoded.accepted_rows == 1
    digest = event_digest(decoded.events)
    svc = HighScaleService(
        service_id=source.service_id,
        client=_TransportSQLiteClient(list(decoded.events)),
        cursor_secret=b"secret",
        request_watermark=None,
    )
    assert get_transport_metrics(svc, "2026-09-14T12:00:00Z", "2026-09-14T13:00:00Z").retrans_rate_pct == expected
    assert event_digest(decoded.events) == digest


@pytest.mark.no_postgres
@pytest.mark.parametrize("token", ["0.99999999999999999", '"+2"', "1.00000000000000001", "1e-999"])
def test_retransmission_rejects_invalid_original_json_token(token: str) -> None:
    from backend.high_scale.archive import ArchiveSourceObject
    from backend.high_scale.network import get_transport_metrics
    from backend.high_scale.query import decode_source_object

    source = ArchiveSourceObject("svc-tr-coverage", "request", "raw/request/test.json", "sha256:test", 100)
    payload = f'{{"timestamp":"2026-09-14T12:00:10Z","ip":"192.0.2.1","transport":"tcp","retrans":{token}}}'.encode()
    decoded = decode_source_object(source, payload, transform_version="normalize.v1")
    svc = HighScaleService(
        service_id=source.service_id,
        client=_TransportSQLiteClient(list(decoded.events)),
        cursor_secret=b"secret",
        request_watermark=None,
    )
    assert get_transport_metrics(svc, "2026-09-14T12:00:00Z", "2026-09-14T13:00:00Z").retrans_rate_pct is None


@pytest.mark.no_postgres
@pytest.mark.parametrize(
    "wire, expected", [('{"retrans":0}', 0.0), ('{"retrans":0.5}', None), ('{"retrans":2}', None), ("{}", None)]
)
def test_retransmission_replay_checks_original_wire_value(wire: str, expected: float | None) -> None:
    from backend.high_scale.network import get_transport_metrics

    row = {"transport": "tcp", "retrans": 0, "_record_kind": "event", "raw_json": wire}
    svc = HighScaleService(
        service_id="svc-tr-coverage",
        client=_TransportSQLiteClient([row]),
        cursor_secret=b"secret",
        request_watermark=None,
    )
    assert get_transport_metrics(svc, "2026-09-14T12:00:00Z", "2026-09-14T13:00:00Z").retrans_rate_pct == expected


@pytest.mark.no_postgres
def test_retry_old_pending_projection_never_reports_coerced_retransmission() -> None:
    from backend.high_scale.archive import ArchiveSourceObject, HighScaleBatch
    from backend.high_scale.archive.clickhouse_batch import ClickHouseBatchAdapter
    from backend.high_scale.network import get_transport_metrics
    from backend.high_scale.query import decode_source_object

    source = ArchiveSourceObject("svc-tr-coverage", "request", "raw/request/test.json", "sha256:test", 100)
    decoded = decode_source_object(
        source,
        b'{"timestamp":"2026-09-14T12:00:10Z","ip":"192.0.2.1","transport":"tcp","retrans":0.5}',
        transform_version="normalize.v1",
    )
    batch = HighScaleBatch("old-pending", source.service_id, "request", "1", decoded.events)

    class OldPendingClickHouse:
        def __init__(self) -> None:
            self.receipt = {
                "service_id": batch.service_id,
                "domain": batch.domain,
                "generation": batch.generation,
                "batch_digest": batch.digest,
                "expected_rows": 1,
                "visible_rows": 0,
                "publication_state": "pending",
                "manifest_version": 1,
            }
            self.deleted: list[str] = []
            self.old_fact = {"transport": "tcp", "retrans": "0"}

        def execute(self, sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
            if "FROM high_scale_batch_publications" in sql:
                return [self.receipt]
            if "SELECT count() AS row_count" in sql:
                return [{"row_count": 1}]
            raise AssertionError(sql)

        def insert_rows(self, table: str, columns: list[str], rows: list[tuple[Any, ...]]) -> None:
            assert table == "high_scale_batch_publications"
            self.receipt = dict(zip(columns, rows[0], strict=True))

        def delete_batch_rows(self, table: str, batch_id: str) -> None:
            self.deleted.append(batch_id)

    clickhouse = OldPendingClickHouse()
    ClickHouseBatchAdapter(clickhouse).insert(batch)
    assert not clickhouse.deleted
    assert clickhouse.receipt["publication_state"] == "visible"
    svc = HighScaleService(
        service_id=source.service_id,
        client=_TransportSQLiteClient([clickhouse.old_fact], legacy=True),
        cursor_secret=b"secret",
        request_watermark=None,
    )
    assert get_transport_metrics(svc, "2026-09-14T12:00:00Z", "2026-09-14T13:00:00Z").retrans_rate_pct is None


@pytest.mark.no_postgres
@pytest.mark.parametrize(
    ("enabled", "missing", "has_data"),
    [
        (["tcp_rtt", "retrans", "ploss", "delivery_rate"], ["transport"], True),
        (["transport"], ["tcp_rtt", "retrans", "ploss", "delivery_rate"], False),
        ([], ["tcp_rtt", "retrans", "ploss", "delivery_rate", "transport"], False),
    ],
)
def test_transport_reports_disabled_prerequisite(
    monkeypatch: pytest.MonkeyPatch, enabled: list[str], missing: list[str], has_data: bool
) -> None:
    from backend import config
    from backend.high_scale.network import get_transport_metrics

    monkeypatch.setattr(config, "load_config", lambda _: {})
    monkeypatch.setattr(config, "active_log_field_ids", lambda _: enabled)
    svc = HighScaleService(
        service_id="svc-tr-coverage",
        client=_TransportSQLiteClient([{"transport": "tcp", "retrans": 0}]),
        cursor_secret=b"secret",
        request_watermark=None,
    )
    response = get_transport_metrics(svc, "2026-09-14T12:00:00Z", "2026-09-14T13:00:00Z")
    assert response.missing_fields == missing
    assert response.has_transport_data is has_data


@pytest.mark.no_postgres
def test_compute_network_health_score_4arg_matches_cloud_formula() -> None:
    # Matches frontend/lib/cloud-engine/network.ts computeNetworkHealthScore (4-arg):
    # rtt_ratio = 40_000 / 20_000 = 2.0 -> rtt_score = 50.0
    # ploss = 0.01 (1%) -> ploss_score = 80.0
    # error_pct = 2.0 -> error_score = 80.0
    # composite = 0.4*50 + 0.35*80 + 0.25*80 = 68.0
    assert compute_network_health_score(40_000.0, 20_000.0, 0.01, 2.0) == 68.0
    assert compute_network_health_score(20_000.0, 20_000.0, 2.0, 0.0) == 86.0
    assert compute_network_health_score(60_000.0, 20_000.0, 0.0, 0.0) == 60.0


@pytest.mark.no_postgres
def test_compute_network_global_summary_weights_avg_rtt_by_requests() -> None:
    summary = compute_network_global_summary(
        leaderboard=[],
        rtt_values=[20_000.0, 300_000.0],
        rtt_weights=[10_000, 10],
        total_reqs=10_010,
    )
    assert summary["avg_rtt_ms"] == 20.3
    assert summary["global_health_score"] is None


@pytest.mark.no_postgres
def test_network_global_summary_excludes_unscored_asns_but_keeps_measured_zero() -> None:
    missing = {"label": "Missing", "total_reqs": 999, "health_score_now": None}
    measured = {"label": "Measured", "total_reqs": 1, "health_score_now": 0.0}
    empty = compute_network_global_summary(leaderboard=[missing], total_reqs=999)
    assert empty["global_health_score"] is None
    assert empty["avg_rtt_ms"] is None
    assert empty["worst_asn"] is None

    mixed = compute_network_global_summary(leaderboard=[missing, measured], total_reqs=1000, rtt_values=[0.0])
    assert mixed["global_health_score"] == 0.0
    assert mixed["avg_rtt_ms"] == 0.0
    assert mixed["worst_asn"] == {"label": "Measured", "score": 0.0}


@pytest.mark.no_postgres
def test_network_map_without_asn_or_metro_does_not_invent_measurements() -> None:
    _clear_network_caches()
    start_s, end_s = "2026-09-14T00:00:00Z", "2026-09-14T01:00:00Z"

    def responder(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        if "AS lat" not in sql:
            return []
        return [
            {
                "country": "US",
                "city": "Denver",
                "region": "CO",
                "metro": "0",
                "bucket_ts": int(datetime(2026, 9, 14, tzinfo=UTC).timestamp()),
                "lat": "39.74",
                "lon": "-104.99",
                "rtt_med_us": 20_000.0,
                "avg_ploss": 0.0,
                "error_pct": 0.0,
                "reqs": 10,
            }
        ]

    svc = HighScaleService(
        service_id="svc-map-only", client=_RecordingClient(responder), cursor_secret=b"secret", request_watermark=None
    )
    req = NetworkHealthRequest(start_time=start_s, end_time=end_s, bucket_seconds=3600)
    resp = network_health(svc, req, start_s, end_s)
    assert resp.has_data and resp.cities and resp.summary is not None
    assert resp.summary.worst_country is not None
    assert resp.summary.global_health_score is None
    assert resp.summary.avg_rtt_ms is None
    assert resp.summary.worst_asn is None
    assert not resp.has_metro and not resp.metro_leaderboard
    assert resp.map_buckets[0].cities[0].metro_code is None


@pytest.mark.no_postgres
@pytest.mark.parametrize("source", ["shared", "aggregate", "speed"])
def test_network_health_filters_invalid_asns_before_top_n(source: str) -> None:
    _clear_network_caches()
    start_s, end_s = "2026-09-14T00:00:00Z", "2026-09-14T01:00:00Z"
    shared: Future[list[int] | None] = Future()
    shared.set_result([0, -1, 64500] if source == "shared" else None)

    def responder(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
        if ("FROM request_aggregates" in sql and source == "aggregate") or "GROUP BY asn, c_speed" in sql:
            return [{"asn": 0, "cnt": 50}, {"asn": -1, "cnt": 30}, {"asn": 64500, "cnt": 10}]
        return []

    client = _RecordingClient(responder)
    svc = HighScaleService(service_id="svc-top-asn", client=client, cursor_secret=b"secret", request_watermark=None)
    req = NetworkHealthRequest(start_time=start_s, end_time=end_s, top_n=1, sections=["leaderboard"])
    network_health(svc, req, start_s, end_s, top_asn_fut=shared)
    ((heatmap_sql, _),) = client.matching("AS throughput_bps")
    assert "custom_fields['asn'] IN ('64500')" in heatmap_sql
    if source == "aggregate":
        ((aggregate_sql, _),) = [
            (s, p) for s, p in client.matching("FROM request_aggregates") if "dimension='asn'" in s
        ]
        assert "HAVING asn > 0" in aggregate_sql
    if source == "speed":
        ((speed_sql, _),) = client.matching("GROUP BY asn, c_speed")
        assert "toInt32OrNull(custom_fields['asn']) > 0" in speed_sql


@pytest.mark.no_postgres
def test_network_health_map_and_metro_scores_use_rtt_and_baseline(monkeypatch: pytest.MonkeyPatch) -> None:
    _clear_network_caches()
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    start_s, end_s = "2026-09-14T00:00:00Z", "2026-09-15T00:00:00Z"
    b0 = int(datetime(2026, 9, 14, 0, 0, tzinfo=UTC).timestamp())

    def responder(sql: str, params: dict[str, Any]):
        if "FROM request_aggregates" in sql:
            return [{"asn": 7922, "cnt": 3000}, {"asn": 15169, "cnt": 30}]
        if "FROM network_minute_dimensions" in sql:
            return []
        if "AS throughput_bps" in sql:
            return [
                {
                    "asn": 7922,
                    "bucket_ts": b0,
                    "reqs": 100,
                    "throughput_bps": 1_500_000.0,
                    "rtt_med_us": 20_000.0,
                    "rtt_baseline_us": 18_000.0,
                    "rtt_congestion_us": 2_000.0,
                    "avg_ploss": 0.0,
                    "rtt_jitter_us": 1_000.0,
                    "error_pct": 0.0,
                },
                {
                    "asn": 15169,
                    "bucket_ts": b0,
                    "reqs": 1,
                    "throughput_bps": 1_500_000.0,
                    "rtt_med_us": 300_000.0,
                    "rtt_baseline_us": 100_000.0,
                    "rtt_congestion_us": 200_000.0,
                    "avg_ploss": 0.0,
                    "rtt_jitter_us": 1_000.0,
                    "error_pct": 0.0,
                },
            ]
        if "AS lat" in sql:
            return [
                {
                    "country": "US",
                    "city": "uncoded",
                    "region": "California",
                    "metro": "",
                    "bucket_ts": b0,
                    "lat": "37.33",
                    "lon": "-121.89",
                    "rtt_med_us": 60_000.0,
                    "rtt_p10_us": 20_000.0,
                    "avg_ploss": 0.0,
                    "error_pct": 0.0,
                    "reqs": 50,
                },
                {
                    "is_metro": 1,
                    "country": "US",
                    "city": "san jose",
                    "region": "California",
                    "metro": "807",
                    "bucket_ts": 0,
                    "rtt_med_us": 60_000.0,
                    "rtt_p10_us": 20_000.0,
                    "avg_ploss": 0.0,
                    "error_pct": 0.0,
                    "reqs": 10,
                },
            ]
        if "SELECT count() AS n" in sql:
            return [{"n": 0}]
        return []

    client = _RecordingClient(responder)
    svc = HighScaleService(service_id="svc-parity-all", client=client, cursor_secret=b"secret", request_watermark=None)
    req = NetworkHealthRequest(start_time=start_s, end_time=end_s, bucket_seconds=3600, top_n=30)
    resp = network_health(svc, req, start_s, end_s)

    ((map_sql, _),) = client.matching("AS lat")
    assert "quantilesTDigestState(0.1, 0.5)(_rtt) AS rtt_st" in map_sql
    assert "quantilesTDigestMerge(0.1, 0.5)(rtt_st) AS rtt_quants" in map_sql
    assert "GROUP BY GROUPING SETS" in map_sql
    assert "HAVING is_metro = 0 OR" in map_sql
    assert "PARTITION BY is_metro, bucket_ts" in map_sql

    assert resp.heatmap[0].buckets[0].reqs == 2000
    assert resp.summary is not None and resp.summary.total_reqs == 2020
    city_cell = resp.map_buckets[0].cities[0]
    assert city_cell.reqs == 1000
    assert city_cell.metro_code is None
    assert resp.metro_leaderboard[0].total_reqs == 200
    assert resp.metro_leaderboard[0].raw_city == "san jose"

    assert city_cell.health_score == 60.0
    assert resp.metro_leaderboard[0].health_score == 60.0

    assert resp.summary.avg_rtt_ms == 22.8


@pytest.mark.no_postgres
def test_network_health_separate_metro_query_scales_and_uses_rtt(monkeypatch: pytest.MonkeyPatch) -> None:
    _clear_network_caches()
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    start_s, end_s = "2026-09-14T00:00:00Z", "2026-09-15T00:00:00Z"
    b0 = int(datetime(2026, 9, 14, 0, 0, tzinfo=UTC).timestamp())

    def responder(sql: str, params: dict[str, Any]):
        if "FROM request_aggregates" in sql:
            return [{"asn": 7922, "cnt": 3000}]
        if "FROM network_minute_dimensions" in sql:
            return []
        if "AS throughput_bps" in sql:
            return [
                {
                    "asn": 7922,
                    "bucket_ts": b0,
                    "reqs": 100,
                    "throughput_bps": 1_500_000.0,
                    "rtt_med_us": 20_000.0,
                    "rtt_baseline_us": 20_000.0,
                    "rtt_congestion_us": 0.0,
                    "avg_ploss": 0.0,
                    "rtt_jitter_us": 0.0,
                    "error_pct": 0.0,
                }
            ]
        if "AS lat" in sql:
            return []
        if "AS total_reqs" in sql:
            return [
                {
                    "country": "US",
                    "city": "denver",
                    "region": "Colorado",
                    "metro": "751",
                    "rtt_med_us": 40_000.0,
                    "rtt_p10_us": 20_000.0,
                    "avg_ploss": 0.01,
                    "error_pct": 2.0,
                    "total_reqs": 40,
                }
            ]
        if "SELECT count() AS n" in sql:
            return [{"n": 0}]
        return []

    client = _RecordingClient(responder)
    svc = HighScaleService(service_id="svc-parity-asn", client=client, cursor_secret=b"secret", request_watermark=None)
    req = NetworkHealthRequest(start_time=start_s, end_time=end_s, bucket_seconds=3600, top_n=30, map_asn="7922")
    resp = network_health(svc, req, start_s, end_s)

    ((metro_sql, _),) = client.matching("AS total_reqs")
    assert "quantilesTDigest(0.1, 0.5)(_rtt) AS rtt_quants" in metro_sql
    assert "toFloat64OrNull(metro) > 0" in metro_sql

    assert resp.metro_leaderboard[0].total_reqs == 800
    assert resp.metro_leaderboard[0].health_score == 68.0


@pytest.mark.no_postgres
def test_compute_network_global_summary_country_agg_and_weighted_health() -> None:
    summary = compute_network_global_summary(
        leaderboard=[
            {"label": "Big ISP", "total_reqs": 9900, "health_score_now": 80.0},
            {"label": "Tiny ISP", "total_reqs": 50, "health_score_now": 20.0},
        ],
        rtt_values=[20_000.0],
        rtt_weights=[9950],
        total_reqs=9950,
        map_buckets=[
            {
                "bucket_idx": 0,
                "bucket": "2026-09-14T00:00:00Z",
                "cities": [
                    {"country": "US", "city_idx": 0, "health_score": 82.0, "reqs": 8000},
                    {"country": "FR", "city_idx": 1, "health_score": 55.0, "reqs": 500},
                    {"country": "KR", "city_idx": 2, "health_score": 10.0, "reqs": 20},
                ],
            }
        ],
        cities_list=[
            {"name": "Chicago", "lat": 41.8, "lon": -87.6},
            {"name": "", "lat": 48.8, "lon": 2.3},
            {"name": "Seoul", "lat": 37.5, "lon": 126.9},
        ],
    )
    assert summary["global_health_score"] == 79.7
    assert summary["worst_country"] == {"label": "France", "score": 55.0}


@pytest.mark.no_postgres
def test_compute_network_global_summary_breaks_worst_ties_by_volume_then_label() -> None:
    summary = compute_network_global_summary(
        leaderboard=[
            {"label": "Zulu ISP", "total_reqs": 200, "health_score_now": 40.0},
            {"label": "Alpha ISP", "total_reqs": 300, "health_score_now": 40.0},
        ],
        total_reqs=500,
        map_buckets=[
            {
                "cities": [
                    {"country": "US", "health_score": 50.0, "reqs": 200},
                    {"country": "FR", "health_score": 50.0, "reqs": 300},
                ]
            }
        ],
    )
    assert summary["worst_asn"] == {"label": "Alpha ISP", "score": 40.0}
    assert summary["worst_country"] == {"label": "France", "score": 50.0}


@pytest.mark.no_postgres
@pytest.mark.parametrize(
    ("labels", "expected"),
    [
        (("alpha", "Bravo"), "Bravo"),
        (("árbol", "zebra"), "árbol"),
    ],
)
def test_compute_network_global_summary_uses_normalized_codepoint_ties(labels: tuple[str, str], expected: str) -> None:
    summary = compute_network_global_summary(
        leaderboard=[
            {"asn": 64500, "label": labels[0], "total_reqs": 300, "health_score_now": 40.0},
            {"asn": 64501, "label": labels[1], "total_reqs": 300, "health_score_now": 40.0},
        ],
        total_reqs=600,
    )

    assert summary["worst_asn"] == {"label": expected, "score": 40.0}


@pytest.mark.no_postgres
def test_network_sampling_discloses_approximation_stride() -> None:
    assert _network_approximation(1, approximate_quantiles=False) == {"_approx": False}
    assert _network_approximation(1, approximate_quantiles=True) == {
        "_approx": True,
        "_approx_note": "RTT percentiles use approximate quantiles.",
    }
    assert _network_approximation(20, approximate_quantiles=True) == {
        "_approx": True,
        "_approx_note": (
            "RTT percentiles use approximate quantiles. "
            "Request counts are sampled at 1/20 and scaled; health metrics are estimated from that sample."
        ),
    }


@pytest.mark.no_postgres
def test_network_health_no_periodic_minute_sampling_and_no_trailing_bucket(monkeypatch: pytest.MonkeyPatch) -> None:
    _clear_network_caches()
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    start_s, end_s = "2026-09-14T12:00:00Z", "2026-09-14T18:00:00Z"
    b0 = int(datetime(2026, 9, 14, 12, 0, tzinfo=UTC).timestamp())

    def responder(sql: str, params: dict[str, Any]):
        if "FROM request_aggregates" in sql:
            return [{"asn": 7922, "cnt": 5000}]
        if "FROM network_minute_dimensions" in sql:
            return []
        if "AS throughput_bps" in sql:
            return [
                {
                    "asn": 7922,
                    "bucket_ts": b0,
                    "reqs": 5000,
                    "throughput_bps": 1_500_000.0,
                    "rtt_med_us": 40_000.0,
                    "rtt_p10_us": 20_000.0,
                    "rtt_baseline_us": 20_000.0,
                    "rtt_congestion_us": 20_000.0,
                    "avg_ploss": 0.01,
                    "rtt_jitter_us": 1_000.0,
                    "error_pct": 2.0,
                }
            ]
        if "AS lat" in sql:
            return [
                {
                    "country": "US",
                    "city": "chicago",
                    "region": "Illinois",
                    "metro": "602",
                    "bucket_ts": b0,
                    "lat": "41.88",
                    "lon": "-87.63",
                    "rtt_med_us": 40_000.0,
                    "rtt_p10_us": 20_000.0,
                    "avg_ploss": 0.01,
                    "error_pct": 2.0,
                    "reqs": 5000,
                }
            ]
        return []

    client = _RecordingClient(responder)
    svc = HighScaleService(service_id="svc-6h-exact", client=client, cursor_secret=b"secret", request_watermark=None)
    req = NetworkHealthRequest(start_time=start_s, end_time=end_s, bucket_seconds=3600, top_n=30)
    resp = network_health(svc, req, start_s, end_s)

    assert len(resp.buckets) == 6
    assert resp.buckets[-1] == "2026-09-14T17:00:00"
    ((hm_sql, _),) = client.matching("AS throughput_bps")
    assert "toMinute" not in hm_sql
    assert "toSecond" not in hm_sql
    assert "quantilesTDigestState(0.1, 0.5, 0.95, 0.99)(_rtt) AS rtt_st" in hm_sql
    assert "quantilesTDigestMerge(0.1, 0.5, 0.95, 0.99)(rtt_st) AS rtt_quants" in hm_sql
    assert resp.heatmap[0].buckets[0].health_score == 68.0
    assert resp.summary is not None and resp.summary.worst_country is not None
    assert resp.summary.worst_country.label == "United States"


@pytest.mark.no_postgres
def test_get_pop_health_parity_errors_hits_quantiles_and_no_minute_stride(monkeypatch: pytest.MonkeyPatch) -> None:
    from backend.high_scale.network import get_pop_health

    _clear_network_caches()
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    start = datetime(2026, 9, 14, 12, 0, tzinfo=UTC)
    end = datetime(2026, 9, 14, 18, 0, tzinfo=UTC)

    def responder(sql: str, params: dict[str, Any]):
        if "/* hs_network:window_rows */" in sql:
            return []
        if "UNION ALL" in sql:
            return [
                {
                    "kind": "rollup",
                    "pop": "SJC",
                    "req_count": 1000,
                    "errors": 5,
                    "p50_rtt_us": 20000.0,
                    "p95_ttfb_ms": 85.0,
                    "cache_hits": 0,
                    "cache_cacheable": 0,
                    "bandwidth_bytes": 0,
                },
                {
                    "kind": "fact",
                    "pop": "SJC",
                    "req_count": 200,
                    "errors": None,
                    "p50_rtt_us": None,
                    "p95_ttfb_ms": None,
                    "cache_hits": 50,
                    "cache_cacheable": 200,
                    "bandwidth_bytes": 24691,
                },
            ]
        if "FROM request_facts" in sql:
            return [
                {
                    "pop": "SJC",
                    "requests": 1000,
                    "errors": 5,
                    "p50_rtt_us": 20000.0,
                    "p95_ttfb_ms": 85.0,
                    "cache_hits": 250,
                    "cache_cacheable": 1000,
                    "bandwidth_bytes": 123456,
                }
            ]
        return []

    client = _RecordingClient(responder)
    svc = HighScaleService(service_id="svc-pop-parity", client=client, cursor_secret=b"secret", request_watermark=None)
    resp = get_pop_health(svc, start, end)
    ((combined_sql, _),) = [
        (s, p)
        for s, p in client.matching("UNION ALL")
        if "/* hs_network:window_rows */" not in s and "/* network:v2_coverage */" not in s
    ]
    assert "toMinute" not in combined_sql
    _, cacheable_pred = ch_ratio_predicates("hit_ratio", "custom_fields['cache']")
    assert f"toUInt64(countIf({cacheable_pred})) AS cache_cacheable" in combined_sql
    assert resp.data[0].requests == 1000
    assert resp.data[0].errors == 5
    assert resp.data[0].p95_ttfb_ms == 85.0

    client.calls.clear()
    _clear_network_caches()
    resp_filtered = get_pop_health(svc, start, end, filters={"country": {"mode": "include", "values": ["US"]}})
    ((fact_sql, _),) = client.matching("FROM request_facts")
    assert "toMinute" not in fact_sql
    assert ">= 500" in fact_sql and ">= 400" not in fact_sql
    assert "quantileTDigest(0.5)" in fact_sql and "quantileTDigest(0.95)" in fact_sql
    assert resp_filtered.data[0].p95_ttfb_ms == 85.0


@pytest.mark.no_postgres
def test_get_transport_metrics_retrans_pct_and_no_minute_stride(monkeypatch: pytest.MonkeyPatch) -> None:
    from backend.high_scale.network import get_transport_metrics

    _clear_network_caches()
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    start_s, end_s = "2026-09-14T12:00:00Z", "2026-09-14T18:00:00Z"

    def responder(sql: str, params: dict[str, Any]):
        return [
            {
                "total_reqs": 1000,
                "total_bytes": 50000,
                "rtt_quants": [20000.0, 40000.0, 50000.0, 80000.0],
                "avg_retrans": 0.4,
                "avg_ploss_pct": 5.0,
                "avg_del_rate_mbps": 12.0,
                "proto_map": {"HTTP/2": 1000},
            }
        ]

    client = _RecordingClient(responder)
    svc = HighScaleService(service_id="svc-tr-parity", client=client, cursor_secret=b"secret", request_watermark=None)
    resp = get_transport_metrics(svc, start_s, end_s)
    ((tr_sql, _),) = client.matching("FROM request_facts")
    assert "toMinute" not in tr_sql
    assert "countIf(custom_fields['transport'] = 'tcp') AS tcp_n" in tr_sql
    assert "nullIf(sum(tcp_n), 0)" in tr_sql
    assert resp.retrans_rate_pct == 0.4


@pytest.mark.no_postgres
def test_network_quality_mean_rtt_country_labels_and_hash_scatter(monkeypatch: pytest.MonkeyPatch) -> None:
    from backend.high_scale.network import network_quality
    from backend.models.analytics import NetworkQualityRequest

    _clear_network_caches()
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    start_s, end_s = "2026-09-14T12:00:00Z", "2026-09-14T18:00:00Z"

    def responder(sql: str, params: dict[str, Any]):
        if "FROM network_minute_dimensions" in sql:
            return [
                {"dimension": "country", "label": "US", "rtt_ms": 33.4, "reqs": 500},
                {"dimension": "asn", "label": "-1", "rtt_ms": 20.1, "reqs": 2000},
                {"dimension": "asn", "label": "0", "rtt_ms": 17.1, "reqs": 1000},
                {"dimension": "asn", "label": "7922", "rtt_ms": 22.1, "reqs": 500},
                {"dimension": "pop", "label": "SJC", "rtt_ms": 18.2, "reqs": 500},
            ]
        if "custom_fields['region']" in sql:
            return [{"label": "California", "rtt_ms": 19.5, "reqs": 500}]
        if "cache_state" in sql:
            return [{"rtt_ms": 20.0, "ttfb_ms": 40.0, "cache_state": "HIT"}] * 200
        return []

    client = _RecordingClient(responder)
    svc = HighScaleService(service_id="svc-nq-parity", client=client, cursor_secret=b"secret", request_watermark=None)
    shared: Future[list[int] | None] = Future()
    resp = network_quality(svc, NetworkQualityRequest(), start_s, end_s, top_asn_sink=shared)

    ((rollup_sql, _),) = [
        (s, p) for s, p in client.matching("FROM network_minute_dimensions") if "/* network:v2_coverage */" not in s
    ]
    assert "dimension != 'asn' OR toInt32OrNull(value) > 0" in rollup_sql
    assert [row.value for row in resp.by_asn] == ["7922"]
    assert shared.result(timeout=1) == [7922]
    assert "tcp_rtt_sum" in rollup_sql
    ((reg_sql, _),) = client.matching("custom_fields['region']")
    assert "toMinute" not in reg_sql
    assert "avg(" in reg_sql and "median(" not in reg_sql
    assert rollup_sql != reg_sql
    assert "request_facts" not in rollup_sql
    sc_sql = client.matching("cache_state")[0][0]
    assert "line_ordinal" not in sc_sql and "toUnixTimestamp64Milli" not in sc_sql
    assert "UNION ALL" not in sc_sql
    assert "multiIf(" in sc_sql and "LIMIT 125 BY _sl" in sc_sql and "event_timestamp >= toDateTime(" in sc_sql
    assert resp.by_country[0].label == "United States" and resp.by_country[0].value == "US"
    assert len([s for s, _ in client.calls if "/* hs_network:window_rows_plan */" not in s]) == 5


@pytest.mark.no_postgres
def test_network_page_query_consolidation_counts(monkeypatch: pytest.MonkeyPatch) -> None:
    from backend.high_scale.network import get_pop_health

    _clear_network_caches()
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    start_s, end_s = "2026-09-14T00:00:00Z", "2026-09-15T00:00:00Z"
    b0 = int(datetime(2026, 9, 14, 0, 0, tzinfo=UTC).timestamp())

    def health_responder(sql: str, params: dict[str, Any]):
        if "FROM request_aggregates" in sql:
            return [{"asn": 7922, "cnt": 1000}]
        if "AS throughput_bps" in sql:
            return [
                {
                    "asn": 7922,
                    "bucket_ts": b0,
                    "reqs": 1000,
                    "throughput_bps": 1_500_000.0,
                    "rtt_med_us": 40_000.0,
                    "rtt_p10_us": 20_000.0,
                    "rtt_p95_us": 90_000.0,
                    "rtt_p99_us": 120_000.0,
                    "rtt_baseline_us": 20_000.0,
                    "rtt_congestion_us": 20_000.0,
                    "avg_ploss": 0.01,
                    "rtt_jitter_us": 1_000.0,
                    "error_pct": 1.0,
                    "speed_map": {"broadband": 800, "cable": 200},
                }
            ]
        if "AS lat" in sql:
            return []
        return []

    health_client = _RecordingClient(health_responder)
    svc = HighScaleService(
        service_id="svc-nq-count", client=health_client, cursor_secret=b"secret", request_watermark=None
    )
    resp = network_health(
        svc, NetworkHealthRequest(start_time=start_s, end_time=end_s, bucket_seconds=3600, top_n=30), start_s, end_s
    )
    assert (
        len(
            [
                s
                for s, _ in health_client.calls
                if "/* hs_network:window_rows_plan */" not in s and "/* hs_network:top_asns_plan */" not in s
            ]
        )
        == 8
    )
    lat_calls = [sql for sql, _ in health_client.matching("AS lat")]
    assert len(lat_calls) == 3
    assert "line_ordinal % 10 = 0" in lat_calls[1]
    assert resp.leaderboard[0].p95_rtt_us == 90000.0
    assert resp.leaderboard[0].p99_rtt_us == 120000.0
    assert resp.leaderboard[0].c_speed_mix == {"broadband": 0.8, "cable": 0.2}

    def pop_responder(sql: str, params: dict[str, Any]):
        if "UNION ALL" in sql:
            return [
                {
                    "kind": "rollup",
                    "pop": "SJC",
                    "req_count": 5000,
                    "errors": 0,
                    "p50_rtt_us": 21_000.0,
                    "p95_ttfb_ms": 0.0,
                    "cache_hits": 0,
                    "cache_cacheable": 0,
                    "bandwidth_bytes": 0,
                },
                {
                    "kind": "fact",
                    "pop": "SJC",
                    "req_count": 500,
                    "errors": 10,
                    "p50_rtt_us": 25_000.0,
                    "p95_ttfb_ms": 80.0,
                    "cache_hits": 250,
                    "cache_cacheable": 500,
                    "bandwidth_bytes": 10000,
                },
            ]
        return []

    pop_client = _RecordingClient(pop_responder)
    pop_svc = HighScaleService(
        service_id="svc-pop-7d", client=pop_client, cursor_secret=b"secret", request_watermark=None
    )
    pop_resp = get_pop_health(pop_svc, datetime(2026, 9, 8, 0, 0, tzinfo=UTC), datetime(2026, 9, 15, 0, 0, tzinfo=UTC))
    pop_data_calls = [s for s, _ in pop_client.calls if "/* network:v2_coverage */" not in s]
    assert len(pop_data_calls) == 1
    pop_sql = pop_data_calls[0]
    assert "toUInt64(round(sum(if(semantic_version >= 3, w_requests, toFloat64(requests))))) AS req_count" in pop_sql
    assert "sum(requests)) AS requests" not in pop_sql
    assert pop_resp.data[0].requests == 5000
    assert pop_resp.data[0].errors == 100
    assert pop_resp.data[0].p50_rtt_us == 25000.0
    assert pop_resp.data[0].p95_ttfb_ms == 80.0


@pytest.mark.no_postgres
def test_network_quality_avoids_star_subquery_and_scatter_full_sort(monkeypatch: pytest.MonkeyPatch) -> None:
    from backend.high_scale.network import get_transport_metrics, network_quality
    from backend.models.analytics import NetworkQualityRequest

    _clear_network_caches()
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    start_s, end_s = "2026-09-14T12:00:00Z", "2026-09-14T18:00:00Z"

    def responder(sql: str, params: dict[str, Any]):
        if "FROM network_minute_dimensions" in sql:
            return [{"dimension": "country", "label": "US", "rtt_ms": 30.0, "reqs": 100}]
        if "cache_state" in sql:
            return [{"rtt_ms": 20.0, "ttfb_ms": 40.0, "cache_state": "HIT"}] * 5
        return []

    client = _RecordingClient(responder)
    svc = HighScaleService(service_id="svc-nq-ch", client=client, cursor_secret=b"secret", request_watermark=None)
    network_quality(svc, NetworkQualityRequest(), start_s, end_s)

    ((bars_sql, _),) = [
        (s, p) for s, p in client.matching("FROM network_minute_dimensions") if "/* network:v2_coverage */" not in s
    ]
    assert "SELECT * FROM (" not in bars_sql
    assert "SELECT dimension, label, rtt_ms, reqs, pop_reqs, pop_errors, p50_rtt_us, p95_ttfb_ms FROM (" in bars_sql

    scatter_calls = [sql for sql, _ in client.matching("cache_state")]
    assert len(scatter_calls) == 2
    assert "ORDER BY cityHash64(event_id)" not in scatter_calls[1]
    assert "PREWHERE" in scatter_calls[1]

    tr_client = _RecordingClient(
        lambda sql, params: [
            {
                "total_reqs": 10,
                "total_bytes": 1000,
                "rtt_quants": [10000.0, 20000.0, 30000.0, 40000.0],
                "avg_retrans": 0.0,
                "avg_ploss_pct": 0.0,
                "avg_del_rate_mbps": 10.0,
                "proto_map": {"HTTP/2": 10},
            }
        ]
    )
    tr_svc = HighScaleService(service_id="svc-tr-ch", client=tr_client, cursor_secret=b"secret", request_watermark=None)
    get_transport_metrics(tr_svc, start_s, end_s)
    ((tr_sql, _),) = tr_client.matching("rtt_quants")
    assert "quantilesTDigestState(0.50, 0.90, 0.95, 0.99)(_rtt) AS rtt_st" in tr_sql
    assert "quantilesTDigestMerge(0.50, 0.90, 0.95, 0.99)(rtt_st) AS rtt_quants" in tr_sql


@pytest.mark.no_postgres
def test_network_health_map_only_uses_fast_prewhere_path(monkeypatch: pytest.MonkeyPatch) -> None:
    _clear_network_caches()
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    start_s, end_s = "2026-09-14T12:00:00Z", "2026-09-14T18:00:00Z"
    b0 = int(datetime(2026, 9, 14, 12, 0, tzinfo=UTC).timestamp())

    def responder(sql: str, params: dict[str, Any]):
        if "AS lat" in sql:
            return [
                {
                    "country": "US",
                    "city": "austin",
                    "region": "Texas",
                    "metro": "635",
                    "bucket_ts": b0,
                    "lat": "30.26",
                    "lon": "-97.74",
                    "rtt_quants": [20_000.0, 40_000.0],
                    "avg_ploss": 0.0,
                    "error_pct": 0.0,
                    "reqs": 100,
                }
            ]
        return []

    client = _RecordingClient(responder)
    svc = HighScaleService(service_id="svc-map-only", client=client, cursor_secret=b"secret", request_watermark=None)
    req = NetworkHealthRequest(
        start_time=start_s,
        end_time=end_s,
        bucket_seconds=3600,
        sections=["buckets", "cities", "map_buckets"],
    )
    resp = network_health(svc, req, start_s, end_s)
    assert len([s for s, _ in client.calls if "/* hs_network:window_rows_plan */" not in s]) == 3
    ((map_sql, _),) = client.matching("AS lat")
    assert "PREWHERE" in map_sql
    assert "quantilesTDigest(0.1, 0.5)(_rtt) AS rtt_quants" in map_sql
    assert resp.map_buckets[0].cities[0].reqs == 500


@pytest.mark.no_postgres
def test_network_quality_region_retries_unsampled_when_sampled_window_misses_traffic(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import backend.high_scale.network as network_mod
    from backend.high_scale.network import network_quality
    from backend.models.analytics import NetworkQualityRequest

    _clear_network_caches()
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    monkeypatch.setattr(network_mod, "_hs_window_small_enough_for_exact", lambda *a, **kw: False)
    start_s, end_s = "2026-08-15T00:00:00Z", "2026-09-14T00:00:00Z"
    burst_ts = int(datetime(2026, 8, 20, 12, 0, tzinfo=UTC).timestamp())

    def responder_active_hits(sql: str, params: dict[str, Any]):
        if "FROM network_minute_dimensions" in sql:
            return [
                {"dimension": "country", "label": "US", "rtt_ms": 20.0, "reqs": 1000},
                {"dimension": "asn", "label": "15169", "rtt_ms": 20.0, "reqs": 1000},
                {"dimension": "pop", "label": "IAD", "rtt_ms": 20.0, "reqs": 1000},
            ]
        if "/* hs_network:active_minutes */" in sql:
            return [{"active_mins": 1, "min_ts": burst_ts, "max_ts": burst_ts, "mins": [burst_ts]}]
        if "'region' AS dimension" in sql and f"toDateTime({burst_ts}, 'UTC')" in sql:
            return [{"dimension": "region", "label": "CA", "rtt_ms": 15.0, "reqs": 420}]
        if "cache_state" in sql:
            return [{"rtt_ms": 20.0, "ttfb_ms": 40.0, "cache_state": "HIT"}] * 50
        return []

    client_ord = _RecordingClient(responder_active_hits)
    svc_ord = HighScaleService(
        service_id="svc-region-active", client=client_ord, cursor_secret=b"secret", request_watermark=None
    )
    resp_ord = network_quality(svc_ord, NetworkQualityRequest(), start_s, end_s)

    assert (
        len(
            [
                s
                for s, _ in client_ord.matching("FROM network_minute_dimensions")
                if "/* network:v2_coverage */" not in s
            ]
        )
        == 1
    )
    ord_queries = [sql for sql, _ in client_ord.matching("'region' AS dimension")]
    assert len(ord_queries) == 2
    ord_followups = ord_queries[1:]
    assert len(ord_followups) == 1
    assert f"toDateTime({burst_ts}, 'UTC')" in ord_followups[0]
    assert f"toDateTime({burst_ts + 60}, 'UTC')" in ord_followups[0]
    assert "line_ordinal" not in ord_followups[0]
    assert "toUInt64(count() * 1) AS reqs" in ord_followups[0]
    assert [(r.value, r.reqs) for r in resp_ord.by_region] == [("CA", 420)]

    _clear_network_caches()

    def responder_missing_both(sql: str, params: dict[str, Any]):
        if "FROM network_minute_dimensions" in sql:
            return [
                {"dimension": "country", "label": "US", "rtt_ms": 20.0, "reqs": 1000},
                {"dimension": "asn", "label": "15169", "rtt_ms": 20.0, "reqs": 1000},
                {"dimension": "pop", "label": "IAD", "rtt_ms": 20.0, "reqs": 1000},
            ]
        if "/* hs_network:active_minutes */" in sql:
            return [{"active_mins": 1, "min_ts": burst_ts, "max_ts": burst_ts, "mins": [burst_ts]}]
        if "'region' AS dimension" in sql and "event_timestamp >= toDateTime(" not in sql:
            return [{"dimension": "region", "label": "NV", "rtt_ms": 18.0, "reqs": 95}]
        if "cache_state" in sql:
            return [{"rtt_ms": 20.0, "ttfb_ms": 40.0, "cache_state": "HIT"}] * 50
        return []

    client_exact = _RecordingClient(responder_missing_both)
    svc_exact = HighScaleService(
        service_id="svc-region-exact", client=client_exact, cursor_secret=b"secret", request_watermark=None
    )
    resp_exact = network_quality(svc_exact, NetworkQualityRequest(), start_s, end_s)

    exact_queries = [sql for sql, _ in client_exact.matching("'region' AS dimension")]
    assert len(exact_queries) == 2
    assert f"toDateTime({burst_ts}, 'UTC')" in exact_queries[1]
    assert "line_ordinal %" not in exact_queries[1]
    assert resp_exact.by_region == []

    _clear_network_caches()

    def responder_with_region(sql: str, params: dict[str, Any]):
        if "FROM network_minute_dimensions" in sql:
            return [{"dimension": "country", "label": "US", "rtt_ms": 20.0, "reqs": 1000}]
        if "'region' AS dimension" in sql:
            return [{"dimension": "region", "label": "TX", "rtt_ms": 12.0, "reqs": 300}]
        if "cache_state" in sql:
            return [{"rtt_ms": 20.0, "ttfb_ms": 40.0, "cache_state": "HIT"}] * 50
        return []

    client_present = _RecordingClient(responder_with_region)
    svc_present = HighScaleService(
        service_id="svc-region-present", client=client_present, cursor_secret=b"secret", request_watermark=None
    )
    resp_present = network_quality(svc_present, NetworkQualityRequest(), start_s, end_s)
    region_present_queries = [sql for sql, _ in client_present.matching("'region' AS dimension")]
    assert len(region_present_queries) == 1
    assert [(r.value, r.reqs) for r in resp_present.by_region] == [("TX", 300)]


@pytest.mark.no_postgres
def test_shielding_analysis_pushes_prid_filter_only_when_exact_and_bounded(monkeypatch: pytest.MonkeyPatch) -> None:
    from backend.high_scale.network import _shielding_analysis

    _clear_network_caches()
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    start = datetime(2026, 9, 14, 0, 0, tzinfo=UTC)
    end = datetime(2026, 9, 15, 0, 0, tzinfo=UTC)

    def _run(probe_row: dict[str, Any], service_id: str) -> tuple[str, dict[str, Any]]:
        _clear_network_caches()

        def responder(sql: str, params: dict[str, Any]):
            if "SELECT count() AS n" in sql:
                return [probe_row]
            return [
                {"edge_pop": "SJC", "shield_pop": "IAD", "requests": 1, "p50_ms": 2.0, "p95_ms": 3.0, "p99_ms": 4.0}
            ]

        client = _RecordingClient(responder)
        svc = HighScaleService(service_id=service_id, client=client, cursor_secret=b"secret", request_watermark=None)
        resp = _shielding_analysis(svc, start, end, None)
        assert resp.has_data is True
        ((join_sql, join_params),) = client.matching("INNER JOIN")
        return join_sql, join_params

    # Small exact shield set pushes typed scalar IN parameters into edge_sub.
    join_sql, join_params = _run({"n": 1, "prids": ["req-1"]}, "svc-shield-small")
    assert "custom_fields['rid'] IN ({shield_prid_0:String})" in join_sql
    assert join_params["shield_prid_0"] == "req-1"

    # Truncated probe count (n == probe_limit) must not filter edge_sub by a partial prid set.
    trunc_sql, trunc_params = _run({"n": 10_001, "prids": ["req-1"]}, "svc-shield-trunc")
    assert "shield_prid_0" not in trunc_sql
    assert "shield_prid_0" not in trunc_params
    assert "custom_fields['rid'] != ''" in trunc_sql

    # >500 distinct prids must not push an oversized IN list.
    wide_sql, wide_params = _run({"n": 501, "prids": [f"r-{i}" for i in range(501)]}, "svc-shield-wide")
    assert "shield_prid_0" not in wide_sql
    assert "shield_prid_0" not in wide_params
    assert "custom_fields['rid'] != ''" in wide_sql


@pytest.mark.no_postgres
def test_shielding_analysis_defers_edge_hop_parsing_and_preserves_fence_rewrite(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from backend.core.clickhouse.client import PendingBatchSnapshot
    from backend.high_scale.network import _shielding_analysis
    from tests.high_scale._ch_test_helpers import FakeRealCHClient

    _clear_network_caches()
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    start = datetime(2026, 9, 14, 0, 0, tzinfo=UTC)
    end = datetime(2026, 9, 15, 0, 0, tzinfo=UTC)
    pending_id = "11111111-1111-1111-1111-111111111111"
    snapshot = PendingBatchSnapshot(taken_at=end, by_domain={"request": (pending_id,)})

    def _responder(sql: str, _params: dict[str, Any]) -> list[dict[str, Any]]:
        if "SELECT count() AS n" in sql:
            return [{"n": 600, "prids": [f"r-{i}" for i in range(501)]}]
        return [{"edge_pop": "SJC", "shield_pop": "IAD", "requests": 600, "p50_ms": 2.0, "p95_ms": 3.0, "p99_ms": 4.0}]

    client = FakeRealCHClient(_responder, materialized_cf=True, pending=snapshot)
    svc = HighScaleService(
        service_id="svc-shield-defer", client=client, cursor_secret=b"secret", request_watermark=None
    )
    resp = _shielding_analysis(svc, start, end, None)
    assert resp.has_data is True

    join_sql = next(sql for sql, _, _ in client.calls if "INNER JOIN" in sql)
    assert "WITH visible_batches" not in join_sql
    _, inner = join_sql.split("FROM (SELECT e.edge_pop", 1)
    outer_part, rest = inner.split("FROM (", 1)
    edge_part, shield_part = rest.split("INNER JOIN", 1)
    assert "toFloat64OrNull" not in edge_part
    assert "`_cf_ottfb` AS edge_ottfb" in edge_part
    assert "`_cf_ttfb` AS edge_ttfb" in edge_part
    assert "coalesce(toFloat64OrNull(e.edge_ottfb), toFloat64OrNull(e.edge_ttfb) * 1000000.0) - s.hop_us" in outer_part
    assert "toFloat64OrNull(`_cf_ottfb`)" in shield_part
    assert f"batch_id NOT IN (toUUID('{pending_id}'))" in edge_part
    assert f"batch_id NOT IN (toUUID('{pending_id}'))" in shield_part
    assert "PREWHERE updated_at >=" in edge_part
    assert "PREWHERE updated_at >=" in shield_part


@pytest.mark.no_postgres
def test_shielding_analysis_clamps_bounded_exact_shield_time_window(monkeypatch: pytest.MonkeyPatch) -> None:
    from backend.high_scale.network import _shielding_analysis

    _clear_network_caches()
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    start = datetime(2026, 9, 8, 0, 0, tzinfo=UTC)
    end = datetime(2026, 9, 15, 0, 0, tzinfo=UTC)
    burst_lo = int(datetime(2026, 9, 12, 12, 0, tzinfo=UTC).timestamp())
    burst_hi = int(datetime(2026, 9, 12, 14, 0, tzinfo=UTC).timestamp())

    def _make_client(probe_row: dict[str, Any]) -> _RecordingClient:
        def _responder(sql: str, _params: dict[str, Any]) -> list[dict[str, Any]]:
            if "SELECT count() AS n" in sql:
                return [probe_row]
            return [
                {"edge_pop": "SJC", "shield_pop": "IAD", "requests": 1, "p50_ms": 2.0, "p95_ms": 3.0, "p99_ms": 4.0}
            ]

        return _RecordingClient(_responder)

    # Exact 501..10_000 shield set clamps shield_sub tightly and edge_sub with ±60s padding, and stays cached.
    client = _make_client({"n": 750, "prids": [f"r-{i}" for i in range(501)], "min_ts": burst_lo, "max_ts": burst_hi})
    svc = HighScaleService(
        service_id="svc-shield-clamp", client=client, cursor_secret=b"secret", request_watermark=None
    )
    assert _shielding_analysis(svc, start, end, None).has_data is True
    assert _shielding_analysis(svc, start, end, None).has_data is True
    assert len(client.matching("SELECT count() AS n")) == 1
    ((probe_sql, _),) = client.matching("SELECT count() AS n")
    assert "toUnixTimestamp(min(ts)) AS min_ts, toUnixTimestamp(max(ts)) AS max_ts" in probe_sql
    for join_sql, _ in client.matching("INNER JOIN"):
        assert "shield_prid_0" not in join_sql
        assert "cityHash64" not in join_sql
        edge_part, shield_part = join_sql.split("INNER JOIN", 1)
        assert (
            f"event_timestamp >= toDateTime({burst_lo - 60}, 'UTC') "
            f"AND event_timestamp < toDateTime({burst_hi + 61}, 'UTC')"
        ) in edge_part
        assert (
            f"event_timestamp >= toDateTime({burst_lo}, 'UTC') AND event_timestamp < toDateTime({burst_hi + 1}, 'UTC')"
        ) in shield_part

    # Truncated probe (n == probe_limit) on a short exact-join window must not clamp to partial min/max timestamps.
    _clear_network_caches()
    short_start = datetime(2026, 9, 15, 12, 0, tzinfo=UTC)
    short_end = datetime(2026, 9, 15, 12, 10, tzinfo=UTC)
    trunc_client = _make_client(
        {
            "n": 10_001,
            "prids": ["r-0"],
            "min_ts": int(short_start.timestamp()) + 10,
            "max_ts": int(short_start.timestamp()) + 20,
        }
    )
    trunc_svc = HighScaleService(
        service_id="svc-shield-trunc-bounds", client=trunc_client, cursor_secret=b"secret", request_watermark=None
    )
    assert _shielding_analysis(trunc_svc, short_start, short_end, None).has_data is True
    ((trunc_join_sql, _),) = trunc_client.matching("INNER JOIN")
    assert "event_timestamp >= toDateTime(" not in trunc_join_sql

    # Full-span exact bounds emit no redundant range disjunction.
    _clear_network_caches()
    full_client = _make_client(
        {
            "n": 750,
            "prids": [f"r-{i}" for i in range(501)],
            "min_ts": int(start.timestamp()),
            "max_ts": int(end.timestamp()) - 1,
        }
    )
    full_svc = HighScaleService(
        service_id="svc-shield-full-bounds", client=full_client, cursor_secret=b"secret", request_watermark=None
    )
    assert _shielding_analysis(full_svc, start, end, None).has_data is True
    ((full_join_sql, _),) = full_client.matching("INNER JOIN")
    assert "event_timestamp >= toDateTime(" not in full_join_sql

    # Sub-second end preserves the final partial second in shield_hi.
    _clear_network_caches()
    sub_start = datetime(2026, 9, 15, 12, 0, 0, tzinfo=UTC)
    sub_end = datetime(2026, 9, 15, 12, 10, 0, 500_000, tzinfo=UTC)
    last_sec = int(sub_end.timestamp())
    sub_client = _make_client(
        {"n": 750, "prids": [f"r-{i}" for i in range(501)], "min_ts": last_sec, "max_ts": last_sec}
    )
    sub_svc = HighScaleService(
        service_id="svc-shield-subsec", client=sub_client, cursor_secret=b"secret", request_watermark=None
    )
    assert _shielding_analysis(sub_svc, sub_start, sub_end, None).has_data is True
    ((sub_join_sql, _),) = sub_client.matching("INNER JOIN")
    _, sub_shield_part = sub_join_sql.split("INNER JOIN", 1)
    assert (
        f"event_timestamp >= toDateTime({last_sec}, 'UTC') AND event_timestamp < toDateTime({last_sec + 1}, 'UTC')"
    ) in sub_shield_part


@pytest.mark.no_postgres
def test_network_health_heatmap_excludes_c_speed_from_tdigest_group_and_matches_chdb_parity(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    import json
    import threading

    from chdb.session import Session

    _clear_network_caches()
    monkeypatch.delenv("PYTEST_CURRENT_TEST", raising=False)
    start_s, end_s = "2026-09-14T00:00:00Z", "2026-09-14T02:00:00Z"
    db_lock = threading.Lock()

    with Session() as db:
        db.query("SET max_threads=1; SET session_timezone='UTC'; SET date_time_input_format='best_effort'")
        db.query("""
            CREATE TABLE high_scale_batch_publications
                (service_id String, domain String, generation String, batch_id UInt64,
                 publication_state String, manifest_version UInt64)
                ENGINE = ReplacingMergeTree(manifest_version) ORDER BY (service_id, domain, generation, batch_id);
            INSERT INTO high_scale_batch_publications VALUES ('svc-nh-par', 'request', '1', 1, 'visible', 1);
            CREATE TABLE request_facts
                (service_id String, event_timestamp DateTime64(3), batch_id UInt64,
                 publication_state String, line_ordinal UInt64, country String,
                 custom_fields Map(String, String))
                ENGINE = MergeTree ORDER BY (service_id, event_timestamp);
            INSERT INTO request_facts VALUES
                ('svc-nh-par', '2026-09-14 00:10:00', 1, 'visible', 1, 'US',
                 map('asn', '7922', 'c_speed', 'fast', 'tcp_rtt', '20000', 'tcp_rtt_min', '15000', 'tcp_rtt_var', '1000', 'tcp_ploss', '0.01', 'elapsed', '40000', 'resp_bytes', '2000', 'cache', 'HIT', 'status', '200')),
                ('svc-nh-par', '2026-09-14 00:20:00', 1, 'visible', 2, 'US',
                 map('asn', '7922', 'c_speed', 'fast', 'tcp_rtt', '30000', 'tcp_rtt_min', '15000', 'tcp_rtt_var', '2000', 'tcp_ploss', '0.02', 'elapsed', '50000', 'resp_bytes', '4000', 'cache', 'HIT', 'status', '200')),
                ('svc-nh-par', '2026-09-14 00:30:00', 1, 'visible', 3, 'US',
                 map('asn', '7922', 'c_speed', 'slow', 'tcp_rtt', '80000', 'tcp_rtt_min', '20000', 'tcp_rtt_var', '5000', 'tcp_ploss', '0.05', 'elapsed', '90000', 'resp_bytes', '1000', 'cache', 'MISS', 'status', '503')),
                ('svc-nh-par', '2026-09-14 00:40:00', 1, 'visible', 4, 'US',
                 map('asn', '7922', 'c_speed', '', 'tcp_rtt', '40000', 'tcp_rtt_min', '18000', 'tcp_rtt_var', '1500', 'tcp_ploss', '0.0', 'elapsed', '60000', 'resp_bytes', '3000', 'cache', 'HIT', 'status', '200')),
                ('svc-nh-par', '2026-09-14 01:10:00', 1, 'visible', 5, 'US',
                 map('asn', '7922', 'c_speed', 'medium', 'tcp_rtt', '50000', 'tcp_rtt_min', '20000', 'tcp_rtt_var', '2500', 'tcp_ploss', '0.03', 'elapsed', '70000', 'resp_bytes', '2500', 'cache', 'HIT', 'status', '200')),
                ('svc-nh-par', '2026-09-14 00:15:00', 1, 'visible', 6, 'US',
                 map('asn', '13335', 'c_speed', '', 'tcp_rtt', '25000', 'tcp_rtt_min', '10000', 'tcp_rtt_var', '500', 'tcp_ploss', '0.0', 'elapsed', '30000', 'resp_bytes', '1500', 'cache', 'HIT', 'status', '200'))
        """)

        def _responder(sql: str, params: dict[str, Any]) -> list[dict[str, Any]]:
            if "FROM request_aggregates" in sql:
                return [{"asn": 7922, "cnt": 5}, {"asn": 13335, "cnt": 1}]
            if "AS throughput_bps" in sql or "AS lat" in sql:
                bound = {
                    k: v.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3] if isinstance(v, datetime) else str(v)
                    for k, v in params.items()
                }
                with db_lock:
                    return json.loads(str(db.query(sql, "JSON", params=bound)))["data"]
            return []

        client = _RecordingClient(_responder)
        svc = HighScaleService(service_id="svc-nh-par", client=client, cursor_secret=b"secret", request_watermark=None)
        resp = network_health(
            svc, NetworkHealthRequest(start_time=start_s, end_time=end_s, bucket_seconds=3600, top_n=10), start_s, end_s
        )
        ((new_sql, new_params),) = client.matching("AS throughput_bps")
        assert "GROUP BY asn, bucket_ts)" in new_sql
        assert "GROUP BY asn, bucket_ts, c_speed" not in new_sql
        assert "sumMapIf(" in new_sql
        bound = {
            k: v.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3] if isinstance(v, datetime) else str(v)
            for k, v in new_params.items()
        }
        new_rows = json.loads(str(db.query(new_sql, "JSON", params=bound)))["data"]
        legacy_sql = (
            new_sql.replace(
                "sumMapIf(speed_map_st.1, speed_map_st.2, _iw = 0) AS speed_map",
                "sumMapIf(if(c_speed != '', [c_speed], []), if(c_speed != '', [n], []), _iw = 0) AS speed_map",
            )
            .replace(", custom_fields['c_speed'] AS _c_speed", "")
            .replace(", sumMapIf([_c_speed], [toUInt64(1)], _c_speed != '') AS speed_map_st", "")
            .replace("count() AS n, ", "custom_fields['c_speed'] AS c_speed, count() AS n, ")
            .replace("GROUP BY asn, bucket_ts)", "GROUP BY asn, bucket_ts, c_speed)")
        )
        assert "GROUP BY asn, bucket_ts, c_speed)" in legacy_sql
        legacy_rows = json.loads(str(db.query(legacy_sql, "JSON", params=bound)))["data"]

    assert new_rows
    assert len(new_rows) == len(legacy_rows)
    for nr, lr in zip(new_rows, legacy_rows, strict=True):
        assert nr["is_whole"] == lr["is_whole"]
        assert nr["asn"] == lr["asn"]
        assert nr["bucket_ts"] == lr["bucket_ts"]
        assert nr["reqs"] == lr["reqs"]
        assert nr["speed_map"] == lr["speed_map"]
        assert nr["rtt_avg_us"] == pytest.approx(lr["rtt_avg_us"])
        assert nr["avg_ploss"] == pytest.approx(lr["avg_ploss"])
        assert nr["error_pct"] == pytest.approx(lr["error_pct"])
        assert nr["throughput_bps"] == pytest.approx(lr["throughput_bps"])
        assert nr["rtt_quants"] == pytest.approx(lr["rtt_quants"])
        assert nr["rtt_baseline_us"] == pytest.approx(lr["rtt_baseline_us"])
        assert nr["rtt_congestion_us"] == pytest.approx(lr["rtt_congestion_us"])
        assert nr["rtt_jitter_us"] == pytest.approx(lr["rtt_jitter_us"])
    by_asn = {r.asn: r for r in resp.leaderboard}
    assert by_asn[7922].c_speed_mix == {"fast": 0.5, "medium": 0.25, "slow": 0.25}
    assert by_asn[13335].c_speed_mix == {}
