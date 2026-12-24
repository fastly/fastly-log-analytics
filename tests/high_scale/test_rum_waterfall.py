import json
from datetime import UTC, datetime
from unittest.mock import MagicMock

import pytest

from backend.high_scale.ingest_controller import HighScaleService
from backend.high_scale.rum import hs_rum_waterfall, rum_request_log

pytestmark = pytest.mark.no_postgres


def test_hs_rum_waterfall():
    mock_service = MagicMock(spec=HighScaleService)
    mock_service.service_id = "svc-test"
    mock_service.client = MagicMock()

    with pytest.raises(ValueError):
        hs_rum_waterfall(mock_service)

    mock_service.client.execute.side_effect = None
    mock_service.client.execute.return_value = []
    empty_res = hs_rum_waterfall(mock_service, rid="missing-rid")
    assert empty_res == {"found": False, "waterfall": None}

    req_rows = [
        {
            "timestamp": "2026-12-01T00:00:00Z",
            "rid": "123",
            "trace_id": "4bf92f3577b34da6a3ce929d0e0e4736",
            "edge_sid": "sid-1",
            "method": "GET",
            "url": "/checkout",
            "host": "example.org",
            "status": 200,
            "cache": "MISS",
            "pop": "IAD",
            "elapsed_ms": 120.5,
            "ttfb_ms": 45.2,
            "origin_ttfb_ms": 30.0,
            "origin_ttlb_ms": 60.0,
            "client_ip": "192.0.2.10",
            "cmcd_bl": "1200",
            "cmcd_br": None,
            "cmcd_ot": "v",
            "cmcd_sf": None,
        }
    ]
    vital_rows = [
        {
            "timestamp": "2026-12-01T00:00:01Z",
            "req_id": "123",
            "trace_id": "4bf92f3577b34da6a3ce929d0e0e4736",
            "edge_sid": "sid-1",
            "pathname": "/checkout",
            "metric_name": "LCP",
            "metric_value": 1850.0,
            "metric_rating": "good",
            "ttfb": 45.2,
        }
    ]
    error_rows = [
        {
            "timestamp": "2026-12-01T00:00:02Z",
            "req_id": "123",
            "trace_id": "4bf92f3577b34da6a3ce929d0e0e4736",
            "edge_sid": "sid-1",
            "pathname": "/checkout",
            "error_message": "TypeError: x is null",
            "error_file": "/app.js",
            "error_line": 42,
            "error_col": 7,
        }
    ]

    def _route_wf(sql: str, _params=None):
        if "rum_waterfall_req" in sql:
            return req_rows
        if "rum_waterfall_vitals" in sql:
            return vital_rows
        if "rum_waterfall_errors" in sql:
            return error_rows
        return []

    mock_service.client.execute.side_effect = _route_wf
    res = hs_rum_waterfall(mock_service, rid="123")
    assert res["found"] is True
    wf = res["waterfall"]
    assert wf["rid"] == "123"
    assert wf["trace_id"] == "4bf92f3577b34da6a3ce929d0e0e4736"
    assert any(s["category"] == "origin" for s in wf["spans"])
    assert wf["vitals"]["lcp"]["value"] == 1850.0
    assert len(wf["errors"]) == 1
    assert wf["cmcd"] == {"bl": "1200", "ot": "v"}


def test_request_log_and_waterfall_use_precise_request_time():
    service = MagicMock(spec=HighScaleService)
    service.service_id = "svc-test"
    service.client = MagicMock()
    service.client.execute.return_value = []
    rum_request_log(service, "request-1", "2026-09-11T20:00:00.078Z")
    sql, params = service.client.execute.call_args.args
    assert "custom_fields['ts_ms']" in sql
    assert params["scan_start"].microsecond == 0

    service.client.execute.reset_mock()
    hs_rum_waterfall(service, rid="request-1", timestamp="2026-09-11T20:00:00.078Z")
    sql, params = next(c.args for c in service.client.execute.call_args_list if "rum_waterfall_req" in c.args[0])
    assert "custom_fields['ts_ms']" in sql
    assert params["scan_start"].microsecond == 0


def test_rum_request_queries_enforce_precise_boundaries_and_order(tmp_path):
    chdb = pytest.importorskip("chdb.session")
    db = chdb.Session(str(tmp_path))
    try:
        columns = (
            "_cf_rid _cf_trace_id _cf_edge_sid _cf_method _cf_host _cf_status _cf_cache _cf_pop "
            "_cf_elapsed _cf_ttfb _cf_resp_bytes _cf_city _cf_region _cf_asn _cf_ua _cf_proto _cf_tls"
        )
        db.query(
            "CREATE TABLE request_facts (service_id String, publication_state String, batch_id UUID, "
            "event_timestamp DateTime64(3, 'UTC'), custom_fields Map(String, String), cmcd Map(String, String), "
            "url String, country String, client_ip String, "
            + ", ".join(f"{name} String" for name in columns.split())
            + ") ENGINE=MergeTree ORDER BY (service_id, event_timestamp)"
        )
        db.query(
            "CREATE TABLE high_scale_batch_publications "
            "(service_id String, domain String, generation String, batch_id UUID, "
            "publication_state String, manifest_version UInt64) "
            "ENGINE=ReplacingMergeTree(manifest_version) ORDER BY (service_id, domain, generation, batch_id)"
        )
        batch = "00000000-0000-0000-0000-000000000001"
        db.query(f"INSERT INTO high_scale_batch_publications VALUES ('svc-test','request','1','{batch}','visible',1)")
        rows = [
            ("2026-09-11T20:05:00.500+00:00", "/after"),
            ("2026-09-11T20:05:00.499+00:00", "/end"),
            ("2026-09-11T19:55:00.900+00:00", "/middle"),
            ("2026-09-11T19:55:00.500+00:00", "/start"),
            ("2026-09-11T19:55:00.499+00:00", "/before"),
        ]
        for value, url in rows:
            dt = datetime.fromisoformat(value)
            millis = int(dt.timestamp() * 1000)
            second = dt.astimezone(UTC).strftime("%Y-%m-%d %H:%M:%S")
            db.query(
                "INSERT INTO request_facts "
                "(service_id, publication_state, batch_id, event_timestamp, custom_fields, url, _cf_rid) VALUES "
                f"('svc-test','visible','{batch}','{second}',map('ts_ms','{millis}'),'{url}','request-1')"
            )

        service = MagicMock(spec=HighScaleService)
        service.service_id = "svc-test"
        service.client = MagicMock()
        service.client.execute.return_value = []
        hs_rum_waterfall(service, rid="request-1", timestamp="2026-09-11T20:00:00.500Z")
        query, params = next(c.args for c in service.client.execute.call_args_list if "rum_waterfall_req" in c.args[0])
        query = query.replace("{service_id:String}", "'svc-test'").replace("{rid:String}", "'request-1'")
        for name in ("scan_start", "start", "end"):
            query = query.replace(
                f"{{{name}:DateTime64(3, 'UTC')}}",
                f"toDateTime64('{params[name].strftime('%Y-%m-%d %H:%M:%S.%f')}', 3, 'UTC')",
            )
        result = [json.loads(line) for line in str(db.query(query, "JSONEachRow")).splitlines()]
        assert [(row["url"], row["timestamp"]) for row in result] == [
            ("/start", "2026-09-11 19:55:00.500"),
            ("/middle", "2026-09-11 19:55:00.900"),
            ("/end", "2026-09-11 20:05:00.499"),
        ]
    finally:
        db.close()
