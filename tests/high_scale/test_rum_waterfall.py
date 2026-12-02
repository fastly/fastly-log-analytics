from unittest.mock import MagicMock

import pytest

from backend.high_scale.ingest_controller import HighScaleService
from backend.high_scale.rum import hs_rum_waterfall

pytestmark = pytest.mark.no_postgres


def test_hs_rum_waterfall():
    mock_service = MagicMock(spec=HighScaleService)
    mock_service.service_id = "svc-test"
    mock_service.client = MagicMock()

    with pytest.raises(ValueError):
        hs_rum_waterfall(mock_service)

    mock_service.client.execute.side_effect = [[], [], []]
    empty_res = hs_rum_waterfall(mock_service, rid="missing-rid")
    assert empty_res == {"found": False, "waterfall": None}

    mock_service.client.execute.side_effect = [
        [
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
        ],
        [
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
        ],
        [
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
        ],
    ]
    res = hs_rum_waterfall(mock_service, rid="123")
    assert res["found"] is True
    wf = res["waterfall"]
    assert wf["rid"] == "123"
    assert wf["trace_id"] == "4bf92f3577b34da6a3ce929d0e0e4736"
    assert any(s["category"] == "origin" for s in wf["spans"])
    assert wf["vitals"]["lcp"]["value"] == 1850.0
    assert len(wf["errors"]) == 1
    assert wf["cmcd"] == {"bl": "1200", "ot": "v"}
