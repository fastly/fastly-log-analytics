from __future__ import annotations

import json
from pathlib import Path

import pytest

from backend.high_scale.query import canonicalize_request_star_rows

ROOT = Path(__file__).resolve().parents[2]
pytestmark = pytest.mark.no_postgres


def test_star_projection_preserves_exact_integral_decimals_and_rejects_invalid_scalars() -> None:
    fields = [
        {"name": "counter", "sql_type": "BIGINT", "value_type": "numeric"},
        {"name": "flagged", "sql_type": "BOOLEAN", "value_type": "boolean"},
    ]
    rows = canonicalize_request_star_rows(
        [
            {"custom_fields": {"counter": "9007199254740993.0", "flagged": "true"}},
            {"custom_fields": {"counter": "-12.00", "flagged": "0"}},
            {"custom_fields": {"counter": "9007199254740993.1", "flagged": "2"}},
            {"custom_fields": {"counter": 2.5, "flagged": ""}},
        ],
        extra_custom_fields=fields,
    )
    assert [row["counter"] for row in rows] == [9007199254740993, -12, None, None]
    assert [row["flagged"] for row in rows] == [True, False, None, None]


def test_shared_request_log_schema_contract_and_high_scale_star_rows() -> None:
    contract = json.loads((ROOT / "catalog_data" / "request_log_schema.json").read_text())
    shared = contract["shared"]
    names = [column["name"] for column in shared]

    assert names[:6] == ["timestamp", "service_id", "rid", "trace_id", "span_id", "sample_prob"]
    assert next(column for column in shared if column["name"] == "ip")["aliases"] == ["client_ip"]
    assert next(column for column in shared if column["name"] == "custom_fields")["type"] == "MAP(VARCHAR,VARCHAR)"
    assert all(column["edition"] == "high_scale" for column in contract["extensions"]["high_scale"])

    rows = canonicalize_request_star_rows(
        [
            {
                "event_timestamp": "2026-12-01T00:00:00Z",
                "service_id": "svc-1",
                "client_ip": "192.0.2.1",
                "url": "/",
                "custom_fields": {
                    "rid": "req-1",
                    "trace_id": "trace-1",
                    "span_id": "span-1",
                    "sample_prob": "0.25",
                    "status": "503",
                    "cache": "MISS",
                    "tcp_rtt": "2500",
                    "tls_cipher": "TLS_AES_128_GCM_SHA256",
                },
                "event_id": "00000000-0000-0000-0000-000000000001",
            }
        ]
    )
    assert list(rows[0])[: len(names)] == names
    assert rows[0]["timestamp"] == "2026-12-01T00:00:00Z"
    assert rows[0]["ip"] == "192.0.2.1"
    assert rows[0]["sample_prob"] == 0.25
    assert rows[0]["status"] == 503
    assert rows[0]["tcp_rtt"] == 2500
    assert rows[0]["tls_cipher"] == "TLS_AES_128_GCM_SHA256"
    assert rows[0]["custom_fields"]["rid"] == "req-1"
    assert rows[0]["event_id"] == "00000000-0000-0000-0000-000000000001"


def test_request_log_schema_is_complete_ordered_and_explicitly_extended() -> None:
    contract = json.loads((ROOT / "catalog_data" / "request_log_schema.json").read_text())
    shared = contract["shared"]
    names = [column["name"] for column in shared]

    assert len(names) == len(set(names))
    assert names[:8] == [
        "timestamp",
        "service_id",
        "rid",
        "trace_id",
        "span_id",
        "sample_prob",
        "ip",
        "url",
    ]
    for required in (
        "client_ip",
        "status",
        "cache",
        "elapsed",
        "resp_bytes",
        "req_bytes",
        "ttfb",
        "ottfb",
        "tcp_rtt",
        "tls_cipher",
        "metric_rating",
        "custom_fields",
    ):
        assert required in names or any(required in column.get("aliases", []) for column in shared)
    assert all({"name", "type", "nullable", "aliases"} <= column.keys() for column in shared)
    assert {column["edition"] for column in contract["extensions"]["cloud"]} == {"cloud"}
    assert {column["edition"] for column in contract["extensions"]["high_scale"]} == {"high_scale"}
