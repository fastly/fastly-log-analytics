from __future__ import annotations

from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from backend.mcp.server import _MCP_RESULT_CACHE, handle_mcp_request, paginate_items_80kib
from backend.models.common.mcp import McpJsonRpcRequest

pytestmark = pytest.mark.no_postgres


def test_mcp_ping() -> None:
    req = McpJsonRpcRequest(jsonrpc="2.0", method="ping", id=1)
    res = handle_mcp_request(req)
    assert res.error is None
    assert res.result == {}


def test_mcp_tools_list() -> None:
    req = McpJsonRpcRequest(jsonrpc="2.0", method="tools/list", id=1)
    res = handle_mcp_request(req)
    assert res.error is None
    assert res.result is not None
    assert "tools" in res.result
    assert len(res.result["tools"]) == 8


def test_mcp_invalid_tool() -> None:
    req = McpJsonRpcRequest(jsonrpc="2.0", method="tools/call", params={"name": "fla_mutate_something"}, id=1)
    res = handle_mcp_request(req)
    assert res.error is not None
    assert res.error.code == -32601


def test_mcp_pagination_80kib() -> None:
    items = [{"id": i, "payload": "x" * 2048} for i in range(60)]
    page1, cursor1 = paginate_items_80kib(items, None)
    assert len(page1) > 0 and len(page1) < 60
    assert cursor1 is not None
    page2, cursor2 = paginate_items_80kib(items, cursor1)
    assert len(page1) + len(page2) == 60
    assert cursor2 is None


def test_mcp_query_sql_rejects_mutations() -> None:
    req = McpJsonRpcRequest(
        jsonrpc="2.0",
        method="tools/call",
        params={"name": "fla_query_sql", "service_id": "svc1", "query": "DROP TABLE request_facts"},
        id=2,
    )
    res = handle_mcp_request(req)
    assert res.error is not None
    assert res.error.code == -32602


def test_mcp_service_scope_enforced() -> None:
    req = McpJsonRpcRequest(
        jsonrpc="2.0",
        method="tools/call",
        params={"name": "fla_insights_list", "service_id": "other-svc"},
        id=3,
    )
    res = handle_mcp_request(req, allowed_services={"allowed-svc"}, is_admin=False)
    assert res.error is not None
    assert res.error.code == -32603


@pytest.mark.parametrize("tool_name", ["fla_health_summary", "fla_log_accounting", "fla_storage_billing"])
def test_mcp_admin_only_tools_reject_non_admin(tool_name: str) -> None:
    req = McpJsonRpcRequest(
        jsonrpc="2.0",
        method="tools/call",
        params={"name": tool_name, "service_id": "svc1"},
        id=4,
    )
    res = handle_mcp_request(
        req,
        allowed_services={"svc1"},
        is_admin=False,
        analyst_session=SimpleNamespace(service_ids=["svc1"], role="analyst", pii_policy=None),
    )
    assert res.error is not None
    assert res.error.code == -32603
    assert res.error.message == "Admin access required"


def test_mcp_result_browse_caches_and_isolates_by_service_and_mask_ips(monkeypatch: pytest.MonkeyPatch) -> None:
    import json

    _MCP_RESULT_CACHE.clear()
    rows = [
        {"id": 1, "client_ip": "198.51.100.10", "edge_sid": "raw-edge-sid", "url": "/a"},
        {"id": 2, "client_ip": "198.51.100.20", "cookie_session": "raw-cookie-sess", "url": "/b"},
    ]
    monkeypatch.setattr(
        "backend.high_scale.ingest_controller.get_high_scale_service_registry",
        lambda: SimpleNamespace(resolve=lambda _sid: SimpleNamespace(service_id="svc1", client=MagicMock())),
    )
    monkeypatch.setattr(
        "backend.high_scale.rum.rum_live_events",
        lambda *_a, **_kw: list(rows),
    )

    call_req = McpJsonRpcRequest(
        jsonrpc="2.0",
        method="tools/call",
        params={"name": "fla_rum_request_pivot", "service_id": "svc1"},
        id=5,
    )
    res = handle_mcp_request(call_req, mask_ips=True, is_admin=True)
    assert res.error is None and res.result is not None
    rid = res.result["metadata"]["result_id"]
    first_page = json.loads(res.result["content"][0]["text"])
    assert first_page[0]["client_ip"] != "198.51.100.10"
    assert first_page[0]["edge_sid"] != "raw-edge-sid"
    assert first_page[1]["cookie_session"] != "raw-cookie-sess"

    # Matching (result_id, service_id, mask_ips) succeeds
    browse_ok = handle_mcp_request(
        McpJsonRpcRequest(
            jsonrpc="2.0",
            method="tools/call",
            params={"name": "fla_result_browse", "service_id": "svc1", "result_id": rid},
            id=6,
        ),
        mask_ips=True,
    )
    assert browse_ok.error is None
    assert len(json.loads(browse_ok.result["content"][0]["text"])) == 2

    # Different mask_ips or service_id does not hit cache
    browse_diff_mask = handle_mcp_request(
        McpJsonRpcRequest(
            jsonrpc="2.0",
            method="tools/call",
            params={"name": "fla_result_browse", "service_id": "svc1", "result_id": rid},
            id=7,
        ),
        mask_ips=False,
    )
    assert browse_diff_mask.result["metadata"]["limitation"] == "result_not_found"


def test_mcp_insights_bubbleup_accounting_billing_wired(monkeypatch: pytest.MonkeyPatch) -> None:
    import json

    fake_client = MagicMock()
    fake_client.execute.return_value = [{"bucket": "2026-12-01T00", "cnt": 42}]
    monkeypatch.setattr(
        "backend.high_scale.ingest_controller.get_high_scale_service_registry",
        lambda: SimpleNamespace(resolve=lambda _sid: SimpleNamespace(service_id="svc1", client=fake_client)),
    )
    monkeypatch.setattr("backend.config.load_config", lambda _sid: {"service_id": "svc1", "log_retention_days": 30})
    monkeypatch.setattr(
        "backend.high_scale.insights.insights_endpoint",
        lambda *_a, **_kw: SimpleNamespace(
            model_dump=lambda: {"insights": [{"id": "error_spikes", "items": [{"label": "/x"}]}], "pending": False}
        ),
    )
    monkeypatch.setattr(
        "backend.high_scale.bubbleup.bubbleup",
        lambda *_a, **_kw: SimpleNamespace(
            dimensions=[
                SimpleNamespace(
                    model_dump=lambda: {"dimension": "status", "divergence": 0.4, "values": [{"value": "500"}]}
                )
            ]
        ),
    )
    ctrl = MagicMock()
    ctrl.request_flush_accounting.return_value = {"2026-12-01T00": (42, 2)}
    ctrl.archive_storage_summary.return_value = {
        "live_bytes": 1000,
        "live_objects": 3,
        "expired_30d_bytes": 0,
        "live_rum_bytes": 0,
    }
    ctrl.storage_billing_summary.return_value = (1.0, 2.0, 3.0, True, ["high-scale:archive_manifests"])
    monkeypatch.setattr("backend.high_scale.postgres_control.PostgresControlPlane", lambda: ctrl)
    monkeypatch.setattr(
        "backend.core.metadata.ingest_log.get_ingested_files_status_summary",
        lambda _sid: {"file_count": 2, "total_rows": 42},
    )
    monkeypatch.setattr("backend.core.metadata.ingest_log.get_quarantine_storage_total", lambda _sid: 128)

    ins = handle_mcp_request(
        McpJsonRpcRequest(
            jsonrpc="2.0", method="tools/call", params={"name": "fla_insights_list", "service_id": "svc1"}, id=10
        )
    )
    assert ins.error is None and json.loads(ins.result["content"][0]["text"])[0]["id"] == "error_spikes"

    bu = handle_mcp_request(
        McpJsonRpcRequest(
            jsonrpc="2.0", method="tools/call", params={"name": "fla_bubbleup_diff", "service_id": "svc1"}, id=11
        )
    )
    assert bu.error is None and json.loads(bu.result["content"][0]["text"])[0]["dimension"] == "status"

    acc = handle_mcp_request(
        McpJsonRpcRequest(
            jsonrpc="2.0", method="tools/call", params={"name": "fla_log_accounting", "service_id": "svc1"}, id=12
        )
    )
    acc_body = json.loads(acc.result["content"][0]["text"])[0]
    assert acc_body["pg_total_rows"] == 42 and acc_body["ch_total_rows"] == 42

    bill = handle_mcp_request(
        McpJsonRpcRequest(
            jsonrpc="2.0", method="tools/call", params={"name": "fla_storage_billing", "service_id": "svc1"}, id=13
        )
    )
    bill_body = json.loads(bill.result["content"][0]["text"])[0]
    assert bill_body["quarantine_bytes"] == 128 and bill_body["retention"]["log_retention_days"] == 30


def test_mcp_router_passes_is_admin_and_analyst_session() -> None:
    from fastapi import FastAPI
    from fastapi.testclient import TestClient

    from backend.routers.mcp import router as mcp_router

    app = FastAPI()
    app.include_router(mcp_router)

    @app.middleware("http")
    async def _inject_analyst(request, call_next):
        request.state.analyst_session = SimpleNamespace(
            session_id="s1", role="analyst_masked", service_ids=["svc1"], pii_policy={"mask_ips": True}
        )
        return await call_next(request)

    c = TestClient(app)
    r = c.post(
        "/api/mcp",
        json={
            "jsonrpc": "2.0",
            "method": "tools/call",
            "params": {"name": "fla_storage_billing", "service_id": "svc1"},
            "id": 99,
        },
    )
    assert r.status_code == 200
    body = r.json()
    assert body["error"]["code"] == -32603
    assert body["error"]["message"] == "Admin access required"


def test_mcp_query_sql_blocks_archive_logs_for_masked_analyst(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(
        "backend.high_scale.ingest_controller.get_high_scale_service_registry",
        lambda: SimpleNamespace(resolve=lambda _sid: SimpleNamespace(service_id="svc1", client=MagicMock())),
    )
    req = McpJsonRpcRequest(
        jsonrpc="2.0",
        method="tools/call",
        params={"name": "fla_query_sql", "service_id": "svc1", "query": "SELECT url FROM archive_logs LIMIT 5"},
        id=100,
    )
    res = handle_mcp_request(
        req,
        mask_ips=True,
        allowed_services={"svc1"},
        is_admin=False,
        analyst_session=SimpleNamespace(service_ids=["svc1"], role="analyst_masked", pii_policy={"mask_ips": True}),
    )
    assert res.error is not None
    assert res.error.code == -32602
    assert "archive" in res.error.message.lower()
