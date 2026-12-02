import sqlite3
from contextlib import contextmanager
from types import SimpleNamespace

import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from backend.core.request_context import build_request_context
from backend.models.common import Casebook
from backend.repositories import casebooks as casebooks_repo
from backend.routers import casebooks as casebooks_router

pytestmark = pytest.mark.no_postgres


def _payload(service_id: str = "test_service_1", **overrides) -> dict:
    base = {
        "service_id": service_id,
        "title": "Outage from 203.0.113.42",
        "summary": "Traffic spike from 2001:db8::1",
        "status": "open",
        "pinned_charts": "[]",
        "bubbleup_diffs": "[]",
        "patterns": "[]",
        "sample_req_ids": "[]",
        "hypotheses": "[]",
        "unknowns": "[]",
        "confidence": "high",
        "coverage": "100% from 198.51.100.7",
        "limitation": "none",
    }
    base.update(overrides)
    return base


def _make_app_client(monkeypatch):
    store: dict[str, Casebook] = {}
    session_state: dict[str, object | None] = {"analyst": None}
    app = FastAPI()
    app.include_router(casebooks_router.router)
    app.dependency_overrides[build_request_context] = lambda: SimpleNamespace(
        service_id="test_service_1",
        analyst_session=session_state["analyst"],
    )
    client = TestClient(app)

    monkeypatch.setattr(
        casebooks_router.repo,
        "list_casebooks",
        lambda sid: sorted(
            [c for c in store.values() if c.service_id == sid],
            key=lambda c: (c.updated_at, c.created_at, c.id),
            reverse=True,
        ),
    )
    monkeypatch.setattr(casebooks_router.repo, "get_casebook", lambda sid, cid: store.get(cid))
    monkeypatch.setattr(casebooks_router.repo, "insert_casebook", lambda cb: store.setdefault(cb.id, cb))

    def _update(sid: str, cid: str, updates: dict, updated_at: float):
        cb = store.get(cid)
        if cb is None or cb.service_id != sid:
            return None
        updated = cb.model_copy(update={**updates, "updated_at": updated_at})
        store[cid] = updated
        return updated

    def _delete(sid: str, cid: str) -> bool:
        cb = store.get(cid)
        if cb is None or cb.service_id != sid:
            return False
        del store[cid]
        return True

    monkeypatch.setattr(casebooks_router.repo, "update_casebook_fields", _update)
    monkeypatch.setattr(casebooks_router.repo, "delete_casebook_row", _delete)
    return client, session_state


def test_casebook_crud_and_role_permissions(monkeypatch):
    client, session_state = _make_app_client(monkeypatch)

    res = client.post(
        "/api/casebooks",
        json=_payload(
            pinned_charts='[{"id":"ev-s","kind":"query","title":"Trace","edge_sid":"sid-raw","cookie_session":"cs-raw","cid":"cid-raw","client_ip":"198.51.100.4"}]'
        ),
    )
    assert res.status_code == 200
    cb_id = res.json()["id"]

    res = client.get("/api/casebooks")
    assert res.status_code == 200
    assert len(res.json()) == 1

    res = client.patch(f"/api/casebooks/{cb_id}", json={"title": "Updated 203.0.113.42"})
    assert res.status_code == 200
    assert res.json()["title"] == "Updated 203.0.113.42"

    # Remote caller (proxied) without analyst session still blocked by require_admin
    assert client.post("/api/casebooks", json=_payload(), headers={"X-Proxied-By-Caddy": "true"}).status_code == 403

    # Unmasked analyst can read unmasked casebooks but cannot mutate (POST/PATCH/DELETE -> 403)
    session_state["analyst"] = SimpleNamespace(role="analyst")
    analyst_list = client.get("/api/casebooks")
    assert analyst_list.status_code == 200
    assert "203.0.113.42" in analyst_list.json()[0]["title"]
    assert "2001:db8::1" in analyst_list.json()[0]["summary"]

    analyst_detail = client.get(f"/api/casebooks/{cb_id}")
    assert analyst_detail.status_code == 200
    assert "198.51.100.7" in analyst_detail.json()["coverage"]
    assert client.post("/api/casebooks", json=_payload()).status_code == 403
    assert client.patch(f"/api/casebooks/{cb_id}", json={"title": "Blocked"}).status_code == 403
    assert client.delete(f"/api/casebooks/{cb_id}").status_code == 403

    # Masked analyst can read masked casebooks (IPv4 & IPv6 redacted) and cannot mutate
    session_state["analyst"] = SimpleNamespace(role="analyst_masked")
    masked_list = client.get("/api/casebooks")
    assert masked_list.status_code == 200
    assert "203.0.113.42" not in masked_list.json()[0]["title"]
    assert "2001:db8::1" not in masked_list.json()[0]["summary"]

    masked_res = client.get(f"/api/casebooks/{cb_id}")
    assert masked_res.status_code == 200
    assert "198.51.100.7" not in masked_res.json()["coverage"]
    assert "2001:db8::1" not in masked_res.json()["summary"]
    assert "sid-raw" not in masked_res.json()["pinned_charts"]
    assert "cs-raw" not in masked_res.json()["pinned_charts"]
    assert "cid-raw" not in masked_res.json()["pinned_charts"]
    assert "198.51.100.4" not in masked_res.json()["pinned_charts"]
    assert "[redacted]" in masked_res.json()["pinned_charts"]
    assert client.post("/api/casebooks", json=_payload()).status_code == 403
    assert client.patch(f"/api/casebooks/{cb_id}", json={"title": "Blocked"}).status_code == 403
    assert client.delete(f"/api/casebooks/{cb_id}").status_code == 403

    session_state["analyst"] = None
    res = client.delete(f"/api/casebooks/{cb_id}")
    assert res.status_code == 200
    assert len(client.get("/api/casebooks").json()) == 0


def test_casebook_invalid_status_and_confidence_rejected(monkeypatch):
    client, _ = _make_app_client(monkeypatch)

    bad_status = client.post("/api/casebooks", json=_payload(status="closed"))
    assert bad_status.status_code == 422

    bad_conf = client.post("/api/casebooks", json=_payload(confidence="certain"))
    assert bad_conf.status_code == 422

    created = client.post("/api/casebooks", json=_payload())
    assert created.status_code == 200
    cb_id = created.json()["id"]

    assert client.patch(f"/api/casebooks/{cb_id}", json={"status": "archived"}).status_code == 422
    assert client.patch(f"/api/casebooks/{cb_id}", json={"confidence": "unknown"}).status_code == 422


def test_repository_list_casebooks_orders_by_updated_at_desc(monkeypatch):
    con = sqlite3.connect(":memory:")
    con.execute(
        """
        CREATE TABLE incident_casebooks (
            id TEXT PRIMARY KEY,
            service_id TEXT NOT NULL,
            title TEXT NOT NULL,
            summary TEXT NOT NULL,
            status TEXT NOT NULL,
            pinned_charts TEXT NOT NULL,
            bubbleup_diffs TEXT NOT NULL,
            patterns TEXT NOT NULL,
            sample_req_ids TEXT NOT NULL,
            hypotheses TEXT NOT NULL,
            unknowns TEXT NOT NULL,
            confidence TEXT NOT NULL,
            coverage TEXT NOT NULL,
            limitation TEXT NOT NULL,
            created_by TEXT NOT NULL,
            created_at REAL NOT NULL,
            updated_at REAL NOT NULL
        )
        """
    )

    @contextmanager
    def _get_con(_service_id: str):
        yield con

    monkeypatch.setattr(casebooks_repo.pg_pool, "get_con", _get_con)

    try:
        base = dict(
            service_id="svc-1",
            summary="s",
            status="open",
            pinned_charts="[]",
            bubbleup_diffs="[]",
            patterns="[]",
            sample_req_ids="[]",
            hypotheses="[]",
            unknowns="[]",
            confidence="medium",
            coverage="c",
            limitation="l",
            created_by="admin",
        )
        casebooks_repo.insert_casebook(Casebook(id="cb-1", title="Oldest", created_at=10.0, updated_at=10.0, **base))
        casebooks_repo.insert_casebook(Casebook(id="cb-2", title="Newest", created_at=20.0, updated_at=30.0, **base))
        casebooks_repo.insert_casebook(Casebook(id="cb-3", title="Middle", created_at=25.0, updated_at=25.0, **base))

        listed = casebooks_repo.list_casebooks("svc-1")
        assert [c.id for c in listed] == ["cb-2", "cb-3", "cb-1"]
    finally:
        con.close()
