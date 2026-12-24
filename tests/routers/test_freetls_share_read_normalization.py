from __future__ import annotations

import json
from pathlib import Path

import pytest

from backend import config as svcconfig
from backend.core import share_db
from backend.routers.share_admin.tunnel_routes import build_share_status
from backend.utils.tunnel import TunnelState, restore_direct_state


@pytest.mark.no_postgres
@pytest.mark.parametrize(
    ("stored_domain", "expected_domain"),
    [
        ("fla-abc123.global.ssl.fastly.net", "fla-abc123.freetls.fastly.net"),
        ("FLA-ABC123.Global.SSL.Fastly.Net.", "FLA-ABC123.freetls.fastly.net"),
        ("share.acme.example", "share.acme.example"),
        (None, None),
    ],
)
def test_build_share_status_normalizes_remote_frontend_domain(
    monkeypatch, stored_domain: str | None, expected_domain: str | None
):
    rf = {"service_id": "rf-1", "domain_name": stored_domain} if stored_domain is not None else None
    monkeypatch.setattr(
        svcconfig,
        "list_configs",
        lambda: [{"service_id": "svc-1", "name": "Svc 1", "remote_frontend": rf}],
    )
    monkeypatch.setattr(share_db, "get_remote_invites", lambda: [])
    monkeypatch.setattr(share_db, "get_last_login_by_email", lambda: {})
    monkeypatch.setattr(share_db, "get_share_audit_logs", lambda limit=50: [])
    monkeypatch.setattr(share_db, "get_max_concurrent_sessions", lambda: 5)
    monkeypatch.setattr(share_db, "get_sharing_enabled", lambda bypass_cache=False: False)
    monkeypatch.setattr(share_db, "get_sharing_public_endpoint", lambda bypass_cache=False: None)

    status = build_share_status()

    assert status["services"] == [
        {
            "service_id": "svc-1",
            "name": "Svc 1",
            "remote_frontend_deployed": bool(rf),
            "sharing_domain": expected_domain,
            "remote_service_id": "rf-1" if rf else None,
        }
    ]


@pytest.mark.no_postgres
@pytest.mark.parametrize(
    ("stored_domain", "expected_endpoint"),
    [
        ("fla-abc123.global.ssl.fastly.net", "https://fla-abc123.freetls.fastly.net"),
        ("share.acme.example", "https://share.acme.example"),
    ],
)
def test_restore_direct_state_normalizes_remote_frontend_domain(
    monkeypatch, tmp_path: Path, stored_domain: str, expected_endpoint: str
):
    monkeypatch.setattr(svcconfig, "DATA_DIR", tmp_path)
    monkeypatch.setattr(share_db, "get_sharing_enabled", lambda bypass_cache=False: None)
    monkeypatch.setattr(share_db, "get_sharing_public_endpoint", lambda bypass_cache=False: None)
    monkeypatch.setattr(
        svcconfig,
        "list_configs",
        lambda: [{"remote_frontend": {"domain_name": stored_domain}}],
    )

    state = TunnelState()
    assert restore_direct_state(state) is True
    assert state.public_endpoint == expected_endpoint


@pytest.mark.no_postgres
@pytest.mark.parametrize(
    ("db_endpoint", "expected_endpoint"),
    [
        ("https://fla-abc123.global.ssl.fastly.net", "https://fla-abc123.freetls.fastly.net"),
        (
            "https://fla-abc123.global.ssl.fastly.net:443/app?tab=1",
            "https://fla-abc123.freetls.fastly.net:443/app?tab=1",
        ),
        ("https://share.acme.example", "https://share.acme.example"),
        ("https://share.acme.example:8443", "https://share.acme.example:8443"),
    ],
)
def test_restore_direct_state_normalizes_share_db_endpoint(
    monkeypatch, tmp_path: Path, db_endpoint: str, expected_endpoint: str
):
    monkeypatch.setattr(svcconfig, "DATA_DIR", tmp_path)
    monkeypatch.setattr(share_db, "get_sharing_enabled", lambda bypass_cache=False: True)
    monkeypatch.setattr(share_db, "get_sharing_public_endpoint", lambda bypass_cache=False: db_endpoint)

    state = TunnelState()
    assert restore_direct_state(state) is True
    assert state.public_endpoint == expected_endpoint


@pytest.mark.no_postgres
@pytest.mark.parametrize(
    ("file_endpoint", "expected_endpoint"),
    [
        ("https://fla-abc123.global.ssl.fastly.net", "https://fla-abc123.freetls.fastly.net"),
        ("https://share.acme.example", "https://share.acme.example"),
    ],
)
def test_restore_direct_state_normalizes_state_file_endpoint(
    monkeypatch, tmp_path: Path, file_endpoint: str, expected_endpoint: str
):
    monkeypatch.setattr(svcconfig, "DATA_DIR", tmp_path)
    (tmp_path / "tunnel_state.json").write_text(json.dumps({"public_endpoint": file_endpoint, "forward_port": 3000}))
    monkeypatch.setattr(share_db, "get_sharing_enabled", lambda bypass_cache=False: True)
    monkeypatch.setattr(share_db, "get_sharing_public_endpoint", lambda bypass_cache=False: None)

    state = TunnelState()
    assert restore_direct_state(state) is True
    assert state.public_endpoint == expected_endpoint
