from __future__ import annotations

import pytest

pytestmark = pytest.mark.no_postgres


def test_ingest_status_routes_and_channel_replace_the_celery_names():
    from backend.main import app
    from backend.routers.admin import events

    paths = set(app.openapi()["paths"])
    assert {
        "/api/admin/ingest/status",
        "/api/admin/ingest/ledger",
    } <= paths
    assert not {"/api/admin/ingest/ledger/retry", "/api/admin/ingest/ledger/purge"} & paths
    assert not [path for path in paths if "celery" in path]
    assert "ingest-status" in events._ADMIN_EVENT_CHANNELS
    assert "celery-status" not in events._ADMIN_EVENT_CHANNELS
