from __future__ import annotations

from pathlib import Path

import pytest

pytestmark = pytest.mark.no_postgres


def test_ingest_status_lives_under_its_own_name_and_not_celery():
    import backend.ingest_status as ingest_status

    for name in ("get_ingest_status", "prewarm_ingest_status", "sample_ingest_status_cached", "publisher"):
        assert callable(getattr(ingest_status, name)) or name == "publisher", name
    assert not (Path(__file__).resolve().parents[2] / "backend/celery_app.py").exists()
