from __future__ import annotations

from pathlib import Path

import pytest

pytestmark = pytest.mark.no_postgres


def test_ingest_status_lives_under_its_own_name_and_not_celery():
    import backend.ingest_status as ingest_status

    for name in ("get_ingest_status", "prewarm_ingest_status", "sample_ingest_status_cached", "publisher"):
        assert callable(getattr(ingest_status, name)) or name == "publisher", name
    assert not (Path(__file__).resolve().parents[2] / "backend/celery_app.py").exists()


def test_ingest_status_cache_stale_window_and_summary_index():
    import backend.core.metadata.pg_schema as pg_schema
    import backend.ingest_status as ingest_status

    assert ingest_status._LEDGER_SUMMARY_CACHE.stale_ttl_seconds >= 3600.0
    assert not any("ingest_ledger" in stmt for stmt in pg_schema.pg_schema_statements())
