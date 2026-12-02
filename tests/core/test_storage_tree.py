from __future__ import annotations

from datetime import UTC, datetime
from types import SimpleNamespace
from unittest.mock import MagicMock

import pytest

from backend.core import fos_client

pytestmark = pytest.mark.no_postgres


def test_high_scale_storage_tree_uses_configured_archive_prefix(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    paginator = MagicMock()
    paginator.paginate.return_value = [
        {
            "Contents": [
                {
                    "Key": "custom/archive/2026/12/01/part.parquet",
                    "Size": 128,
                    "LastModified": datetime(2026, 12, 1, tzinfo=UTC),
                }
            ]
        }
    ]
    client = MagicMock()
    client.get_paginator.return_value = paginator
    registry = SimpleNamespace(resolve=lambda service_id: object() if service_id == "svc-a" else None)

    monkeypatch.setenv("HIGH_SCALE_ARCHIVE_PREFIX", "custom/archive")
    monkeypatch.setattr(fos_client, "_get_fos_client", lambda _source: client)
    monkeypatch.setattr(
        "backend.high_scale.ingest_controller.get_high_scale_service_registry",
        lambda: registry,
    )

    result = fos_client.get_storage_tree_node(
        {
            "name": "svc-a",
            "prefix": "legacy-prefix",
            "bucket": "logs",
            "endpoint": "https://objects.example.test",
            "access_key_id": "test-access",
            "secret_access_key": "test-secret",
        },
    )

    paginator.paginate.assert_called_once_with(Bucket="logs", Prefix="custom/archive/")
    assert result["children"] == [
        {
            "name": "2026",
            "type": "directory",
            "size": 128,
            "prefix": "2026",
        }
    ]
