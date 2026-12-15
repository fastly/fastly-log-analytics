from __future__ import annotations

from collections.abc import Mapping
from datetime import UTC, datetime
from types import SimpleNamespace
from typing import Any

from backend.core.catalog import LOG_FIELD_CATALOG
from backend.core.clickhouse.client import ClickHouseClient, PendingBatchSnapshot
from backend.high_scale.ingest_controller import HighScaleService
from backend.high_scale.network import _network_json_cache, _network_memo, _network_model_cache

ALL_FIELDS = [*(f["id"] for f in LOG_FIELD_CATALOG), "edge_sid"]


class RecordingCHClient:
    """Minimal ClickHouse client double that triggers real-CH paths and records queries."""

    def __init__(self, handler: Any = None) -> None:
        self.calls: list[tuple[str, dict[str, Any], dict[str, str] | None]] = []
        self._handler = handler
        self._http = SimpleNamespace(_transport=SimpleNamespace())

    def execute(
        self,
        sql: str,
        params: dict[str, Any] | None = None,
        *,
        settings: Mapping[str, str] | None = None,
    ) -> list[dict[str, Any]]:
        self.calls.append((sql, dict(params or {}), dict(settings) if settings else None))
        if callable(self._handler):
            return self._handler(sql, params or {})
        return list(self._handler or [])


class FakeRealCHClient(ClickHouseClient):
    """Fake ClickHouseClient that triggers real-CH SQL paths and runs rewrite_publication_fence."""

    _pub_fence_table_replicated = False

    def __init__(
        self, handler: Any = None, *, materialized_cf: bool = False, pending: PendingBatchSnapshot | None = None
    ) -> None:
        self.calls: list[tuple[str, dict[str, Any], dict[str, str] | None]] = []
        self._handler = handler
        self._http = SimpleNamespace(_transport=object())
        self._materialized_cf = materialized_cf
        self._pending = pending

    def _has_materialized_cf_columns(self) -> bool:
        return self._materialized_cf

    def _get_pending_batches(self, _service_id: str) -> PendingBatchSnapshot | None:
        return self._pending

    def execute(
        self,
        sql: str,
        params: dict[str, Any] | None = None,
        *,
        settings: Mapping[str, str] | None = None,
        rewrite_cf: bool = True,
    ) -> list[dict[str, Any]]:
        rewritten = self.rewrite_publication_fence(sql, params, rewrite_cf=rewrite_cf)
        self.calls.append((rewritten, dict(params or {}), dict(settings) if settings else None))
        if callable(self._handler):
            return self._handler(rewritten, params or {})
        return list(self._handler or [])


def clear_network_caches() -> None:
    _network_memo.cache.clear()
    _network_model_cache.clear()
    _network_json_cache.clear()


def make_ch_test_service(client: Any, service_id: str, cursor_secret: bytes) -> HighScaleService:
    now = datetime.now(UTC)
    return HighScaleService(
        service_id=service_id,
        client=client,
        cursor_secret=cursor_secret,
        request_watermark=lambda: now,
    )
