from __future__ import annotations

import json
import threading
from collections.abc import Mapping
from datetime import UTC, datetime, timedelta
from types import SimpleNamespace
from typing import Any

from cachetools import LRUCache

from backend.core.catalog import LOG_FIELD_CATALOG
from backend.core.clickhouse.client import ClickHouseClient, PendingBatchSnapshot
from backend.high_scale.capture import ALL_CAPTURED, insight_capture_mask
from backend.high_scale.ingest_controller import HighScaleService
from backend.high_scale.network import _network_json_cache, _network_memo, _network_model_cache

ALL_FIELDS = [*(f["id"] for f in LOG_FIELD_CATALOG), "edge_sid"]


def complete_insight_history() -> dict[str, Any]:
    return {
        "earliest": datetime.now(UTC) - timedelta(days=10),
        "window_total": 1000,
        "hours": [],
        "captured": ALL_CAPTURED,
        "insight_mask": insight_capture_mask(ALL_FIELDS),
        "window_invalid_status": 0,
        "baseline_invalid_status": 0,
    }


class EmbeddedInsightClient:
    _enable_cf_rewrite_in_tests = True

    def __init__(self, db: Any) -> None:
        self.db = db
        self.lock = threading.Lock()

    def execute(
        self, sql: str, params: dict[str, Any], *, settings: Mapping[str, str] | None = None
    ) -> list[dict[str, Any]]:
        from backend.core.clickhouse.params import _date_value

        bound = {k: _date_value(v) if isinstance(v, datetime) else str(v) for k, v in params.items()}
        if settings:
            sql += " SETTINGS " + ", ".join(f"{k}='{v}'" for k, v in settings.items())
        with self.lock:
            return json.loads(str(self.db.query(sql, "JSON", params=bound)))["data"]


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
        self._pub_fence_cache: LRUCache[str, tuple[float, PendingBatchSnapshot | None]] = LRUCache(maxsize=256)
        self._pub_fence_raw_non_visible: LRUCache[
            str, tuple[datetime, dict[tuple[str, str, str], tuple[int, bool]]]
        ] = LRUCache(maxsize=256)
        self._pub_fence_raw_updated_at: LRUCache[str, dict[tuple[str, str, str], datetime | None]] = LRUCache(
            maxsize=256
        )
        self._pub_fence_full_reconcile_at: LRUCache[str, float] = LRUCache(maxsize=256)
        self._pub_fence_probe_overflow: LRUCache[str, float] = LRUCache(maxsize=256)
        self._pub_fence_refresh_due: LRUCache[str, float] = LRUCache(maxsize=256)
        self._pub_fence_retry_after: LRUCache[str, float] = LRUCache(maxsize=256)
        self._pub_fence_failures: LRUCache[str, int] = LRUCache(maxsize=256)
        self._pub_fence_applied_seq: LRUCache[str, int] = LRUCache(maxsize=256)
        self._pub_fence_seq = 0
        self._pub_fence_refreshing: set[str] = set()
        self._pub_fence_inflight: dict[str, threading.Event] = {}
        self._pub_fence_stale_s = 300
        self._stale_batch_lock = threading.Lock()
        self._empty_stale_batches: LRUCache[tuple[str, str, str, int], bool] = LRUCache(maxsize=262_144)
        self._non_empty_stale_batches: LRUCache[tuple[str, str, str], bool] = LRUCache(maxsize=262_144)
        self._stale_probe_retry_after: dict[tuple[str, str], float] = {}
        self._stale_probe_failures: dict[tuple[str, str], int] = {}
        self._batch_id_index_cache: tuple[float, frozenset[str]] | None = None
        self._stale_probe_exec_lock = threading.Lock()
        self._cf_materialized_cache: tuple[float, frozenset[str]] | None = None
        self._cf_materialized_refreshing: bool = False
        self._cf_materialized_flight: threading.Event | None = None
        self._cf_materialized_v2_cache: tuple[float, frozenset[str]] | None = None
        self._cf_materialized_v2_refreshing: bool = False
        self._cf_materialized_v2_flight: threading.Event | None = None
        self._cmcd_materialized_cache: tuple[float, frozenset[str]] | None = None
        self._cmcd_materialized_refreshing: bool = False
        self._cmcd_materialized_flight: threading.Event | None = None
        self._pub_fence_lock = threading.Lock()

    def _request(
        self,
        _op: str,
        *,
        data: Mapping[str, Any] | None = None,
        settings: Mapping[str, str] | None = None,
    ) -> list[dict[str, Any]]:
        payload = data or {}
        params = {k[6:]: v for k, v in payload.items() if k.startswith("param_")}
        return self.execute(str(payload.get("query") or ""), params, settings=settings, rewrite_cf=False)

    def _has_materialized_cf_columns(self) -> bool:
        return self._materialized_cf

    def ready_materialized_cmcd_cols(self) -> frozenset[str]:
        return frozenset()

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
