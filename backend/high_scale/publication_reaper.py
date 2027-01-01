"""Supersede publication manifests orphaned by a failed attempt whose sources were republished elsewhere.

A failed publish leaves its Postgres manifest ``pending`` and returns the sources to ``discovered``. They are
re-claimed in a different page grouping, so the retry has a new archive manifest and a new batch id, and the old
manifest is never retried. This module proves, per pending publication, that its data went out under the
replacement batches, then marks it ``superseded``. It only changes Postgres bookkeeping: ClickHouse rows and
receipts are never touched, so nothing becomes visible or hidden, and ``ClickHousePublication.publish`` refuses a
superseded manifest so a late retry of the old batch can never double count.

A failed attempt can leave rows in ClickHouse. Its ``request`` rows are matched to visible batches by event id, but
most domains derived from ``request`` hold aggregates with no event id. A derived publication is superseded only after
the ``request`` publication of the same attempt was, and only when every one of its sources is visible in the same
domain under attempts whose row counts agree in Postgres, in ClickHouse and with the source ledger. Otherwise it stays
pending.

Run ``python -m backend.high_scale.publication_reaper --service-id SID`` for a dry run of the whole backlog; add
``--apply`` to write. The worker reaps only orphans younger than ``max_age_seconds`` on its own.

``--abandon-older-than-days N`` also retires pending publications the reaper cannot prove (sources lost, or the
replacement never became visible) once they are older than N days and ClickHouse shows no visible receipt for them.
It marks them ``abandoned``: their rows never became visible and stay invisible, which accepts that data as lost. Only
an operator does this; the worker never abandons.
"""

from __future__ import annotations

import hashlib
import json
import logging
import os
import sys
import threading
import time
import uuid
from argparse import ArgumentParser
from collections import Counter
from collections.abc import Callable, Mapping, Sequence
from collections.abc import Set as AbstractSet
from contextlib import contextmanager
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import Any, TypeGuard

from cachetools import LRUCache, TTLCache

from backend.core.clickhouse.client import batch_delete_global_generation, register_batch_delete_listener
from backend.core.clickhouse.constants import (
    PERFORMANCE_DIMENSIONS_V2_TABLE,
    REQUEST_AGGREGATES_V2_TABLE,
    REQUEST_FACTS_V2_TABLE,
    ROLLUP_HOUR_DIMENSIONS,
    agg_v2_dual_write_enabled,
    effective_request_facts_v1_write_enabled,
    perf_dims_v2_dual_write_enabled,
    request_facts_v2_dual_write_enabled,
    request_facts_v2_read_enabled,
)
from backend.core.clickhouse.workload import BACKGROUND_WORKLOAD, workload_scope
from backend.high_scale._common import is_real_clickhouse_client, visible_publication_fence_sql
from backend.high_scale.archive.clickhouse_batch import (
    _PUBLICATION_COLUMNS,
    _PUBLICATION_TABLE,
    publication_batch_uuid,
)
from backend.high_scale.archive.manifests import build_batch_id_from_manifest_id
from backend.high_scale.hourly_rollup import _execute_with_optional_settings
from backend.utils.date_utils import ensure_utc, parse_iso_utc
from backend.utils.runtime_modes import agg_v1_write_enabled, perf_dims_v1_write_enabled

logger = logging.getLogger("backend.high_scale.publication_reaper")

VisibleReceipts = Callable[[str, frozenset[str]], set[str]]
ZeroRowsChecker = Callable[[str, str, str], bool]
DuplicateOrphanChecker = Callable[[str, str, str, str], bool]
# (domain, generation, ClickHouse batch uuid)
PublicationRef = tuple[str, str, str]
PublicationReceipts = Callable[[str, AbstractSet[PublicationRef]], Mapping[PublicationRef, Mapping[str, Any]]]

_MAX_DUPLICATE_ORPHAN_ROWS = 100_000
_MAX_DUPLICATE_ORPHAN_CHECKS_PER_SWEEP = 5
_DUPLICATE_ORPHAN_NEGATIVE_BACKOFF_S: tuple[float, ...] = (300.0, 900.0, 3600.0, 21600.0)
_DUPLICATE_ORPHAN_BACKOFF_MAXSIZE = 32768
_DUPLICATE_ORPHAN_STATS_TIMEOUT_S = "60"
_VISIBLE_RECEIPT_CACHE_TTL_S = 1800.0
_VISIBLE_RECEIPT_CACHE_MAXSIZE = 32768
_MAX_RETIRED_RECEIPTS_PER_SWEEP = 500
_MIN_RETIRE_PENDING_AGE_S = 60.0
_RETIRE_START_BUCKET_SECONDS = 60.0
_RETIRE_NONEMPTY_BACKOFF_S = 21600.0
_RETIRE_NONEMPTY_BACKOFF_MAXSIZE = 32768
_NIL_EVENT_ID = "00000000-0000-0000-0000-000000000000"


def _retire_start_batch_id(service_id: str, bucket: int) -> str:
    digest = hashlib.sha256(f"{service_id}:{bucket}".encode()).hexdigest()
    return f"{digest[:8]}-0000-0000-0000-000000000000"


_TERMINAL_SOURCE_STATUSES = frozenset({"acknowledged", "source_deleted"})
_DURABLE_DIRECT_SOURCE_STATUSES = frozenset({"appended", "acknowledged", "source_deleted"})
_SETTLED_OR_MISSING_SOURCE_STATUSES = _DURABLE_DIRECT_SOURCE_STATUSES | {"source_missing"}
_LEGACY_DIRECT_MIN_AGE_SECONDS = 600.0
_UNINDEXED_OR_EXPIRED_ABANDON_AGE_SECONDS = 3600.0
_CATCHUP_INTERVAL_SECONDS = 5.0
_PUBLICATION_SOURCE_DOMAINS: dict[str, tuple[str, ...]] = {
    "request": ("request",),
    "request_aggregate": ("request",),
    "cmcd": ("request",),
    "cmcd_aggregate": ("request",),
    "cmcd_summary": ("request",),
    "cmcd_dims": ("request",),
    "cmcd_session_minute": ("request",),
    "session_gap_buckets": ("request",),
    "origin_summary": ("request",),
    "origin_dimensions": ("request",),
    "performance_dimensions": ("request",),
    "performance_summary": ("request",),
    "performance_scatter": ("request",),
    "value_summary": ("request",),
    "assets_dims": ("request",),
    "assets_hotspots": ("request",),
    "security_dimensions": ("request",),
    "network_dimensions": ("request",),
    "rum_vitals": ("rum_vitals", "rum_errors"),
    "rum_vitals_aggregate": ("rum_vitals", "rum_errors"),
    "rum_errors": ("rum_vitals", "rum_errors"),
    "rum_errors_aggregate": ("rum_vitals", "rum_errors"),
}
_PUBLICATION_CLICKHOUSE_TABLES: dict[str, str] = {
    "request": "request_facts",
    "request_aggregate": "request_aggregates",
    "cmcd": "cmcd_projection_facts",
    "cmcd_aggregate": "cmcd_aggregates",
    "cmcd_summary": "cmcd_minute_summary",
    "cmcd_dims": "cmcd_minute_dims",
    "cmcd_session_minute": "cmcd_session_minute",
    "session_gap_buckets": "session_gap_buckets",
    "origin_summary": "origin_minute_summary",
    "origin_dimensions": "origin_minute_dimensions",
    "performance_dimensions": "performance_minute_dimensions",
    "performance_summary": "performance_minute_summary",
    "performance_scatter": "performance_scatter_samples",
    "value_summary": "value_minute_summary",
    "assets_dims": "assets_minute_dims",
    "assets_hotspots": "assets_minute_hotspots",
    "security_dimensions": "security_minute_dimensions",
    "network_dimensions": "network_minute_dimensions",
    "rum_vitals": "rum_vitals_facts",
    "rum_vitals_aggregate": "rum_vitals_aggregates",
    "rum_errors": "rum_error_facts",
    "rum_errors_aggregate": "rum_error_aggregates",
}
_PROMOTABLE_DERIVED_DOMAINS: frozenset[str] = frozenset(_PUBLICATION_CLICKHOUSE_TABLES) - frozenset(
    {"request", "cmcd", "rum_vitals", "rum_errors"}
)


def publication_batch_id(manifest_id: str, manifest_domain: str, domain: str) -> str:
    """The batch id the coordinator gives archive manifest ``manifest_id``'s publication for ``domain``."""
    if domain == manifest_domain:
        return build_batch_id_from_manifest_id(manifest_id)
    return build_batch_id_from_manifest_id(f"{manifest_id}:{domain}")


_VISIBLE_RECEIPTS_CHUNK_SIZE = 1000


def _fetch_visible_receipt_rows(
    client: Any,
    service_id: str,
    batch_uuids: frozenset[str],
    columns: str,
) -> list[dict[str, Any]]:
    ordered = [str(uuid.UUID(value)) for value in sorted(batch_uuids)]
    select_cols = (
        "batch_id, argMax(visible_rows, manifest_version) AS visible_rows"
        if columns == "batch_id, visible_rows"
        else "batch_id"
    )
    rows: list[dict[str, Any]] = []
    for start in range(0, len(ordered), _VISIBLE_RECEIPTS_CHUNK_SIZE):
        literals = ",".join(f"'{bid}'" for bid in ordered[start : start + _VISIBLE_RECEIPTS_CHUNK_SIZE])
        rows.extend(
            client.execute(
                f"SELECT {select_cols} FROM high_scale_batch_publications "
                f"PREWHERE service_id={{service_id:String}} AND batch_id IN ({literals}) "
                "GROUP BY batch_id HAVING argMax(publication_state, manifest_version) = 'visible'",
                {"service_id": service_id},
            )
            or []
        )
    return rows


def clickhouse_visible_receipts(client: Any) -> VisibleReceipts:
    def visible(service_id: str, batch_uuids: frozenset[str]) -> set[str]:
        if not batch_uuids:
            return set()
        rows = _fetch_visible_receipt_rows(client, service_id, batch_uuids, "batch_id")
        return {str(row["batch_id"]) for row in rows}

    def visible_with_rows(service_id: str, batch_uuids: frozenset[str]) -> dict[str, int]:
        if not batch_uuids:
            return {}
        rows = _fetch_visible_receipt_rows(client, service_id, batch_uuids, "batch_id, visible_rows")
        return {str(row["batch_id"]): int(row.get("visible_rows") or 0) for row in rows}

    visible.with_rows = visible_with_rows  # type: ignore[attr-defined]
    return visible


def _publication_tables_for_domain(domain: str) -> tuple[str, ...]:
    table = _PUBLICATION_CLICKHOUSE_TABLES.get(domain)
    if table is None:
        return ()
    if domain == "request" and request_facts_v2_dual_write_enabled():
        return (table, REQUEST_FACTS_V2_TABLE)
    if domain == "request_aggregate" and agg_v2_dual_write_enabled():
        return (table, REQUEST_AGGREGATES_V2_TABLE)
    if domain == "performance_dimensions" and perf_dims_v2_dual_write_enabled():
        return (table, PERFORMANCE_DIMENSIONS_V2_TABLE)
    return (table,)


def _zero_row_check_tables(domain: str) -> tuple[str, ...]:
    # A batch is empty only if every table lacks it, so order cannot change the verdict. Every v2 table has a
    # batch_id index and some v1 tables do not, so v2 first avoids full v1 scans for batches that have rows.
    return _publication_tables_for_domain(domain)[::-1]


_NO_ROWS_UNINDEXED_TIMEOUT_S = "120"
_NO_ROWS_BLOOM_PROBE_THRESHOLD = 4
_NO_ROWS_MAX_CHUNKS_PER_SWEEP = 2
_REQUEST_AGGREGATE_TABLES = frozenset({"request_aggregates", "request_aggregates_v2"})
_NO_ROWS_TIMEOUT_BACKOFF_S = 600.0
_NO_ROWS_TIMEOUT_BACKOFF_MAX_S = 3600.0
_NO_ROWS_SLOW_SCAN_THRESHOLD_S = 0.5
_NO_ROWS_SLOW_BACKOFF_MIN_S = 30.0
_NO_ROWS_SLOW_BACKOFF_MAX_S = 300.0
_NO_ROWS_SLOW_BACKOFF_MULTIPLIER = 10.0
_NO_ROWS_PRESENT_CACHE_TTL_S = 21600.0
_NO_ROWS_PRESENT_CACHE_MAXSIZE = 32768
_DUPLICATE_ORPHAN_WINDOW_PAD = timedelta(seconds=1)


class _PresentBatchCache:
    """Thread-safe 6h TTL cache of non-empty ``(service_id, table, batch_uuid)`` entries with targeted delete eviction."""

    def __init__(self, *, maxsize: int, ttl: float) -> None:
        self._lock = threading.Lock()
        self._entries: TTLCache[tuple[str, str, str], bool] = TTLCache(
            maxsize=maxsize,
            ttl=ttl,
            timer=lambda: time.monotonic(),
        )
        self._active_probes = 0
        self._deleted_during_probe: set[tuple[str, str]] = set()
        self._unregister = register_batch_delete_listener(self.on_batch_deleted)

    def on_batch_deleted(self, table: str, batch_uuid: str) -> None:
        with self._lock:
            if self._active_probes > 0:
                self._deleted_during_probe.add((table, batch_uuid))
            stale = [key for key in self._entries if key[1] == table and key[2] == batch_uuid]
            for key in stale:
                self._entries.pop(key, None)

    @contextmanager
    def probe_scope(self):
        with self._lock:
            self._active_probes += 1
        try:
            yield
        finally:
            with self._lock:
                self._active_probes -= 1
                if self._active_probes == 0:
                    self._deleted_during_probe.clear()

    def is_present(self, service_id: str, table: str, uid: str) -> bool:
        with self._lock:
            return (service_id, table, uid) in self._entries

    def invalidate(self, service_id: str, tables: Sequence[str], uid: str) -> None:
        with self._lock:
            for table in tables:
                self._entries.pop((service_id, table, uid), None)

    def mark_present(self, service_id: str, table: str, uid: str) -> None:
        with self._lock:
            if (table, uid) in self._deleted_during_probe:
                return
            self._entries[(service_id, table, uid)] = True


def _is_timeout_error(exc: BaseException) -> bool:
    reason = getattr(exc, "reason", None)
    return (
        isinstance(exc, TimeoutError)
        or (isinstance(reason, str) and "timeout" in reason.lower())
        or getattr(exc, "status_code", None) == 408
        or getattr(exc, "ch_code", None) == 159
    )


def _is_frozen_v1_table(table: str) -> bool:
    return (
        (table == "request_facts" and not effective_request_facts_v1_write_enabled())
        or (table == "request_aggregates" and not agg_v1_write_enabled())
        or (table == "performance_minute_dimensions" and not perf_dims_v1_write_enabled())
    )


def _parse_utc_timestamp(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        return ensure_utc(value)
    if isinstance(value, str) and value.strip():
        try:
            parsed = parse_iso_utc(value.strip())
            return ensure_utc(parsed) if parsed is not None else None
        except ValueError:
            return None
    return None


_SHARED_PRESENT_STORE_METHODS = (
    "reaper_db_now",
    "reaper_nonempty_lookup",
    "mark_reaper_batches_present",
    "mark_reaper_batch_deleted",
)


def _shared_present_store(control: Any) -> Any | None:
    if control is None:
        return None
    cls = type(control)
    instance_dict = getattr(control, "__dict__", None)
    if all(
        callable(getattr(cls, name, None)) or (isinstance(instance_dict, Mapping) and callable(instance_dict.get(name)))
        for name in _SHARED_PRESENT_STORE_METHODS
    ):
        return control
    return None


def clickhouse_batch_has_no_rows(client: Any, *, shared_present_store: Any | None = None) -> ZeroRowsChecker:
    """Verify ClickHouse has zero rows for ``batch_uuid`` on ``domain``'s target table(s); fail closed otherwise."""
    frozen_empty: LRUCache[tuple[str, str, str], bool] = LRUCache(maxsize=32768)
    known_present = _PresentBatchCache(
        maxsize=_NO_ROWS_PRESENT_CACHE_MAXSIZE,
        ttl=_NO_ROWS_PRESENT_CACHE_TTL_S,
    )
    retry_after: dict[tuple[str, str], float] = {}
    timeout_failures: dict[tuple[str, str], int] = {}
    chunk_cursors: dict[tuple[str, str], str] = {}
    batch_id_indexed: dict[str, bool] | None = None

    def _shared_db_now() -> datetime | None:
        if shared_present_store is None:
            return None
        try:
            return shared_present_store.reaper_db_now()
        except Exception:
            logger.warning(
                "high-scale publication reaper shared present cache clock failed; skipping cache write",
                exc_info=True,
            )
            return None

    def _shared_lookup(table: str, uids: Sequence[str]) -> set[str]:
        if shared_present_store is None or not uids:
            return set()
        try:
            return set(shared_present_store.reaper_nonempty_lookup(table, uids))
        except Exception:
            logger.warning(
                "high-scale publication reaper shared present cache lookup failed; falling back to ClickHouse",
                extra={"table": table, "batches": len(uids)},
                exc_info=True,
            )
            return set()

    def _shared_mark_present(table: str, uids: AbstractSet[str], probe_started_at: datetime | None) -> None:
        if shared_present_store is None or not uids or probe_started_at is None:
            return
        try:
            shared_present_store.mark_reaper_batches_present(
                table,
                sorted(uids),
                probe_started_at,
                ttl_s=_NO_ROWS_PRESENT_CACHE_TTL_S,
            )
        except Exception:
            logger.warning(
                "high-scale publication reaper shared present cache write failed",
                extra={"table": table, "batches": len(uids)},
                exc_info=True,
            )

    def _batches_query(table: str) -> str:
        # Both cache and status are written first and deleted last (ROLLUP_HOUR_DIMENSIONS), matching the v2 PK prefix.
        if table in _REQUEST_AGGREGATE_TABLES:
            return (
                "SELECT toString(batch_id) AS batch_id_str FROM ("
                f"SELECT DISTINCT batch_id FROM `{table}` "
                f"PREWHERE service_id={{service_id:String}} AND dimension IN {ROLLUP_HOUR_DIMENSIONS} "
                "AND batch_id IN {batch_ids:Array(UUID)}"
                ")"
            )
        return (
            "SELECT toString(batch_id) AS batch_id_str FROM ("
            f"SELECT DISTINCT batch_id FROM `{table}` "
            "PREWHERE service_id={service_id:String} AND batch_id IN {batch_ids:Array(UUID)}"
            ")"
        )

    def _has_batch_id_index(table: str) -> bool:
        nonlocal batch_id_indexed
        if not is_real_clickhouse_client(client):
            return True
        if batch_id_indexed is None:
            try:
                idx_rows = client.execute(
                    "SELECT table FROM system.data_skipping_indices "
                    "WHERE database = currentDatabase() AND name = 'idx_batch_id'"
                )
                batch_id_indexed = {
                    str(r["table"]): True for r in idx_rows or [] if isinstance(r, Mapping) and r.get("table")
                }
            except Exception:
                return True
        return batch_id_indexed.get(table, False)

    def _execute_table_query(table: str, sql: str, params: dict[str, Any], *, batch_size: int = 1) -> Any:
        # bloom_filter(0.01) false positives jump sharply past a handful of UUIDs; larger probes need the unindexed timeout budget.
        if is_real_clickhouse_client(client) and (
            not _has_batch_id_index(table) or batch_size > _NO_ROWS_BLOOM_PROBE_THRESHOLD
        ):
            return client.execute(sql, params, settings={"max_execution_time": _NO_ROWS_UNINDEXED_TIMEOUT_S})
        return client.execute(sql, params)

    def _record_timeout(service_id: str, table: str) -> None:
        key = (service_id, table)
        failures = timeout_failures.get(key, 0) + 1
        timeout_failures[key] = failures
        backoff_s = min(_NO_ROWS_TIMEOUT_BACKOFF_MAX_S, _NO_ROWS_TIMEOUT_BACKOFF_S * (2 ** (failures - 1)))
        retry_after[key] = time.monotonic() + backoff_s

    def _record_query_duration(service_id: str, table: str, started: float) -> None:
        finished = time.monotonic()
        elapsed = finished - started
        timeout_failures.pop((service_id, table), None)
        if elapsed >= _NO_ROWS_SLOW_SCAN_THRESHOLD_S:
            backoff_s = min(
                _NO_ROWS_SLOW_BACKOFF_MAX_S,
                max(_NO_ROWS_SLOW_BACKOFF_MIN_S, elapsed * _NO_ROWS_SLOW_BACKOFF_MULTIPLIER),
            )
            retry_after[(service_id, table)] = finished + backoff_s
            logger.info(
                "high-scale publication reaper backing off slow zero-row scan",
                extra={
                    "service_id": service_id,
                    "table": table,
                    "elapsed_s": round(elapsed, 3),
                    "backoff_s": round(backoff_s, 3),
                },
            )
        else:
            retry_after.pop((service_id, table), None)

    def has_no_rows(service_id: str, domain: str, batch_uuid: str) -> bool:
        tables = _zero_row_check_tables(domain)
        if not tables:
            return False
        uid = str(uuid.UUID(batch_uuid))
        if shared_present_store is not None:
            for table in tables:
                if uid in _shared_lookup(table, [uid]):
                    return False
        for table in tables:
            frozen = _is_frozen_v1_table(table)
            cache_key = (service_id, table, uid)
            if shared_present_store is None and known_present.is_present(service_id, table, uid):
                return False
            if frozen and cache_key in frozen_empty:
                continue
            if retry_after.get((service_id, table), 0.0) > time.monotonic():
                return False
            started = time.monotonic()
            probe_started_at = _shared_db_now()
            with known_present.probe_scope():
                try:
                    rows = _execute_table_query(
                        table,
                        f"SELECT count() AS row_count FROM `{table}` "
                        "WHERE service_id={service_id:String} AND batch_id={batch_id:UUID}",
                        {"service_id": service_id, "batch_id": uid},
                    )
                except Exception as exc:
                    if _is_timeout_error(exc):
                        _record_timeout(service_id, table)
                    raise
                _record_query_duration(service_id, table, started)
                if len(rows) != 1 or not isinstance(rows[0].get("row_count"), int):
                    return False
                if int(rows[0]["row_count"]) != 0:
                    if shared_present_store is not None:
                        _shared_mark_present(table, {uid}, probe_started_at)
                    else:
                        known_present.mark_present(service_id, table, uid)
                    return False
            if frozen:
                frozen_empty[cache_key] = True
        return True

    def batches_with_no_rows(
        service_id: str,
        batches_by_domain: Mapping[str, AbstractSet[str]],
        *,
        max_chunks: int | None = None,
        checked_out: set[str] | None = None,
        chunks_used_out: dict[str, int] | None = None,
    ) -> frozenset[str]:
        if max_chunks is not None and max_chunks <= 0:
            raise ValueError("max_chunks must be positive")
        empty_uuids: set[str] = set()
        for domain, raw_uuids in batches_by_domain.items():
            tables = _zero_row_check_tables(domain)
            if not tables or not raw_uuids:
                continue
            ordered = sorted({str(uuid.UUID(u)) for u in raw_uuids})
            cursor_key = (service_id, domain)
            if max_chunks is not None:
                last_uuid = chunk_cursors.get(cursor_key)
                start = (
                    next((idx for idx, uid in enumerate(ordered) if uid > last_uuid), 0) if last_uuid is not None else 0
                )
            else:
                start = 0
            chunks_used = 0
            while start < len(ordered):
                if max_chunks is not None and chunks_used >= max_chunks:
                    break
                chunk = ordered[start : start + _NO_ROWS_BLOOM_PROBE_THRESHOLD]
                end = start + len(chunk)
                if shared_present_store is not None:
                    remaining = set(chunk)
                    for table in tables:
                        if not remaining:
                            break
                        remaining.difference_update(_shared_lookup(table, sorted(remaining)))
                else:
                    remaining = {
                        uid
                        for uid in chunk
                        if not any(known_present.is_present(service_id, table, uid) for table in tables)
                    }
                chunk_ok = True
                queried = False
                for table in tables:
                    if not remaining:
                        break
                    frozen = _is_frozen_v1_table(table)
                    to_query = (
                        {uid for uid in remaining if (service_id, table, uid) not in frozen_empty}
                        if frozen
                        else set(remaining)
                    )
                    if not to_query:
                        continue
                    if retry_after.get((service_id, table), 0.0) > time.monotonic():
                        chunk_ok = False
                        break
                    param_batch_ids = "[" + ",".join(f"'{bid}'" for bid in sorted(to_query)) + "]"
                    if not queried:
                        queried = True
                        chunks_used += 1
                        if chunks_used_out is not None:
                            chunks_used_out[domain] = chunks_used
                    started = time.monotonic()
                    probe_started_at = _shared_db_now()
                    with known_present.probe_scope():
                        try:
                            rows = _execute_table_query(
                                table,
                                _batches_query(table),
                                {"service_id": service_id, "batch_ids": param_batch_ids},
                                batch_size=len(to_query),
                            )
                        except Exception as exc:
                            if _is_timeout_error(exc):
                                _record_timeout(service_id, table)
                            raise
                        _record_query_duration(service_id, table, started)
                        if not isinstance(rows, list) or not all(
                            isinstance(r, dict) and isinstance(r.get("batch_id_str"), str) for r in rows
                        ):
                            logger.warning(
                                "high-scale publication reaper batch zero-row check returned invalid rows",
                                extra={"service_id": service_id, "domain": domain, "table": table},
                            )
                            chunk_ok = False
                            break
                        present = {str(r["batch_id_str"]) for r in rows}
                        if shared_present_store is not None:
                            _shared_mark_present(table, present, probe_started_at)
                        else:
                            for uid in present:
                                known_present.mark_present(service_id, table, uid)
                    if frozen:
                        for uid in to_query - present:
                            frozen_empty[(service_id, table, uid)] = True
                    remaining.difference_update(present)
                if not chunk_ok:
                    break
                if checked_out is not None:
                    checked_out.update(chunk)
                empty_uuids.update(remaining)
                start = end
                if max_chunks is not None:
                    if start < len(ordered):
                        chunk_cursors[cursor_key] = chunk[-1]
                    else:
                        chunk_cursors.pop(cursor_key, None)
        return frozenset(empty_uuids)

    def invalidate(service_id: str, domain: str, batch_uuid: str) -> None:
        tables = _zero_row_check_tables(domain)
        if not tables:
            return
        known_present.invalidate(service_id, tables, str(uuid.UUID(batch_uuid)))

    batches_with_no_rows._supports_max_chunks = True  # type: ignore[attr-defined]
    batches_with_no_rows._supports_checked_out = True  # type: ignore[attr-defined]
    batches_with_no_rows._supports_chunks_used = True  # type: ignore[attr-defined]
    has_no_rows.batch = batches_with_no_rows  # type: ignore[attr-defined]
    has_no_rows.invalidate = invalidate  # type: ignore[attr-defined]
    has_no_rows._shared_present_store = shared_present_store  # type: ignore[attr-defined]
    return has_no_rows


def _is_int(value: Any) -> TypeGuard[int]:
    return isinstance(value, int) and not isinstance(value, bool)


_RECEIPT_COLUMNS = (
    "count() AS receipt_rows, "
    "countIf(publication_state = 'visible') AS visible_receipt_rows, "
    "argMax(publication_state, manifest_version) AS latest_publication_state, "
    "argMax(expected_rows, manifest_version) AS latest_expected_rows, "
    "argMax(visible_rows, manifest_version) AS latest_visible_rows, "
    "argMax(quorum_acked, manifest_version) AS latest_quorum_acked "
)


def _receipt_never_visible(receipt: Mapping[str, Any]) -> bool:
    receipt_count = receipt.get("receipt_rows")
    zero_counts = [receipt.get(c) for c in ("visible_receipt_rows", "latest_visible_rows", "latest_quorum_acked")]
    return (
        _is_int(receipt_count)
        and receipt_count >= 1
        and receipt.get("latest_publication_state") == "pending"
        and all(_is_int(count) and count == 0 for count in zero_counts)
    )


def _receipt_visible_in_full(receipt: Mapping[str, Any], rows: int) -> bool:
    counts = [receipt.get(c) for c in ("latest_expected_rows", "latest_visible_rows")]
    quorum_acked = receipt.get("latest_quorum_acked")
    return (
        receipt.get("latest_publication_state") == "visible"
        and _is_int(quorum_acked)
        and quorum_acked == 1
        and all(_is_int(count) and count == rows for count in counts)
    )


_PUBLICATION_RECEIPTS_CHUNK_SIZE = 50
_PUBLICATION_RECEIPTS_TIMEOUT_S = "60"


def _fetch_publication_receipts(
    client: Any,
    service_id: str,
    refs: Sequence[PublicationRef],
    columns: str,
) -> dict[PublicationRef, Mapping[str, Any]]:
    by_group: dict[tuple[str, str], list[str]] = {}
    for domain, generation, uid in sorted({(d, g, str(uuid.UUID(u))) for d, g, u in refs}):
        by_group.setdefault((domain, generation), []).append(uid)
    real_client = is_real_clickhouse_client(client)
    found: dict[PublicationRef, Mapping[str, Any]] = {}
    for (domain, generation), uids in by_group.items():
        for start in range(0, len(uids), _PUBLICATION_RECEIPTS_CHUNK_SIZE):
            chunk = uids[start : start + _PUBLICATION_RECEIPTS_CHUNK_SIZE]
            # Canonical lowercase UUIDs sort identically in Python and ClickHouse String PK order.
            min_bid, max_bid = chunk[0], chunk[-1]
            param_batch_ids = "[" + ",".join(f"'{uid}'" for uid in chunk) + "]"
            sql = (
                f"SELECT domain, generation, batch_id, {columns}"
                f"FROM {_PUBLICATION_TABLE} "
                "PREWHERE service_id={service_id:String} AND domain={domain:String} "
                "AND generation={generation:String} "
                "AND batch_id >= {min_bid:String} AND batch_id <= {max_bid:String} "
                "AND batch_id IN {batch_ids:Array(String)} "
                "GROUP BY domain, generation, batch_id"
            )
            params = {
                "service_id": service_id,
                "domain": domain,
                "generation": generation,
                "min_bid": min_bid,
                "max_bid": max_bid,
                "batch_ids": param_batch_ids,
            }
            rows = (
                client.execute(sql, params, settings={"max_execution_time": _PUBLICATION_RECEIPTS_TIMEOUT_S})
                if real_client
                else client.execute(sql, params)
            )
            if not isinstance(rows, list):
                continue
            for row in rows:
                if not isinstance(row, Mapping):
                    continue
                found[(str(row["domain"]), str(row["generation"]), str(row["batch_id"]))] = row
    return found


def clickhouse_publication_receipts(client: Any) -> PublicationReceipts:
    """Read every version of each publication's ClickHouse receipt; one with no receipt is absent from the result."""

    def receipts(service_id: str, refs: AbstractSet[PublicationRef]) -> dict[PublicationRef, Mapping[str, Any]]:
        if not refs:
            return {}
        return _fetch_publication_receipts(client, service_id, sorted(refs), _RECEIPT_COLUMNS)

    return receipts


def clickhouse_batch_is_duplicate_orphan(
    client: Any, *, max_rows: int = _MAX_DUPLICATE_ORPHAN_ROWS
) -> DuplicateOrphanChecker:
    """Verify a pending ``request`` batch's rows are 100% duplicated in other visible batches; fail closed otherwise."""

    def _execute_bounded(sql: str, params: dict[str, Any]) -> Any:
        if is_real_clickhouse_client(client):
            return client.execute(sql, params, settings={"max_execution_time": _DUPLICATE_ORPHAN_STATS_TIMEOUT_S})
        return client.execute(sql, params)

    def is_duplicate_orphan(service_id: str, domain: str, generation: str, batch_uuid: str) -> bool:
        if domain != "request" or not service_id or not generation or max_rows <= 0:
            return False
        tables = _publication_tables_for_domain(domain)
        if not tables:
            return False
        uid = str(uuid.UUID(batch_uuid))
        receipt_rows = client.execute(
            f"SELECT {_RECEIPT_COLUMNS}"
            "FROM high_scale_batch_publications "
            "WHERE service_id={service_id:String} AND domain='request' "
            "AND generation={generation:String} AND batch_id={batch_id:String}",
            {"service_id": service_id, "generation": generation, "batch_id": uid},
        )
        if not isinstance(receipt_rows, list) or len(receipt_rows) != 1 or not isinstance(receipt_rows[0], dict):
            return False
        if not _receipt_never_visible(receipt_rows[0]):
            return False

        saw_any_rows = False
        for table in tables:
            stats = _execute_bounded(
                "SELECT count() AS total_rows, "
                f"countIf(trimBoth(ifNull(toString(event_id), '')) IN ('', '{_NIL_EVENT_ID}')) AS invalid_rows, "
                "min(event_timestamp) AS min_ts, max(event_timestamp) AS max_ts "
                f"FROM `{table}` "
                "PREWHERE service_id={service_id:String} AND batch_id={batch_id:UUID}",
                {"service_id": service_id, "batch_id": uid},
            )
            if not isinstance(stats, list) or len(stats) != 1 or not isinstance(stats[0], dict):
                return False
            total_rows = stats[0].get("total_rows")
            invalid_rows = stats[0].get("invalid_rows")
            if not _is_int(total_rows) or not _is_int(invalid_rows):
                return False
            if total_rows == 0:
                continue
            if total_rows < 0 or total_rows > max_rows or invalid_rows != 0:
                return False
            saw_any_rows = True

            target_table = (
                REQUEST_FACTS_V2_TABLE if _is_frozen_v1_table(table) and request_facts_v2_read_enabled() else table
            )
            visible_fence = visible_publication_fence_sql("request", table=target_table)
            min_ts = _parse_utc_timestamp(stats[0].get("min_ts"))
            max_ts = _parse_utc_timestamp(stats[0].get("max_ts"))
            # Literal bounds let MergeTree prune partitions and granules; scalar subqueries disable pruning.
            if min_ts is not None and max_ts is not None and min_ts <= max_ts:
                check_sql = (
                    "WITH orphan AS ("
                    f"SELECT event_id FROM `{table}` "
                    "WHERE service_id={service_id:String} AND batch_id={batch_id:UUID} "
                    "AND event_timestamp >= {orphan_min_ts:DateTime64(3, 'UTC')} "
                    "AND event_timestamp <= {orphan_max_ts:DateTime64(3, 'UTC')}"
                    ") "
                    "SELECT count() AS orphan_rows, "
                    "countIf(event_id NOT IN ("
                    f"SELECT event_id FROM `{target_table}` "
                    "WHERE service_id={service_id:String} "
                    "AND batch_id != {batch_id:UUID} "
                    "AND event_timestamp >= {win_min_ts:DateTime64(3, 'UTC')} "
                    "AND event_timestamp <= {win_max_ts:DateTime64(3, 'UTC')} "
                    f"AND {visible_fence} "
                    "AND isNotNull(event_id) "
                    "AND event_id IN (SELECT event_id FROM orphan)"
                    ")) AS unmatched_rows FROM orphan"
                )
                check_params: dict[str, Any] = {
                    "service_id": service_id,
                    "batch_id": uid,
                    "orphan_min_ts": min_ts,
                    "orphan_max_ts": max_ts,
                    "win_min_ts": min_ts - _DUPLICATE_ORPHAN_WINDOW_PAD,
                    "win_max_ts": max_ts + _DUPLICATE_ORPHAN_WINDOW_PAD,
                }
            else:
                check_sql = (
                    "WITH orphan AS ("
                    f"SELECT event_id, event_timestamp FROM `{table}` "
                    "WHERE service_id={service_id:String} AND batch_id={batch_id:UUID}"
                    "), bounds AS ("
                    "SELECT min(event_timestamp) - INTERVAL 1 DAY AS min_ts, "
                    "max(event_timestamp) + INTERVAL 1 DAY AS max_ts FROM orphan"
                    ") "
                    "SELECT count() AS orphan_rows, "
                    "countIf(event_id NOT IN ("
                    f"SELECT event_id FROM `{target_table}` "
                    "WHERE service_id={service_id:String} "
                    "AND batch_id != {batch_id:UUID} "
                    "AND event_timestamp >= (SELECT min_ts FROM bounds) "
                    "AND event_timestamp <= (SELECT max_ts FROM bounds) "
                    f"AND {visible_fence} "
                    "AND isNotNull(event_id) "
                    "AND event_id IN (SELECT event_id FROM orphan)"
                    ")) AS unmatched_rows FROM orphan"
                )
                check_params = {"service_id": service_id, "batch_id": uid}
            check = _execute_bounded(check_sql, check_params)
            if not isinstance(check, list) or len(check) != 1 or not isinstance(check[0], dict):
                return False
            orphan_rows = check[0].get("orphan_rows")
            unmatched_rows = check[0].get("unmatched_rows")
            if (
                not _is_int(orphan_rows)
                or not _is_int(unmatched_rows)
                or orphan_rows != total_rows
                or unmatched_rows != 0
            ):
                return False
        return saw_any_rows

    return is_duplicate_orphan


_PROMOTION_RECEIPT_COLUMNS = (
    f"{_RECEIPT_COLUMNS}, "
    "argMax(batch_digest, manifest_version) AS latest_batch_digest, "
    "max(manifest_version) AS latest_manifest_version, "
    "uniqExact(batch_digest) AS digest_count, "
    "uniqExact(expected_rows) AS expected_rows_count "
)


@dataclass(frozen=True)
class PromotionCandidate:
    manifest_version: int
    batch_digest: str
    expected_rows: int


class DerivedBatchPromoter:
    """Verify a pending derived batch has all expected visible rows in ClickHouse and append its visible receipt."""

    def __init__(self, client: Any) -> None:
        self._client = client

    def check(
        self,
        service_id: str,
        domain: str,
        generation: str,
        batch_uuid: str,
        expected_rows: int,
    ) -> PromotionCandidate | None:
        if (
            domain not in _PROMOTABLE_DERIVED_DOMAINS
            or not service_id
            or not generation
            or not _is_int(expected_rows)
            or expected_rows <= 0
        ):
            return None
        tables = _publication_tables_for_domain(domain)
        if not tables:
            return None
        uid = str(uuid.UUID(batch_uuid))
        receipt_rows = self._client.execute(
            f"SELECT {_PROMOTION_RECEIPT_COLUMNS}"
            f"FROM {_PUBLICATION_TABLE} "
            "WHERE service_id={service_id:String} AND domain={domain:String} "
            "AND generation={generation:String} AND batch_id={batch_id:String}",
            {"service_id": service_id, "domain": domain, "generation": generation, "batch_id": uid},
        )
        if not isinstance(receipt_rows, list) or len(receipt_rows) != 1 or not isinstance(receipt_rows[0], Mapping):
            return None
        receipt = receipt_rows[0]
        if not _receipt_never_visible(receipt):
            return None
        latest_version = receipt.get("latest_manifest_version")
        latest_expected = receipt.get("latest_expected_rows")
        latest_digest = receipt.get("latest_batch_digest")
        digest_count = receipt.get("digest_count")
        expected_rows_count = receipt.get("expected_rows_count")
        if (
            not _is_int(latest_version)
            or latest_version < 1
            or not _is_int(latest_expected)
            or latest_expected != expected_rows
            or not _is_int(digest_count)
            or digest_count != 1
            or not _is_int(expected_rows_count)
            or expected_rows_count != 1
            or not isinstance(latest_digest, str)
            or not latest_digest
        ):
            return None

        for table in tables:
            stats = self._client.execute(
                "SELECT count() AS total_rows, "
                "countIf(publication_state != 'visible') AS non_visible_rows "
                f"FROM `{table}` "
                "WHERE service_id={service_id:String} AND batch_id={batch_id:UUID}",
                {"service_id": service_id, "batch_id": uid},
            )
            if not isinstance(stats, list) or len(stats) != 1 or not isinstance(stats[0], Mapping):
                return None
            total_rows = stats[0].get("total_rows")
            non_visible_rows = stats[0].get("non_visible_rows")
            if (
                not _is_int(total_rows)
                or not _is_int(non_visible_rows)
                or total_rows != expected_rows
                or non_visible_rows != 0
            ):
                return None

        return PromotionCandidate(
            manifest_version=latest_version,
            batch_digest=latest_digest,
            expected_rows=expected_rows,
        )

    def promote(
        self,
        service_id: str,
        domain: str,
        generation: str,
        batch_uuid: str,
        candidate: PromotionCandidate,
    ) -> None:
        if (
            domain not in _PROMOTABLE_DERIVED_DOMAINS
            or not service_id
            or not generation
            or not _is_int(candidate.manifest_version)
            or candidate.manifest_version < 1
            or not _is_int(candidate.expected_rows)
            or candidate.expected_rows <= 0
            or not candidate.batch_digest
        ):
            raise ValueError("Invalid derived batch promotion candidate")
        uid = str(uuid.UUID(batch_uuid))
        row = (
            uid,
            service_id,
            domain,
            generation,
            candidate.batch_digest,
            candidate.expected_rows,
            candidate.expected_rows,
            1,
            "visible",
            candidate.manifest_version + 1,
            datetime.now(UTC),
        )
        self._client.insert_rows(_PUBLICATION_TABLE, list(_PUBLICATION_COLUMNS), [row])


def clickhouse_derived_batch_promoter(client: Any) -> DerivedBatchPromoter:
    return DerivedBatchPromoter(client)


_RETIRE_RECEIPT_COLUMNS = (
    f"{_RECEIPT_COLUMNS}, "
    "argMax(batch_digest, manifest_version) AS latest_batch_digest, "
    "max(manifest_version) AS latest_manifest_version "
)


class BatchReceiptRetirer:
    """Append ``retired`` receipts for never-visible zero-row batches already retired in Postgres."""

    def __init__(self, client: Any) -> None:
        self._client = client

    def list_pending_receipts(
        self,
        service_id: str,
        *,
        min_age_seconds: float,
        limit: int = _MAX_RETIRED_RECEIPTS_PER_SWEEP,
        after: tuple[str, str, str] | None = None,
        per_domain_limit: int | None = None,
        domain_after: Mapping[str, tuple[str, str]] | None = None,
        domain_wrap_start: Mapping[str, str] | None = None,
        default_wrap_start: str | None = None,
    ) -> tuple[list[dict[str, Any]], tuple[str, str, str] | None]:
        if not service_id:
            return [], None
        min_age_s = max(int(_MIN_RETIRE_PENDING_AGE_S), int(min_age_seconds))
        page_limit = max(1, int(limit))
        params: dict[str, Any] = {"service_id": service_id}
        use_wrap = (after is None or bool(domain_after)) and (bool(domain_wrap_start) or default_wrap_start is not None)
        fallback_ws = default_wrap_start if default_wrap_start is not None else "00000000-0000-0000-0000-000000000000"

        def _ws_for_domain(dom: str) -> str:
            if domain_wrap_start and dom in domain_wrap_start:
                return domain_wrap_start[dom]
            return fallback_ws

        after_cond = ""
        if domain_after:
            exclusions: list[str] = []
            for idx, (dom, (gen, bid)) in enumerate(sorted(domain_after.items())):
                dk, gk, bk = f"da_d_{idx}", f"da_g_{idx}", f"da_b_{idx}"
                if use_wrap:
                    ws = _ws_for_domain(dom)
                    wk, rk = f"da_w_{idx}", f"da_r_{idx}"
                    exclusions.append(
                        f"(domain = {{{dk}:String}} AND "
                        f"(if(batch_id >= {{{wk}:String}}, 0, 1), batch_id, generation) <= "
                        f"({{{rk}:UInt8}}, {{{bk}:String}}, {{{gk}:String}}))"
                    )
                    params.update({dk: dom, gk: gen, bk: bid, wk: ws, rk: 0 if bid >= ws else 1})
                else:
                    exclusions.append(
                        f"(domain = {{{dk}:String}} AND (generation, batch_id) <= ({{{gk}:String}}, {{{bk}:String}}))"
                    )
                    params.update({dk: dom, gk: gen, bk: bid})
            after_cond = "NOT (" + " OR ".join(exclusions) + ") "
        elif after is not None:
            after_cond = (
                "(domain, generation, batch_id) > "
                "({after_domain:String}, {after_generation:String}, {after_batch_id:String}) "
            )
            params.update(
                {
                    "after_domain": after[0],
                    "after_generation": after[1],
                    "after_batch_id": after[2],
                }
            )
        # Restrict argMax aggregation to keys that have at least one pending row.
        where_clause = (
            "WHERE (domain, generation, batch_id) IN ("
            f"SELECT domain, generation, batch_id FROM {_PUBLICATION_TABLE} "
            "PREWHERE service_id={service_id:String} AND publication_state = 'pending'"
            ") "
        )
        if after_cond:
            where_clause += f"AND {after_cond}"
        if use_wrap:
            if domain_wrap_start:
                branches: list[str] = []
                for idx, (dom, ws) in enumerate(sorted(domain_wrap_start.items())):
                    wdk, wbk = f"ws_d_{idx}", f"ws_b_{idx}"
                    branches.append(f"domain = {{{wdk}:String}}, {{{wbk}:String}}")
                    params.update({wdk: dom, wbk: ws})
                params["ws_default"] = fallback_ws
                ws_expr = f"multiIf({', '.join(branches)}, {{ws_default:String}})"
            else:
                params["ws_default"] = fallback_ws
                ws_expr = "{ws_default:String}"
            order_clause = f"ORDER BY domain, if(batch_id >= {ws_expr}, 0, 1), batch_id, generation "
        else:
            order_clause = "ORDER BY domain, generation, batch_id "
        use_per_domain = per_domain_limit is not None or domain_after is not None or after is None
        if use_per_domain:
            default_per_domain = _NO_ROWS_MAX_CHUNKS_PER_SWEEP * _NO_ROWS_BLOOM_PROBE_THRESHOLD
            eff_per_domain = max(
                1,
                int(per_domain_limit) if per_domain_limit is not None else min(page_limit, default_per_domain),
            )
            limit_clause = f"LIMIT {eff_per_domain} BY domain"
        else:
            limit_clause = f"LIMIT {page_limit}"
        rows = _execute_with_optional_settings(
            self._client,
            f"SELECT domain, generation, batch_id, {_RETIRE_RECEIPT_COLUMNS}, "
            "min(updated_at) AS earliest_updated_at "
            f"FROM {_PUBLICATION_TABLE} "
            "PREWHERE service_id={service_id:String} "
            f"{where_clause}"
            "GROUP BY domain, generation, batch_id "
            "HAVING argMax(publication_state, manifest_version) = 'pending' "
            "AND countIf(publication_state = 'visible') = 0 "
            "AND argMax(visible_rows, manifest_version) = 0 "
            "AND argMax(quorum_acked, manifest_version) = 0 "
            f"AND max(updated_at) < now() - INTERVAL {min_age_s} SECOND "
            f"{order_clause}"
            f"{limit_clause}",
            params,
            {"optimize_aggregation_in_order": "1"},
        )
        if not isinstance(rows, list) or not rows:
            return [], None
        valid: list[dict[str, Any]] = []
        last_key: tuple[str, str, str] | None = None
        for row in rows:
            if not isinstance(row, Mapping):
                continue
            domain = str(row.get("domain") or "")
            generation = str(row.get("generation") or "")
            raw_bid = str(row.get("batch_id") or "")
            if not domain or not generation or not raw_bid:
                continue
            last_key = (domain, generation, raw_bid)
            try:
                uid = str(uuid.UUID(raw_bid))
            except ValueError:
                continue
            valid.append({**row, "domain": domain, "generation": generation, "batch_id": uid})
        next_cursor = last_key if len(rows) >= page_limit and last_key is not None else None
        return valid, next_cursor

    def retire_receipts(
        self,
        service_id: str,
        refs: Sequence[PublicationRef],
        *,
        known_receipts: Mapping[PublicationRef, Mapping[str, Any]] | None = None,
    ) -> dict[str, int]:
        if not service_id or not refs:
            return {}
        ordered = sorted({(domain, generation, str(uuid.UUID(uid))) for domain, generation, uid in refs})
        found: dict[PublicationRef, Mapping[str, Any]] = {
            ref: known_receipts[ref] for ref in ordered if known_receipts is not None and ref in known_receipts
        }
        missing = [ref for ref in ordered if ref not in found]
        if missing:
            found.update(_fetch_publication_receipts(self._client, service_id, missing, f"{_RETIRE_RECEIPT_COLUMNS} "))

        now = datetime.now(UTC)
        to_insert: list[tuple[Any, ...]] = []
        counts: Counter[str] = Counter()
        for domain, generation, uid in ordered:
            receipt = found.get((domain, generation, uid))
            if receipt is None or not _receipt_never_visible(receipt):
                continue
            latest_version = receipt.get("latest_manifest_version")
            latest_digest = receipt.get("latest_batch_digest")
            latest_expected = receipt.get("latest_expected_rows")
            if (
                not _is_int(latest_version)
                or latest_version < 1
                or not _is_int(latest_expected)
                or latest_expected < 0
                or not isinstance(latest_digest, str)
                or not latest_digest
            ):
                continue
            to_insert.append(
                (
                    uid,
                    service_id,
                    domain,
                    generation,
                    latest_digest,
                    latest_expected,
                    0,
                    0,
                    "retired",
                    latest_version + 1,
                    now,
                )
            )
            counts[domain] += 1
        if not to_insert:
            return {}
        self._client.insert_rows(_PUBLICATION_TABLE, list(_PUBLICATION_COLUMNS), to_insert)
        return dict(sorted(counts.items()))


def clickhouse_batch_receipt_retirer(client: Any) -> BatchReceiptRetirer:
    return BatchReceiptRetirer(client)


@dataclass(frozen=True)
class ReapResult:
    superseded: tuple[str, ...]
    kept: dict[str, int]
    applied: int
    scanned: int
    cursor: tuple[datetime, str] | None
    by_domain: dict[str, int] = field(default_factory=dict)
    abandoned: tuple[str, ...] = ()
    abandoned_applied: int = 0
    abandoned_by_domain: dict[str, int] = field(default_factory=dict)
    reconciled: tuple[str, ...] = ()
    reconciled_applied: int = 0
    reconciled_by_domain: dict[str, int] = field(default_factory=dict)
    pending_cursor: tuple[datetime, str] | None = None
    promoted: tuple[str, ...] = ()
    promoted_applied: int = 0
    promoted_by_domain: dict[str, int] = field(default_factory=dict)
    retired_receipts: int = 0
    retired_receipts_by_domain: dict[str, int] = field(default_factory=dict)


class PublicationReaper:
    def __init__(
        self,
        *,
        control: Any,
        visible_receipts: VisibleReceipts,
        zero_rows_checker: ZeroRowsChecker | None = None,
        duplicate_orphan_checker: DuplicateOrphanChecker | None = None,
        publication_receipts: PublicationReceipts | None = None,
        batch_promoter: DerivedBatchPromoter | None = None,
        receipt_retirer: BatchReceiptRetirer | None = None,
        shared_present_store: Any | None = None,
        grace_seconds: float = 3600.0,
        max_age_seconds: float | None = None,
        interval_seconds: float = 600.0,
        limit: int = 200,
        clock: Callable[[], float] = time.monotonic,
        wall_clock: Callable[[], float] = time.time,
    ) -> None:
        self._control = control
        self._visible_receipts = visible_receipts
        self._zero_rows_checker = zero_rows_checker
        self._duplicate_orphan_checker = duplicate_orphan_checker
        self._publication_receipts = publication_receipts
        self._batch_promoter = batch_promoter
        self._receipt_retirer = receipt_retirer
        self._shared_present_store = shared_present_store
        self.grace_seconds = grace_seconds
        self.max_age_seconds = max_age_seconds
        self._interval_seconds = interval_seconds
        self._limit = limit
        self._clock = clock
        self._wall_clock = wall_clock
        self._last_run: dict[str, float] = {}
        self._next_interval: dict[str, float] = {}
        self._zero_progress_sweeps: dict[str, int] = {}
        self._cursor: dict[str, tuple[datetime, str] | None] = {}
        self._pending_cursor: dict[str, tuple[datetime, str] | None] = {}
        self._retire_domain_cursors: dict[str, dict[str, tuple[str, str]]] = {}
        self._retire_domain_wraps: dict[str, dict[str, str]] = {}
        self._retire_domain_turn: dict[str, int] = {}
        self._dup_orphan_backoff: LRUCache[tuple[str, str, str, str], tuple[datetime | str | None, int, float]] = (
            LRUCache(maxsize=_DUPLICATE_ORPHAN_BACKOFF_MAXSIZE)
        )
        self._backoff_lock = threading.Lock()
        self._active_backoff_probes = 0
        self._deleted_during_backoff_probe: set[tuple[str, str]] = set()
        self._retire_nonempty_backoff: LRUCache[tuple[str, str, str, str], tuple[int | None, int, float]] = LRUCache(
            maxsize=_RETIRE_NONEMPTY_BACKOFF_MAXSIZE
        )
        self._zero_rows_nonempty_backoff: LRUCache[tuple[str, str, str, str], tuple[Any, int, float]] = LRUCache(
            maxsize=_RETIRE_NONEMPTY_BACKOFF_MAXSIZE
        )
        self._unregister_delete_listener = register_batch_delete_listener(self._on_batch_deleted)
        self._confirmed_visible_receipts: TTLCache[tuple[str, str, str, str], int] = TTLCache(
            maxsize=_VISIBLE_RECEIPT_CACHE_MAXSIZE,
            ttl=_VISIBLE_RECEIPT_CACHE_TTL_S,
            timer=self._clock,
        )

    def _uses_shared_present_store(self) -> bool:
        # Shared Postgres state owns non-empty caching so local 6h L1 entries never mask cross-pod deletes.
        return (
            self._shared_present_store is not None
            or getattr(self._zero_rows_checker, "_shared_present_store", None) is not None
        )

    def _on_batch_deleted(self, table: str, batch_uuid: str) -> None:
        with self._backoff_lock:
            if self._active_backoff_probes > 0:
                self._deleted_during_backoff_probe.add((table, batch_uuid))
            for cache in (self._retire_nonempty_backoff, self._zero_rows_nonempty_backoff):
                stale = [key for key in cache if key[3] == batch_uuid and table in _zero_row_check_tables(key[1])]
                for key in stale:
                    cache.pop(key, None)

    @contextmanager
    def _backoff_probe_scope(self):
        with self._backoff_lock:
            self._active_backoff_probes += 1
        try:
            yield
        finally:
            with self._backoff_lock:
                self._active_backoff_probes -= 1
                if self._active_backoff_probes == 0:
                    self._deleted_during_backoff_probe.clear()

    def _was_deleted_during_probe(self, domain: str, batch_uuid: str) -> bool:
        tables = _zero_row_check_tables(domain)
        with self._backoff_lock:
            return any((table, batch_uuid) in self._deleted_during_backoff_probe for table in tables)

    def maybe_reap(self, service_id: str) -> ReapResult | None:
        now = self._clock()
        last = self._last_run.get(service_id)
        interval = self._next_interval.get(service_id, self._interval_seconds)
        if last is not None and now - last < interval:
            return None
        self._last_run[service_id] = now
        result = self.reap(
            service_id,
            apply=True,
            grace_seconds=self.grace_seconds,
            max_age_seconds=self.max_age_seconds,
            limit=self._limit,
            after=self._cursor.get(service_id),
            pending_after=self._pending_cursor.get(service_id),
        )
        self._cursor[service_id] = result.cursor
        self._pending_cursor[service_id] = result.pending_cursor
        self._update_next_interval(service_id, result)
        self._log_pass(service_id, result)
        return result

    def drain_bounded(self, service_id: str, *, max_pages: int = 5) -> ReapResult | None:
        """Run up to ``max_pages`` catch-up pages on the same sweep while cursors remain."""
        first = self.maybe_reap(service_id)
        if first is None:
            return None
        page_limit = max(1, int(max_pages))
        if page_limit == 1 or (self._cursor.get(service_id) is None and self._pending_cursor.get(service_id) is None):
            return first

        superseded: list[str] = list(first.superseded)
        abandoned: list[str] = list(first.abandoned)
        reconciled: list[str] = list(first.reconciled)
        promoted: list[str] = list(first.promoted)
        kept: Counter[str] = Counter(first.kept)
        by_domain: Counter[str] = Counter(first.by_domain)
        abandoned_by_domain: Counter[str] = Counter(first.abandoned_by_domain)
        reconciled_by_domain: Counter[str] = Counter(first.reconciled_by_domain)
        promoted_by_domain: Counter[str] = Counter(first.promoted_by_domain)
        retired_receipts_by_domain: Counter[str] = Counter(first.retired_receipts_by_domain)
        applied = first.applied
        abandoned_applied = first.abandoned_applied
        reconciled_applied = first.reconciled_applied
        promoted_applied = first.promoted_applied
        retired_receipts = first.retired_receipts
        scanned = first.scanned
        pages = 1
        while pages < page_limit and (
            self._cursor.get(service_id) is not None or self._pending_cursor.get(service_id) is not None
        ):
            scan_archives = self._cursor.get(service_id) is not None
            scan_pending = self._pending_cursor.get(service_id) is not None
            page = self.reap(
                service_id,
                apply=True,
                grace_seconds=self.grace_seconds,
                max_age_seconds=self.max_age_seconds,
                limit=self._limit,
                after=self._cursor.get(service_id),
                pending_after=self._pending_cursor.get(service_id),
                scan_archives=scan_archives,
                scan_pending=scan_pending,
            )
            pages += 1
            if scan_archives:
                self._cursor[service_id] = page.cursor
            if scan_pending:
                self._pending_cursor[service_id] = page.pending_cursor
            superseded.extend(page.superseded)
            abandoned.extend(page.abandoned)
            reconciled.extend(page.reconciled)
            promoted.extend(page.promoted)
            kept.update(page.kept)
            by_domain.update(page.by_domain)
            abandoned_by_domain.update(page.abandoned_by_domain)
            reconciled_by_domain.update(page.reconciled_by_domain)
            promoted_by_domain.update(page.promoted_by_domain)
            retired_receipts_by_domain.update(page.retired_receipts_by_domain)
            applied += page.applied
            abandoned_applied += page.abandoned_applied
            reconciled_applied += page.reconciled_applied
            promoted_applied += page.promoted_applied
            retired_receipts += page.retired_receipts
            scanned += page.scanned
            self._log_pass(service_id, page)

        combined = ReapResult(
            tuple(sorted(set(superseded))),
            dict(kept),
            applied,
            scanned,
            self._cursor.get(service_id),
            dict(sorted(by_domain.items())),
            tuple(sorted(set(abandoned))),
            abandoned_applied,
            dict(sorted(abandoned_by_domain.items())),
            tuple(sorted(set(reconciled))),
            reconciled_applied,
            dict(sorted(reconciled_by_domain.items())),
            pending_cursor=self._pending_cursor.get(service_id),
            promoted=tuple(sorted(set(promoted))),
            promoted_applied=promoted_applied,
            promoted_by_domain=dict(sorted(promoted_by_domain.items())),
            retired_receipts=retired_receipts,
            retired_receipts_by_domain=dict(sorted(retired_receipts_by_domain.items())),
        )
        self._update_next_interval(service_id, combined, pages=pages)
        return combined

    def _update_next_interval(self, service_id: str, result: ReapResult, *, pages: int = 1) -> None:
        made_progress = (
            result.applied > 0
            or result.reconciled_applied > 0
            or result.promoted_applied > 0
            or result.abandoned_applied > 0
            or result.retired_receipts > 0
        )
        has_cursor = self._cursor.get(service_id) is not None or self._pending_cursor.get(service_id) is not None
        if made_progress:
            self._zero_progress_sweeps.pop(service_id, None)
            has_more_work = True
        elif has_cursor:
            # Multi-page drains or >2 consecutive zero-progress single-page sweeps fall back to interval_seconds.
            streak = self._zero_progress_sweeps.get(service_id, 0) + max(1, pages)
            self._zero_progress_sweeps[service_id] = streak
            has_more_work = pages == 1 and streak <= 2
        else:
            self._zero_progress_sweeps.pop(service_id, None)
            has_more_work = False
        self._next_interval[service_id] = (
            min(_CATCHUP_INTERVAL_SECONDS, self._interval_seconds) if has_more_work else self._interval_seconds
        )

    @staticmethod
    def _log_pass(service_id: str, result: ReapResult) -> None:
        if (
            result.applied
            or result.reconciled_applied
            or result.promoted_applied
            or result.abandoned_applied
            or result.retired_receipts
            or result.kept
        ):
            logger.info(
                "high-scale publication reaper pass",
                extra={
                    "service_id": service_id,
                    "superseded": result.applied,
                    "superseded_by_domain": result.by_domain,
                    "reconciled_visible": result.reconciled_applied,
                    "reconciled_by_domain": result.reconciled_by_domain,
                    "promoted_visible": result.promoted_applied,
                    "promoted_by_domain": result.promoted_by_domain,
                    "abandoned": result.abandoned_applied,
                    "abandoned_by_domain": result.abandoned_by_domain,
                    "retired_receipts": result.retired_receipts,
                    "retired_receipts_by_domain": result.retired_receipts_by_domain,
                    "kept": result.kept,
                },
            )

    @staticmethod
    def _receipt_manifest_version(row: Mapping[str, Any]) -> int | None:
        raw = row.get("latest_manifest_version")
        return raw if _is_int(raw) else None

    @staticmethod
    def _normalize_updated_at(updated_at: Any) -> datetime | str | None:
        if updated_at is None:
            return None
        parsed = _parse_utc_timestamp(updated_at)
        return parsed if parsed is not None else str(updated_at)

    def _record_dup_orphan_negative(
        self,
        key: tuple[str, str, str, str],
        norm_updated_at: datetime | str | None,
        prev_failures: int,
    ) -> None:
        failures = prev_failures + 1
        backoff_s = _DUPLICATE_ORPHAN_NEGATIVE_BACKOFF_S[
            min(failures - 1, len(_DUPLICATE_ORPHAN_NEGATIVE_BACKOFF_S) - 1)
        ]
        self._dup_orphan_backoff[key] = (norm_updated_at, failures, self._clock() + backoff_s)

    def _check_duplicate_orphan(
        self,
        service_id: str,
        domain: str,
        generation: str,
        batch_id: str,
        *,
        updated_at: Any = None,
    ) -> tuple[bool, bool, bool]:
        """Return ``(matched, attempted, timed_out)`` with per-batch negative exponential backoff."""
        if self._duplicate_orphan_checker is None or domain != "request":
            return False, False, False
        key = (service_id, domain, generation, batch_id)
        norm_updated_at = self._normalize_updated_at(updated_at)
        now = self._clock()
        entry = self._dup_orphan_backoff.get(key)
        prev_failures = 0
        if entry is not None:
            entry_updated_at, entry_failures, retry_after = entry
            if entry_updated_at == norm_updated_at:
                if now < retry_after:
                    return False, False, False
                prev_failures = entry_failures
            else:
                self._dup_orphan_backoff.pop(key, None)

        batch_uuid = publication_batch_uuid(service_id, domain, generation, batch_id)
        try:
            matched = bool(self._duplicate_orphan_checker(service_id, domain, generation, batch_uuid))
        except Exception as exc:
            self._record_dup_orphan_negative(key, norm_updated_at, prev_failures)
            timed_out = _is_timeout_error(exc)
            logger.warning(
                "high-scale publication reaper duplicate-orphan check failed",
                extra={"service_id": service_id, "domain": domain, "batch_id": batch_id, "timed_out": timed_out},
                exc_info=True,
            )
            return False, True, timed_out
        if matched:
            self._dup_orphan_backoff.pop(key, None)
            logger.info(
                "high-scale publication reaper matched duplicate orphan batch",
                extra={"service_id": service_id, "domain": domain, "batch_id": batch_id, "batch_uuid": batch_uuid},
            )
            return True, True, False
        self._record_dup_orphan_negative(key, norm_updated_at, prev_failures)
        return False, True, False

    def _is_duplicate_orphan(
        self,
        service_id: str,
        domain: str,
        generation: str,
        batch_id: str,
        *,
        updated_at: Any = None,
    ) -> bool:
        return self._check_duplicate_orphan(service_id, domain, generation, batch_id, updated_at=updated_at)[0]

    def _republished_siblings(self, service_id: str, candidates: Mapping[str, Mapping[str, Any]]) -> frozenset[str]:
        """The candidates derived from ``request`` whose every source is visible again in the same domain."""
        siblings = {
            batch_id: info
            for batch_id, info in candidates.items()
            if info["domain"] != "request"
            and _PUBLICATION_SOURCE_DOMAINS.get(info["domain"]) == ("request",)
            and info.get("source_keys")
        }
        if self._publication_receipts is None or not siblings:
            return frozenset()
        try:
            republished = self._prove_republished_siblings(service_id, siblings, self._publication_receipts)
        except Exception:
            logger.warning(
                "high-scale publication reaper republished-sibling check failed",
                extra={"service_id": service_id, "batches": len(siblings)},
                exc_info=True,
            )
            return frozenset()
        if republished:
            logger.info(
                "high-scale publication reaper matched republished derived batches",
                extra={"service_id": service_id, "batch_ids": sorted(republished)},
            )
        return republished

    def _prove_republished_siblings(
        self, service_id: str, siblings: Mapping[str, Mapping[str, Any]], read_receipts: PublicationReceipts
    ) -> frozenset[str]:
        related = self._control.publications_sharing_sources(
            service_id,
            sorted({"request", *(info["domain"] for info in siblings.values())}),
            sorted({key for info in siblings.values() for key in info["source_keys"]}),
        )
        accepted = self._control.source_accepted_rows(
            service_id, ("request",), sorted({key for row in related for key in row["source_keys"]})
        )

        def attempt(row: Mapping[str, Any]) -> tuple[str, frozenset[str]]:
            # One publish call gives every domain of an attempt the same generation and sources.
            return row["generation"], frozenset(row["source_keys"])

        def ref(batch_id: str, row: Mapping[str, Any]) -> PublicationRef:
            domain, generation = row["domain"], row["generation"]
            return domain, generation, publication_batch_uuid(service_id, domain, generation, batch_id)

        def matches_ledger(row: Mapping[str, Any]) -> bool:
            keys = frozenset(row["source_keys"])
            return keys <= accepted.keys() and row["expected_rows"] == sum(accepted[key] for key in keys) > 0

        settled_attempts = {
            attempt(row)
            for row in related
            if row["domain"] == "request" and row["status"] == "superseded" and matches_ledger(row)
        }
        orphans = {batch_id: info for batch_id, info in siblings.items() if attempt(info) in settled_attempts}
        if not orphans:
            return frozenset()

        visible = [
            row for row in related if row["status"] == "visible" and row["visible_rows"] == row["expected_rows"] > 0
        ]
        orphan_domains = {info["domain"] for info in orphans.values()}
        orphan_keys_by_domain: dict[str, set[str]] = {}
        for info in orphans.values():
            orphan_keys_by_domain.setdefault(info["domain"], set()).update(info["source_keys"])
        all_orphan_keys = {key for keys in orphan_keys_by_domain.values() for key in keys}
        # Keep ledger-verified request attempts overlapping any orphan key even when no derived sibling row exists.
        viable_attempts = {
            attempt(row)
            for row in visible
            if row["domain"] == "request" and matches_ledger(row) and not all_orphan_keys.isdisjoint(row["source_keys"])
        }
        if not viable_attempts:
            return frozenset()
        visible = [
            row
            for row in visible
            if attempt(row) in viable_attempts
            and (
                (row["domain"] == "request" and matches_ledger(row))
                or (
                    row["domain"] in orphan_domains
                    and not orphan_keys_by_domain[row["domain"]].isdisjoint(row["source_keys"])
                )
            )
        ]
        orphan_refs = {ref(batch_id, info) for batch_id, info in orphans.items()}
        cached_visible_rows: dict[PublicationRef, int] = {}
        uncached_visible_refs: set[PublicationRef] = set()
        for row in visible:
            r = ref(row["batch_id"], row)
            if self._confirmed_visible_receipts.get((service_id, *r)) == row["visible_rows"]:
                cached_visible_rows[r] = row["visible_rows"]
            else:
                uncached_visible_refs.add(r)
        to_fetch = orphan_refs | uncached_visible_refs
        receipts = read_receipts(service_id, frozenset(to_fetch)) if to_fetch else {}
        confirmed: list[Mapping[str, Any]] = []
        for row in visible:
            r = ref(row["batch_id"], row)
            if r in cached_visible_rows:
                confirmed.append(row)
            elif _receipt_visible_in_full(receipts.get(r, {}), row["visible_rows"]):
                self._confirmed_visible_receipts[(service_id, *r)] = row["visible_rows"]
                confirmed.append(row)
        complete_request_rows = [row for row in confirmed if row["domain"] == "request" and matches_ledger(row)]
        complete_attempts = {attempt(row) for row in complete_request_rows}
        covered: dict[str, set[str]] = {}
        for row in confirmed:
            if attempt(row) in complete_attempts:
                covered.setdefault(row["domain"], set()).update(row["source_keys"])

        # Mirror the archive path: a confirmed complete request attempt covers a derived domain only when PG has
        # no publication row at all for that domain in that attempt (never pending, abandoned, or unconfirmed).
        uncovered_keys_by_domain: dict[str, set[str]] = {}
        for batch_id, info in orphans.items():
            if info["domain"] == "request":
                continue
            receipt = receipts.get(ref(batch_id, info), {})
            if _receipt_never_visible(receipt) and receipt.get("latest_expected_rows") == info["expected_rows"]:
                missing_keys = set(info["source_keys"]) - covered.get(info["domain"], set())
                if missing_keys:
                    uncovered_keys_by_domain.setdefault(info["domain"], set()).update(missing_keys)
        if uncovered_keys_by_domain and complete_request_rows:
            candidate_reqs = [
                row
                for row in complete_request_rows
                if any(not keys.isdisjoint(row["source_keys"]) for keys in uncovered_keys_by_domain.values())
            ]
            presence_fn = getattr(self._control, "derived_publication_presence", None)
            if candidate_reqs and callable(presence_fn):
                related_attempts_by_domain: dict[str, set[tuple[str, frozenset[str]]]] = {}
                for row in related:
                    if row["domain"] in uncovered_keys_by_domain:
                        related_attempts_by_domain.setdefault(row["domain"], set()).add(attempt(row))
                wanted_domains = sorted(uncovered_keys_by_domain)
                wanted_gens = sorted({row["generation"] for row in candidate_reqs})
                wanted_keys = sorted({key for row in candidate_reqs for key in row["source_keys"]})
                wanted_req_bids = sorted({row["batch_id"] for row in candidate_reqs})
                presence = presence_fn(service_id, wanted_domains, wanted_gens, wanted_keys, wanted_req_bids)
                if (
                    isinstance(presence, tuple)
                    and len(presence) == 2
                    and isinstance(presence[0], Mapping)
                    and isinstance(presence[1], AbstractSet)
                ):
                    present_by_domain, blocked_req_batches = presence
                    for dom, missing_keys in uncovered_keys_by_domain.items():
                        blocked_attempts = related_attempts_by_domain.get(dom, set()) | set(
                            present_by_domain.get(dom, ())
                        )
                        for row in candidate_reqs:
                            if missing_keys.isdisjoint(row["source_keys"]):
                                continue
                            if attempt(row) in blocked_attempts or (dom, row["batch_id"]) in blocked_req_batches:
                                continue
                            covered.setdefault(dom, set()).update(row["source_keys"])

        republished = set()
        for batch_id, info in orphans.items():
            receipt = receipts.get(ref(batch_id, info), {})
            if (
                set(info["source_keys"]) <= covered.get(info["domain"], set())
                and _receipt_never_visible(receipt)
                and receipt.get("latest_expected_rows") == info["expected_rows"]
            ):
                republished.add(batch_id)
        return frozenset(republished)

    def _zero_rows_for_batches(
        self,
        service_id: str,
        candidates: Sequence[tuple[str, str, str]],
        *,
        max_chunks: int | None = _NO_ROWS_MAX_CHUNKS_PER_SWEEP,
        chunks_used_out: dict[str, int] | None = None,
        batch_versions: Mapping[tuple[str, str, str], Any] | None = None,
    ) -> tuple[set[str], set[str]]:
        if self._zero_rows_checker is None or not candidates:
            return set(), set()
        use_local_backoff = not self._uses_shared_present_store()
        global_delete_gen = batch_delete_global_generation()
        now = self._clock()
        empty_batches: set[str] = set()
        checked_batches: set[str] = set()
        pending_candidates: list[tuple[str, str, str, str, Any]] = []
        invalidate_fn = getattr(self._zero_rows_checker, "invalidate", None)
        with self._backoff_lock:
            for batch_id, domain, generation in candidates:
                batch_uuid = publication_batch_uuid(service_id, domain, generation, batch_id)
                version = batch_versions.get((batch_id, domain, generation)) if batch_versions is not None else None
                cache_key = (service_id, domain, generation, batch_uuid)
                if use_local_backoff:
                    entry = self._zero_rows_nonempty_backoff.get(cache_key)
                    if entry is not None:
                        entry_version, entry_delete_gen, retry_after = entry
                        if entry_version == version and entry_delete_gen == global_delete_gen and now < retry_after:
                            checked_batches.add(batch_id)
                            continue
                        self._zero_rows_nonempty_backoff.pop(cache_key, None)
                        if callable(invalidate_fn) and (
                            entry_version != version or entry_delete_gen != global_delete_gen
                        ):
                            invalidate_fn(service_id, domain, batch_uuid)
                pending_candidates.append((batch_id, domain, generation, batch_uuid, version))
        if not pending_candidates:
            return empty_batches, checked_batches

        batch_fn = getattr(self._zero_rows_checker, "batch", None)
        if callable(batch_fn):
            uuid_to_items: dict[tuple[str, str], list[tuple[str, str, Any]]] = {}
            by_domain: dict[str, set[str]] = {}
            for batch_id, domain, generation, batch_uuid, version in pending_candidates:
                uuid_to_items.setdefault((domain, batch_uuid), []).append((batch_id, generation, version))
                by_domain.setdefault(domain, set()).add(batch_uuid)
            empty_by_domain: dict[str, AbstractSet[str]] = {}
            checked_by_domain: dict[str, AbstractSet[str]] = {}
            supports_budget = bool(getattr(batch_fn, "_supports_max_chunks", False))
            supports_checked = bool(getattr(batch_fn, "_supports_checked_out", False))
            supports_chunks_used = bool(getattr(batch_fn, "_supports_chunks_used", False))
            can_cache_nonempty = use_local_backoff and (supports_checked or max_chunks is None)
            with self._backoff_probe_scope():
                for dom, dom_uuids in by_domain.items():
                    dom_checked: set[str] = set()
                    kwargs: dict[str, Any] = {}
                    if max_chunks is not None and supports_budget:
                        kwargs["max_chunks"] = max_chunks
                    if supports_checked:
                        kwargs["checked_out"] = dom_checked
                    if chunks_used_out is not None and supports_chunks_used:
                        kwargs["chunks_used_out"] = chunks_used_out
                    try:
                        empty_by_domain[dom] = batch_fn(service_id, {dom: dom_uuids}, **kwargs)
                        checked_by_domain[dom] = dom_checked if supports_checked else dom_uuids
                    except Exception:
                        logger.warning(
                            "high-scale publication reaper batched zero-row check failed",
                            extra={"service_id": service_id, "domains": [dom], "batches": len(dom_uuids)},
                            exc_info=True,
                        )
                confirmed_at: float | None = None
                for (dom, uid), items in uuid_to_items.items():
                    if uid not in checked_by_domain.get(dom, ()):
                        continue
                    is_empty = uid in empty_by_domain.get(dom, ())
                    was_deleted = (not is_empty) and can_cache_nonempty and self._was_deleted_during_probe(dom, uid)
                    for batch_id, generation, version in items:
                        checked_batches.add(batch_id)
                        cache_key = (service_id, dom, generation, uid)
                        if is_empty:
                            empty_batches.add(batch_id)
                            with self._backoff_lock:
                                self._zero_rows_nonempty_backoff.pop(cache_key, None)
                        elif can_cache_nonempty and not was_deleted:
                            if confirmed_at is None:
                                confirmed_at = self._clock()
                            with self._backoff_lock:
                                self._zero_rows_nonempty_backoff[cache_key] = (
                                    version,
                                    global_delete_gen,
                                    confirmed_at + _RETIRE_NONEMPTY_BACKOFF_S,
                                )
            return empty_batches, checked_batches

        with self._backoff_probe_scope():
            confirmed_at = None
            for batch_id, domain, generation, batch_uuid, version in pending_candidates:
                try:
                    is_empty = bool(self._zero_rows_checker(service_id, domain, batch_uuid))
                except Exception:
                    logger.warning(
                        "high-scale publication reaper zero-row check failed",
                        extra={"service_id": service_id, "domain": domain, "batch_id": batch_id},
                        exc_info=True,
                    )
                    continue
                checked_batches.add(batch_id)
                cache_key = (service_id, domain, generation, batch_uuid)
                if is_empty:
                    empty_batches.add(batch_id)
                    with self._backoff_lock:
                        self._zero_rows_nonempty_backoff.pop(cache_key, None)
                elif use_local_backoff and not self._was_deleted_during_probe(domain, batch_uuid):
                    if confirmed_at is None:
                        confirmed_at = self._clock()
                    with self._backoff_lock:
                        self._zero_rows_nonempty_backoff[cache_key] = (
                            version,
                            global_delete_gen,
                            confirmed_at + _RETIRE_NONEMPTY_BACKOFF_S,
                        )
        return empty_batches, checked_batches

    def _zero_rows_for_uuids(
        self,
        service_id: str,
        by_domain: Mapping[str, AbstractSet[str]],
        *,
        max_chunks: int | None = _NO_ROWS_MAX_CHUNKS_PER_SWEEP,
        checked_out: dict[str, set[str]] | None = None,
    ) -> set[tuple[str, str]]:
        if self._zero_rows_checker is None or not by_domain:
            return set()
        batch_fn = getattr(self._zero_rows_checker, "batch", None)
        empty_pairs: set[tuple[str, str]] = set()
        if callable(batch_fn):
            supports_budget = bool(getattr(batch_fn, "_supports_max_chunks", False))
            supports_checked = bool(getattr(batch_fn, "_supports_checked_out", False))
            for dom, dom_uuids in by_domain.items():
                if not dom_uuids:
                    continue
                dom_checked: set[str] = set()
                kwargs: dict[str, Any] = {}
                if max_chunks is not None and supports_budget:
                    kwargs["max_chunks"] = max_chunks
                if supports_checked:
                    kwargs["checked_out"] = dom_checked
                try:
                    dom_empty = batch_fn(service_id, {dom: dom_uuids}, **kwargs)
                except Exception:
                    logger.warning(
                        "high-scale publication reaper retired-receipt zero-row check failed",
                        extra={"service_id": service_id, "domain": dom, "batches": len(dom_uuids)},
                        exc_info=True,
                    )
                    continue
                if checked_out is not None:
                    checked_out[dom] = dom_checked if supports_checked else set(dom_uuids)
                empty_pairs.update((dom, uid) for uid in dom_empty)
            return empty_pairs
        for dom, dom_uuids in by_domain.items():
            dom_checked = set()
            for uid in dom_uuids:
                try:
                    is_empty = bool(self._zero_rows_checker(service_id, dom, uid))
                except Exception:
                    logger.warning(
                        "high-scale publication reaper retired-receipt zero-row check failed",
                        extra={"service_id": service_id, "domain": dom, "batch_uuid": uid},
                        exc_info=True,
                    )
                    continue
                dom_checked.add(uid)
                if is_empty:
                    empty_pairs.add((dom, uid))
            if checked_out is not None:
                checked_out[dom] = dom_checked
        return empty_pairs

    def _retire_ch_receipts(
        self,
        service_id: str,
        *,
        newly_retired_zero_row: Sequence[tuple[str, str, str]],
        grace_seconds: float,
        zero_row_chunks_used: Mapping[str, int] | None = None,
    ) -> dict[str, int]:
        if self._receipt_retirer is None or self._zero_rows_checker is None:
            return {}
        counts: Counter[str] = Counter()
        budget = _MAX_RETIRED_RECEIPTS_PER_SWEEP
        excluded_refs: set[PublicationRef] = set()
        fresh_refs: list[PublicationRef] = []
        try:
            if newly_retired_zero_row:
                candidate_ids = [bid for bid, _dom, _gen in newly_retired_zero_row]
                pg_states = self._control.publication_manifest_states(service_id, candidate_ids)
                fresh_refs = [
                    (dom, gen, publication_batch_uuid(service_id, dom, gen, bid))
                    for bid, dom, gen in newly_retired_zero_row
                    if pg_states.get(bid, {}).get("status") in {"superseded", "abandoned"}
                ][:budget]
                excluded_refs.update(fresh_refs)
                budget -= len(fresh_refs)

            retired_lookup = getattr(self._control, "retired_publication_batch_uuids", None)
            all_by_domain: dict[str, list[dict[str, Any]]] = {}
            by_domain_rows: dict[str, list[dict[str, Any]]] = {}
            pending_known: dict[PublicationRef, Mapping[str, Any]] = {}
            cursors = self._retire_domain_cursors.setdefault(service_id, {})
            prev_cursors = dict(cursors)
            wraps = self._retire_domain_wraps.setdefault(service_id, {})
            prev_wraps = dict(wraps)
            default_ws = _retire_start_batch_id(service_id, int(self._wall_clock() // _RETIRE_START_BUCKET_SECONDS))
            per_domain_limit = 0
            if budget > 0 and callable(retired_lookup):
                per_domain_limit = min(budget, _NO_ROWS_MAX_CHUNKS_PER_SWEEP * _NO_ROWS_BLOOM_PROBE_THRESHOLD)
                pending_rows, _unused_cursor = self._receipt_retirer.list_pending_receipts(
                    service_id,
                    min_age_seconds=grace_seconds,
                    limit=budget,
                    per_domain_limit=per_domain_limit,
                    domain_after=prev_cursors or None,
                    domain_wrap_start=prev_wraps or None,
                    default_wrap_start=default_ws,
                )
                for row in pending_rows:
                    ref = (row["domain"], row["generation"], row["batch_id"])
                    all_by_domain.setdefault(row["domain"], []).append(row)
                    if ref in excluded_refs:
                        pending_known[ref] = row
                    else:
                        by_domain_rows.setdefault(row["domain"], []).append(row)

            if fresh_refs:
                counts.update(
                    self._receipt_retirer.retire_receipts(
                        service_id,
                        fresh_refs,
                        known_receipts=pending_known or None,
                    )
                )
                with self._backoff_lock:
                    for dom, gen, uid in fresh_refs:
                        self._retire_nonempty_backoff.pop((service_id, dom, gen, uid), None)
                        self._zero_rows_nonempty_backoff.pop((service_id, dom, gen, uid), None)

            if budget > 0 and callable(retired_lookup):
                for dom in list(prev_cursors):
                    if dom not in all_by_domain:
                        cursors.pop(dom, None)
                        wraps.pop(dom, None)
                for dom, dom_all_rows in all_by_domain.items():
                    if dom in by_domain_rows:
                        continue
                    if len(dom_all_rows) < per_domain_limit:
                        cursors.pop(dom, None)
                        wraps.pop(dom, None)
                    else:
                        cursors[dom] = (dom_all_rows[-1]["generation"], dom_all_rows[-1]["batch_id"])
                        wraps[dom] = prev_wraps.get(dom, default_ws)

                ordered_domains = sorted(by_domain_rows)
                if ordered_domains:
                    turn = self._retire_domain_turn.get(service_id, 0) % len(ordered_domains)
                    rotated_domains = ordered_domains[turn:] + ordered_domains[:turn]
                    known_receipts: dict[PublicationRef, Mapping[str, Any]] = {}
                    confirmed_refs: list[PublicationRef] = []
                    next_turn = (turn + 1) % len(ordered_domains)
                    for idx, dom in enumerate(rotated_domains):
                        if budget <= 0:
                            next_turn = (turn + idx) % len(ordered_domains)
                            break
                        dom_rows = by_domain_rows[dom]
                        timestamps = [
                            ts
                            for row in dom_rows
                            if (ts := _parse_utc_timestamp(row.get("earliest_updated_at"))) is not None
                        ]
                        since = (
                            min(timestamps) - timedelta(hours=1)
                            if timestamps
                            else datetime.now(UTC) - timedelta(days=120)
                        )
                        pg_retired = retired_lookup(service_id, dom, since=since)
                        delete_gen = batch_delete_global_generation()
                        now = self._clock()
                        matched_refs: set[PublicationRef] = set()
                        backed_off_refs: set[PublicationRef] = set()
                        probe_rows: list[tuple[PublicationRef, int | None]] = []
                        probe_uids: set[str] = set()
                        invalidate_fn = getattr(self._zero_rows_checker, "invalidate", None)
                        use_local_backoff = not self._uses_shared_present_store()
                        with self._backoff_lock:
                            for row in dom_rows:
                                gen = row["generation"]
                                uid = row["batch_id"]
                                if uid in pg_retired:
                                    ref = (dom, gen, uid)
                                    matched_refs.add(ref)
                                    manifest_version = self._receipt_manifest_version(row)
                                    cache_key = (service_id, dom, gen, uid)
                                    if use_local_backoff:
                                        entry = self._retire_nonempty_backoff.get(cache_key)
                                        if entry is not None:
                                            entry_version, entry_delete_gen, retry_after = entry
                                            if (
                                                entry_version == manifest_version
                                                and entry_delete_gen == delete_gen
                                                and now < retry_after
                                            ):
                                                backed_off_refs.add(ref)
                                                continue
                                            self._retire_nonempty_backoff.pop(cache_key, None)
                                            if callable(invalidate_fn) and (
                                                entry_version != manifest_version or entry_delete_gen != delete_gen
                                            ):
                                                invalidate_fn(service_id, dom, uid)
                                    probe_rows.append((ref, manifest_version))
                                    probe_uids.add(uid)
                                    known_receipts[ref] = row
                        empty_pairs: set[tuple[str, str]] = set()
                        checked_by_dom: dict[str, set[str]] = {}
                        remaining_chunks = (
                            max(0, _NO_ROWS_MAX_CHUNKS_PER_SWEEP - zero_row_chunks_used.get(dom, 0))
                            if zero_row_chunks_used is not None
                            else _NO_ROWS_MAX_CHUNKS_PER_SWEEP
                        )
                        with self._backoff_probe_scope():
                            if probe_uids and remaining_chunks > 0:
                                empty_pairs = self._zero_rows_for_uuids(
                                    service_id,
                                    {dom: probe_uids},
                                    max_chunks=remaining_chunks,
                                    checked_out=checked_by_dom,
                                )
                            checked_uids = checked_by_dom.get(dom, set())
                            confirmed_at: float | None = None
                            for ref, manifest_version in probe_rows:
                                p_dom, p_gen, p_uid = ref
                                if p_uid not in checked_uids:
                                    continue
                                cache_key = (service_id, p_dom, p_gen, p_uid)
                                if (p_dom, p_uid) in empty_pairs:
                                    with self._backoff_lock:
                                        self._retire_nonempty_backoff.pop(cache_key, None)
                                elif use_local_backoff and not self._was_deleted_during_probe(p_dom, p_uid):
                                    if confirmed_at is None:
                                        confirmed_at = self._clock()
                                    with self._backoff_lock:
                                        self._retire_nonempty_backoff[cache_key] = (
                                            manifest_version,
                                            delete_gen,
                                            confirmed_at + _RETIRE_NONEMPTY_BACKOFF_S,
                                        )
                        confirmed_dom: list[PublicationRef] = []
                        new_cursor: tuple[str, str] | None = None
                        completed_dom = True
                        budget_exhausted = False
                        for row in all_by_domain[dom]:
                            gen = row["generation"]
                            uid = row["batch_id"]
                            ref = (dom, gen, uid)
                            if ref in excluded_refs or ref not in matched_refs or ref in backed_off_refs:
                                new_cursor = (gen, uid)
                                continue
                            if uid not in checked_uids:
                                completed_dom = False
                                break
                            if (dom, uid) in empty_pairs:
                                if len(confirmed_dom) < budget:
                                    confirmed_dom.append(ref)
                                    new_cursor = (gen, uid)
                                else:
                                    completed_dom = False
                                    budget_exhausted = True
                                    break
                                continue
                            new_cursor = (gen, uid)
                        if confirmed_dom:
                            confirmed_refs.extend(confirmed_dom)
                            budget -= len(confirmed_dom)
                        if completed_dom and len(all_by_domain[dom]) < per_domain_limit:
                            cursors.pop(dom, None)
                            wraps.pop(dom, None)
                        elif new_cursor is not None:
                            cursors[dom] = new_cursor
                            wraps[dom] = prev_wraps.get(dom, default_ws)
                        if budget_exhausted:
                            next_turn = (turn + idx) % len(ordered_domains)
                            break
                    self._retire_domain_turn[service_id] = next_turn
                    if confirmed_refs:
                        counts.update(
                            self._receipt_retirer.retire_receipts(
                                service_id, confirmed_refs, known_receipts=known_receipts
                            )
                        )
        except Exception:
            logger.warning(
                "high-scale publication reaper retired-receipt sweep failed",
                extra={"service_id": service_id},
                exc_info=True,
            )
        return dict(sorted(counts.items()))

    def reap(
        self,
        service_id: str,
        *,
        apply: bool,
        grace_seconds: float = 3600.0,
        max_age_seconds: float | None = None,
        limit: int = 500,
        after: tuple[datetime, str] | None = None,
        pending_after: tuple[datetime, str] | None = None,
        abandon_after_seconds: float | None = None,
        scan_archives: bool = True,
        scan_pending: bool = True,
    ) -> ReapResult:
        domains = self._control.pending_publication_domains(service_id)
        if not domains:
            retired_by_dom = (
                self._retire_ch_receipts(service_id, newly_retired_zero_row=(), grace_seconds=grace_seconds)
                if apply and self._receipt_retirer is not None and self._zero_rows_checker is not None
                else {}
            )
            return ReapResult(
                (),
                {},
                0,
                0,
                None,
                pending_cursor=None,
                retired_receipts=sum(retired_by_dom.values()),
                retired_receipts_by_domain=retired_by_dom,
            )

        orphans = (
            self._control.committed_archive_manifests(
                service_id, min_age_seconds=grace_seconds, max_age_seconds=max_age_seconds, after=after, limit=limit
            )
            if scan_archives
            else []
        )
        cursor = (orphans[-1][2], orphans[-1][0]) if len(orphans) >= limit else None

        candidates = {
            publication_batch_id(manifest_id, manifest_domain, domain): manifest_id
            for manifest_id, manifest_domain, _created in orphans
            for domain in domains
        }
        archive_request_batches = {
            publication_batch_id(manifest_id, manifest_domain, domain): publication_batch_id(
                manifest_id, manifest_domain, "request"
            )
            for manifest_id, manifest_domain, _created in orphans
            for domain in domains
            if manifest_domain == "request" and domain != "request"
        }
        states = self._control.publication_manifest_states(service_id, tuple(candidates))
        pending: dict[str, dict[str, Any]] = {b: s for b, s in states.items() if s["status"] == "pending"}

        pending_direct = (
            self._control.pending_publication_manifests(
                service_id, min_age_seconds=grace_seconds, after=pending_after, limit=limit
            )
            if scan_pending
            else []
        )
        pending_cursor = (
            (pending_direct[-1]["updated_at"], pending_direct[-1]["batch_id"])
            if len(pending_direct) >= limit and pending_direct[-1].get("updated_at") is not None
            else None
        )
        direct_batches: set[str] = set()
        for row in pending_direct:
            b = row["batch_id"]
            direct_batches.add(b)
            if b not in pending:
                pending[b] = {
                    "status": "pending",
                    "domain": row["domain"],
                    "generation": row["generation"],
                    "expected_rows": row["expected_rows"],
                    "age_seconds": row["age_seconds"],
                    "updated_at": row.get("updated_at"),
                    "source_keys": row.get("source_keys"),
                }
            else:
                if row.get("updated_at") is not None:
                    pending[b].setdefault("updated_at", row["updated_at"])
                if row.get("source_keys") is not None:
                    pending[b]["source_keys"] = row["source_keys"]

        if not pending:
            return ReapResult((), {}, 0, len(orphans), cursor, pending_cursor=pending_cursor)

        # Check ClickHouse visible receipts first for every stale pending publication so receipts
        # already visible in ClickHouse are reconciled in Postgres regardless of archive manifest state.
        check_visible = [b for b, s in pending.items() if s["age_seconds"] >= grace_seconds]
        uuids = {
            publication_batch_uuid(service_id, pending[b]["domain"], pending[b]["generation"], b): b
            for b in check_visible
        }
        visible = self._visible_receipts(service_id, frozenset(uuids))
        visible_batches = {uuids[u] for u in visible}
        reconcile_rows_by_batch: dict[str, int] = {}
        if visible:
            with_rows = getattr(self._visible_receipts, "with_rows", None)
            rows_by_uuid = with_rows(service_id, frozenset(visible)) if callable(with_rows) else {}
            for u in visible:
                b = uuids[u]
                reconcile_rows_by_batch[b] = (
                    rows_by_uuid[u] if u in rows_by_uuid else int(pending[b].get("expected_rows") or 0)
                )
        reconciled = tuple(sorted(reconcile_rows_by_batch))
        reconciled_applied = (
            self._control.mark_publications_visible(service_id, reconcile_rows_by_batch)
            if apply and reconcile_rows_by_batch
            else 0
        )

        # Resolve manifest_id for any remaining non-visible pending manifests whose archive row moved
        # out of manifest_committed (only when unbounded by max_age_seconds, or for direct pending rows).
        remaining_pending = [b for b in pending if b not in visible_batches]
        unmatched_pending = {b for b in remaining_pending if b not in candidates}
        if unmatched_pending and max_age_seconds is None:
            unmatched_domains = {pending[b]["domain"] for b in unmatched_pending}
            for manifest_id, manifest_domain in self._control.archive_manifest_domains_for_service(
                service_id, max_age_seconds=max_age_seconds
            ):
                for domain in unmatched_domains:
                    bid = publication_batch_id(manifest_id, manifest_domain, domain)
                    if bid in unmatched_pending and bid not in candidates:
                        candidates[bid] = manifest_id

        kept: Counter[str] = Counter()
        unprovable: list[str] = []
        auto_abandoned: list[str] = []
        direct_fallback: list[str] = []
        zero_row_checks: list[tuple[str, dict[str, Any], str]] = []
        provable_pending = [b for b in remaining_pending if b in candidates]
        sources = self._control.archive_manifest_source_states(
            service_id, sorted({candidates[b] for b in provable_pending})
        )
        replacements: dict[str, frozenset[str]] = {}
        expired_check_batches: list[str] = []
        expired_min_age = max(grace_seconds, _UNINDEXED_OR_EXPIRED_ABANDON_AGE_SECONDS)
        for batch_id in provable_pending:
            manifest_id = candidates[batch_id]
            manifest_sources = sources.get(manifest_id, ())
            owners = _republished_under(manifest_id, manifest_sources)
            if owners is not None:
                if pending[batch_id]["age_seconds"] < grace_seconds:
                    kept["recently_updated"] += 1
                else:
                    replacements[batch_id] = owners
                continue
            if batch_id in direct_batches and (
                pending[batch_id].get("source_keys") is not None or not manifest_sources
            ):
                direct_fallback.append(batch_id)
                continue
            if _sources_settled_with_missing(manifest_sources):
                info = pending[batch_id]
                if info["age_seconds"] < grace_seconds:
                    kept["recently_updated"] += 1
                elif self._zero_rows_checker is None:
                    kept["sources_not_republished"] += 1
                    unprovable.append(batch_id)
                else:
                    zero_row_checks.append((batch_id, info, "auto_abandon"))
                continue
            if (
                manifest_sources
                and all(st in _SETTLED_OR_MISSING_SOURCE_STATUSES for st, _ in manifest_sources)
                and pending[batch_id]["age_seconds"] >= expired_min_age
            ):
                expired_check_batches.append(batch_id)
                continue
            kept["sources_not_republished"] += 1
            unprovable.append(batch_id)

        if expired_check_batches:
            expired_fn = getattr(self._control, "expired_archive_manifest_ids", None)
            expired_manifests = (
                frozenset(expired_fn(service_id, sorted({candidates[b] for b in expired_check_batches})))
                if callable(expired_fn)
                else frozenset()
            )
            for batch_id in expired_check_batches:
                manifest_id = candidates[batch_id]
                if manifest_id in expired_manifests:
                    if self._zero_rows_checker is None:
                        kept["sources_not_republished"] += 1
                        unprovable.append(batch_id)
                    else:
                        zero_row_checks.append((batch_id, pending[batch_id], "auto_abandon"))
                else:
                    kept["sources_not_republished"] += 1
                    unprovable.append(batch_id)

        direct_proven: list[str] = []
        direct_eval_set = set(direct_fallback)
        eligible_direct: list[tuple[str, dict[str, Any], tuple[str, ...], list[str] | None]] = []
        keys_by_source_domains: dict[tuple[str, ...], set[str]] = {}
        for batch_id in remaining_pending:
            if (batch_id not in candidates and batch_id in direct_batches) or batch_id in direct_eval_set:
                info = pending[batch_id]
                domain = info["domain"]
                source_domains = _PUBLICATION_SOURCE_DOMAINS.get(domain)
                if source_domains is None:
                    kept["sources_not_republished"] += 1
                    unprovable.append(batch_id)
                    continue
                source_keys = info.get("source_keys")
                required_age = (
                    grace_seconds if source_keys is not None else max(grace_seconds, _LEGACY_DIRECT_MIN_AGE_SECONDS)
                )
                if info["age_seconds"] < required_age:
                    kept["recently_updated"] += 1
                    continue
                if source_keys is not None:
                    unique_keys = sorted({str(k) for k in source_keys if k})
                    if not unique_keys:
                        kept["sources_not_republished"] += 1
                        unprovable.append(batch_id)
                        continue
                    keys_by_source_domains.setdefault(source_domains, set()).update(unique_keys)
                    eligible_direct.append((batch_id, info, source_domains, unique_keys))
                else:
                    eligible_direct.append((batch_id, info, source_domains, None))

        statuses_by_domain_group = {
            source_domains: self._control.source_statuses_for_keys(service_id, source_domains, sorted(domain_keys))
            for source_domains, domain_keys in keys_by_source_domains.items()
            if domain_keys
        }
        settled_before_cache: dict[tuple[tuple[str, ...], datetime], bool] = {}

        def _settled_before(source_domains: tuple[str, ...], cutoff: datetime | None) -> bool:
            if cutoff is None:
                return False
            cache_key = (source_domains, cutoff)
            if cache_key not in settled_before_cache:
                settled_before_cache[cache_key] = bool(
                    self._control.has_settled_durable_sources_before(service_id, source_domains, cutoff=cutoff)
                )
            return settled_before_cache[cache_key]

        for batch_id, info, source_domains, batch_keys in eligible_direct:
            is_missing = False
            if batch_keys is not None:
                domain_statuses = statuses_by_domain_group.get(source_domains, {})
                statuses_by_key = {k: domain_statuses[k] for k in batch_keys if k in domain_statuses}
                if len(statuses_by_key) < len(batch_keys):
                    if not (
                        info["age_seconds"] >= expired_min_age
                        and all(st in _SETTLED_OR_MISSING_SOURCE_STATUSES for st in statuses_by_key.values())
                        and _settled_before(source_domains, info.get("updated_at"))
                    ):
                        kept["sources_not_republished"] += 1
                        unprovable.append(batch_id)
                        continue
                    is_missing = True
                else:
                    statuses_set = set(statuses_by_key.values())
                    if statuses_set <= _DURABLE_DIRECT_SOURCE_STATUSES:
                        is_missing = False
                    elif statuses_set <= _SETTLED_OR_MISSING_SOURCE_STATUSES and "source_missing" in statuses_set:
                        is_missing = True
                    else:
                        kept["sources_not_republished"] += 1
                        unprovable.append(batch_id)
                        continue
            elif not _settled_before(source_domains, info.get("updated_at")):
                kept["sources_not_republished"] += 1
                unprovable.append(batch_id)
                continue

            if self._zero_rows_checker is None:
                kept["sources_not_republished" if is_missing else "clickhouse_rows_unverified"] += 1
                unprovable.append(batch_id)
                continue
            zero_row_checks.append((batch_id, info, "auto_abandon" if is_missing else "supersede"))

        promoted_list: list[str] = []
        promote_rows_by_batch: dict[str, int] = {}
        zero_row_batches: set[str] = set()
        zero_row_chunks_used: dict[str, int] = {}
        if zero_row_checks:
            zero_row_batches, checked_batches = self._zero_rows_for_batches(
                service_id,
                [(batch_id, info["domain"], info["generation"]) for batch_id, info, _disp in zero_row_checks],
                max_chunks=None if abandon_after_seconds is not None else _NO_ROWS_MAX_CHUNKS_PER_SWEEP,
                chunks_used_out=zero_row_chunks_used,
                batch_versions={
                    (batch_id, info["domain"], info["generation"]): (
                        info.get("updated_at"),
                        info.get("manifest_version"),
                    )
                    for batch_id, info, _disp in zero_row_checks
                },
            )
            republished_siblings = self._republished_siblings(
                service_id,
                {
                    batch_id: info
                    for batch_id, info, disposition in zero_row_checks
                    if disposition == "supersede" and batch_id in checked_batches and batch_id not in zero_row_batches
                },
            )
            promotion_checks: list[tuple[str, dict[str, Any]]] = []
            dup_orphan_checks = 0
            dup_orphan_timed_out = False
            for batch_id, info, disposition in zero_row_checks:
                if batch_id not in checked_batches:
                    kept["clickhouse_rows_unverified"] += 1
                    unprovable.append(batch_id)
                elif batch_id not in zero_row_batches:
                    dup_matched = False
                    if batch_id in republished_siblings:
                        dup_matched = True
                    elif (
                        self._duplicate_orphan_checker is not None
                        and info["domain"] == "request"
                        and not dup_orphan_timed_out
                        and dup_orphan_checks < _MAX_DUPLICATE_ORPHAN_CHECKS_PER_SWEEP
                    ):
                        dup_matched, attempted, timed_out = self._check_duplicate_orphan(
                            service_id,
                            info["domain"],
                            info["generation"],
                            batch_id,
                            updated_at=info.get("updated_at"),
                        )
                        if attempted:
                            dup_orphan_checks += 1
                        if timed_out:
                            dup_orphan_timed_out = True
                            logger.warning(
                                "high-scale publication reaper aborted remaining duplicate-orphan checks after timeout",
                                extra={"service_id": service_id, "domain": info["domain"], "batch_id": batch_id},
                            )
                    if dup_matched:
                        direct_proven.append(batch_id)
                    elif (
                        self._batch_promoter is not None
                        and disposition == "supersede"
                        and info["domain"] in _PROMOTABLE_DERIVED_DOMAINS
                        and info.get("source_keys")
                        and _is_int(info.get("expected_rows"))
                        and info["expected_rows"] > 0
                    ):
                        promotion_checks.append((batch_id, info))
                    else:
                        kept["clickhouse_rows_present"] += 1
                        unprovable.append(batch_id)
                elif disposition == "auto_abandon":
                    auto_abandoned.append(batch_id)
                else:
                    direct_proven.append(batch_id)
            if promotion_checks:
                promoted_list, promote_rows_by_batch = self._promote_verified_derived_batches(
                    service_id,
                    promotion_checks,
                    archive_request_batches=archive_request_batches,
                    states=states,
                    apply=apply,
                    kept=kept,
                    unprovable=unprovable,
                )

        replacement_domains = self._control.archive_manifest_domains(
            service_id, sorted({m for owners in replacements.values() for m in owners})
        )
        replacement_batches = {
            batch_id: {
                publication_batch_id(m, replacement_domains[m], pending[batch_id]["domain"])
                for m in owners
                if m in replacement_domains
            }
            for batch_id, owners in replacements.items()
        }
        replacement_states = self._control.publication_manifest_states(
            service_id, sorted({b for batches in replacement_batches.values() for b in batches})
        )
        proven: list[str] = list(direct_proven)
        for batch_id, batches in replacement_batches.items():
            statuses = [replacement_states[b]["status"] for b in batches if b in replacement_states]
            # A replacement with no publication for this domain had no rows for it; one that is not visible
            # (or a replacement manifest that cannot be found) leaves the data unproven.
            if len(batches) != len(replacements[batch_id]) or not statuses or set(statuses) != {"visible"}:
                kept["replacement_not_visible"] += 1
                unprovable.append(batch_id)
            else:
                proven.append(batch_id)

        stale = (
            [b for b in unprovable if pending[b]["age_seconds"] >= abandon_after_seconds]
            if abandon_after_seconds is not None
            else []
        )
        promoted = tuple(sorted(promoted_list))
        promoted_applied = (
            self._control.mark_publications_visible(service_id, promote_rows_by_batch)
            if apply and promote_rows_by_batch
            else 0
        )
        superseded = tuple(sorted(proven))
        abandoned = tuple(sorted({*stale, *auto_abandoned}))
        applied = self._control.mark_publications_superseded(service_id, superseded) if apply and superseded else 0
        abandoned_applied = (
            self._control.mark_publications_abandoned(service_id, abandoned) if apply and abandoned else 0
        )
        retired_receipts_by_domain = (
            self._retire_ch_receipts(
                service_id,
                newly_retired_zero_row=[
                    (b, pending[b]["domain"], pending[b]["generation"])
                    for b in sorted({*superseded, *abandoned} & zero_row_batches)
                ],
                grace_seconds=grace_seconds,
                zero_row_chunks_used=zero_row_chunks_used,
            )
            if apply and self._receipt_retirer is not None and self._zero_rows_checker is not None
            else {}
        )
        return ReapResult(
            superseded,
            dict(kept),
            applied,
            len(orphans),
            cursor,
            dict(sorted(Counter(pending[b]["domain"] for b in superseded).items())),
            abandoned,
            abandoned_applied,
            dict(sorted(Counter(pending[b]["domain"] for b in abandoned).items())),
            reconciled,
            reconciled_applied,
            dict(sorted(Counter(pending[b]["domain"] for b in reconciled).items())),
            pending_cursor=pending_cursor,
            promoted=promoted,
            promoted_applied=promoted_applied,
            promoted_by_domain=dict(sorted(Counter(pending[b]["domain"] for b in promoted).items())),
            retired_receipts=sum(retired_receipts_by_domain.values()),
            retired_receipts_by_domain=retired_receipts_by_domain,
        )

    def _promote_verified_derived_batches(
        self,
        service_id: str,
        candidates: Sequence[tuple[str, dict[str, Any]]],
        *,
        archive_request_batches: Mapping[str, str],
        states: Mapping[str, Mapping[str, Any]],
        apply: bool,
        kept: Counter[str],
        unprovable: list[str],
    ) -> tuple[list[str], dict[str, int]]:
        promoter = self._batch_promoter
        if promoter is None:
            for batch_id, _info in candidates:
                kept["clickhouse_rows_present"] += 1
                unprovable.append(batch_id)
            return [], {}
        all_source_keys = sorted(
            {str(key) for _batch_id, info in candidates for key in (info.get("source_keys") or ())}
        )
        superseded_attempts: set[tuple[str, frozenset[str]]] = set()
        if all_source_keys:
            try:
                related = self._control.publications_sharing_sources(service_id, ("request",), all_source_keys)
            except Exception:
                logger.warning(
                    "high-scale publication reaper promotion request-sibling check failed",
                    extra={"service_id": service_id, "batches": len(candidates)},
                    exc_info=True,
                )
                for batch_id, _info in candidates:
                    kept["clickhouse_rows_present"] += 1
                    unprovable.append(batch_id)
                return [], {}
            superseded_attempts = {
                (str(row["generation"]), frozenset(row["source_keys"]))
                for row in related
                if row.get("domain") == "request" and row.get("status") == "superseded" and row.get("source_keys")
            }

        promoted: list[str] = []
        promote_rows_by_batch: dict[str, int] = {}
        for idx, (batch_id, info) in enumerate(candidates):
            domain = str(info["domain"])
            generation = str(info["generation"])
            expected_rows = info["expected_rows"]
            source_keys = frozenset(str(key) for key in (info.get("source_keys") or ()))
            req_batch_id = archive_request_batches.get(batch_id)
            if (generation, source_keys) in superseded_attempts or (
                req_batch_id is not None and req_batch_id in states and states[req_batch_id]["status"] != "visible"
            ):
                kept["clickhouse_rows_present"] += 1
                unprovable.append(batch_id)
                continue
            batch_uuid = publication_batch_uuid(service_id, domain, generation, batch_id)
            try:
                candidate = promoter.check(service_id, domain, generation, batch_uuid, expected_rows)
            except Exception as exc:
                logger.warning(
                    "high-scale publication reaper promotion check failed",
                    extra={"service_id": service_id, "domain": domain, "batch_id": batch_id},
                    exc_info=True,
                )
                if _is_timeout_error(exc):
                    remaining = candidates[idx:]
                    for remaining_batch_id, _remaining_info in remaining:
                        kept["clickhouse_rows_present"] += 1
                        unprovable.append(remaining_batch_id)
                    logger.warning(
                        "high-scale publication reaper aborted remaining promotion checks after timeout",
                        extra={
                            "service_id": service_id,
                            "domain": domain,
                            "batch_id": batch_id,
                            "remaining_skipped": len(remaining) - 1,
                        },
                    )
                    break
                kept["clickhouse_rows_present"] += 1
                unprovable.append(batch_id)
                continue
            if candidate is None:
                kept["clickhouse_rows_present"] += 1
                unprovable.append(batch_id)
                continue
            try:
                pg_manifest = self._control.get_batch_manifest(batch_id)
            except Exception:
                logger.warning(
                    "high-scale publication reaper promotion manifest lookup failed",
                    extra={"service_id": service_id, "domain": domain, "batch_id": batch_id},
                    exc_info=True,
                )
                kept["clickhouse_rows_present"] += 1
                unprovable.append(batch_id)
                continue
            if (
                pg_manifest is None
                or getattr(pg_manifest, "service_id", None) != service_id
                or getattr(pg_manifest, "domain", None) != domain
                or getattr(pg_manifest, "generation", None) != generation
                or str(getattr(pg_manifest, "status", "")) != "pending"
                or getattr(pg_manifest, "expected_rows", None) != candidate.expected_rows
                or getattr(pg_manifest, "digest", None) != candidate.batch_digest
            ):
                kept["clickhouse_rows_present"] += 1
                unprovable.append(batch_id)
                continue
            if not apply:
                promoted.append(batch_id)
                continue
            try:
                promoter.promote(service_id, domain, generation, batch_uuid, candidate)
            except Exception:
                logger.warning(
                    "high-scale publication reaper promotion receipt write failed",
                    extra={"service_id": service_id, "domain": domain, "batch_id": batch_id},
                    exc_info=True,
                )
                kept["clickhouse_rows_present"] += 1
                unprovable.append(batch_id)
                continue
            logger.info(
                "high-scale publication reaper promoted derived batch receipt",
                extra={
                    "service_id": service_id,
                    "domain": domain,
                    "batch_id": batch_id,
                    "batch_uuid": batch_uuid,
                    "expected_rows": candidate.expected_rows,
                    "manifest_version": candidate.manifest_version + 1,
                },
            )
            promoted.append(batch_id)
            promote_rows_by_batch[batch_id] = candidate.expected_rows
        return promoted, promote_rows_by_batch


def _sources_settled_with_missing(sources: Sequence[tuple[str | None, str | None]]) -> bool:
    if not sources:
        return False
    saw_missing = False
    for status, _owner in sources:
        if status not in _SETTLED_OR_MISSING_SOURCE_STATUSES:
            return False
        if status == "source_missing":
            saw_missing = True
    return saw_missing


def _republished_under(manifest_id: str, sources: Sequence[tuple[str | None, str | None]]) -> frozenset[str] | None:
    """The archive manifests that acknowledged every one of this manifest's sources, or None if any did not."""
    if not sources:
        return None
    owners = set()
    for status, owner in sources:
        if status not in _TERMINAL_SOURCE_STATUSES or not owner or owner == manifest_id:
            return None
        owners.add(owner)
    return frozenset(owners)


def _visible_receipts_from_environment() -> VisibleReceipts:
    from backend import config as app_config
    from backend.core.clickhouse import ClickHouseClient

    settings = app_config.load_clickhouse_config()
    if settings is None:
        raise RuntimeError("publication reaper requires CLICKHOUSE_ENABLED=true")
    client = ClickHouseClient(settings)
    fn = clickhouse_visible_receipts(client)
    fn._clickhouse_client = client  # type: ignore[attr-defined]
    return fn


def _zero_rows_checker_from_environment() -> ZeroRowsChecker | None:
    from backend import config as app_config
    from backend.core.clickhouse import ClickHouseClient

    settings = app_config.load_clickhouse_config()
    if settings is None:
        return None
    client = ClickHouseClient(settings)
    fn = clickhouse_batch_has_no_rows(client)
    fn._clickhouse_client = client  # type: ignore[attr-defined]
    return fn


def reaper_from_environment(control: Any, clickhouse: Any) -> PublicationReaper | None:
    if os.getenv("HIGH_SCALE_PUBLICATION_REAPER_ENABLED", "1").strip().lower() not in {"1", "true", "yes", "on"}:
        return None
    raw_max_age = os.getenv("HIGH_SCALE_PUBLICATION_REAPER_MAX_AGE_SECONDS", "").strip()
    shared_store = _shared_present_store(control)
    return PublicationReaper(
        control=control,
        visible_receipts=clickhouse_visible_receipts(clickhouse),
        zero_rows_checker=clickhouse_batch_has_no_rows(clickhouse, shared_present_store=shared_store),
        duplicate_orphan_checker=clickhouse_batch_is_duplicate_orphan(clickhouse),
        publication_receipts=clickhouse_publication_receipts(clickhouse),
        batch_promoter=clickhouse_derived_batch_promoter(clickhouse),
        receipt_retirer=clickhouse_batch_receipt_retirer(clickhouse),
        shared_present_store=shared_store,
        grace_seconds=float(os.getenv("HIGH_SCALE_PUBLICATION_REAPER_GRACE_SECONDS", "300")),
        max_age_seconds=float(raw_max_age) if raw_max_age else None,
        interval_seconds=float(os.getenv("HIGH_SCALE_PUBLICATION_REAPER_INTERVAL_SECONDS", "60")),
        limit=max(1, int(os.getenv("HIGH_SCALE_PUBLICATION_REAPER_LIMIT", "1000"))),
    )


@workload_scope(BACKGROUND_WORKLOAD)
def main(argv: Sequence[str] | None = None) -> int:
    from backend.core.metadata.base import closing_pg_pool

    with closing_pg_pool():
        return _main(argv)


def _main(argv: Sequence[str] | None) -> int:
    from backend.high_scale.postgres_control import PostgresControlPlane

    parser = ArgumentParser(description="Supersede orphaned high-scale publication manifests (dry run by default)")
    parser.add_argument("--service-id", required=True)
    parser.add_argument("--apply", action="store_true", help="write the superseded status (default: dry run)")
    parser.add_argument("--grace-seconds", type=float, default=3600.0)
    parser.add_argument("--max-age-seconds", type=float, default=None)
    parser.add_argument("--page-size", type=int, default=500)
    parser.add_argument("--max-pages", type=int, default=1000)
    parser.add_argument(
        "--abandon-older-than-days",
        type=float,
        default=None,
        help="also mark unprovable pending publications older than this abandoned (accepts their data as lost)",
    )
    args = parser.parse_args(argv)
    if args.abandon_older_than_days is not None and args.abandon_older_than_days <= 0:
        parser.error("--abandon-older-than-days must be positive")
    abandon_after = None if args.abandon_older_than_days is None else args.abandon_older_than_days * 86400

    visible_receipts = _visible_receipts_from_environment()
    zero_rows_checker: ZeroRowsChecker | None = None
    try:
        zero_rows_checker = _zero_rows_checker_from_environment()
        zero_client = getattr(zero_rows_checker, "_clickhouse_client", None)
        reaper = PublicationReaper(
            control=PostgresControlPlane(),
            visible_receipts=visible_receipts,
            zero_rows_checker=zero_rows_checker,
            duplicate_orphan_checker=(
                clickhouse_batch_is_duplicate_orphan(zero_client) if zero_client is not None else None
            ),
            publication_receipts=(clickhouse_publication_receipts(zero_client) if zero_client is not None else None),
            batch_promoter=(clickhouse_derived_batch_promoter(zero_client) if zero_client is not None else None),
            receipt_retirer=(clickhouse_batch_receipt_retirer(zero_client) if zero_client is not None else None),
        )
        by_domain: Counter[str] = Counter()
        promoted_by_domain: Counter[str] = Counter()
        abandoned_by_domain: Counter[str] = Counter()
        kept: Counter[str] = Counter()
        applied = promoted = abandoned = scanned = pages = 0
        cursor: tuple[datetime, str] | None = None
        pending_cursor: tuple[datetime, str] | None = None
        archives_done = False
        pending_done = False
        while pages < args.max_pages:
            result = reaper.reap(
                args.service_id,
                apply=args.apply,
                grace_seconds=args.grace_seconds,
                max_age_seconds=args.max_age_seconds,
                limit=args.page_size,
                after=cursor,
                pending_after=pending_cursor,
                abandon_after_seconds=abandon_after,
                scan_archives=not archives_done,
                scan_pending=not pending_done,
            )
            pages += 1
            by_domain.update(result.by_domain)
            promoted_by_domain.update(result.promoted_by_domain)
            promoted += result.promoted_applied
            abandoned_by_domain.update(result.abandoned_by_domain)
            abandoned += result.abandoned_applied
            kept.update(result.kept)
            applied += result.applied
            scanned += result.scanned
            cursor = result.cursor
            pending_cursor = result.pending_cursor
            if cursor is None:
                archives_done = True
            if pending_cursor is None:
                pending_done = True
            if archives_done and pending_done:
                break
        sys.stdout.write(
            json.dumps(
                {
                    "service_id": args.service_id,
                    "apply": args.apply,
                    "scanned_archive_manifests": scanned,
                    "would_supersede": dict(sorted(by_domain.items())),
                    "applied": applied,
                    "would_promote": dict(sorted(promoted_by_domain.items())),
                    "promoted": promoted,
                    "would_abandon": dict(sorted(abandoned_by_domain.items())),
                    "abandoned": abandoned,
                    "kept": dict(sorted(kept.items())),
                    "complete": archives_done and pending_done,
                },
                indent=1,
            )
            + "\n"
        )
        return 0
    finally:
        for helper in (visible_receipts, zero_rows_checker):
            client = getattr(helper, "_clickhouse_client", None)
            if client is not None and callable(getattr(client, "close", None)):
                client.close()


if __name__ == "__main__":
    raise SystemExit(main())
