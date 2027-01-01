"""Standalone bounded source-object worker for high-scale ingest."""

from __future__ import annotations

import contextlib
import logging
import math
import os
import random
import time
from argparse import ArgumentParser
from collections import deque
from collections.abc import Callable, Iterable, Mapping
from dataclasses import dataclass
from threading import Event, Thread
from typing import TYPE_CHECKING, Any

from backend import config as app_config
from backend.core.clickhouse import ClickHouseClient
from backend.core.clickhouse.client import register_batch_delete_listener
from backend.core.clickhouse.workload import BACKGROUND_WORKLOAD, INGEST_WORKLOAD, workload_scope
from backend.core.metadata.base import closing_pg_pool
from backend.high_scale.archive import (
    ArchivePublication,
    ClickHouseBatchAdapter,
    ClickHousePublication,
    PostgresBatchManifestStore,
    S3ObjectStore,
    from_environment,
)
from backend.high_scale.postgres_control import (
    DeletionController,
    HighScaleArchiveExpirer,
    HighScaleDeletionSweeper,
    PostgresControlPlane,
    PostgresDeletionLedger,
)
from backend.high_scale.publication_reaper import reaper_from_environment
from backend.utils.telemetry import clear_queries, process_context_scope

if TYPE_CHECKING:
    from backend.high_scale.ingest_controller import (
        HighScaleWorkerCoordinator,
        PageRun,
    )

_worker_logger = logging.getLogger("backend.high_scale.worker")
HIGH_SCALE_ARCHIVE_FLUSH_MAX_ITERATIONS = 8


@dataclass(frozen=True)
class WorkerPageResult:
    service_id: str
    domain: str
    page: PageRun | None
    error: Exception | None = None


class FairPageSelector:
    """Chooses which (service, domain) pages run each tick with weighted fairness."""

    def __init__(
        self,
        pairs: tuple[tuple[str, str], ...],
        *,
        capacity: int | None = None,
        weights: Mapping[str, int] | None = None,
    ) -> None:
        services = {service_id for service_id, _ in pairs}
        if capacity is not None and capacity < 0:
            raise ValueError("pages per tick must be non-negative")
        if capacity and capacity < len(services):
            raise ValueError("pages per tick must be at least the number of services")
        self._pairs = pairs
        self._order = {pair: index for index, pair in enumerate(pairs)}
        self._capacity = capacity or None
        self._services = tuple(sorted(services))
        self._weights: dict[str, int] = {}
        for service_id in self._services:
            w = (weights or {}).get(service_id, 1)
            if w <= 0:
                raise ValueError("service weight must be positive")
            self._weights[service_id] = w
        self._queues: dict[str, deque[str]] = {service_id: deque() for service_id in self._services}
        self._deficits: dict[str, int] = {service_id: 0 for service_id in self._services}
        self._queued: set[tuple[str, str]] = set()

    def select(self) -> list[tuple[str, str]]:
        for pair in self._pairs:
            if pair not in self._queued:
                self._queued.add(pair)
                self._queues[pair[0]].append(pair[1])
        capacity = self._capacity if self._capacity is not None else len(self._pairs)
        selected: list[tuple[str, str]] = []
        for service_id in self._services:
            if len(selected) >= capacity:
                break
            if self._queues[service_id]:
                selected.append((service_id, self._queues[service_id].popleft()))
                self._deficits[service_id] += self._weights[service_id] - 1
        while len(selected) < capacity and any(self._queues.values()):
            progressed = False
            for service_id in self._services:
                queue = self._queues[service_id]
                while queue and self._deficits[service_id] >= 1 and len(selected) < capacity:
                    selected.append((service_id, queue.popleft()))
                    self._deficits[service_id] -= 1
                    progressed = True
            if not progressed:
                for service_id, queue in self._queues.items():
                    if queue:
                        self._deficits[service_id] += self._weights[service_id]
        self._queued.difference_update(selected)
        selected.sort(key=self._order.__getitem__)
        if self._queued:
            _worker_logger.info(
                "high_scale.fair_dispatch",
                extra={"dispatched": len(selected), "deferred": len(self._queued), "capacity": capacity},
            )
        return selected


def _weights_from_env() -> dict[str, int]:
    weights: dict[str, int] = {}
    for entry in _csv_env("HIGH_SCALE_SERVICE_WEIGHTS"):
        service_id, sep, raw = entry.partition("=")
        if not sep or not service_id.strip() or not raw.strip().isdigit() or int(raw) <= 0:
            raise ValueError("HIGH_SCALE_SERVICE_WEIGHTS entries must look like service=positive_integer")
        weights[service_id.strip()] = int(raw)
    return weights


class HighScaleWorkerLoop:
    """Runs bounded source pages without coupling high-scale work to APScheduler."""

    def __init__(
        self,
        *,
        coordinator: HighScaleWorkerCoordinator | None = None,
        coordinators: tuple[tuple[str, HighScaleWorkerCoordinator], ...] | None = None,
        service_ids: tuple[str, ...] = (),
        domains: tuple[str, ...] = ("request", "rum_vitals", "rum_errors"),
        interval_seconds: float = 5.0,
        stop_event: Event | None = None,
        sleeper: Any = time.sleep,
        deletion_sweeper: HighScaleDeletionSweeper | None = None,
        deletion_sweepers: tuple[tuple[str, HighScaleDeletionSweeper | None], ...] | None = None,
        deletion_sweep_limit: int = 100,
        publication_reaper: Any | None = None,
        control_plane: Any | None = None,
        pages_per_tick: int | None = None,
        service_weights: Mapping[str, int] | None = None,
        publication_retry_interval_seconds: float = 30.0,
        publication_retry_limit: int = 4,
        snapshot_interval_loader: Callable[[str], int] | None = None,
        archive_flush_check_interval_seconds: float = 30.0,
        archive_flush_max_iterations: int = HIGH_SCALE_ARCHIVE_FLUSH_MAX_ITERATIONS,
        refresh_fn: Callable[
            [],
            tuple[
                tuple[tuple[str, HighScaleWorkerCoordinator], ...],
                tuple[tuple[str, HighScaleDeletionSweeper | None], ...],
            ]
            | None,
        ]
        | None = None,
        refresh_interval_seconds: float = 30.0,
        close_callbacks: tuple[Callable[[], Any], ...] = (),
    ) -> None:
        if coordinators is not None:
            resolved_coordinators = coordinators
            resolved_service_ids = tuple(service_id for service_id, _ in coordinators)
        else:
            if not service_ids:
                raise ValueError("at least one high-scale service is required")
            if coordinator is None:
                raise ValueError("coordinator is required")
            resolved_service_ids = service_ids
            resolved_coordinators = tuple((service_id, coordinator) for service_id in service_ids)
        if not resolved_service_ids and refresh_fn is None:
            raise ValueError("at least one high-scale service is required")
        if not domains:
            raise ValueError("at least one high-scale domain is required")
        if interval_seconds < 0:
            raise ValueError("worker interval must be non-negative")
        if publication_retry_interval_seconds < 0 or publication_retry_limit <= 0:
            raise ValueError("publication retry interval must be non-negative and its limit positive")
        if archive_flush_max_iterations <= 0:
            raise ValueError("archive flush max iterations must be positive")
        self._coordinator = coordinator
        self._coordinators = resolved_coordinators
        self._service_ids = resolved_service_ids
        self._domains = domains
        self._interval_seconds = interval_seconds
        self._stop_event = stop_event or Event()
        self._sleeper = sleeper
        if deletion_sweepers is not None:
            self._deletion_sweepers = deletion_sweepers
        else:
            self._deletion_sweepers = tuple((service_id, deletion_sweeper) for service_id in resolved_service_ids)
        self._deletion_sweep_limit = deletion_sweep_limit
        self._publication_reaper = publication_reaper
        self._control_plane = control_plane
        self._deletion_thread: Thread | None = None
        self._last_deletion_sweep = 0.0
        self._last_system_cleanup = 0.0
        self._publication_retry_interval_seconds = publication_retry_interval_seconds
        self._publication_retry_limit = publication_retry_limit
        self._last_publication_retry: float | None = None
        self._snapshot_interval_loader = snapshot_interval_loader or self._default_snapshot_interval_minutes
        self._archive_flush_check_interval_seconds = max(0.0, float(archive_flush_check_interval_seconds))
        self._archive_flush_max_iterations = int(archive_flush_max_iterations)
        self._last_archive_flush_check: float | None = None
        self._pages_per_tick = pages_per_tick
        self._service_weights = service_weights
        self._refresh_fn = refresh_fn
        self._refresh_interval_seconds = max(0.0, float(refresh_interval_seconds))
        self._last_refresh = time.monotonic()
        self._close_callbacks = close_callbacks
        pair_list = tuple((service_id, domain) for service_id in resolved_service_ids for domain in domains)
        capacity = max(pages_per_tick, len(resolved_service_ids)) if pages_per_tick is not None else None
        self._selector = FairPageSelector(
            pair_list,
            capacity=capacity,
            weights=service_weights,
        )

    @staticmethod
    def _load_service_config(service_id: str) -> dict[str, Any] | None:
        try:
            return app_config.load_config(service_id)
        except Exception:
            return None

    def _maybe_refresh(self) -> None:
        if self._refresh_fn is None:
            return
        now = time.monotonic()
        effective_interval = (
            min(self._refresh_interval_seconds, 5.0) if not self._service_ids else self._refresh_interval_seconds
        )
        if now - self._last_refresh < effective_interval:
            return
        self._last_refresh = now
        try:
            updated = self._refresh_fn()
        except Exception:
            _worker_logger.exception("high-scale worker config refresh failed")
            return
        if updated is None:
            return
        new_coordinators, new_sweepers = updated
        new_service_ids = tuple(service_id for service_id, _ in new_coordinators)
        self._coordinators = new_coordinators
        self._deletion_sweepers = new_sweepers
        if new_service_ids != self._service_ids:
            self._service_ids = new_service_ids
            pair_list = tuple((service_id, domain) for service_id in new_service_ids for domain in self._domains)
            capacity = max(self._pages_per_tick, len(new_service_ids)) if self._pages_per_tick is not None else None
            self._selector = FairPageSelector(
                pair_list,
                capacity=capacity,
                weights=self._service_weights,
            )

    def run_once(self) -> tuple[WorkerPageResult, ...]:
        clear_queries()
        self._maybe_refresh()
        results: list[WorkerPageResult] = []
        coordinators = dict(self._coordinators)
        cfg_cache: dict[str, dict[str, Any] | None] = {}
        for service_id, domain in self._selector.select():
            if service_id not in cfg_cache:
                cfg_cache[service_id] = self._load_service_config(service_id)
            cfg = cfg_cache[service_id]
            if cfg is not None:
                if domain == "request" and not app_config.is_logging_enabled(cfg):
                    continue
                if domain in ("rum_vitals", "rum_errors", "rum") and not app_config.is_rum_enabled(cfg):
                    continue
            try:
                with process_context_scope(f"worker:ingest:{domain}"):
                    if domain == "rum_errors" and "rum_vitals" in self._domains:
                        page = coordinators[service_id].run_page(
                            service_id=service_id, domain=domain, skip_discovery=True
                        )
                    else:
                        page = coordinators[service_id].run_page(service_id=service_id, domain=domain)
            except Exception as exc:
                _worker_logger.exception(
                    "high-scale worker page failed", extra={"service_id": service_id, "domain": domain}
                )
                results.append(WorkerPageResult(service_id, domain, None, exc))
            else:
                results.append(WorkerPageResult(service_id, domain, page))
        self._run_archive_flushes()
        self._run_publication_retries()
        self._run_deletion_sweeps()
        self._run_publication_reaper()
        self._run_system_cleanups()
        return tuple(results)

    @staticmethod
    def _default_snapshot_interval_minutes(service_id: str) -> int:
        try:
            cfg = app_config.load_config(service_id)
        except Exception:
            cfg = None
        return app_config.resolve_snapshot_interval_minutes(cfg)

    def _run_archive_flushes(self) -> None:
        now = time.monotonic()
        if (
            self._last_archive_flush_check is not None
            and now - self._last_archive_flush_check < self._archive_flush_check_interval_seconds
        ):
            return
        from backend.high_scale.ingest_controller.deferred_archive import (
            HIGH_SCALE_PAGE_MAX_BYTES,
            HIGH_SCALE_SNAPSHOT_DEFAULT_MAX_BYTES,
            HIGH_SCALE_SNAPSHOT_DEFAULT_MAX_OBJECTS,
        )

        self._last_archive_flush_check = now
        max_objects = max(
            1,
            int(os.getenv("HIGH_SCALE_SNAPSHOT_MAX_OBJECTS", str(HIGH_SCALE_SNAPSHOT_DEFAULT_MAX_OBJECTS))),
        )
        max_bytes = min(
            HIGH_SCALE_PAGE_MAX_BYTES,
            max(
                1,
                int(os.getenv("HIGH_SCALE_SNAPSHOT_MAX_BYTES", str(HIGH_SCALE_SNAPSHOT_DEFAULT_MAX_BYTES))),
            ),
        )
        for service_id, coordinator in self._coordinators:
            flush_fn = getattr(coordinator, "flush_archive_snapshot", None)
            if flush_fn is None:
                continue
            interval_mins = self._snapshot_interval_loader(service_id)
            source_store = (
                self._control_plane
                if getattr(self._control_plane, "unarchived_appended_summary", None) is not None
                else getattr(coordinator, "_control", None) or getattr(coordinator, "_ledger", None)
            )
            summary_fn = getattr(source_store, "unarchived_appended_summary", None)
            for domain in self._domains:
                for iteration in range(self._archive_flush_max_iterations):
                    if self._stop_event.is_set():
                        return
                    try:
                        with process_context_scope(f"worker:archive_flush:{domain}"):
                            result = flush_fn(
                                service_id=service_id,
                                domain=domain,
                                snapshot_interval_minutes=interval_mins,
                            )
                    except Exception:
                        _worker_logger.exception(
                            "high-scale archive snapshot flush failed",
                            extra={"service_id": service_id, "domain": domain},
                        )
                        break
                    sources_flushed = int(getattr(result, "sources_flushed", 0) or 0)
                    if sources_flushed <= 0 or iteration + 1 >= self._archive_flush_max_iterations:
                        break
                    if not callable(summary_fn):
                        break
                    try:
                        count, total_bytes, _oldest_at = summary_fn(service_id, domain)
                    except Exception:
                        _worker_logger.debug(
                            "high-scale archive backlog check failed",
                            extra={"service_id": service_id, "domain": domain},
                            exc_info=True,
                        )
                        break
                    if count < max_objects and total_bytes < max_bytes:
                        break

    def _run_publication_retries(self) -> None:
        now = time.monotonic()
        if (
            self._last_publication_retry is not None
            and now - self._last_publication_retry < self._publication_retry_interval_seconds
        ):
            return
        self._last_publication_retry = now
        for service_id, coordinator in self._coordinators:
            retry = getattr(coordinator, "retry_archived_publications", None)
            if retry is None:
                continue
            try:
                with process_context_scope("worker:publication_retry"):
                    retry(service_id=service_id, limit=self._publication_retry_limit)
            except Exception:
                _worker_logger.exception("high-scale publication retry failed", extra={"service_id": service_id})

    def _deletion_targets(self) -> tuple[tuple[str, HighScaleDeletionSweeper], ...]:
        return tuple((service_id, sweeper) for service_id, sweeper in self._deletion_sweepers if sweeper is not None)

    def _run_deletion_sweeps(self) -> None:
        targets = self._deletion_targets()
        if not targets or (self._deletion_thread is not None and self._deletion_thread.is_alive()):
            return
        now = time.time()
        sweeper_intervals = [float(getattr(sw, "_min_sweep_interval_seconds", 0.0) or 0.0) for _, sw in targets]
        sweeper_floor = min((v for v in sweeper_intervals if v > 0), default=0.0)
        min_interval = max(min(30.0, self._interval_seconds * 15.0), sweeper_floor)
        if self._last_deletion_sweep > 0.0 and now - self._last_deletion_sweep < min_interval:
            return
        self._last_deletion_sweep = now
        self._deletion_thread = Thread(
            target=self._sweep_targets, args=(targets,), name="high-scale-deletion-sweep", daemon=True
        )
        self._deletion_thread.start()

    def _sweep_targets(self, targets: tuple[tuple[str, HighScaleDeletionSweeper], ...]) -> None:
        with process_context_scope("worker:deletion_sweep"), workload_scope(BACKGROUND_WORKLOAD):
            for service_id, sweeper in targets:
                try:
                    sweeper.sweep(service_id=service_id, limit=self._deletion_sweep_limit)
                except Exception:
                    _worker_logger.exception("high-scale deletion sweep failed", extra={"service_id": service_id})

    def wait_for_deletion_sweep(self, timeout: float | None = None) -> None:
        if self._deletion_thread is not None:
            self._deletion_thread.join(timeout)
        self._last_deletion_sweep = 0.0

    @staticmethod
    def _has_discovery_slot_gate(control: Any) -> bool:
        return control is not None and (
            getattr(type(control), "try_acquire_discovery_slot", None) is not None
            or "try_acquire_discovery_slot" in getattr(control, "__dict__", ())
        )

    @staticmethod
    def _has_service_lock(control: Any) -> bool:
        return control is not None and (
            getattr(type(control), "try_service_lock", None) is not None
            or "try_service_lock" in getattr(control, "__dict__", ())
        )

    def _run_publication_reaper(self) -> None:
        if self._publication_reaper is None:
            return
        control = self._control_plane
        has_slot_gate = self._has_discovery_slot_gate(control)
        has_service_lock = self._has_service_lock(control)
        raw_interval = getattr(self._publication_reaper, "_interval_seconds", None)
        reaper_interval = (
            float(raw_interval)
            if isinstance(raw_interval, (int, float)) and not isinstance(raw_interval, bool) and raw_interval > 0
            else 60.0
        )
        sweeper_map = dict(self._deletion_sweepers)
        for service_id, _ in self._coordinators:
            sweeper = sweeper_map.get(service_id)
            if sweeper is not None and getattr(sweeper, "_publication_reaper", None) is not None:
                continue
            try:
                lock_ctx = (
                    control.try_service_lock(service_id, "__publication_reaper__")
                    if control is not None and has_service_lock
                    else contextlib.nullcontext(True)
                )
                with lock_ctx as locked:
                    if not locked:
                        continue
                    if (
                        control is not None
                        and has_slot_gate
                        and not control.try_acquire_discovery_slot(
                            service_id, "__publication_reaper__", min_interval_seconds=reaper_interval
                        )
                    ):
                        continue
                    with process_context_scope("worker:publication_reaper"), workload_scope(BACKGROUND_WORKLOAD):
                        self._publication_reaper.maybe_reap(service_id)
            except Exception:
                _worker_logger.exception("high-scale publication reaper failed", extra={"service_id": service_id})

    def _run_system_cleanups(self) -> None:
        now = time.time()
        if now - self._last_system_cleanup < 300:
            return
        self._last_system_cleanup = now
        control = self._control_plane
        has_slot_gate = self._has_discovery_slot_gate(control)
        ran_any_cleanup = not has_slot_gate
        with process_context_scope("worker:system_cleanup"), workload_scope(BACKGROUND_WORKLOAD):
            for service_id, _ in self._coordinators:
                if (
                    control is not None
                    and has_slot_gate
                    and not control.try_acquire_discovery_slot(
                        service_id, "__system_cleanup__", min_interval_seconds=300.0
                    )
                ):
                    continue
                ran_any_cleanup = True
                try:
                    from backend.utils.telemetry import run_usage_log_cleanup

                    run_usage_log_cleanup(service_id)
                except Exception:
                    _worker_logger.debug("periodic usage log cleanup failed", extra={"service_id": service_id})
            if not ran_any_cleanup:
                return
            try:
                import inspect

                from backend.core.clickhouse import get_clickhouse_client, maintain_clickhouse_system_tables

                client = get_clickhouse_client()
                if client is None:
                    return
                apply_ttl = True
                if control is not None and has_slot_gate:
                    ch_service_id = min(service_id for service_id, _ in self._coordinators)
                    if not control.try_acquire_discovery_slot(
                        ch_service_id, "__ch_system_cleanup__", min_interval_seconds=3600.0
                    ):
                        return
                    apply_ttl = control.try_acquire_discovery_slot(
                        ch_service_id, "__ch_ttl_maintenance__", min_interval_seconds=86400.0
                    )
                sig_params: Mapping[str, Any]
                try:
                    sig_params = inspect.signature(maintain_clickhouse_system_tables).parameters
                except (TypeError, ValueError):
                    sig_params = {}
                if "apply_ttl" in sig_params:
                    maintain_clickhouse_system_tables(client, apply_ttl=apply_ttl)
                else:
                    maintain_clickhouse_system_tables(client)
            except Exception:
                _worker_logger.debug("periodic clickhouse system tables maintenance failed")

    def _has_queued_discovered_rows(self, results: tuple[WorkerPageResult, ...]) -> bool:
        if not isinstance(self._control_plane, PostgresControlPlane):
            return False
        pairs = list(dict.fromkeys((r.service_id, r.domain) for r in results if r.error is None and r.page is not None))
        if not pairs:
            return False
        with self._control_plane.transaction(read_only=True) as connection:
            # The queue sits at the end of the table. Without an order the planner expects to meet it early in a
            # scan, and reads every settled row first; asking for each queue's head with sorts disabled makes it use
            # the queue index even when statistics predate queue growth.
            connection.execute("SET LOCAL enable_sort = off")
            connection.execute("SET LOCAL enable_incremental_sort = off")
            row = connection.execute(
                "SELECT 1 FROM unnest(%s::text[], %s::text[]) AS p(service_id, domain) CROSS JOIN LATERAL ("
                "SELECT 1 FROM high_scale_source_objects s WHERE s.service_id=p.service_id AND s.domain=p.domain "
                "AND s.status='discovered' AND s.lease_until IS NULL "
                "AND ("
                "(s.retry_after IS NOT NULL AND s.retry_after <= clock_timestamp()) "
                "OR (s.retry_after IS NULL AND (s.last_error IS NULL OR s.updated_at <= clock_timestamp() - interval '30 seconds'))"
                ") "
                "ORDER BY s.discovered_at, s.object_key LIMIT 1) queued LIMIT 1",
                ([service_id for service_id, _ in pairs], [domain for _, domain in pairs]),
            ).fetchone()
        return row is not None

    def _has_full_page(self, results: tuple[WorkerPageResult, ...]) -> bool:
        if not self._coordinators:
            return False
        from backend.high_scale.ingest_controller.batch_coordinator import HIGH_SCALE_DEFAULT_MAX_BATCH_OBJECTS

        coord_map = dict(self._coordinators)
        max_batch_objects = max(
            1, int(os.getenv("HIGH_SCALE_MAX_BATCH_OBJECTS", str(HIGH_SCALE_DEFAULT_MAX_BATCH_OBJECTS)))
        )
        for r in results:
            if r.page is not None:
                page_size = getattr(coord_map.get(r.service_id), "_page_size", None)
                if page_size is not None and page_size > 0 and r.page.discovered >= page_size:
                    return True
                if r.page.processed >= max_batch_objects:
                    return True
        return self._has_queued_discovered_rows(results)

    def run(self, *, max_iterations: int | None = None) -> None:
        if max_iterations is not None and max_iterations < 0:
            raise ValueError("max_iterations must be non-negative")
        iterations = 0
        try:
            while not self._stop_event.is_set():
                results = self.run_once()
                iterations += 1
                if max_iterations is not None and iterations >= max_iterations:
                    self.wait_for_deletion_sweep()
                    return
                if self._interval_seconds > 0 and not self._has_full_page(results):
                    self._sleeper(random.uniform(0.5, 1.0) * self._interval_seconds)
        finally:
            self.close()

    def stop(self) -> None:
        self._stop_event.set()

    def close(self) -> None:
        for cb in self._close_callbacks:
            try:
                cb()
            except Exception:
                _worker_logger.debug("high-scale worker close callback failed", exc_info=True)


_DEFAULT_DISCOVERY_LOG_PERIOD_SECONDS = 60.0
_MIN_DISCOVERY_INTERVAL_SECONDS = 5.0
_MAX_DISCOVERY_INTERVAL_SECONDS = 15.0
_DEFAULT_WORKER_INTERVAL_SECONDS = 2.0
_MIN_WORKER_INTERVAL_SECONDS = 1.0
_MAX_WORKER_INTERVAL_SECONDS = 5.0
_BindingSignature = tuple[str, str, str, str, str, str, str, str]


def _parse_positive_period_seconds(log_period_s: Any) -> float | None:
    if isinstance(log_period_s, bool) or log_period_s is None:
        return None
    try:
        parsed = float(log_period_s)
    except (TypeError, ValueError):
        return None
    if math.isfinite(parsed) and parsed > 0:
        return parsed
    return None


def discovery_interval_for_period(log_period_s: Any) -> float:
    period = _parse_positive_period_seconds(log_period_s)
    if period is None:
        period = _DEFAULT_DISCOVERY_LOG_PERIOD_SECONDS
    return max(_MIN_DISCOVERY_INTERVAL_SECONDS, min(_MAX_DISCOVERY_INTERVAL_SECONDS, period / 2.0))


def worker_interval_for_periods(periods: Iterable[Any]) -> float:
    valid = [p for raw in periods if (p := _parse_positive_period_seconds(raw)) is not None]
    if not valid:
        return _DEFAULT_WORKER_INTERVAL_SECONDS
    return max(_MIN_WORKER_INTERVAL_SECONDS, min(_MAX_WORKER_INTERVAL_SECONDS, min(valid) / 4.0))


def _service_log_periods(cfg: Mapping[str, Any] | None) -> tuple[Any, Any, bool]:
    if not isinstance(cfg, Mapping):
        return (None, None, False)
    rum_cfg = cfg.get("rum")
    rum_enabled = app_config.is_rum_enabled(dict(cfg))
    rum_period: Any = None
    if isinstance(rum_cfg, Mapping):
        rum_period = rum_cfg.get("log_period")
    if rum_period is None:
        rum_period = cfg.get("rum_log_period")
    return (cfg.get("log_period"), rum_period, rum_enabled)


def _discovery_interval_for_config(cfg: Mapping[str, Any] | None) -> float:
    req_period, rum_period, rum_enabled = _service_log_periods(cfg)
    interval = discovery_interval_for_period(req_period)
    if rum_enabled and rum_period is not None:
        interval = min(interval, discovery_interval_for_period(rum_period))
    return interval


def _worker_interval_for_configs(configs: Iterable[Mapping[str, Any] | None]) -> float:
    periods: list[Any] = []
    for cfg in configs:
        req_period, rum_period, rum_enabled = _service_log_periods(cfg)
        periods.append(req_period)
        if rum_enabled and rum_period is not None:
            periods.append(rum_period)
    return worker_interval_for_periods(periods)


def _supports_reaper_delete_marker(control: Any) -> bool:
    if control is None:
        return False
    if callable(getattr(type(control), "mark_reaper_batch_deleted", None)):
        return True
    instance_dict = getattr(control, "__dict__", None)
    return isinstance(instance_dict, Mapping) and callable(instance_dict.get("mark_reaper_batch_deleted"))


def _credential_signature(cfg: Mapping[str, Any] | None) -> _BindingSignature:
    if not isinstance(cfg, Mapping):
        return ("", "", "", "", "", "", "", "0")
    prefix_val = cfg.get("fos_prefix")
    if prefix_val is None:
        prefix_val = cfg.get("prefix")
    req_period, rum_period, rum_enabled = _service_log_periods(cfg)
    return (
        str(cfg.get("fos_access_key_id") or ""),
        str(cfg.get("fos_secret_access_key") or ""),
        str(cfg.get("fos_bucket") or ""),
        str(prefix_val or ""),
        str(cfg.get("fos_region") or ""),
        str(req_period if req_period is not None else ""),
        str(rum_period if rum_period is not None else ""),
        "1" if rum_enabled else "0",
    )


def build_worker_from_environment(worker_suffix: str = "") -> HighScaleWorkerLoop:
    """Build the durable FOS → archive → ClickHouse worker from process config."""
    from backend.core.fos_client import _get_fos_client, clear_fos_client, get_source_for_service
    from backend.core.metadata.base import ensure_pg_schema
    from backend.high_scale.ingest_controller import (
        AggregateBatchAdapter,
        HighScaleIngestController,
        HighScaleWorkerCoordinator,
        S3SourceObjectLister,
        S3SourceObjectReader,
    )
    from backend.utils.runtime_modes import validate_mock_modes

    validate_mock_modes()
    ensure_pg_schema()
    os.environ.setdefault("HIGH_SCALE_SNAPSHOT_MAX_OBJECTS", "50")
    os.environ.setdefault("HIGH_SCALE_SNAPSHOT_MAX_BYTES", str(32 * 1024 * 1024))
    os.environ.setdefault("HIGH_SCALE_SNAPSHOT_CACHE_MAX_BYTES", str(32 * 1024 * 1024))
    high_scale_config = from_environment()
    topology = high_scale_config.topology_profile()
    _worker_logger.info(
        "high_scale.topology_profile",
        extra={
            "profile": topology.name,
            "clickhouse_replicas_per_shard": topology.clickhouse_replicas_per_shard,
            "keeper_members": topology.keeper_members,
            "production_ha": topology.production_ha,
            "shard_count": topology.shard_count,
        },
    )
    explicit_service_ids = _csv_env("HIGH_SCALE_SERVICE_IDS")
    service_ids = explicit_service_ids
    if not service_ids:
        service_ids = tuple(
            cfg["service_id"] for cfg in app_config.list_configs() if isinstance(cfg, dict) and cfg.get("service_id")
        )
    if not service_ids:
        _worker_logger.info("high_scale.worker_waiting_for_services")
    base_worker_id = (
        os.getenv("HIGH_SCALE_WORKER_ID", "").strip()
        or os.getenv("POD_NAME", "").strip()
        or f"high-scale-{os.getpid()}"
    )
    worker_id = f"{base_worker_id}{worker_suffix}"
    page_size = int(os.getenv("HIGH_SCALE_PAGE_SIZE", "100"))
    lease_seconds = float(os.getenv("HIGH_SCALE_LEASE_SECONDS", "300"))
    object_concurrency = int(os.getenv("HIGH_SCALE_OBJECT_CONCURRENCY", "4"))
    domains = tuple(_csv_env("HIGH_SCALE_DOMAINS") or ("request", "rum_vitals", "rum_errors"))
    control = PostgresControlPlane()
    control.create_schema()
    initial_cursor = os.getenv("HIGH_SCALE_INITIAL_CURSOR", "__initial__")
    for service_id in service_ids:
        control.initialize_owner(service_id, owner="high_scale", source_cursor=initial_cursor)
    clickhouse_settings = app_config.load_clickhouse_config()
    if clickhouse_settings is None:
        raise RuntimeError("high-scale worker requires CLICKHOUSE_ENABLED=true")
    clickhouse = ClickHouseClient(clickhouse_settings)
    clickhouse.default_workload = INGEST_WORKLOAD
    try:
        from backend.high_scale.archive.clickhouse_batch import install_clickhouse_schema

        install_clickhouse_schema(clickhouse)
    except Exception:
        _worker_logger.warning("high-scale worker ClickHouse schema sync failed at startup", exc_info=True)
    serving = ClickHousePublication(PostgresBatchManifestStore(control), ClickHouseBatchAdapter(clickhouse))
    aggregates_enabled = os.getenv("HIGH_SCALE_AGGREGATES_ENABLED", "1").strip().lower() in {"1", "true", "yes", "on"}
    if aggregates_enabled:
        aggregates = ClickHousePublication(PostgresBatchManifestStore(control), AggregateBatchAdapter(clickhouse))
    else:
        aggregates = None
    deletion_enabled = os.getenv("HIGH_SCALE_DELETION_ENABLED", "1").strip().lower() in {"1", "true", "yes", "on"}
    deletion_sweep_limit = int(os.getenv("HIGH_SCALE_DELETION_SWEEP_LIMIT", "500"))
    deletion_sweep_interval = float(os.getenv("HIGH_SCALE_DELETION_SWEEP_INTERVAL_SECONDS", "60.0"))
    deletion_grace = int(os.getenv("HIGH_SCALE_DELETION_GRACE_SECONDS", "900"))
    defer_archive_flush = os.getenv("HIGH_SCALE_DEFER_ARCHIVE_FLUSH", "1").strip().lower() in {
        "1",
        "true",
        "yes",
        "on",
    }
    archive_prefix = os.getenv("HIGH_SCALE_ARCHIVE_PREFIX", "high-scale/archive")
    publication_reaper = reaper_from_environment(control, clickhouse)

    def _build_service_bindings(
        service_id: str,
        source: Mapping[str, Any],
        cfg: Mapping[str, Any] | None = None,
    ) -> tuple[HighScaleWorkerCoordinator, HighScaleDeletionSweeper | None]:
        fos_client = _get_fos_client(dict(source))
        bucket = source.get("bucket")
        if not isinstance(bucket, str) or not bucket:
            raise ValueError(f"FOS bucket is missing for high-scale service {service_id}")
        archive = ArchivePublication(S3ObjectStore(fos_client, bucket=bucket, prefix=archive_prefix))
        controller = HighScaleIngestController(
            ownership=control,  # type: ignore[arg-type]
            ledger=control,  # type: ignore[arg-type]
            control_plane=control,
            archive=archive,
            serving=serving,
            aggregates=aggregates,
            worker_id=worker_id,
            lease_seconds=lease_seconds,
            deletion_grace_seconds=deletion_grace,
            defer_archive_flush=defer_archive_flush,
        )
        coordinator_obj = HighScaleWorkerCoordinator(
            lister=S3SourceObjectLister(fos_client, bucket=bucket, prefix=str(source.get("prefix") or "")),
            reader=S3SourceObjectReader(fos_client, bucket=bucket),
            controller=controller,
            ownership=control,
            ledger=control,
            worker_id=worker_id,
            control_plane=control,
            page_size=page_size,
            lease_seconds=lease_seconds,
            object_concurrency=object_concurrency,
            min_discovery_interval_seconds=_discovery_interval_for_config(cfg),
        )
        sweeper_obj: HighScaleDeletionSweeper | None = None
        if deletion_enabled:
            deletion_ledger = PostgresDeletionLedger(control)
            deletion_controller = DeletionController(
                S3ObjectStore(fos_client, bucket=bucket), archive, deletion_ledger, ownership=deletion_ledger
            )
            sweeper_obj = HighScaleDeletionSweeper(
                control=control,
                controller=deletion_controller,
                archive_expirer=HighScaleArchiveExpirer(control=control, archive=archive),
                publication_reaper=publication_reaper,
                min_sweep_interval_seconds=deletion_sweep_interval,
            )
        return coordinator_obj, sweeper_obj

    bindings_by_service: dict[
        str, tuple[_BindingSignature, HighScaleWorkerCoordinator, HighScaleDeletionSweeper | None]
    ] = {}
    bound_configs: dict[str, Mapping[str, Any] | None] = {}
    bound_service_ids: list[str] = []
    coordinators: list[HighScaleWorkerCoordinator] = []
    sweepers: list[HighScaleDeletionSweeper | None] = []
    for service_id in service_ids:
        source = get_source_for_service(service_id)
        if source is None or not source.get("bucket"):
            _worker_logger.warning(
                "high-scale worker skipping service without a usable FOS source; config refresh will retry",
                extra={"service_id": service_id},
            )
            continue
        try:
            cfg = app_config.load_config(service_id)
        except Exception:
            cfg = None
        coord_obj, sweeper_obj = _build_service_bindings(service_id, source, cfg)
        bindings_by_service[service_id] = (_credential_signature(cfg), coord_obj, sweeper_obj)
        bound_configs[service_id] = cfg
        bound_service_ids.append(service_id)
        coordinators.append(coord_obj)
        sweepers.append(sweeper_obj)

    interval_seconds = _worker_interval_for_configs(bound_configs.values())
    worker_loop: HighScaleWorkerLoop | None = None

    def _refresh_bindings() -> (
        tuple[
            tuple[tuple[str, HighScaleWorkerCoordinator], ...],
            tuple[tuple[str, HighScaleDeletionSweeper | None], ...],
        ]
        | None
    ):
        if explicit_service_ids:
            target_cfgs: dict[str, dict[str, Any] | None] = {
                sid: app_config.load_config(sid) for sid in explicit_service_ids
            }
            target_ids = explicit_service_ids
        else:
            all_cfgs = [cfg for cfg in app_config.list_configs() if isinstance(cfg, dict) and cfg.get("service_id")]
            target_cfgs = {str(cfg["service_id"]): cfg for cfg in all_cfgs}
            target_ids = tuple(target_cfgs.keys())
        if not target_ids:
            if not bindings_by_service:
                return None
            bindings_by_service.clear()
            bound_configs.clear()
            if worker_loop is not None:
                worker_loop._interval_seconds = _DEFAULT_WORKER_INTERVAL_SECONDS
            return ((), ())

        changed = set(target_ids) != set(bindings_by_service)
        new_bindings: dict[
            str, tuple[_BindingSignature, HighScaleWorkerCoordinator, HighScaleDeletionSweeper | None]
        ] = {}
        new_configs: dict[str, Mapping[str, Any] | None] = {}
        for sid in target_ids:
            cfg = target_cfgs.get(sid)
            sig = _credential_signature(cfg)
            existing = bindings_by_service.get(sid)
            if existing is not None and existing[0] == sig:
                new_bindings[sid] = existing
                new_configs[sid] = bound_configs.get(sid)
                continue
            clear_fos_client(sid)
            source = app_config.config_to_source(cfg) if cfg is not None else get_source_for_service(sid)
            if source is None or not source.get("bucket"):
                if existing is not None:
                    new_bindings[sid] = existing
                    new_configs[sid] = bound_configs.get(sid)
                continue
            if existing is None:
                control.initialize_owner(sid, owner="high_scale", source_cursor=initial_cursor)
            coord_obj, sweeper_obj = _build_service_bindings(sid, source, cfg)
            new_bindings[sid] = (sig, coord_obj, sweeper_obj)
            new_configs[sid] = cfg
            changed = True

        if not changed:
            return None
        bindings_by_service.clear()
        bindings_by_service.update(new_bindings)
        bound_configs.clear()
        bound_configs.update(new_configs)
        if worker_loop is not None:
            worker_loop._interval_seconds = _worker_interval_for_configs(bound_configs.values())
        return (
            tuple((sid, bindings_by_service[sid][1]) for sid in bindings_by_service),
            tuple((sid, bindings_by_service[sid][2]) for sid in bindings_by_service),
        )

    delete_close_callbacks: tuple[Callable[[], Any], ...] = ()
    if _supports_reaper_delete_marker(control):

        def _on_batch_deleted(table: str, batch_uuid: str) -> None:
            try:
                control.mark_reaper_batch_deleted((table,), batch_uuid)
            except Exception:
                _worker_logger.warning(
                    "high-scale reaper shared present cache delete marker failed",
                    extra={"table": table, "batch_uuid": batch_uuid},
                    exc_info=True,
                )

        # Hold a strong reference in the close callback because the listener registry uses weakrefs.
        delete_listener_ref: list[Callable[[str, str], None]] = [_on_batch_deleted]
        unregister_delete_listener = register_batch_delete_listener(_on_batch_deleted)

        def _unregister_delete_listener() -> None:
            unregister_delete_listener()
            delete_listener_ref.clear()

        delete_close_callbacks = (_unregister_delete_listener,)

    pages_per_tick = int(os.getenv("HIGH_SCALE_PAGES_PER_TICK", "0") or "0") or None
    publication_retry_interval = float(os.getenv("HIGH_SCALE_PUBLICATION_RETRY_INTERVAL_SECONDS", "30"))
    publication_retry_limit = int(os.getenv("HIGH_SCALE_PUBLICATION_RETRY_LIMIT", "4"))
    refresh_interval_seconds = float(os.getenv("HIGH_SCALE_CONFIG_REFRESH_SECONDS", "30"))
    worker_loop = _MultiServiceWorkerLoop(
        coordinators=tuple(zip(bound_service_ids, coordinators, strict=True)),
        deletion_sweepers=tuple(zip(bound_service_ids, sweepers, strict=True)),
        deletion_sweep_limit=deletion_sweep_limit,
        publication_reaper=publication_reaper,
        control_plane=control,
        domains=domains,
        interval_seconds=interval_seconds,
        pages_per_tick=pages_per_tick,
        service_weights=_weights_from_env(),
        publication_retry_interval_seconds=publication_retry_interval,
        publication_retry_limit=publication_retry_limit,
        refresh_fn=_refresh_bindings,
        refresh_interval_seconds=refresh_interval_seconds,
        close_callbacks=(clickhouse.close, *delete_close_callbacks),
    )
    return worker_loop


_MultiServiceWorkerLoop = HighScaleWorkerLoop


def _csv_env(name: str) -> tuple[str, ...]:
    return tuple(value.strip() for value in os.getenv(name, "").split(",") if value.strip())


def main() -> int:
    with closing_pg_pool():
        return _main()


def _main() -> int:
    os.environ.setdefault("METADATA_PG_POOL_MAX", "8")
    if os.environ.get("OTEL_EXPORTER") == "prometheus":
        try:
            from prometheus_client import start_http_server

            metrics_host = os.getenv("HIGH_SCALE_METRICS_HOST", "127.0.0.1")
            logging.info("Starting Prometheus metrics server on %s:8000", metrics_host)
            start_http_server(8000, addr=metrics_host)
        except Exception as e:
            logging.warning(f"Failed to start prometheus_client: {e}")
    parser = ArgumentParser(description="Run the bounded high-scale source worker")
    parser.add_argument("--once", action="store_true", help="process one bounded page per service and domain")
    parser.add_argument("--iterations", type=int, default=None)
    args = parser.parse_args()
    worker_threads = max(1, int(os.getenv("HIGH_SCALE_WORKER_THREADS", "1") or "1"))
    if worker_threads > 1 and not args.once and args.iterations is None:
        bg_threads: list[Thread] = []
        for idx in range(1, worker_threads):
            loop_worker = build_worker_from_environment(worker_suffix=f"-t{idx}")
            t = Thread(target=loop_worker.run, name=f"hs-worker-{idx}", daemon=True)
            t.start()
            bg_threads.append(t)
        build_worker_from_environment(worker_suffix="-t0").run()
        return 0
    build_worker_from_environment().run(max_iterations=1 if args.once else args.iterations)
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
