"""Transactional Postgres control-plane state for the isolated high-scale slice."""

from __future__ import annotations

import contextlib
import contextvars
import logging
import time
from collections.abc import Callable, Iterable, Mapping
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass
from datetime import datetime
from typing import Any, Protocol

from backend import config
from backend.high_scale.archive import (
    ArchiveManifest,
    ArchivePublication,
    ArchiveState,
    ObjectStore,
)

logger = logging.getLogger("backend.high_scale.postgres_control")
from backend.high_scale.postgres_control.control_plane import ARCHIVE_EXPIRY_MARGIN_DAYS, _observed_utc


@dataclass(frozen=True)
class DeletionAuthorization:
    object_id: str
    manifest_id: str
    owner_epoch: int
    authorized_at: datetime


class ReplayLeaseChecker(Protocol):
    def active(self, manifest_id: str) -> bool: ...


class NoReplayLease:
    def active(self, manifest_id: str) -> bool:
        return False


class OwnerRecord(Protocol):
    current_owner: str
    owner_epoch: int


class OwnershipChecker(Protocol):
    def get(self, service_id: str) -> OwnerRecord: ...


class DeletionLedger(Protocol):
    """The narrow shape ``DeletionController`` needs from a ledger backend."""

    def authorize_source_delete(
        self, service_id: str, object_key: str, archive_manifest_id: str, *, current_owner_epoch: int
    ) -> Any: ...
    def mark_source_deleted(self, service_id: str, object_key: str, archive_manifest_id: str) -> None: ...


class DeletionController:
    def __init__(
        self,
        store: ObjectStore,
        publication: ArchivePublication,
        ledger: DeletionLedger,
        replay_leases: ReplayLeaseChecker | None = None,
        ownership: OwnershipChecker | None = None,
    ) -> None:
        self._store = store
        self._publication = publication
        self._ledger = ledger
        self._replay_leases = replay_leases or NoReplayLease()
        self._ownership = ownership
        self._verified_manifests: set[str] = set()

    def _verify_manifest_replayable(self, manifest_id: str) -> None:
        if manifest_id in self._verified_manifests:
            return
        check_fn = getattr(self._publication, "is_replayable_for_deletion", None)
        replayable = (
            bool(check_fn(manifest_id))
            if callable(check_fn) and type(self._publication).__name__ == "ArchivePublication"
            else bool(self._publication.is_replayable(manifest_id))
        )
        if not replayable:
            raise ValueError("archive copy is missing or incomplete")
        if len(self._verified_manifests) >= 4096:
            self._verified_manifests.clear()
        self._verified_manifests.add(manifest_id)

    def _check_delete_fences(self, manifest: ArchiveManifest, service_id: str, current_owner_epoch: int) -> None:
        if self._ownership is not None:
            owner = self._ownership.get(service_id)
            if owner.current_owner != "high_scale" or owner.owner_epoch != current_owner_epoch:
                raise ValueError("high-scale deletion is not authorized for this owner epoch")
        if self._replay_leases.active(manifest.manifest_id):
            raise ValueError("source deletion blocked by active replay lease")
        self._verify_manifest_replayable(manifest.manifest_id)

    @staticmethod
    def _is_key_eligible(manifest: ArchiveManifest, key: str, observed: datetime) -> bool:
        if manifest.sources and any(s.key == key for s in manifest.sources):
            return manifest.is_source_eligible_for_deletion(key, observed)
        return observed >= manifest.deletion_authorization_deadline

    def _mark_ledger_deleted(self, service_id: str, key: str, manifest_id: str, current_owner_epoch: int) -> None:
        try:
            self._ledger.mark_source_deleted(
                service_id,
                key,
                manifest_id,
                current_owner_epoch=current_owner_epoch,  # type: ignore[call-arg]
            )
        except TypeError:
            self._ledger.mark_source_deleted(service_id, key, manifest_id)

    def delete_source(
        self,
        manifest: ArchiveManifest,
        *,
        current_owner_epoch: int,
        object_key: str | None = None,
        now: datetime | None = None,
    ) -> None:
        observed = _observed_utc(now)
        manifest.validate()
        target_key = object_key or (manifest.source.object_key if manifest.source else manifest.sources[0].key)
        service_id = manifest.service_id or (manifest.source.service_id if manifest.source else "")
        if self._ownership is not None:
            owner = self._ownership.get(service_id)
            if owner.current_owner != "high_scale" or owner.owner_epoch != current_owner_epoch:
                raise ValueError("high-scale deletion is not authorized for this owner epoch")
        if not self._is_key_eligible(manifest, target_key, observed):
            raise ValueError("source deletion grace period has not elapsed")
        if self._replay_leases.active(manifest.manifest_id):
            raise ValueError("source deletion blocked by active replay lease")
        self._verify_manifest_replayable(manifest.manifest_id)
        self._ledger.authorize_source_delete(
            service_id, target_key, manifest.manifest_id, current_owner_epoch=current_owner_epoch
        )
        self._store.delete(target_key)
        self._mark_ledger_deleted(service_id, target_key, manifest.manifest_id, current_owner_epoch)
        if not manifest.sources:
            self._verified_manifests.discard(manifest.manifest_id)

    def delete_manifest_sources(
        self,
        manifest: ArchiveManifest,
        *,
        current_owner_epoch: int,
        source_keys: Iterable[str] | None = None,
        now: datetime | None = None,
        max_workers: int = 4,
    ) -> list[str]:
        observed = _observed_utc(now)
        manifest.validate()
        service_id = manifest.service_id or (manifest.source.service_id if manifest.source else "")
        self._check_delete_fences(manifest, service_id, current_owner_epoch)
        target_keys = set(source_keys) if source_keys is not None else {s.key for s in manifest.sources}
        if not target_keys and manifest.source:
            target_keys = {manifest.source.object_key}
        eligible_keys: list[str] = []
        for key in target_keys:
            with contextlib.suppress(KeyError):
                if self._is_key_eligible(manifest, key, observed):
                    eligible_keys.append(key)
        if not eligible_keys:
            return []
        authorize_batch = getattr(type(self._ledger), "authorize_source_deletes_batch", None)
        if callable(authorize_batch):
            try:
                authorized_keys = list(
                    self._ledger.authorize_source_deletes_batch(  # type: ignore[attr-defined]
                        service_id,
                        eligible_keys,
                        manifest.manifest_id,
                        current_owner_epoch=current_owner_epoch,
                        now=observed,
                    )
                )
            except ValueError:
                authorized_keys = []
        else:
            authorized_keys = []
            for key in eligible_keys:
                with contextlib.suppress(ValueError):
                    self._ledger.authorize_source_delete(
                        service_id, key, manifest.manifest_id, current_owner_epoch=current_owner_epoch
                    )
                    authorized_keys.append(key)
        if not authorized_keys:
            return []

        delete_many = getattr(self._store, "delete_many", None)
        if len(authorized_keys) > 1 and callable(delete_many):
            store_deleted = list(delete_many(authorized_keys))
        else:

            def _delete_from_store(key: str) -> tuple[str, bool]:
                try:
                    self._store.delete(key)
                    return (key, True)
                except Exception:
                    return (key, False)

            if len(authorized_keys) == 1 or max_workers <= 1:
                results = [_delete_from_store(k) for k in authorized_keys]
            else:
                with ThreadPoolExecutor(max_workers=min(max_workers, len(authorized_keys))) as executor:
                    results = list(executor.map(_delete_from_store, authorized_keys))
            store_deleted = [k for k, ok in results if ok]
        deleted: list[str] = []
        mark_batch = getattr(type(self._ledger), "mark_sources_deleted_batch", None)
        if store_deleted and callable(mark_batch):
            with contextlib.suppress(Exception):
                deleted = list(
                    self._ledger.mark_sources_deleted_batch(  # type: ignore[attr-defined]
                        service_id,
                        store_deleted,
                        manifest.manifest_id,
                        current_owner_epoch=current_owner_epoch,
                    )
                )
        else:
            for key in store_deleted:
                with contextlib.suppress(Exception):
                    self._mark_ledger_deleted(service_id, key, manifest.manifest_id, current_owner_epoch)
                    deleted.append(key)
        if source_keys is None and len(deleted) >= len(target_keys):
            self._verified_manifests.discard(manifest.manifest_id)
        return deleted


class PostgresDeletionLedger:
    """Adapts ``PostgresControlPlane`` to the ``DeletionLedger`` AND ``OwnershipChecker`` shapes."""

    def __init__(self, control: Any) -> None:
        self._control = control
        self._promoted_manifests: set[str] = set()

    def get(self, service_id: str) -> Any:
        return self._control.owner(service_id)

    def _promote_manifest(self, archive_manifest_id: str, current_owner_epoch: int) -> None:
        if archive_manifest_id in self._promoted_manifests:
            return
        with contextlib.suppress(ValueError):
            self._control.transition_archive_manifest(
                archive_manifest_id,
                expected_state=ArchiveState.MANIFEST_COMMITTED,
                next_state=ArchiveState.DELETION_ELIGIBLE,
                expected_owner_epoch=current_owner_epoch,
            )
        if len(self._promoted_manifests) >= 4096:
            self._promoted_manifests.clear()
        self._promoted_manifests.add(archive_manifest_id)

    def authorize_source_delete(
        self, service_id: str, object_key: str, archive_manifest_id: str, *, current_owner_epoch: int
    ) -> Any:
        self._promote_manifest(archive_manifest_id, current_owner_epoch)
        return self._control.authorize_source_delete(
            service_id, object_key, manifest_id=archive_manifest_id, expected_owner_epoch=current_owner_epoch
        )

    def authorize_source_deletes_batch(
        self,
        service_id: str,
        object_keys: list[str],
        archive_manifest_id: str,
        *,
        current_owner_epoch: int,
        now: datetime | None = None,
    ) -> list[str]:
        self._promote_manifest(archive_manifest_id, current_owner_epoch)
        return list(
            self._control.authorize_source_deletes_batch(
                service_id,
                object_keys,
                manifest_id=archive_manifest_id,
                expected_owner_epoch=current_owner_epoch,
                now=now,
            )
        )

    def mark_source_deleted(
        self, service_id: str, object_key: str, archive_manifest_id: str, *, current_owner_epoch: int | None = None
    ) -> None:
        owner_epoch = (
            current_owner_epoch if current_owner_epoch is not None else self._control.owner(service_id).owner_epoch
        )
        self._control.mark_source_deleted(
            service_id, object_key, manifest_id=archive_manifest_id, expected_owner_epoch=owner_epoch
        )

    def mark_sources_deleted_batch(
        self,
        service_id: str,
        object_keys: list[str],
        archive_manifest_id: str,
        *,
        current_owner_epoch: int | None = None,
    ) -> list[str]:
        owner_epoch = (
            current_owner_epoch if current_owner_epoch is not None else self._control.owner(service_id).owner_epoch
        )
        return list(
            self._control.mark_sources_deleted_batch(
                service_id,
                object_keys,
                manifest_id=archive_manifest_id,
                expected_owner_epoch=owner_epoch,
            )
        )


@dataclass(frozen=True)
class DeletionSweepResult:
    deleted: int
    skipped: int


class HighScaleArchiveExpirer:
    """Deletes archive artifacts once their data is past the service's retention (ClickHouse has expired it too).

    The archive is the only copy that can rebuild ClickHouse after a volume loss, because raw source objects are
    deleted once archived, so it is kept for the retention window and then removed. ``data_retention_days`` covers
    the request domain and ``rum_retention_days`` the RUM domains; 0 keeps a domain forever. A day of margin keeps
    the archive until after the matching ClickHouse TTL.
    """

    MARGIN_DAYS = ARCHIVE_EXPIRY_MARGIN_DAYS
    PRUNE_BUDGET_SECONDS = 5.0
    PRUNE_MAX_BATCHES = 10

    def __init__(
        self,
        *,
        control: Any,
        archive: ArchivePublication,
        retention_loader: Callable[[str], Mapping[str, int]] | None = None,
    ) -> None:
        self._control = control
        self._archive = archive
        self._retention_loader = retention_loader or _configured_domain_retention

    def expire(self, service_id: str, *, limit: int = 100) -> int:
        domain_retention = dict(self._retention_loader(service_id))
        retention = {d: (days + self.MARGIN_DAYS if days > 0 else 0) for d, days in domain_retention.items()}
        try:
            svc_cfg = config.load_config(service_id)
        except Exception:
            svc_cfg = None
        include_retained_sources = not config.resolve_raw_delete_after(svc_cfg)
        manifests = (
            self._control.expirable_archive_manifests(service_id, retention, limit=limit, include_retained_sources=True)
            if include_retained_sources
            else self._control.expirable_archive_manifests(service_id, retention, limit=limit)
        )
        expired = 0
        for manifest in manifests:
            try:
                self._archive.expire(manifest)
                self._control.mark_archive_expired(manifest.manifest_id)
            except Exception:
                logger.warning(
                    "high-scale archive expiry failed for manifest %s; retrying next sweep",
                    manifest.manifest_id,
                    exc_info=True,
                )
                continue
            expired += 1
        prune = getattr(self._control, "prune_expired_ledger_rows", None)
        if callable(prune):
            deadline = time.monotonic() + self.PRUNE_BUDGET_SECONDS
            total_pruned: dict[str, int] = {}
            batches = 0
            stale_pending_parents: tuple[str, ...] = ()
            stale_pending_domains: tuple[str, ...] = ()
            stale_parents_getter = getattr(self._control, "last_stale_pending_parents", None)
            stale_domains_getter = getattr(self._control, "last_stale_pending_domains", None)
            for _ in range(self.PRUNE_MAX_BATCHES):
                try:
                    pruned = prune(service_id, domain_retention, limit=limit)
                except Exception:
                    logger.warning(
                        "high-scale ledger retention prune failed for %s; retrying next sweep",
                        service_id,
                        exc_info=True,
                    )
                    break
                batches += 1
                if isinstance(pruned, Mapping):
                    for table, count in pruned.items():
                        key = str(table)
                        total_pruned[key] = total_pruned.get(key, 0) + int(count or 0)
                if callable(stale_parents_getter):
                    raw_parents = stale_parents_getter(service_id)
                    if isinstance(raw_parents, (list, tuple, set, frozenset)):
                        stale_pending_parents = tuple(sorted(str(d) for d in raw_parents))
                if callable(stale_domains_getter):
                    raw_domains = stale_domains_getter(service_id)
                    if isinstance(raw_domains, (list, tuple, set, frozenset)):
                        stale_pending_domains = tuple(sorted(str(d) for d in raw_domains))
                if (
                    not isinstance(pruned, Mapping)
                    or not any(int(v or 0) >= limit for v in pruned.values())
                    or time.monotonic() >= deadline
                ):
                    break
            if batches > 0 and (sum(total_pruned.values()) > 0 or stale_pending_parents or stale_pending_domains):
                log_fn = logger.warning if (stale_pending_parents or stale_pending_domains) else logger.info
                log_fn(
                    "high-scale ledger retention prune for %s: pruned=%s batches=%d "
                    "stale_pending_parents=%s stale_pending_domains=%s",
                    service_id,
                    total_pruned,
                    batches,
                    list(stale_pending_parents),
                    list(stale_pending_domains),
                    extra={
                        "service_id": service_id,
                        "pruned": total_pruned,
                        "batches": batches,
                        "stale_pending_parents": list(stale_pending_parents),
                        "stale_pending_domains": list(stale_pending_domains),
                    },
                )
        return expired


def _configured_domain_retention(service_id: str) -> dict[str, int]:
    sync_cfg = (config.load_config(service_id) or {}).get("provisioning", {}).get("cron_sync", {})
    data_days = int(sync_cfg.get("data_retention_days", 30))
    rum_days = int(sync_cfg.get("rum_retention_days", data_days))
    return {"request": data_days, "rum_vitals": rum_days, "rum_errors": rum_days}


def _has_service_lock(control: Any) -> bool:
    return control is not None and (
        getattr(type(control), "try_service_lock", None) is not None
        or "try_service_lock" in getattr(control, "__dict__", ())
    )


class HighScaleDeletionSweeper:
    """Periodically deletes raw source objects whose archive is durably verified and whose grace period has elapsed."""

    # A sweep runs once a minute across all workers, and a busy service lands more than one page of objects in that time.
    SWEEP_BUDGET_SECONDS = 20.0
    # Most of a batch's time is waiting on storage to prove its archive is there.
    SWEEP_THREADS = 4

    def __init__(
        self,
        *,
        control: Any,
        controller: DeletionController,
        archive_expirer: HighScaleArchiveExpirer | None = None,
        publication_reaper: Any | None = None,
        min_sweep_interval_seconds: float = 0.0,
    ) -> None:
        self._control = control
        self._controller = controller
        self._archive_expirer = archive_expirer
        self._publication_reaper = publication_reaper
        self._min_sweep_interval_seconds = float(min_sweep_interval_seconds)

    def sweep(self, *, service_id: str, limit: int = 100, now: datetime | None = None) -> DeletionSweepResult:
        has_slot_gate = getattr(
            type(self._control), "try_acquire_discovery_slot", None
        ) is not None or "try_acquire_discovery_slot" in getattr(self._control, "__dict__", ())
        has_service_lock = _has_service_lock(self._control)
        lock_ctx = (
            self._control.try_service_lock(service_id, "__deletion_sweep__")
            if has_service_lock
            else contextlib.nullcontext(True)
        )
        with lock_ctx as locked:
            if not locked:
                return DeletionSweepResult(0, 0)
            if self._min_sweep_interval_seconds > 0 and has_slot_gate:
                if not self._control.try_acquire_discovery_slot(
                    service_id,
                    "__deletion_sweep__",
                    min_interval_seconds=self._min_sweep_interval_seconds,
                ):
                    return DeletionSweepResult(0, 0)
            result = self._sweep_sources(service_id=service_id, limit=limit, now=now)
            if self._archive_expirer is not None:
                self._archive_expirer.expire(service_id, limit=limit)
            if self._publication_reaper is not None:
                try:
                    reaper_lock_ctx = (
                        self._control.try_service_lock(service_id, "__publication_reaper__")
                        if has_service_lock
                        else contextlib.nullcontext(True)
                    )
                    with reaper_lock_ctx as reaper_locked:
                        if not reaper_locked:
                            return result
                        if self._min_sweep_interval_seconds <= 0 and has_slot_gate:
                            raw_interval = getattr(self._publication_reaper, "_interval_seconds", None)
                            reaper_interval = (
                                float(raw_interval)
                                if isinstance(raw_interval, (int, float))
                                and not isinstance(raw_interval, bool)
                                and raw_interval > 0
                                else 60.0
                            )
                            if not self._control.try_acquire_discovery_slot(
                                service_id,
                                "__publication_reaper__",
                                min_interval_seconds=reaper_interval,
                            ):
                                return result
                        has_drain_bounded = (
                            getattr(type(self._publication_reaper), "drain_bounded", None) is not None
                            or "drain_bounded" in vars(self._publication_reaper)
                            or "drain_bounded" in (getattr(self._publication_reaper, "_mock_methods", None) or ())
                        )
                        if has_drain_bounded:
                            self._publication_reaper.drain_bounded(service_id)
                        else:
                            self._publication_reaper.maybe_reap(service_id)
                except Exception:
                    logger.warning("high-scale publication reaper failed; retrying next sweep", exc_info=True)
            return result

    def _sweep_sources(self, *, service_id: str, limit: int = 100, now: datetime | None = None) -> DeletionSweepResult:
        try:
            svc_cfg = config.load_config(service_id)
        except Exception:
            svc_cfg = None
        if not config.resolve_raw_delete_after(svc_cfg):
            return DeletionSweepResult(0, 0)
        deleted = skipped = 0
        deadline = time.monotonic() + self.SWEEP_BUDGET_SECONDS
        while True:
            sources = self._control.deletable_sources(service_id, limit=limit)
            page, kept = self._delete_page(sources, now=now)
            deleted += page.deleted
            skipped += page.skipped
            for reason, keys in kept.items():
                # Recorded, so the next page is other objects instead of these again.
                self._control.record_kept_sources(service_id, keys, reason=reason)
                logger.warning(
                    "high-scale raw deletion kept %d object(s) of %s for another hour: %s",
                    len(keys),
                    service_id,
                    reason,
                )
            progressed = page.deleted > 0 or bool(kept)
            if len(sources) < limit or not progressed or time.monotonic() >= deadline:
                return DeletionSweepResult(deleted, skipped)

    def _delete_page(
        self, sources: Iterable[Any], *, now: datetime | None
    ) -> tuple[DeletionSweepResult, dict[str, list[str]]]:
        """Deletes one page of sources, and returns the keys that must stay by reason."""
        manifest_to_keys: dict[str, list[str]] = {}
        for source in sources:
            manifest_id = getattr(source, "archive_manifest_id", None)
            if manifest_id:
                manifest_to_keys.setdefault(manifest_id, []).append(source.object_key)

        def _delete(manifest_id: str, keys: list[str]) -> tuple[int, str | None]:
            record = self._control.archive_manifest(manifest_id)
            try:
                deleted_keys = self._controller.delete_manifest_sources(
                    record.manifest, current_owner_epoch=record.owner_epoch, source_keys=keys, now=now
                )
            except ValueError as exc:
                return 0, str(exc)
            return len(deleted_keys), None

        deleted = skipped = 0
        kept: dict[str, list[str]] = {}
        with ThreadPoolExecutor(max_workers=self.SWEEP_THREADS, thread_name_prefix="hs-raw-delete") as pool:
            pending = [
                (keys, pool.submit(contextvars.copy_context().run, _delete, manifest_id, keys))
                for manifest_id, keys in manifest_to_keys.items()
            ]
            for keys, future in pending:
                count, reason = future.result()
                deleted += count
                skipped += len(keys) - count
                if reason is not None:
                    kept.setdefault(reason, []).extend(keys)
        return DeletionSweepResult(deleted, skipped), kept
