"""Deferred archive flush, pending payload cache, and canonical_digest publication replay."""

from __future__ import annotations

import base64
import inspect
import json
import logging
import os
import tempfile
import time
from collections import OrderedDict
from collections.abc import Mapping, Sequence
from dataclasses import dataclass, replace
from datetime import UTC, datetime
from pathlib import Path
from typing import Any, Protocol

from backend.high_scale.archive import (
    ArchiveManifest,
    ArchivePublication,
    ArchiveSourceObject,
    PublicationResult,
    _read_manifest_rows,
    event_digest,
    row_matches_serving_domain,
    write_batch_archive_checkpoint,
)
from backend.high_scale.ingest_controller import ngwaf_enrichment
from backend.high_scale.ingest_controller.fos_lister import (
    SourceObjectDescriptor,
    SourceObjectMissingError,
    SourceObjectReader,
)
from backend.high_scale.ingest_controller.ngwaf_enrichment import (
    _NGWAF_ENRICHMENT_KEY,
    _apply_high_scale_ngwaf_bots,
    _apply_ngwaf_bot,
    _enrich_high_scale_ngwaf_bots,
    _lookup_high_scale_ngwaf_bots,
    _mark_ngwaf_enrichment,
)
from backend.high_scale.query import MAX_DECOMPRESSED_OBJECT_BYTES
from backend.high_scale.query_service import DecodeResult, decode_source_object

logger = logging.getLogger("backend.high_scale.ingest_controller")


HIGH_SCALE_BATCH_DECODED_HARD_MAX_BYTES = 1024 * 1024 * 1024


def _resolve_batch_decoded_max_bytes() -> int:
    try:
        raw = int(os.environ.get("HIGH_SCALE_BATCH_DECODED_MAX_BYTES", 64 * 1024 * 1024))
    except ValueError:
        raw = 64 * 1024 * 1024
    return max(1, min(raw, HIGH_SCALE_BATCH_DECODED_HARD_MAX_BYTES))


HIGH_SCALE_PAGE_MAX_BYTES = 64 * 1024 * 1024
HIGH_SCALE_BATCH_DECODED_MAX_BYTES = _resolve_batch_decoded_max_bytes()
HIGH_SCALE_SNAPSHOT_DEFAULT_MAX_OBJECTS = 500
HIGH_SCALE_SNAPSHOT_DEFAULT_MAX_BYTES = 32 * 1024 * 1024
HIGH_SCALE_SNAPSHOT_CACHE_DEFAULT_MAX_BYTES = 32 * 1024 * 1024
_RUM_SIBLING_DOMAIN = {"rum_vitals": "rum_errors", "rum_errors": "rum_vitals"}
_PUBLICATION_RETRY_BACKOFF_SECONDS = 30.0
_PUBLICATION_RETRY_MAX_BACKOFF_SECONDS = 3600.0


@dataclass(frozen=True)
class SnapshotFlushResult:
    service_id: str
    domain: str
    manifest: ArchiveManifest | None
    sources_flushed: int
    rows_archived: int
    skipped_missing: int = 0


@dataclass(frozen=True)
class ArchiveRetryResult:
    acknowledged: int = 0
    failed: int = 0
    released_to_raw: int = 0


@dataclass(frozen=True)
class _ArchivedReplayBundle:
    events: list[dict[str, Any]]
    sibling_events: list[dict[str, Any]]
    native_sources: tuple[tuple[str, str, bytes], ...] | None = None
    ngwaf_bots: dict[str, tuple[Any, Any, Any]] | None = None


class _BatchDecodedLimitExceeded(ValueError):
    """Raised when cumulative decoded bytes across a batch exceed HIGH_SCALE_BATCH_DECODED_MAX_BYTES."""


def _decode_with_budget(
    archive_source: ArchiveSourceObject,
    payload: bytes,
    *,
    transform_version: str,
    domain: str,
    remaining_bytes: int,
) -> tuple[DecodeResult, int]:
    if remaining_bytes <= 0:
        raise _BatchDecodedLimitExceeded(
            f"high-scale batch decoded size exceeds maximum {HIGH_SCALE_BATCH_DECODED_MAX_BYTES}"
        )
    obj_limit = min(MAX_DECOMPRESSED_OBJECT_BYTES, remaining_bytes)
    try:
        decoded = decode_source_object(
            archive_source,
            payload,
            transform_version=transform_version,
            domain=domain,
            max_decompressed_bytes=obj_limit,
        )
    except ValueError as exc:
        if (
            remaining_bytes < MAX_DECOMPRESSED_OBJECT_BYTES
            and str(exc) == "Decompressed payload exceeds maximum allowed size"
        ):
            raise _BatchDecodedLimitExceeded(
                f"high-scale batch decoded size exceeds maximum {HIGH_SCALE_BATCH_DECODED_MAX_BYTES}"
            ) from exc
        raise
    decoded_bytes = getattr(decoded, "decoded_bytes", 0) or len(payload)
    if decoded_bytes > remaining_bytes:
        raise _BatchDecodedLimitExceeded(
            f"high-scale batch decoded size exceeds maximum {HIGH_SCALE_BATCH_DECODED_MAX_BYTES}"
        )
    return decoded, decoded_bytes


class _DeferredArchiveHost(Protocol):
    _ownership: Any
    _ledger: Any
    _control: Any
    _archive: ArchivePublication
    _worker_id: str
    _transform_version: str
    _schema_version: str
    _archive_epoch: int
    _retention_seconds: int
    _deletion_grace_seconds: int
    _lease_seconds: float
    _snapshot_cache_max_bytes: int
    _pending_payload_cache: OrderedDict[tuple[str, str, str], bytes]
    _pending_payload_cache_bytes: int
    _pending_decoded_cache: OrderedDict[tuple[str, str, str], tuple[list[dict[str, Any]], int, bool]]
    _pending_decoded_cache_bytes: int
    _publication_retry_backoff: dict[str, tuple[float, int]]

    def _pop_cached_payload(self, service_id: str, domain: str, object_key: str) -> bytes | None: ...
    def _pop_cached_decoded(
        self, service_id: str, domain: str, object_key: str
    ) -> tuple[list[dict[str, Any]], int, bool] | None: ...
    def _cached_payload_summary(self, service_id: str, domain: str) -> tuple[tuple[str, ...], int]: ...
    def _claim_unarchived_with_affinity(
        self,
        service_id: str,
        domain: str,
        *,
        expected_owner_epoch: int,
        limit: int,
        max_bytes: int,
        now: datetime,
        preferred_keys: tuple[str, ...],
        only_preferred: bool,
    ) -> tuple[Any, ...]: ...
    def _can_use_derived_rb(self) -> bool: ...
    def _publish_control_manifest(self, manifest: ArchiveManifest, owner_epoch: int) -> None: ...
    def _publish_manifest_publications(
        self,
        service_id: str,
        domain: str,
        manifest_id: str,
        owner_epoch: int,
        events: Sequence[dict[str, Any]],
        sibling_events: Sequence[dict[str, Any]],
        *,
        source_keys: Sequence[str] = (),
        native_sources: Sequence[tuple[str, str, bytes]] | None = None,
        native_ngwaf_bots: Mapping[str, tuple[Any, Any, Any]] | None = None,
        transform_version: str | None = None,
    ) -> tuple[PublicationResult, bool, str]: ...
    def _retry_archived_manifest(self, service_id: str, claim: Any, owner_epoch: int) -> str: ...
    def _rebuild_archived_events(
        self, manifest: ArchiveManifest
    ) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]: ...


def cache_pending_payloads(
    host: _DeferredArchiveHost,
    service_id: str,
    domain: str,
    sources_payloads: Sequence[tuple[SourceObjectDescriptor, bytes]],
    decoded_by_key: Mapping[str, tuple[list[dict[str, Any]], int, bool]] | None = None,
) -> None:
    max_bytes = host._snapshot_cache_max_bytes
    if max_bytes <= 0:
        return
    decoded_max_bytes = HIGH_SCALE_BATCH_DECODED_MAX_BYTES
    for desc, payload in sources_payloads:
        cache_key = (service_id, domain, desc.object_key)
        if cache_key in host._pending_payload_cache:
            host._pending_payload_cache.move_to_end(cache_key)
            if cache_key in host._pending_decoded_cache:
                host._pending_decoded_cache.move_to_end(cache_key)
            continue
        size = len(payload)
        if size > max_bytes:
            continue
        while host._pending_payload_cache and (host._pending_payload_cache_bytes + size > max_bytes):
            evicted_key, evicted = host._pending_payload_cache.popitem(last=False)
            host._pending_payload_cache_bytes = max(0, host._pending_payload_cache_bytes - len(evicted))
            evicted_dec = host._pending_decoded_cache.pop(evicted_key, None)
            if evicted_dec is not None:
                host._pending_decoded_cache_bytes = max(0, host._pending_decoded_cache_bytes - evicted_dec[1])
        host._pending_payload_cache[cache_key] = payload
        host._pending_payload_cache_bytes += size
        if decoded_by_key is not None and desc.object_key in decoded_by_key:
            archive_rows, dec_bytes, enriched = decoded_by_key[desc.object_key]
            if dec_bytes <= decoded_max_bytes:
                while host._pending_decoded_cache and (
                    host._pending_decoded_cache_bytes + dec_bytes > decoded_max_bytes
                ):
                    _, evicted_dec = host._pending_decoded_cache.popitem(last=False)
                    host._pending_decoded_cache_bytes = max(0, host._pending_decoded_cache_bytes - evicted_dec[1])
                host._pending_decoded_cache[cache_key] = (archive_rows, dec_bytes, enriched)
                host._pending_decoded_cache_bytes += dec_bytes


def pop_cached_payload(
    host: _DeferredArchiveHost,
    service_id: str,
    domain: str,
    object_key: str,
) -> bytes | None:
    payload = host._pending_payload_cache.pop((service_id, domain, object_key), None)
    if payload is not None:
        host._pending_payload_cache_bytes = max(0, host._pending_payload_cache_bytes - len(payload))
    return payload


def pop_cached_decoded(
    host: _DeferredArchiveHost,
    service_id: str,
    domain: str,
    object_key: str,
) -> tuple[list[dict[str, Any]], int, bool] | None:
    entry = host._pending_decoded_cache.pop((service_id, domain, object_key), None)
    if entry is not None:
        host._pending_decoded_cache_bytes = max(0, host._pending_decoded_cache_bytes - entry[1])
    return entry


def cached_payload_summary(
    host: _DeferredArchiveHost,
    service_id: str,
    domain: str,
) -> tuple[tuple[str, ...], int]:
    keys: list[str] = []
    total_bytes = 0
    for (sid, dom, obj_key), payload in host._pending_payload_cache.items():
        if sid == service_id and dom == domain:
            keys.append(obj_key)
            total_bytes += len(payload)
    return tuple(keys), total_bytes


def claim_unarchived_with_affinity(
    host: _DeferredArchiveHost,
    service_id: str,
    domain: str,
    *,
    expected_owner_epoch: int,
    limit: int,
    max_bytes: int,
    now: datetime,
    preferred_keys: tuple[str, ...],
    only_preferred: bool,
) -> tuple[Any, ...]:
    if host._control is None:
        raise RuntimeError("archive claims with affinity require a control plane")
    claim_fn: Any = host._control.claim_unarchived_appended_sources
    params: Mapping[str, Any]
    try:
        params = inspect.signature(claim_fn).parameters
    except (TypeError, ValueError):
        params = {}
    if "preferred_keys" in params and "only_preferred" in params:
        return claim_fn(
            service_id,
            domain,
            host._worker_id,
            expected_owner_epoch=expected_owner_epoch,
            lease_seconds=host._lease_seconds,
            limit=limit,
            max_bytes=max_bytes,
            now=now,
            preferred_keys=preferred_keys,
            only_preferred=only_preferred,
        )
    return claim_fn(
        service_id,
        domain,
        host._worker_id,
        expected_owner_epoch=expected_owner_epoch,
        lease_seconds=host._lease_seconds,
        limit=limit,
        max_bytes=max_bytes,
        now=now,
    )


def flush_archive_snapshot(
    host: _DeferredArchiveHost,
    *,
    service_id: str,
    domain: str,
    reader: SourceObjectReader,
    snapshot_interval_minutes: int = 5,
    force: bool = False,
    now: datetime | None = None,
    max_objects: int | None = None,
    max_bytes: int | None = None,
) -> SnapshotFlushResult:
    """Flush accumulated 'appended' sources for *(service_id, domain)* into one consolidated archive."""
    owner = host._control.owner(service_id) if host._control is not None else host._ownership.get(service_id)
    if owner.current_owner != "high_scale":
        return SnapshotFlushResult(service_id, domain, None, 0, 0, 0)

    observed = (now or datetime.now(UTC)).astimezone(UTC)
    resolved_max_objects = (
        max(1, int(max_objects))
        if max_objects is not None
        else max(
            1,
            int(os.getenv("HIGH_SCALE_SNAPSHOT_MAX_OBJECTS", str(HIGH_SCALE_SNAPSHOT_DEFAULT_MAX_OBJECTS))),
        )
    )
    resolved_max_bytes = min(
        HIGH_SCALE_PAGE_MAX_BYTES,
        max(1, int(max_bytes))
        if max_bytes is not None
        else max(
            1,
            int(os.getenv("HIGH_SCALE_SNAPSHOT_MAX_BYTES", str(HIGH_SCALE_SNAPSHOT_DEFAULT_MAX_BYTES))),
        ),
    )

    source_store = host._control if host._control is not None else host._ledger
    count, total_bytes, oldest_at = source_store.unarchived_appended_summary(service_id, domain)
    if count <= 0:
        return SnapshotFlushResult(service_id, domain, None, 0, 0, 0)

    cached_keys, cached_bytes = host._cached_payload_summary(service_id, domain)
    snapshot_interval_s = max(1, int(snapshot_interval_minutes)) * 60
    orphan_grace_s = snapshot_interval_s + 60
    elapsed = 0.0
    if oldest_at is not None:
        oldest_utc = (oldest_at if oldest_at.tzinfo else oldest_at.replace(tzinfo=UTC)).astimezone(UTC)
        elapsed = (observed - oldest_utc).total_seconds()

    if not force and count < resolved_max_objects and total_bytes < resolved_max_bytes:
        if oldest_at is not None and elapsed < snapshot_interval_s:
            return SnapshotFlushResult(service_id, domain, None, 0, 0, 0)

    if host._control is not None:
        if not force and oldest_at is not None and elapsed < orphan_grace_s:
            if cached_keys:
                only_pref = count < resolved_max_objects * 2 and total_bytes < resolved_max_bytes * 2
                if only_pref and (
                    len(cached_keys) < resolved_max_objects
                    and cached_bytes < resolved_max_bytes
                    and elapsed < snapshot_interval_s
                ):
                    return SnapshotFlushResult(service_id, domain, None, 0, 0, 0)
                claimed = host._claim_unarchived_with_affinity(
                    service_id,
                    domain,
                    expected_owner_epoch=owner.owner_epoch,
                    limit=resolved_max_objects,
                    max_bytes=resolved_max_bytes,
                    now=observed,
                    preferred_keys=cached_keys,
                    only_preferred=only_pref,
                )
            elif count < resolved_max_objects * 2 and total_bytes < resolved_max_bytes * 2:
                return SnapshotFlushResult(service_id, domain, None, 0, 0, 0)
            else:
                claimed = host._claim_unarchived_with_affinity(
                    service_id,
                    domain,
                    expected_owner_epoch=owner.owner_epoch,
                    limit=resolved_max_objects,
                    max_bytes=resolved_max_bytes,
                    now=observed,
                    preferred_keys=(),
                    only_preferred=False,
                )
        else:
            claimed = host._claim_unarchived_with_affinity(
                service_id,
                domain,
                expected_owner_epoch=owner.owner_epoch,
                limit=resolved_max_objects,
                max_bytes=resolved_max_bytes,
                now=observed,
                preferred_keys=cached_keys,
                only_preferred=False,
            )
    else:
        claimed = host._ledger.unarchived_appended_sources(
            service_id,
            domain,
            limit=resolved_max_objects,
            max_bytes=resolved_max_bytes,
        )
    if not claimed:
        return SnapshotFlushResult(service_id, domain, None, 0, 0, 0)

    claimed_keys = tuple(rec.object_key for rec in claimed)
    skipped_missing = 0
    try:
        source_batches: list[tuple[ArchiveSourceObject, list[dict[str, Any]]]] = []
        valid_recs: list[Any] = []
        all_events: list[dict[str, Any]] = []
        unenriched_batches: list[list[dict[str, Any]]] = []
        total_archive_rows = 0
        cumulative_decoded_bytes = 0

        for idx, rec in enumerate(claimed):
            remaining_decoded = HIGH_SCALE_BATCH_DECODED_MAX_BYTES - cumulative_decoded_bytes
            cached_key = (service_id, domain, rec.object_key)
            peek_decoded = host._pending_decoded_cache.get(cached_key)
            if peek_decoded is not None:
                if peek_decoded[1] > remaining_decoded and valid_recs:
                    deferred_keys = tuple(r.object_key for r in claimed[idx:])
                    claimed_keys = tuple(r.object_key for r in valid_recs)
                    if host._control is not None and deferred_keys:
                        host._control.release_unarchived_appended_sources(
                            service_id,
                            deferred_keys,
                            worker_id=host._worker_id,
                            error="deferred: snapshot decoded byte budget reached",
                        )
                    break
                cached_decoded = host._pop_cached_decoded(service_id, domain, rec.object_key)
                payload = host._pop_cached_payload(service_id, domain, rec.object_key)
                if cached_decoded is not None:
                    archive_rows, decoded_bytes, enriched = cached_decoded
                    size_bytes = len(payload) if payload is not None else int(getattr(rec, "size_bytes", 0) or 0)
                    archive_src = ArchiveSourceObject(
                        service_id=service_id,
                        domain=domain,
                        object_key=rec.object_key,
                        checksum=rec.checksum,
                        size_bytes=size_bytes,
                        version=rec.version,
                    )
                    cumulative_decoded_bytes += decoded_bytes
                    total_archive_rows += len(archive_rows)
                    if domain == "request" and not enriched:
                        all_events.extend(r for r in archive_rows if r.get("_record_kind") == "event")
                        unenriched_batches.append(archive_rows)
                    source_batches.append((archive_src, archive_rows))
                    valid_recs.append(rec)
                    continue
            else:
                payload = host._pop_cached_payload(service_id, domain, rec.object_key)

            if payload is None:
                try:
                    payload = reader.read_source_object(service_id, domain, rec.object_key)
                except SourceObjectMissingError as exc:
                    skipped_missing += 1
                    if host._control is not None:
                        host._control.mark_source_missing(
                            service_id,
                            rec.object_key,
                            expected_owner="high_scale",
                            expected_owner_epoch=owner.owner_epoch,
                            error=str(exc),
                        )
                    elif hasattr(host._ledger, "mark_source_missing"):
                        host._ledger.mark_source_missing(service_id, rec.object_key, error=str(exc))
                    logger.error(
                        "high-scale snapshot flush skipped missing source",
                        extra={"service_id": service_id, "domain": domain, "object_key": rec.object_key},
                    )
                    continue

            archive_src = ArchiveSourceObject(
                service_id=service_id,
                domain=domain,
                object_key=rec.object_key,
                checksum=rec.checksum,
                size_bytes=len(payload),
                version=rec.version,
            )
            try:
                decoded, decoded_bytes = _decode_with_budget(
                    archive_src,
                    payload,
                    transform_version=host._transform_version,
                    domain=domain,
                    remaining_bytes=remaining_decoded,
                )
            except _BatchDecodedLimitExceeded:
                if not valid_recs:
                    raise
                deferred_keys = tuple(r.object_key for r in claimed[idx:])
                claimed_keys = tuple(r.object_key for r in valid_recs)
                if host._control is not None and deferred_keys:
                    host._control.release_unarchived_appended_sources(
                        service_id,
                        deferred_keys,
                        worker_id=host._worker_id,
                        error="deferred: snapshot decoded byte budget reached",
                    )
                break
            cumulative_decoded_bytes += decoded_bytes
            archive_rows = [dict(row, _record_kind="event") for row in decoded.events]
            archive_rows.extend(
                {
                    "_record_kind": "dead_letter",
                    "source_object_key": dl.source_object_key,
                    "line_ordinal": dl.line_ordinal,
                    "raw_line_base64": dl.raw_line_base64,
                    "reason": dl.reason,
                }
                for dl in decoded.dead_letters
            )
            total_archive_rows += len(archive_rows)
            if domain == "request":
                all_events.extend(decoded.events)
                unenriched_batches.append(archive_rows)
            source_batches.append((archive_src, archive_rows))
            valid_recs.append(rec)

        if total_archive_rows == 0:
            for rec in valid_recs:
                skipped_missing += 1
                if host._control is not None:
                    host._control.mark_source_missing(
                        service_id,
                        rec.object_key,
                        expected_owner="high_scale",
                        expected_owner_epoch=owner.owner_epoch,
                        error="empty source object (0 rows)",
                    )
                elif hasattr(host._ledger, "mark_source_missing"):
                    host._ledger.mark_source_missing(service_id, rec.object_key, error="empty source object (0 rows)")
            return SnapshotFlushResult(service_id, domain, None, 0, 0, skipped_missing)

        if domain == "request" and unenriched_batches:
            ngwaf_bots = _lookup_high_scale_ngwaf_bots(all_events)
            all_events.clear()
            for rows in unenriched_batches:
                _mark_ngwaf_enrichment(rows, ngwaf_bots)
        else:
            all_events.clear()

        discovered_times = [
            (dt if dt.tzinfo else dt.replace(tzinfo=UTC)).astimezone(UTC)
            for rec in valid_recs
            if (dt := getattr(rec, "discovered_at", None)) is not None
        ]
        coverage_start = min(discovered_times, default=observed)
        if coverage_start > observed:
            coverage_start = observed

        with tempfile.TemporaryDirectory(prefix="high-scale-snapshot-") as root:
            local_manifest = write_batch_archive_checkpoint(
                Path(root),
                service_id=service_id,
                domain=domain,
                source_batches=source_batches,
                archive_epoch=host._archive_epoch,
                schema_version=host._schema_version,
                transform_version=host._transform_version,
                coverage_start=coverage_start,
                coverage_end=observed,
                retention_seconds=host._retention_seconds,
                deletion_grace_seconds=host._deletion_grace_seconds,
            )
            source_batches.clear()
            artifact = Path(local_manifest.artifact.uri.removeprefix("file://")).read_bytes()
            manifest = replace(
                local_manifest,
                artifact=replace(
                    local_manifest.artifact,
                    uri=f"s3://archive/{local_manifest.manifest_id}.parquet",
                ),
            )
            found_in_control = False
            if host._control is not None:
                try:
                    manifest = host._control.archive_manifest(manifest.manifest_id).manifest
                    found_in_control = True
                except KeyError:
                    pass
            if isinstance(host._archive, ArchivePublication):
                host._archive.publish(
                    manifest, artifact, skip_precheck=(host._control is not None and not found_in_control)
                )
            else:
                host._archive.publish(manifest, artifact)
            del artifact

        if host._control is not None:
            host._publish_control_manifest(manifest, owner.owner_epoch)
            host._control.attach_archive_manifest_to_sources(
                service_id,
                tuple(rec.object_key for rec in valid_recs),
                manifest_id=manifest.manifest_id,
                expected_owner_epoch=owner.owner_epoch,
                worker_id=host._worker_id,
            )
        else:
            for rec in valid_recs:
                host._ledger.mark_archived(
                    service_id,
                    rec.object_key,
                    rec.lease_generation,
                    manifest.manifest_id,
                    owner.owner_epoch,
                )
                host._ledger.acknowledge(service_id, rec.object_key, manifest.manifest_id)

        return SnapshotFlushResult(
            service_id=service_id,
            domain=domain,
            manifest=manifest,
            sources_flushed=len(valid_recs),
            rows_archived=manifest.artifact.row_count,
            skipped_missing=skipped_missing,
        )
    except Exception as exc:
        if host._control is not None:
            try:
                host._control.release_unarchived_appended_sources(
                    service_id,
                    claimed_keys,
                    worker_id=host._worker_id,
                    error=str(exc),
                )
            except Exception:
                logger.warning(
                    "high-scale snapshot flush failed to release claimed sources",
                    extra={"service_id": service_id, "domain": domain},
                    exc_info=True,
                )
        raise


def hold_sources_on_archive(
    host: _DeferredArchiveHost,
    service_id: str,
    object_keys: Sequence[str],
    manifest_id: str,
    owner_epoch: int,
    error: str,
    tokens_by_key: Mapping[str, Any],
) -> None:
    control: Any = host._control
    if hasattr(control, "bind_sources_to_archive_manifest"):
        control.bind_sources_to_archive_manifest(
            service_id,
            object_keys,
            manifest_id=manifest_id,
            expected_owner_epoch=owner_epoch,
            error=error,
            claim_tokens=tuple(tokens_by_key[key] for key in object_keys if key in tokens_by_key),
        )
    elif hasattr(control, "fail_sources_batch"):
        control.fail_sources_batch(
            service_id,
            object_keys,
            expected_owner_epoch=owner_epoch,
            error=error,
            claim_tokens=tuple(tokens_by_key[key] for key in object_keys if key in tokens_by_key),
        )


def retry_archived_publications(
    host: _DeferredArchiveHost,
    service_id: str,
    *,
    limit: int = 4,
    min_idle_seconds: float = 30.0,
) -> ArchiveRetryResult:
    """Republish committed manifests whose publication failed, from the archive artifact, under their original ids."""
    control: Any = host._control
    if control is None or not hasattr(control, "claim_archived_publication_retries"):
        return ArchiveRetryResult()
    owner = control.owner(service_id)
    if owner.current_owner != "high_scale":
        return ArchiveRetryResult()
    clock = time.monotonic()
    for manifest_id, (not_before, _) in tuple(host._publication_retry_backoff.items()):
        if not_before + _PUBLICATION_RETRY_MAX_BACKOFF_SECONDS < clock:
            del host._publication_retry_backoff[manifest_id]
    claims = control.claim_archived_publication_retries(
        service_id,
        host._worker_id,
        expected_owner_epoch=owner.owner_epoch,
        lease_seconds=host._lease_seconds,
        min_idle_seconds=min_idle_seconds,
        limit=limit,
        exclude_manifest_ids=tuple(
            mid for mid, (not_before, _) in host._publication_retry_backoff.items() if not_before > clock
        ),
    )
    acknowledged = failed = released = 0
    for claim in claims:
        outcome = host._retry_archived_manifest(service_id, claim, owner.owner_epoch)
        acknowledged += outcome == "acknowledged"
        failed += outcome == "failed"
        released += outcome == "released"
    return ArchiveRetryResult(acknowledged, failed, released)


def retry_archived_manifest(
    host: _DeferredArchiveHost,
    service_id: str,
    claim: Any,
    owner_epoch: int,
) -> str:
    control: Any = host._control
    manifest_id = claim.manifest_id
    log_extra = {"service_id": service_id, "manifest_id": manifest_id, "sources": len(claim.object_keys)}
    manifest = control.archive_manifest(manifest_id).manifest
    include_native = manifest.domain == "request" and host._can_use_derived_rb()
    try:
        bundle = rebuild_archived_replay_bundle(host, manifest, include_native_sources=include_native)
    except (ValueError, KeyError, TypeError) as exc:
        logger.error(
            "high-scale archive publication retry cannot read archive; returning sources to raw ingest",
            extra={**log_extra, "error": str(exc)},
        )
        control.unbind_archived_sources(
            service_id,
            manifest_id,
            host._worker_id,
            expected_owner_epoch=owner_epoch,
            error=f"archive manifest {manifest_id} is not replayable: {exc}",
        )
        host._publication_retry_backoff.pop(manifest_id, None)
        return "released"
    except Exception as exc:
        logger.exception("high-scale archive publication retry could not read archive", extra=log_extra)
        failure = str(exc)
    else:
        try:
            _, derived_ok, derived_err = host._publish_manifest_publications(
                service_id,
                manifest.domain,
                manifest_id,
                claim.publication_epoch,
                bundle.events,
                bundle.sibling_events,
                source_keys=tuple(entry.key for entry in manifest.sources),
                native_sources=bundle.native_sources,
                native_ngwaf_bots=bundle.ngwaf_bots,
                transform_version=manifest.artifact.transform_version,
            )
        except Exception as exc:
            logger.exception("high-scale archive publication retry failed", extra=log_extra)
            failure = str(exc)
        else:
            if derived_ok:
                control.acknowledge_sources_batch(
                    service_id,
                    claim.object_keys,
                    manifest_id=manifest_id,
                    expected_owner_epoch=owner_epoch,
                    claim_tokens=claim.claim_tokens,
                    domain=manifest.domain,
                )
                host._publication_retry_backoff.pop(manifest_id, None)
                logger.info("high-scale archive publication retry acknowledged sources", extra=log_extra)
                return "acknowledged"
            failure = derived_err
    control.release_archived_publication_retry(
        service_id, manifest_id, host._worker_id, expected_owner_epoch=owner_epoch, error=failure
    )
    _, failures = host._publication_retry_backoff.get(manifest_id, (0.0, 0))
    delay = min(_PUBLICATION_RETRY_BACKOFF_SECONDS * 2**failures, _PUBLICATION_RETRY_MAX_BACKOFF_SECONDS)
    host._publication_retry_backoff[manifest_id] = (time.monotonic() + delay, failures + 1)
    return "failed"


def rebuild_archived_replay_bundle(
    host: _DeferredArchiveHost,
    manifest: ArchiveManifest,
    *,
    include_native_sources: bool = False,
) -> _ArchivedReplayBundle:
    """Re-decode archived source lines for replay, optionally capturing raw inputs for native finalize."""
    rows = _read_manifest_rows(manifest, host._archive)
    domain = manifest.domain
    sibling = _RUM_SIBLING_DOMAIN.get(domain)
    transform_version = manifest.artifact.transform_version
    rebuilt_rows: list[dict[str, Any]] = []
    events: list[dict[str, Any]] = []
    sibling_events: list[dict[str, Any]] = []
    markers: dict[tuple[str, int], str] = {}
    native_sources: list[tuple[str, str, bytes]] | None = (
        [] if (include_native_sources and domain == "request") else None
    )
    for entry in manifest.sources:
        lines: dict[int, bytes] = {}
        for row in rows[entry.row_start : entry.row_start + entry.row_count]:
            ordinal = int(row["line_ordinal"])
            if row.get("_record_kind") == "dead_letter":
                lines[ordinal] = base64.b64decode(row["raw_line_base64"])
                continue
            lines[ordinal] = str(row["raw_json"]).encode("utf-8")
            if row.get(_NGWAF_ENRICHMENT_KEY) is not None:
                markers[(entry.key, ordinal)] = str(row[_NGWAF_ENRICHMENT_KEY])
        payload = b"\n".join(lines.get(i, b"") for i in range(max(lines) + 1)) if lines else b""
        if native_sources is not None:
            native_sources.append((entry.key, entry.version or entry.checksum, payload))
        source = ArchiveSourceObject(
            manifest.service_id, domain, entry.key, entry.checksum, entry.size_bytes, entry.version
        )
        decoded = decode_source_object(source, payload, transform_version=transform_version, domain=domain)
        for event in decoded.events:
            row = dict(event, _record_kind="event")
            marker = markers.get((entry.key, int(event["line_ordinal"])))
            if marker is not None:
                row[_NGWAF_ENRICHMENT_KEY] = marker
            rebuilt_rows.append(row)
        rebuilt_rows.extend(
            {
                "_record_kind": "dead_letter",
                "source_object_key": item.source_object_key,
                "line_ordinal": item.line_ordinal,
                "raw_line_base64": item.raw_line_base64,
                "reason": item.reason,
            }
            for item in decoded.dead_letters
        )
        events.extend(decoded.events)
        if sibling is not None:
            sibling_decoded = decode_source_object(
                replace(source, domain=sibling), payload, transform_version=transform_version, domain=sibling
            )
            sibling_events.extend(e for e in sibling_decoded.events if row_matches_serving_domain(sibling, e))
    if event_digest(rebuilt_rows) != manifest.artifact.canonical_digest:
        raise ValueError("re-decoded archive rows do not match the committed manifest digest")
    ngwaf_bots: dict[str, tuple[Any, Any, Any]] | None = None
    if domain == "request":
        unmarked: list[dict[str, Any]] = []
        marked_bots: dict[str, tuple[Any, Any, Any] | None] = {}
        ngwaf_conflict = False
        for event in events:
            raw_wid = event.get("waf_req_id")
            if not raw_wid:
                continue
            wid = str(raw_wid)
            marker = markers.get((str(event["source_object_key"]), int(event["line_ordinal"])))
            if marker is None:
                unmarked.append(event)
                continue
            bot = json.loads(marker)
            if bot:
                _apply_ngwaf_bot(event, *bot)
                norm: tuple[Any, Any, Any] | None = (bot[0], bot[1], bot[2])
            else:
                norm = None
            if wid in marked_bots and marked_bots[wid] != norm:
                ngwaf_conflict = True
            else:
                marked_bots[wid] = norm
        if native_sources is not None:
            if unmarked and any(str(e["waf_req_id"]) in marked_bots for e in unmarked):
                ngwaf_conflict = True
            if ngwaf_conflict:
                native_sources = None
                if unmarked:
                    _enrich_high_scale_ngwaf_bots(tuple(unmarked))
            else:
                ngwaf_bots = {wid: bot for wid, bot in marked_bots.items() if bot is not None}
                unmarked_ids = list(dict.fromkeys(str(e["waf_req_id"]) for e in unmarked))
                if unmarked_ids:
                    unmarked_id_set = set(unmarked_ids)
                    fetched = {
                        wid: bot
                        for wid, bot in ngwaf_enrichment._lookup_high_scale_ngwaf_bots_by_ids(unmarked_ids).items()
                        if wid in unmarked_id_set
                    }
                    ngwaf_bots.update(fetched)
                    _apply_high_scale_ngwaf_bots(unmarked, fetched)
        elif unmarked:
            _enrich_high_scale_ngwaf_bots(tuple(unmarked))
    return _ArchivedReplayBundle(
        events=events,
        sibling_events=sibling_events,
        native_sources=tuple(native_sources) if native_sources is not None else None,
        ngwaf_bots=ngwaf_bots,
    )


def rebuild_archived_events(
    host: _DeferredArchiveHost,
    manifest: ArchiveManifest,
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
    """Re-decode the archived source lines so events match what the original ingest published.

    The rebuilt archive rows must reproduce the manifest's canonical digest, which proves the events are the
    ones the pending publications were built from; NGWAF enrichment is replayed from the archived marker.
    """
    bundle = rebuild_archived_replay_bundle(host, manifest, include_native_sources=False)
    return bundle.events, bundle.sibling_events
