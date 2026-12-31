"""Owner-fenced high-scale batch ingest controller and worker page coordinator."""

from __future__ import annotations

import hashlib
import inspect
import logging
import os
import tempfile
import threading
from collections import OrderedDict
from collections.abc import Callable, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, replace
from datetime import UTC, datetime, timedelta
from pathlib import Path
from typing import TYPE_CHECKING, Any, Protocol

if TYPE_CHECKING:
    from backend.high_scale._native import FinalizedRequestObject, PreparedRequestBatch
    from backend.high_scale.cmcd import project_cmcd
    from backend.high_scale.query_service import DecodeResult
    from backend.high_scale.request_projections import RequestProjections, build_request_projections

from backend.core.clickhouse.constants import (
    assets_rollup_write_enabled,
    cmcd_rollup_write_enabled,
    effective_request_facts_v1_write_enabled,
    session_rollup_write_enabled,
    value_rollup_write_enabled,
)
from backend.high_scale._native import (
    PreEncodedDerivedTable,
    finalize_request_batch,
    native_abi_version,
    native_available,
    prepare_request_batch,
)
from backend.high_scale.archive import (
    ArchiveManifest,
    ArchivePublication,
    ArchiveSourceObject,
    ArchiveState,
    ClickHousePublication,
    HighScaleBatch,
    PublicationResult,
    PublicationStatus,
    build_batch_id_from_manifest_id,
    row_matches_serving_domain,
    write_batch_archive_checkpoint,
)
from backend.high_scale.archive.clickhouse_batch import (
    BaseClickHouseBatchAdapter,
    PreEncodedRequestFacts,
    publication_batch_uuid,
)
from backend.high_scale.ingest_controller.deferred_archive import (
    _RUM_SIBLING_DOMAIN,
    HIGH_SCALE_BATCH_DECODED_MAX_BYTES,
    HIGH_SCALE_PAGE_MAX_BYTES,
    HIGH_SCALE_SNAPSHOT_CACHE_DEFAULT_MAX_BYTES,
    MAX_DECOMPRESSED_OBJECT_BYTES,
    ArchiveRetryResult,
    SnapshotFlushResult,
    _BatchDecodedLimitExceeded,
    _decode_with_budget,
    cache_pending_payloads,
    cached_payload_summary,
    claim_unarchived_with_affinity,
    flush_archive_snapshot,
    hold_sources_on_archive,
    pop_cached_decoded,
    pop_cached_payload,
    rebuild_archived_events,
    retry_archived_manifest,
    retry_archived_publications,
)
from backend.high_scale.ingest_controller.fos_lister import (
    INITIAL_SOURCE_CURSOR,
    MAX_SOURCE_PAGE_SIZE,
    RUM_REINSPECTION_INTERVAL,
    RUM_SOURCE_DOMAINS,
    TERMINAL_SOURCE_CURSOR_PREFIX,
    S3SourceObjectLister,
    SourceObjectDescriptor,
    SourceObjectLister,
    SourceObjectMissingError,
    SourceObjectPage,
    SourceObjectReader,
    _forward_anchor,
)
from backend.high_scale.ingest_controller.ngwaf_enrichment import (
    _apply_high_scale_ngwaf_bots,
    _lookup_high_scale_ngwaf_bots,
    _lookup_high_scale_ngwaf_bots_by_ids,
    _mark_ngwaf_enrichment,
)
from backend.high_scale.ingest_controller.service import AggregateBatchAdapter, compute_dimension_counts
from backend.high_scale.sampling import _weighted_rollups_write_enabled

logger = logging.getLogger("backend.high_scale.ingest_controller")

HIGH_SCALE_DEFAULT_MAX_BATCH_OBJECTS = 50
HIGH_SCALE_DEFAULT_MAX_BATCH_BYTES = 6 * 1024 * 1024
HIGH_SCALE_DEFAULT_PUBLISH_MAX_WORKERS = 3
HIGH_SCALE_MAX_DEAD_LETTER_RATIO = 0.05
HIGH_SCALE_DEFAULT_DECODED_RATIO = 1.0
_MIN_DECODED_RATIO = 1.0
_MAX_DECODED_RATIO = 100.0
_DECODED_RATIO_EMA_ALPHA = 0.3


def _publish_max_workers(batch_count: int) -> int:
    if batch_count <= 1:
        return 1
    raw = os.getenv("HIGH_SCALE_PUBLISH_MAX_WORKERS", "").strip()
    if raw:
        try:
            limit = max(1, int(raw))
        except ValueError:
            logger.warning(
                "invalid HIGH_SCALE_PUBLISH_MAX_WORKERS=%r; using default %d",
                raw,
                HIGH_SCALE_DEFAULT_PUBLISH_MAX_WORKERS,
            )
            limit = HIGH_SCALE_DEFAULT_PUBLISH_MAX_WORKERS
    else:
        limit = HIGH_SCALE_DEFAULT_PUBLISH_MAX_WORKERS
    return min(limit, batch_count)


@dataclass(frozen=True)
class _FinalizedNativeRequest:
    finalized: FinalizedRequestObject
    used_derived_rb: bool
    derived_domains: tuple[str, ...]
    emit_assets: bool


class _StaleSourceClaimError(RuntimeError):
    """Raised when source claim renewal/verification fails before publish or visibility flip."""


def _has_control_method(control: Any, name: str) -> bool:
    return control is not None and (getattr(type(control), name, None) is not None or name in vars(control))


@dataclass(frozen=True)
class BatchIngestResult:
    manifest: ArchiveManifest | None
    publication: PublicationResult
    total_events: int
    quarantined_events: int
    sources_count: int
    derived_publication_complete: bool = True


def _build_ingest_publication_id(
    service_id: str,
    domain: str,
    sources_payloads: Sequence[tuple[SourceObjectDescriptor, bytes]],
    schema_version: str,
    transform_version: str,
) -> str:
    hasher = hashlib.sha256()
    hasher.update(f"{service_id}\x00{domain}\x00{schema_version}\x00{transform_version}\x00".encode())
    for object_key, checksum in sorted((desc.object_key, desc.checksum) for desc, _ in sources_payloads):
        hasher.update(f"{object_key}\x00{checksum}\x00".encode())
    return f"ingest-{hasher.hexdigest()[:40]}"


class HighScaleControlPlane(Protocol):
    def owner(self, service_id: str) -> Any: ...
    def discover_source(
        self,
        service_id: str,
        domain: str,
        object_key: str,
        checksum: str,
        *,
        size_bytes: int,
        version: str | None,
        expected_owner: str,
        expected_owner_epoch: int,
    ) -> Any: ...
    def claim_source(
        self,
        service_id: str,
        object_key: str,
        worker_id: str,
        *,
        expected_owner: str,
        expected_owner_epoch: int,
        lease_seconds: float,
        now: datetime | None,
    ) -> Any: ...
    def record_source_counts(
        self,
        service_id: str,
        object_key: str,
        *,
        accepted_rows: int,
        malformed_rows: int,
        expected_owner_epoch: int,
        decoded_bytes: int | None = None,
        log_lines: int | None = None,
    ) -> None: ...
    def register_archive_manifest(self, manifest: ArchiveManifest, *, owner_epoch: int) -> Any: ...
    def archive_manifest(self, manifest_id: str) -> Any: ...
    def transition_archive_manifest(
        self, manifest_id: str, *, expected_state: ArchiveState, next_state: ArchiveState, expected_owner_epoch: int
    ) -> Any: ...
    def claim_sources_batch(
        self,
        service_id: str,
        object_keys: Sequence[str],
        worker_id: str,
        lease_seconds: float = 300.0,
        expected_owner_epoch: int = 1,
        *,
        expected_owner: str | None = None,
        now: datetime | None = None,
    ) -> tuple[Any, ...]: ...
    def acknowledge_sources_batch(
        self,
        service_id: str,
        object_keys: Sequence[str],
        *,
        manifest_id: str,
        expected_owner_epoch: int,
        claim_tokens: Sequence[Any],
        next_cursor: str | None = None,
        domain: str = "request",
        partition_id: str = "default",
    ) -> None: ...
    def mark_source_missing(
        self,
        service_id: str,
        object_key: str,
        *,
        expected_owner: str,
        expected_owner_epoch: int,
        error: str,
        now: datetime | None = None,
    ) -> Any: ...
    def mark_sources_appended_batch(
        self,
        service_id: str,
        object_keys: Sequence[str],
        *,
        expected_owner_epoch: int,
        claim_tokens: Sequence[Any],
        next_cursor: str | None = None,
        domain: str = "request",
        partition_id: str = "default",
    ) -> None: ...
    def unarchived_appended_summary(self, service_id: str, domain: str) -> tuple[int, int, datetime | None]: ...
    def claim_unarchived_appended_sources(
        self,
        service_id: str,
        domain: str,
        worker_id: str,
        *,
        expected_owner_epoch: int,
        lease_seconds: float = 300.0,
        limit: int = 500,
        max_bytes: int | None = None,
        now: datetime | None = None,
    ) -> tuple[Any, ...]: ...
    def release_unarchived_appended_sources(
        self,
        service_id: str,
        object_keys: Sequence[str],
        *,
        worker_id: str,
        error: str | None = None,
    ) -> None: ...
    def attach_archive_manifest_to_sources(
        self,
        service_id: str,
        object_keys: Sequence[str],
        *,
        manifest_id: str,
        expected_owner_epoch: int,
        worker_id: str | None = None,
    ) -> None: ...
    def fail_sources_batch(
        self,
        service_id: str,
        object_keys: Sequence[str],
        *,
        expected_owner_epoch: int,
        error: str,
        claim_tokens: Sequence[Any],
    ) -> None: ...


class HighScaleIngestController:
    """Coordinates idempotent, owner-fenced source-object batch ingest."""

    batch_capable: bool = True

    def __init__(
        self,
        *,
        ownership: Any = None,
        ledger: Any = None,
        control_plane: HighScaleControlPlane | None = None,
        archive: ArchivePublication,
        serving: ClickHousePublication,
        worker_id: str,
        aggregates: Any | None = None,
        transform_version: str = "normalize.v1",
        schema_version: str = "archive.v1",
        archive_epoch: int = 0,
        retention_seconds: int = 0,
        deletion_grace_seconds: int = 900,
        lease_seconds: float = 300.0,
        defer_archive_flush: bool = False,
        snapshot_cache_max_bytes: int | None = None,
    ) -> None:
        if not worker_id:
            raise ValueError("worker identity is required")
        if lease_seconds <= 0:
            raise ValueError("lease duration must be positive")
        if control_plane is None and (ownership is None or ledger is None):
            raise ValueError("control_plane or both ownership and ledger are required")
        self._ownership: Any = ownership if ownership is not None else control_plane
        self._ledger: Any = ledger if ledger is not None else control_plane
        self._control = control_plane
        self._archive = archive
        self._serving = serving
        self._aggregates = aggregates
        self._worker_id = worker_id
        self._transform_version = transform_version
        self._schema_version = schema_version
        self._archive_epoch = archive_epoch
        self._retention_seconds = retention_seconds
        self._deletion_grace_seconds = deletion_grace_seconds
        self._lease_seconds = lease_seconds
        self._defer_archive_flush = bool(defer_archive_flush)
        self._snapshot_cache_max_bytes = (
            max(0, int(snapshot_cache_max_bytes))
            if snapshot_cache_max_bytes is not None
            else max(
                0,
                int(
                    os.getenv(
                        "HIGH_SCALE_SNAPSHOT_CACHE_MAX_BYTES",
                        str(HIGH_SCALE_SNAPSHOT_CACHE_DEFAULT_MAX_BYTES),
                    )
                ),
            )
        )
        self._pending_payload_cache: OrderedDict[tuple[str, str, str], bytes] = OrderedDict()
        self._pending_payload_cache_bytes = 0
        self._pending_decoded_cache: OrderedDict[tuple[str, str, str], tuple[list[dict[str, Any]], int, bool]] = (
            OrderedDict()
        )
        self._pending_decoded_cache_bytes = 0
        self._publication_retry_backoff: dict[str, tuple[float, int]] = {}
        self._decoded_ratio_lock = threading.Lock()
        self._decoded_ratios: dict[tuple[str, str], float] = {}

    def estimated_decoded_ratio(self, service_id: str, domain: str) -> float:
        with self._decoded_ratio_lock:
            return self._decoded_ratios.get((service_id, domain), HIGH_SCALE_DEFAULT_DECODED_RATIO)

    def observed_decoded_ratio(self, service_id: str, domain: str) -> float | None:
        with self._decoded_ratio_lock:
            return self._decoded_ratios.get((service_id, domain))

    def _record_decoded_ratio(self, service_id: str, domain: str, compressed_bytes: int, decoded_bytes: int) -> None:
        if compressed_bytes <= 0 or decoded_bytes <= 0:
            return
        observed = max(_MIN_DECODED_RATIO, min(_MAX_DECODED_RATIO, decoded_bytes / compressed_bytes))
        key = (service_id, domain)
        with self._decoded_ratio_lock:
            prev = self._decoded_ratios.get(key)
            if prev is None:
                self._decoded_ratios[key] = observed
            else:
                self._decoded_ratios[key] = (
                    prev * (1.0 - _DECODED_RATIO_EMA_ALPHA) + observed * _DECODED_RATIO_EMA_ALPHA
                )

    def ingest_batch(
        self,
        *,
        service_id: str,
        domain: str,
        sources_payloads: Sequence[tuple[SourceObjectDescriptor, bytes]],
        next_cursor: str | None = None,
        partition_id: str = "default",
        claim_tokens: Sequence[Any] = (),
        now: datetime | None = None,
        max_dead_letter_ratio: float = HIGH_SCALE_MAX_DEAD_LETTER_RATIO,
        released_source_keys: set[str] | None = None,
    ) -> BatchIngestResult:
        # Keys whose claims this call already released or held; a caller cleaning up after a raise must skip them.
        released = released_source_keys if released_source_keys is not None else set()
        if not sources_payloads:
            pub = PublicationResult(f"{service_id}:{domain}:empty", PublicationStatus.VISIBLE, 0, False)
            return BatchIngestResult(None, pub, 0, 0, 0)  # type: ignore[arg-type]
        if len(sources_payloads) > 1:
            sources_payloads = sorted(sources_payloads, key=lambda item: (item[0].object_key, item[0].checksum))
        total_bytes = sum(len(payload) for _, payload in sources_payloads)
        if total_bytes > HIGH_SCALE_PAGE_MAX_BYTES:
            raise ValueError(f"high-scale page size {total_bytes} exceeds maximum {HIGH_SCALE_PAGE_MAX_BYTES}")
        owner = self._control.owner(service_id) if self._control is not None else self._ownership.get(service_id)
        if owner.current_owner != "high_scale":
            raise RuntimeError(f"high-scale ingest rejected for {service_id}: owner is {owner.current_owner}")
        tokens_by_key = {token.object_key: token for token in claim_tokens}
        if self._control is not None and not tokens_by_key and hasattr(self._control, "source"):
            for descriptor, _ in sources_payloads:
                source = self._control.source(service_id, descriptor.object_key)
                tokens_by_key[descriptor.object_key] = source.claim_token
        source_batches: list[tuple[ArchiveSourceObject, list[dict[str, Any]]]] = []
        all_events: list[dict[str, Any]] = []
        sibling_events: list[dict[str, Any]] = []
        total_accepted = total_quarantined = sibling_quarantined = 0
        cumulative_decoded_bytes = 0
        corrupt_items: list[tuple[SourceObjectDescriptor, str]] = []
        use_batch_counts = self._control is not None and (
            getattr(type(self._control), "record_source_counts_batch", None) is not None
            or "record_source_counts_batch" in vars(self._control)
        )
        observed = (now or datetime.now(UTC)).astimezone(UTC)
        use_claim_fence = _has_control_method(self._control, "renew_and_verify_source_claims")

        def _make_claim_fence(keys: tuple[str, ...]) -> Callable[[], None] | None:
            if not use_claim_fence or self._control is None:
                return None

            def _verify_and_renew_claims() -> None:
                control = self._control
                if control is None:
                    raise RuntimeError(f"missing control plane during claim fence for {service_id}/{domain}")
                batch_tokens = tuple(tokens_by_key[key] for key in keys if key in tokens_by_key)
                if len(batch_tokens) != len(keys):
                    raise _StaleSourceClaimError(
                        f"missing source claim tokens for {service_id}/{domain}: have {len(batch_tokens)} of {len(keys)}"
                    )
                ok = getattr(control, "renew_and_verify_source_claims")(
                    service_id,
                    domain,
                    batch_tokens,
                    worker_id=self._worker_id,
                    expected_owner_epoch=owner.owner_epoch,
                    lease_seconds=self._lease_seconds,
                    now=now,
                )
                if not ok:
                    raise _StaleSourceClaimError(
                        f"stale or lost source claim for {service_id}/{domain}; aborting publish"
                    )

            return _verify_and_renew_claims

        ledger_pre_claimed = False
        if (
            self._defer_archive_flush
            and domain == "request"
            and native_available()
            and isinstance(self._serving, ClickHousePublication)
            and self._serving.supports_pre_encoded_request_facts()
        ):
            if self._control is None:
                for descriptor, payload in sources_payloads:
                    src_obj = self._ledger.discover(
                        service_id,
                        domain,
                        descriptor.object_key,
                        descriptor.checksum,
                        size_bytes=len(payload),
                        version=descriptor.version,
                    )
                    if len(sources_payloads) == 1:
                        domain = src_obj.domain
                    if src_obj.status == "discovered":
                        claim = self._ledger.claim(
                            service_id,
                            descriptor.object_key,
                            self._worker_id,
                            lease_seconds=int(self._lease_seconds),
                            now=now,
                        )
                        if not claim.claimed:
                            raise RuntimeError(f"source object {descriptor.object_key} is already claimed")
                ledger_pre_claimed = True
            if domain == "request":
                native_result = self._try_ingest_request_native(
                    service_id=service_id,
                    domain=domain,
                    sources_payloads=sources_payloads,
                    owner_epoch=owner.owner_epoch,
                    use_batch_counts=use_batch_counts,
                    tokens_by_key=tokens_by_key,
                    next_cursor=next_cursor,
                    partition_id=partition_id,
                    observed=observed,
                    max_dead_letter_ratio=max_dead_letter_ratio,
                    released=released,
                    make_claim_fence=_make_claim_fence,
                )
                if native_result is not None:
                    return native_result
        batch_counts: list[tuple[str, int, int, int, int]] = []
        per_source_decoded: list[
            tuple[
                SourceObjectDescriptor,
                bytes,
                ArchiveSourceObject,
                DecodeResult,
                list[dict[str, Any]],
                list[dict[str, Any]],
                int,
            ]
        ] = []
        budget_deferred: list[SourceObjectDescriptor] = []
        ratio_compressed_bytes = 0
        ratio_decoded_bytes = 0
        for source_index, (descriptor, payload) in enumerate(sources_payloads):
            if self._control is None and not ledger_pre_claimed:
                src_obj = self._ledger.discover(
                    service_id,
                    domain,
                    descriptor.object_key,
                    descriptor.checksum,
                    size_bytes=len(payload),
                    version=descriptor.version,
                )
                if len(sources_payloads) == 1:
                    domain = src_obj.domain
                if src_obj.status == "discovered":
                    claim = self._ledger.claim(
                        service_id,
                        descriptor.object_key,
                        self._worker_id,
                        lease_seconds=int(self._lease_seconds),
                        now=now,
                    )
                    if not claim.claimed:
                        raise RuntimeError(f"source object {descriptor.object_key} is already claimed")
            archive_source = ArchiveSourceObject(
                service_id=service_id,
                domain=domain,
                object_key=descriptor.object_key,
                checksum=descriptor.checksum,
                size_bytes=len(payload),
                version=descriptor.version,
            )
            remaining_decoded = HIGH_SCALE_BATCH_DECODED_MAX_BYTES - cumulative_decoded_bytes
            try:
                decoded, decoded_bytes = _decode_with_budget(
                    archive_source,
                    payload,
                    transform_version=self._transform_version,
                    domain=domain,
                    remaining_bytes=remaining_decoded,
                )
                sibling = _RUM_SIBLING_DOMAIN.get(domain)
                src_sibling_events: list[dict[str, Any]] = []
                src_sibling_quarantined = 0
                sibling_decoded_bytes = 0
                if sibling is not None:
                    sibling_decoded, sibling_decoded_bytes = _decode_with_budget(
                        replace(archive_source, domain=sibling),
                        payload,
                        transform_version=self._transform_version,
                        domain=sibling,
                        remaining_bytes=remaining_decoded - decoded_bytes,
                    )
                    src_sibling_quarantined = sibling_decoded.quarantined_rows
                    src_sibling_events = [e for e in sibling_decoded.events if row_matches_serving_domain(sibling, e)]
            except _BatchDecodedLimitExceeded:
                if not per_source_decoded:
                    raise
                budget_deferred = [desc for desc, _ in sources_payloads[source_index:]]
                break
            except ValueError as exc:
                if len(sources_payloads) == 1:
                    raise
                logger.warning(
                    "high-scale source decode failed; isolating object",
                    extra={"service_id": service_id, "domain": domain, "object_key": descriptor.object_key},
                )
                corrupt_items.append((descriptor, str(exc)))
                continue
            cumulative_decoded_bytes += decoded_bytes + sibling_decoded_bytes
            ratio_compressed_bytes += len(payload)
            ratio_decoded_bytes += decoded_bytes + sibling_decoded_bytes
            total_accepted += decoded.accepted_rows
            total_quarantined += decoded.quarantined_rows
            if use_batch_counts:
                batch_counts.append(
                    (
                        descriptor.object_key,
                        decoded.accepted_rows,
                        decoded.quarantined_rows,
                        decoded.decoded_bytes,
                        decoded.log_lines,
                    )
                )
            elif self._control is not None:
                self._control.record_source_counts(
                    service_id,
                    descriptor.object_key,
                    accepted_rows=decoded.accepted_rows,
                    malformed_rows=decoded.quarantined_rows,
                    expected_owner_epoch=owner.owner_epoch,
                    decoded_bytes=decoded.decoded_bytes,
                    log_lines=decoded.log_lines,
                )
            else:
                self._ledger.record_counts(
                    service_id,
                    descriptor.object_key,
                    accepted_rows=decoded.accepted_rows,
                    malformed_rows=decoded.quarantined_rows,
                )
            if self._defer_archive_flush:
                archive_rows: list[dict[str, Any]] = []
            else:
                archive_rows = []
                for event in decoded.events:
                    copied = event.copy()
                    copied["_record_kind"] = "event"
                    archive_rows.append(copied)
                archive_rows.extend(
                    {
                        "_record_kind": "dead_letter",
                        "source_object_key": item.source_object_key,
                        "line_ordinal": item.line_ordinal,
                        "raw_line_base64": item.raw_line_base64,
                        "reason": item.reason,
                    }
                    for item in decoded.dead_letters
                )
                source_batches.append((archive_source, archive_rows))
            all_events.extend(decoded.events)
            sibling_quarantined += src_sibling_quarantined
            sibling_events.extend(src_sibling_events)
            per_source_decoded.append(
                (
                    descriptor,
                    payload,
                    archive_source,
                    decoded,
                    archive_rows,
                    src_sibling_events,
                    src_sibling_quarantined,
                )
            )
        self._record_decoded_ratio(service_id, domain, ratio_compressed_bytes, ratio_decoded_bytes)
        if budget_deferred:
            deferred_keys = tuple(desc.object_key for desc in budget_deferred)
            logger.warning(
                "high-scale batch decoded byte budget reached; deferring remaining sources to a later batch",
                extra={
                    "service_id": service_id,
                    "domain": domain,
                    "ingested": len(per_source_decoded),
                    "deferred": len(deferred_keys),
                },
            )
            self._fail_deferred_sources(
                service_id,
                deferred_keys,
                owner.owner_epoch,
                "deferred: high-scale batch decoded byte budget reached",
                tokens_by_key,
                released=released,
            )
            sources_payloads = [(it[0], it[1]) for it in per_source_decoded]
        if corrupt_items:
            if not per_source_decoded:
                raise ValueError(corrupt_items[0][1])
            corrupt_keys = tuple(desc.object_key for desc, _ in corrupt_items)
            corrupt_err = f"high-scale corrupt/oversized source isolated: {corrupt_items[0][1]}"
            self._fail_deferred_sources(
                service_id, corrupt_keys, owner.owner_epoch, corrupt_err, tokens_by_key, released=released
            )
            sources_payloads = [(it[0], it[1]) for it in per_source_decoded]
        if use_batch_counts and batch_counts and self._control is not None:
            getattr(self._control, "record_source_counts_batch")(
                service_id, batch_counts, expected_owner_epoch=owner.owner_epoch
            )
        total_rows = total_accepted + total_quarantined
        if total_rows > 0 and (total_quarantined / total_rows) > max_dead_letter_ratio:
            isolated_healthy = False
            if len(per_source_decoded) > 1:
                healthy_items = []
                poison_items = []
                for item in per_source_decoded:
                    src_dec = item[3]
                    src_total = src_dec.accepted_rows + src_dec.quarantined_rows
                    if src_total > 0 and (src_dec.quarantined_rows / src_total) > max_dead_letter_ratio:
                        poison_items.append(item)
                    else:
                        healthy_items.append(item)
                if healthy_items:
                    h_acc = sum(it[3].accepted_rows for it in healthy_items)
                    h_quar = sum(it[3].quarantined_rows for it in healthy_items)
                    h_tot = h_acc + h_quar
                    if h_tot == 0 or (h_quar / h_tot) <= max_dead_letter_ratio:
                        isolated_healthy = True
                        poison_keys = tuple(it[0].object_key for it in poison_items)
                        poison_err = (
                            f"high-scale poison-pill source isolated: dead letter ratio exceeds {max_dead_letter_ratio}"
                        )
                        if self._control is not None and hasattr(self._control, "fail_sources_batch"):
                            self._control.fail_sources_batch(
                                service_id,
                                poison_keys,
                                expected_owner_epoch=owner.owner_epoch,
                                error=poison_err,
                                claim_tokens=tuple(tokens_by_key[key] for key in poison_keys if key in tokens_by_key),
                            )
                            released.update(poison_keys)
                        elif self._control is None and hasattr(self._ledger, "mark_failed"):
                            for p_key in poison_keys:
                                cur_src = self._ledger.source(service_id, p_key)
                                if cur_src is not None and cur_src.status == "claimed":
                                    self._ledger.mark_failed(service_id, p_key, cur_src.lease_generation, poison_err)
                            released.update(poison_keys)
                        sources_payloads = [(it[0], it[1]) for it in healthy_items]
                        source_batches = [(it[2], it[4]) for it in healthy_items]
                        per_source_decoded = healthy_items
                        all_events = [e for it in healthy_items for e in it[3].events]
                        sibling_events = [e for it in healthy_items for e in it[5]]
                        sibling_quarantined = sum(it[6] for it in healthy_items)
                        total_accepted = h_acc
                        total_quarantined = h_quar
            if not isolated_healthy:
                raise ValueError(
                    f"high-scale dead letter ratio {total_quarantined}/{total_rows} exceeds maximum {max_dead_letter_ratio}"
                )
        if sibling_quarantined:
            logger.warning(
                "high-scale RUM sibling decode rejected retained source records",
                extra={"domain": _RUM_SIBLING_DOMAIN[domain], "quarantined_rows": sibling_quarantined},
            )
        if not self._defer_archive_flush:
            if domain in _RUM_SIBLING_DOMAIN:
                source_batches = [(replace(src, domain=domain), rows) for src, rows in source_batches]
            elif len(source_batches) == 1 and source_batches[0][0].domain != domain:
                source_batches = [(replace(source_batches[0][0], domain=domain), source_batches[0][1])]
        ngwaf_bots = _lookup_high_scale_ngwaf_bots(all_events) if domain == "request" else {}
        if domain == "request" and not self._defer_archive_flush:
            for _, rows in source_batches:
                _mark_ngwaf_enrichment(rows, ngwaf_bots)
        object_keys = tuple(desc.object_key for desc, _ in sources_payloads)
        claim_fence = _make_claim_fence(object_keys)

        if self._defer_archive_flush:
            source_batches.clear()
            if self._snapshot_cache_max_bytes <= 0:
                per_source_decoded.clear()
            publication_id = _build_ingest_publication_id(
                service_id, domain, sources_payloads, self._schema_version, self._transform_version
            )
            current_owner = (
                self._control.owner(service_id) if self._control is not None else self._ownership.get(service_id)
            )
            if current_owner.current_owner != "high_scale" or current_owner.owner_epoch != owner.owner_epoch:
                raise RuntimeError(f"high-scale owner epoch changed during ingest for {service_id}")
            if domain == "request" and ngwaf_bots:
                if self._snapshot_cache_max_bytes > 0:
                    # Copy only matched dicts so decoded.events stay unmutated for canonical_digest parity.
                    all_events = [
                        e.copy() if e.get("waf_req_id") and str(e["waf_req_id"]) in ngwaf_bots else e
                        for e in all_events
                    ]
                _apply_high_scale_ngwaf_bots(all_events, ngwaf_bots)
            try:
                if claim_fence is not None:
                    claim_fence()
                publication, derived_ok, derived_err = self._publish_manifest_publications(
                    service_id,
                    domain,
                    publication_id,
                    owner.owner_epoch,
                    all_events,
                    sibling_events,
                    source_keys=object_keys,
                    before_visible=claim_fence,
                )
            except _StaleSourceClaimError:
                all_events.clear()
                sibling_events.clear()
                per_source_decoded.clear()
                released.update(object_keys)
                raise
            except Exception as exc:
                all_events.clear()
                sibling_events.clear()
                per_source_decoded.clear()
                self._fail_deferred_sources(
                    service_id, object_keys, owner.owner_epoch, str(exc), tokens_by_key, released=released
                )
                raise
            all_events.clear()
            sibling_events.clear()
            if not derived_ok:
                manifest = self._pin_deferred_sources_on_publication(
                    service_id=service_id,
                    domain=domain,
                    publication_id=publication_id,
                    sources_payloads=sources_payloads,
                    per_source_decoded=per_source_decoded,
                    ngwaf_bots=ngwaf_bots,
                    object_keys=object_keys,
                    owner_epoch=owner.owner_epoch,
                    observed=observed,
                    derived_err=derived_err,
                    tokens_by_key=tokens_by_key,
                    released=released,
                )
                per_source_decoded.clear()
                return BatchIngestResult(
                    manifest,
                    publication,
                    total_accepted,
                    total_quarantined,
                    len(sources_payloads),
                    derived_publication_complete=False,
                )
            if self._control is not None:
                self._control.mark_sources_appended_batch(
                    service_id,
                    object_keys,
                    expected_owner_epoch=owner.owner_epoch,
                    claim_tokens=tuple(tokens_by_key[key] for key in object_keys if key in tokens_by_key),
                    next_cursor=next_cursor,
                    domain=domain,
                    partition_id=partition_id,
                )
            else:
                for desc, _ in sources_payloads:
                    cur_src = self._ledger.source(service_id, desc.object_key)
                    gen = cur_src.lease_generation if cur_src is not None else 1
                    if cur_src is None or cur_src.status not in {"appended", "acknowledged"}:
                        self._ledger.mark_appended(service_id, desc.object_key, gen)
            decoded_by_key: dict[str, tuple[list[dict[str, Any]], int, bool]] = {}
            if self._snapshot_cache_max_bytes > 0:
                for desc, payload, _, decoded, _, _, _ in per_source_decoded:
                    if len(payload) > self._snapshot_cache_max_bytes or (
                        decoded.decoded_bytes > HIGH_SCALE_BATCH_DECODED_MAX_BYTES
                    ):
                        continue
                    # Tag in place only after publish cleared all_events; _native.py rejects _record_kind="event".
                    for event in decoded.events:
                        event["_record_kind"] = "event"
                    rows = list(decoded.events)
                    rows.extend(
                        {
                            "_record_kind": "dead_letter",
                            "source_object_key": item.source_object_key,
                            "line_ordinal": item.line_ordinal,
                            "raw_line_base64": item.raw_line_base64,
                            "reason": item.reason,
                        }
                        for item in decoded.dead_letters
                    )
                    if domain == "request":
                        _mark_ngwaf_enrichment(rows, ngwaf_bots)
                    decoded_by_key[desc.object_key] = (rows, decoded.decoded_bytes, True)
            per_source_decoded.clear()
            self._cache_pending_payloads(service_id, domain, sources_payloads, decoded_by_key=decoded_by_key)
            return BatchIngestResult(
                None,
                publication,
                total_accepted,
                total_quarantined,
                len(sources_payloads),
                derived_publication_complete=True,
            )

        with tempfile.TemporaryDirectory(prefix="high-scale-archive-") as root:
            local_manifest = write_batch_archive_checkpoint(
                Path(root),
                service_id=service_id,
                domain=domain,
                source_batches=source_batches,
                archive_epoch=self._archive_epoch,
                schema_version=self._schema_version,
                transform_version=self._transform_version,
                coverage_start=observed,
                coverage_end=observed,
                retention_seconds=self._retention_seconds,
                deletion_grace_seconds=self._deletion_grace_seconds,
            )
            source_batches.clear()
            artifact = Path(local_manifest.artifact.uri.removeprefix("file://")).read_bytes()
            manifest = replace(
                local_manifest,
                artifact=replace(local_manifest.artifact, uri=f"s3://archive/{local_manifest.manifest_id}.parquet"),
            )
            found_in_control = False
            if self._control is not None:
                try:
                    manifest = self._control.archive_manifest(manifest.manifest_id).manifest
                    found_in_control = True
                except KeyError:
                    pass
            if isinstance(self._archive, ArchivePublication):
                self._archive.publish(
                    manifest, artifact, skip_precheck=(self._control is not None and not found_in_control)
                )
            else:
                self._archive.publish(manifest, artifact)
            del artifact
        if self._control is not None:
            self._publish_control_manifest(manifest, owner.owner_epoch)
        current_owner = (
            self._control.owner(service_id) if self._control is not None else self._ownership.get(service_id)
        )
        if current_owner.current_owner != "high_scale" or current_owner.owner_epoch != owner.owner_epoch:
            raise RuntimeError(f"high-scale owner epoch changed during ingest for {service_id}")
        if domain == "request":
            _apply_high_scale_ngwaf_bots(all_events, ngwaf_bots)
        try:
            if claim_fence is not None:
                claim_fence()
            publication, derived_ok, derived_err = self._publish_manifest_publications(
                service_id,
                domain,
                manifest.manifest_id,
                owner.owner_epoch,
                all_events,
                sibling_events,
                before_visible=claim_fence,
            )
        except _StaleSourceClaimError:
            released.update(object_keys)
            raise
        except Exception as exc:
            if self._control is not None:
                self._hold_sources_on_archive(
                    service_id,
                    object_keys,
                    manifest.manifest_id,
                    owner.owner_epoch,
                    str(exc),
                    tokens_by_key,
                )
                released.update(object_keys)
            raise
        if self._control is not None:
            if derived_ok:
                self._control.acknowledge_sources_batch(
                    service_id,
                    object_keys,
                    manifest_id=manifest.manifest_id,
                    expected_owner_epoch=owner.owner_epoch,
                    claim_tokens=tuple(tokens_by_key[key] for key in object_keys if key in tokens_by_key),
                    next_cursor=next_cursor,
                    domain=domain,
                    partition_id=partition_id,
                )
            else:
                self._hold_sources_on_archive(
                    service_id,
                    object_keys,
                    manifest.manifest_id,
                    owner.owner_epoch,
                    derived_err,
                    tokens_by_key,
                )
        else:
            for desc, _ in sources_payloads:
                cur_src = self._ledger.source(service_id, desc.object_key)
                gen = cur_src.lease_generation if cur_src is not None else 1
                if cur_src is None or cur_src.status != "acknowledged":
                    if derived_ok:
                        self._ledger.mark_appended(service_id, desc.object_key, gen)
                        self._ledger.mark_archived(
                            service_id, desc.object_key, gen, manifest.manifest_id, owner.owner_epoch
                        )
                        self._ledger.acknowledge(service_id, desc.object_key, manifest.manifest_id)
                    elif hasattr(self._ledger, "mark_failed") and cur_src is not None and cur_src.status == "claimed":
                        self._ledger.mark_failed(service_id, desc.object_key, gen, derived_err)
        return BatchIngestResult(
            manifest,
            publication,
            total_accepted,
            total_quarantined,
            len(sources_payloads),
            derived_publication_complete=derived_ok,
        )

    def _record_single_source_counts(
        self,
        service_id: str,
        object_key: str,
        *,
        accepted_rows: int,
        malformed_rows: int,
        decoded_bytes: int,
        log_lines: int,
        owner_epoch: int,
        use_batch_counts: bool,
    ) -> None:
        if use_batch_counts and self._control is not None:
            getattr(self._control, "record_source_counts_batch")(
                service_id,
                [(object_key, accepted_rows, malformed_rows, decoded_bytes, log_lines)],
                expected_owner_epoch=owner_epoch,
            )
        elif self._control is not None:
            self._control.record_source_counts(
                service_id,
                object_key,
                accepted_rows=accepted_rows,
                malformed_rows=malformed_rows,
                expected_owner_epoch=owner_epoch,
                decoded_bytes=decoded_bytes,
                log_lines=log_lines,
            )
        else:
            self._ledger.record_counts(
                service_id,
                object_key,
                accepted_rows=accepted_rows,
                malformed_rows=malformed_rows,
            )

    def _mark_deferred_sources_appended(
        self,
        service_id: str,
        domain: str,
        sources_payloads: Sequence[tuple[SourceObjectDescriptor, bytes]],
        object_keys: Sequence[str],
        owner_epoch: int,
        tokens_by_key: Mapping[str, Any],
        next_cursor: str | None,
        partition_id: str,
    ) -> None:
        if self._control is not None:
            self._control.mark_sources_appended_batch(
                service_id,
                object_keys,
                expected_owner_epoch=owner_epoch,
                claim_tokens=tuple(tokens_by_key[key] for key in object_keys if key in tokens_by_key),
                next_cursor=next_cursor,
                domain=domain,
                partition_id=partition_id,
            )
            return
        for desc, _ in sources_payloads:
            cur_src = self._ledger.source(service_id, desc.object_key)
            gen = cur_src.lease_generation if cur_src is not None else 1
            if cur_src is None or cur_src.status not in {"appended", "acknowledged"}:
                self._ledger.mark_appended(service_id, desc.object_key, gen)

    def _try_ingest_request_native(
        self,
        *,
        service_id: str,
        domain: str,
        sources_payloads: Sequence[tuple[SourceObjectDescriptor, bytes]],
        owner_epoch: int,
        use_batch_counts: bool,
        tokens_by_key: Mapping[str, Any],
        next_cursor: str | None,
        partition_id: str,
        observed: datetime,
        max_dead_letter_ratio: float,
        released: set[str],
        make_claim_fence: Callable[[tuple[str, ...]], Callable[[], None] | None],
    ) -> BatchIngestResult | None:
        if not isinstance(self._serving, ClickHousePublication):
            raise RuntimeError("native request ingest requires ClickHousePublication")
        emit_v2 = self._serving.supports_request_facts_v2_dual_write()
        native_sources = [
            (desc.object_key, desc.version or desc.checksum, payload) for desc, payload in sources_payloads
        ]
        native_budget = (
            min(MAX_DECOMPRESSED_OBJECT_BYTES, HIGH_SCALE_BATCH_DECODED_MAX_BYTES)
            if len(native_sources) == 1
            else HIGH_SCALE_BATCH_DECODED_MAX_BYTES
        )
        try:
            prepared = prepare_request_batch(
                native_sources,
                service_id=service_id,
                transform_version=self._transform_version,
                max_batch_decoded_bytes=native_budget,
            )
        except ValueError:
            return None
        if prepared is None:
            return None

        max_chunk_bytes = self._serving.request_facts_max_chunk_bytes()
        with prepared:
            if prepared.deferred_from_index is not None:
                deferred_descs = [desc for desc, _ in sources_payloads[prepared.deferred_from_index :]]
                deferred_keys = tuple(desc.object_key for desc in deferred_descs)
                logger.warning(
                    "high-scale batch decoded byte budget reached; deferring remaining sources to a later batch",
                    extra={
                        "service_id": service_id,
                        "domain": domain,
                        "ingested": prepared.deferred_from_index,
                        "deferred": len(deferred_keys),
                    },
                )
                self._fail_deferred_sources(
                    service_id,
                    deferred_keys,
                    owner_epoch,
                    "deferred: high-scale batch decoded byte budget reached",
                    tokens_by_key,
                    released=released,
                )

            corrupt_indices: list[int] = []
            healthy_indices: list[int] = []
            oversized_indices: set[int] = set()
            for idx, src in enumerate(prepared.sources):
                if src.error is not None:
                    corrupt_indices.append(idx)
                elif src.decoded_bytes > MAX_DECOMPRESSED_OBJECT_BYTES:
                    corrupt_indices.append(idx)
                    oversized_indices.add(idx)
                else:
                    healthy_indices.append(idx)

            if corrupt_indices:
                first_idx = corrupt_indices[0]
                first_err = (
                    "Decompressed payload exceeds maximum allowed size"
                    if first_idx in oversized_indices
                    else (prepared.sources[first_idx].error or "invalid source payload")
                )
                if not healthy_indices:
                    raise ValueError(first_err)
                corrupt_keys = tuple(sources_payloads[idx][0].object_key for idx in corrupt_indices)
                for c_key in corrupt_keys:
                    logger.warning(
                        "high-scale source decode failed; isolating object",
                        extra={"service_id": service_id, "domain": domain, "object_key": c_key},
                    )
                self._fail_deferred_sources(
                    service_id,
                    corrupt_keys,
                    owner_epoch,
                    f"high-scale corrupt/oversized source isolated: {first_err}",
                    tokens_by_key,
                    released=released,
                )

            self._record_decoded_ratio(
                service_id,
                domain,
                sum(len(sources_payloads[idx][1]) for idx in healthy_indices),
                sum(prepared.sources[idx].decoded_bytes for idx in healthy_indices),
            )

            batch_counts = [
                (
                    sources_payloads[idx][0].object_key,
                    prepared.sources[idx].accepted_rows,
                    prepared.sources[idx].quarantined_rows,
                    prepared.sources[idx].decoded_bytes,
                    prepared.sources[idx].log_lines,
                )
                for idx in healthy_indices
            ]
            if use_batch_counts and batch_counts and self._control is not None:
                getattr(self._control, "record_source_counts_batch")(
                    service_id, batch_counts, expected_owner_epoch=owner_epoch
                )
            else:
                for obj_key, acc, quar, dec_b, lines in batch_counts:
                    self._record_single_source_counts(
                        service_id,
                        obj_key,
                        accepted_rows=acc,
                        malformed_rows=quar,
                        decoded_bytes=dec_b,
                        log_lines=lines,
                        owner_epoch=owner_epoch,
                        use_batch_counts=False,
                    )

            total_accepted = sum(prepared.sources[idx].accepted_rows for idx in healthy_indices)
            total_quarantined = sum(prepared.sources[idx].quarantined_rows for idx in healthy_indices)
            total_rows = total_accepted + total_quarantined
            if total_rows > 0 and (total_quarantined / total_rows) > max_dead_letter_ratio:
                isolated_healthy = False
                if len(healthy_indices) > 1:
                    kept_indices: list[int] = []
                    poison_indices: list[int] = []
                    for idx in healthy_indices:
                        src = prepared.sources[idx]
                        src_total = src.accepted_rows + src.quarantined_rows
                        if src_total > 0 and (src.quarantined_rows / src_total) > max_dead_letter_ratio:
                            poison_indices.append(idx)
                        else:
                            kept_indices.append(idx)
                    if kept_indices:
                        h_acc = sum(prepared.sources[idx].accepted_rows for idx in kept_indices)
                        h_quar = sum(prepared.sources[idx].quarantined_rows for idx in kept_indices)
                        h_tot = h_acc + h_quar
                        if h_tot == 0 or (h_quar / h_tot) <= max_dead_letter_ratio:
                            isolated_healthy = True
                            poison_keys = tuple(sources_payloads[idx][0].object_key for idx in poison_indices)
                            poison_err = f"high-scale poison-pill source isolated: dead letter ratio exceeds {max_dead_letter_ratio}"
                            if self._control is not None and hasattr(self._control, "fail_sources_batch"):
                                self._control.fail_sources_batch(
                                    service_id,
                                    poison_keys,
                                    expected_owner_epoch=owner_epoch,
                                    error=poison_err,
                                    claim_tokens=tuple(tokens_by_key[k] for k in poison_keys if k in tokens_by_key),
                                )
                                released.update(poison_keys)
                            elif self._control is None and hasattr(self._ledger, "mark_failed"):
                                for p_key in poison_keys:
                                    cur_src = self._ledger.source(service_id, p_key)
                                    if cur_src is not None and cur_src.status == "claimed":
                                        self._ledger.mark_failed(
                                            service_id, p_key, cur_src.lease_generation, poison_err
                                        )
                                released.update(poison_keys)
                            healthy_indices = kept_indices
                            total_accepted = h_acc
                            total_quarantined = h_quar
                if not isolated_healthy:
                    raise ValueError(
                        f"high-scale dead letter ratio {total_quarantined}/{total_rows} exceeds maximum {max_dead_letter_ratio}"
                    )

            surviving_sources = [sources_payloads[idx] for idx in healthy_indices]
            object_keys = tuple(desc.object_key for desc, _ in surviving_sources)
            claim_fence = make_claim_fence(object_keys)
            publication_id = _build_ingest_publication_id(
                service_id, domain, surviving_sources, self._schema_version, self._transform_version
            )
            batch_id = build_batch_id_from_manifest_id(publication_id)
            batch_uuid = publication_batch_uuid(service_id, domain, str(owner_epoch), batch_id)
            can_coalesce_serving, can_use_derived_rb, serving_adapter, agg_adapter = self._derived_rb_capabilities()

            if total_accepted == 0:
                ngwaf_bots: dict[str, tuple[Any, Any, Any]] = {}
                finalized_res: _FinalizedNativeRequest | None = None
            else:
                surviving_waf_ids = list(
                    dict.fromkeys(wid for idx in healthy_indices for wid in prepared.sources[idx].waf_req_ids)
                )
                ngwaf_bots = _lookup_high_scale_ngwaf_bots_by_ids(surviving_waf_ids)
                emit_cmcd_cols = callable(getattr(serving_adapter, "_cmcd_direct_columns_ready", None)) and bool(
                    serving_adapter._cmcd_direct_columns_ready()
                )
                finalized_res = self._finalize_native_request_batch(
                    service_id=service_id,
                    domain=domain,
                    publication_id=publication_id,
                    batch_uuid=batch_uuid,
                    owner_epoch=owner_epoch,
                    prepared=prepared,
                    source_indices=healthy_indices,
                    expected_rows=total_accepted,
                    ngwaf_bots=ngwaf_bots,
                    max_chunk_bytes=max_chunk_bytes,
                    emit_v2=emit_v2,
                    can_use_derived_rb=can_use_derived_rb,
                    emit_cmcd_cols=emit_cmcd_cols,
                )
                if finalized_res is None:
                    return None

        current_owner = (
            self._control.owner(service_id) if self._control is not None else self._ownership.get(service_id)
        )
        if current_owner.current_owner != "high_scale" or current_owner.owner_epoch != owner_epoch:
            raise RuntimeError(f"high-scale owner epoch changed during ingest for {service_id}")

        if finalized_res is None:
            try:
                if claim_fence is not None:
                    claim_fence()
            except _StaleSourceClaimError:
                released.update(object_keys)
                raise
            publication = PublicationResult(batch_id, PublicationStatus.VISIBLE, 0, False)
            self._mark_deferred_sources_appended(
                service_id,
                domain,
                surviving_sources,
                object_keys,
                owner_epoch,
                tokens_by_key,
                next_cursor,
                partition_id,
            )
            self._cache_pending_payloads(service_id, domain, surviving_sources)
            return BatchIngestResult(
                None,
                publication,
                0,
                total_quarantined,
                len(surviving_sources),
                derived_publication_complete=True,
            )

        try:
            publication, derived_ok, derived_err = self._publish_finalized_native_request(
                service_id=service_id,
                domain=domain,
                publication_id=publication_id,
                batch_id=batch_id,
                owner_epoch=owner_epoch,
                object_keys=object_keys,
                result=finalized_res,
                can_coalesce_serving=can_coalesce_serving,
                serving_adapter=serving_adapter,
                agg_adapter=agg_adapter,
                claim_fence=claim_fence,
            )
        except _StaleSourceClaimError:
            released.update(object_keys)
            raise
        except Exception as exc:
            self._fail_deferred_sources(
                service_id, object_keys, owner_epoch, str(exc), tokens_by_key, released=released
            )
            raise
        if not derived_ok:
            manifest = self._pin_deferred_sources_on_publication(
                service_id=service_id,
                domain=domain,
                publication_id=publication_id,
                sources_payloads=surviving_sources,
                per_source_decoded=(),
                ngwaf_bots=ngwaf_bots,
                object_keys=object_keys,
                owner_epoch=owner_epoch,
                observed=observed,
                derived_err=derived_err,
                tokens_by_key=tokens_by_key,
                released=released,
            )
            return BatchIngestResult(
                manifest,
                publication,
                total_accepted,
                total_quarantined,
                len(surviving_sources),
                derived_publication_complete=False,
            )
        self._mark_deferred_sources_appended(
            service_id,
            domain,
            surviving_sources,
            object_keys,
            owner_epoch,
            tokens_by_key,
            next_cursor,
            partition_id,
        )
        # Keep only compressed payloads on the native path so decoded archive_rows/raw_json stay off the heap.
        self._cache_pending_payloads(service_id, domain, surviving_sources)
        return BatchIngestResult(
            None,
            publication,
            total_accepted,
            total_quarantined,
            len(surviving_sources),
            derived_publication_complete=True,
        )

    def _pin_deferred_sources_on_publication(
        self,
        *,
        service_id: str,
        domain: str,
        publication_id: str,
        sources_payloads: Sequence[tuple[SourceObjectDescriptor, bytes]],
        per_source_decoded: Sequence[tuple[Any, ...]],
        ngwaf_bots: dict[str, tuple[Any, Any, Any]],
        object_keys: Sequence[str],
        owner_epoch: int,
        observed: datetime,
        derived_err: str,
        tokens_by_key: Mapping[str, Any],
        released: set[str],
    ) -> ArchiveManifest | None:
        if (
            self._control is None
            or not hasattr(self._control, "bind_sources_to_archive_manifest")
            or not hasattr(self._control, "register_archive_manifest")
        ):
            self._fail_deferred_sources(
                service_id, object_keys, owner_epoch, derived_err, tokens_by_key, released=released
            )
            return None

        def _to_archive_rows(decoded: Any) -> list[dict[str, Any]]:
            rows = [dict(event, _record_kind="event") for event in decoded.events]
            rows.extend(
                {
                    "_record_kind": "dead_letter",
                    "source_object_key": item.source_object_key,
                    "line_ordinal": item.line_ordinal,
                    "raw_line_base64": item.raw_line_base64,
                    "reason": item.reason,
                }
                for item in decoded.dead_letters
            )
            if domain == "request":
                _mark_ngwaf_enrichment(rows, ngwaf_bots)
            return rows

        pin_batches: list[tuple[ArchiveSourceObject, list[dict[str, Any]]]] = []
        if per_source_decoded:
            for _, _, archive_source, decoded, _, _, _ in per_source_decoded:
                pin_batches.append((archive_source, _to_archive_rows(decoded)))
        else:
            decoded_bytes_used = 0
            for descriptor, payload in sources_payloads:
                archive_source = ArchiveSourceObject(
                    service_id=service_id,
                    domain=domain,
                    object_key=descriptor.object_key,
                    checksum=descriptor.checksum,
                    size_bytes=len(payload),
                    version=descriptor.version,
                )
                decoded, decoded_bytes = _decode_with_budget(
                    archive_source,
                    payload,
                    transform_version=self._transform_version,
                    domain=domain,
                    remaining_bytes=HIGH_SCALE_BATCH_DECODED_MAX_BYTES - decoded_bytes_used,
                )
                decoded_bytes_used += decoded_bytes
                pin_batches.append((archive_source, _to_archive_rows(decoded)))
        if not pin_batches or sum(len(rows) for _, rows in pin_batches) == 0:
            self._fail_deferred_sources(
                service_id, object_keys, owner_epoch, derived_err, tokens_by_key, released=released
            )
            return None
        pin_batches.sort(key=lambda item: (item[0].object_key, item[0].checksum))
        with tempfile.TemporaryDirectory(prefix="high-scale-archive-") as root:
            local_manifest = write_batch_archive_checkpoint(
                Path(root),
                service_id=service_id,
                domain=domain,
                source_batches=pin_batches,
                archive_epoch=self._archive_epoch,
                schema_version=self._schema_version,
                transform_version=self._transform_version,
                coverage_start=observed,
                coverage_end=observed,
                retention_seconds=self._retention_seconds,
                deletion_grace_seconds=self._deletion_grace_seconds,
                manifest_id=publication_id,
            )
            pin_batches.clear()
            artifact = Path(local_manifest.artifact.uri.removeprefix("file://")).read_bytes()
            manifest = replace(
                local_manifest,
                artifact=replace(local_manifest.artifact, uri=f"s3://archive/{local_manifest.manifest_id}.parquet"),
            )
            found_in_control = False
            try:
                manifest = self._control.archive_manifest(manifest.manifest_id).manifest
                found_in_control = True
            except KeyError:
                pass
            if isinstance(self._archive, ArchivePublication):
                self._archive.publish(manifest, artifact, skip_precheck=not found_in_control)
            else:
                self._archive.publish(manifest, artifact)
            del artifact
        self._publish_control_manifest(manifest, owner_epoch)
        self._hold_sources_on_archive(
            service_id, object_keys, manifest.manifest_id, owner_epoch, derived_err, tokens_by_key
        )
        released.update(object_keys)
        return manifest

    def _fail_deferred_sources(
        self,
        service_id: str,
        object_keys: Sequence[str],
        owner_epoch: int,
        error: str,
        tokens_by_key: Mapping[str, Any],
        *,
        released: set[str],
    ) -> None:
        if self._control is not None:
            self._control.fail_sources_batch(
                service_id,
                object_keys,
                expected_owner_epoch=owner_epoch,
                error=error,
                claim_tokens=tuple(tokens_by_key[key] for key in object_keys if key in tokens_by_key),
            )
            released.update(object_keys)
            return
        for key in object_keys:
            cur_src = self._ledger.source(service_id, key)
            if cur_src is not None and cur_src.status == "claimed" and hasattr(self._ledger, "mark_failed"):
                self._ledger.mark_failed(service_id, key, cur_src.lease_generation, error)
        released.update(object_keys)

    def _cache_pending_payloads(
        self,
        service_id: str,
        domain: str,
        sources_payloads: Sequence[tuple[SourceObjectDescriptor, bytes]],
        decoded_by_key: Mapping[str, tuple[list[dict[str, Any]], int, bool]] | None = None,
    ) -> None:
        cache_pending_payloads(self, service_id, domain, sources_payloads, decoded_by_key=decoded_by_key)

    def _pop_cached_payload(self, service_id: str, domain: str, object_key: str) -> bytes | None:
        return pop_cached_payload(self, service_id, domain, object_key)

    def _pop_cached_decoded(
        self, service_id: str, domain: str, object_key: str
    ) -> tuple[list[dict[str, Any]], int, bool] | None:
        return pop_cached_decoded(self, service_id, domain, object_key)

    def _cached_payload_summary(self, service_id: str, domain: str) -> tuple[tuple[str, ...], int]:
        return cached_payload_summary(self, service_id, domain)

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
    ) -> tuple[Any, ...]:
        return claim_unarchived_with_affinity(
            self,
            service_id,
            domain,
            expected_owner_epoch=expected_owner_epoch,
            limit=limit,
            max_bytes=max_bytes,
            now=now,
            preferred_keys=preferred_keys,
            only_preferred=only_preferred,
        )

    def flush_archive_snapshot(
        self,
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
        return flush_archive_snapshot(
            self,
            service_id=service_id,
            domain=domain,
            reader=reader,
            snapshot_interval_minutes=snapshot_interval_minutes,
            force=force,
            now=now,
            max_objects=max_objects,
            max_bytes=max_bytes,
        )

    def _derived_rb_capabilities(self) -> tuple[bool, bool, Any, Any]:
        serving_adapter = getattr(self._serving, "_client", None)
        can_coalesce_serving = isinstance(serving_adapter, BaseClickHouseBatchAdapter)
        agg_adapter = getattr(self._aggregates, "_client", None) if self._aggregates is not None else None
        can_use_derived_rb = (
            native_abi_version() >= 8
            and isinstance(serving_adapter, BaseClickHouseBatchAdapter)
            and callable(getattr(serving_adapter._client, "insert_rowbinary", None))
            and (
                self._aggregates is None
                or (
                    isinstance(self._aggregates, ClickHousePublication)
                    and isinstance(agg_adapter, AggregateBatchAdapter)
                    and callable(getattr(agg_adapter._client, "insert_rowbinary", None))
                )
            )
        )
        return can_coalesce_serving, can_use_derived_rb, serving_adapter, agg_adapter

    def _can_use_derived_rb(self) -> bool:
        return self._derived_rb_capabilities()[1]

    def _finalize_native_request_batch(
        self,
        *,
        service_id: str,
        domain: str,
        publication_id: str,
        batch_uuid: str,
        owner_epoch: int,
        prepared: PreparedRequestBatch,
        source_indices: Sequence[int],
        expected_rows: int,
        ngwaf_bots: Mapping[str, tuple[Any, Any, Any]],
        max_chunk_bytes: int,
        emit_v2: bool,
        can_use_derived_rb: bool,
        require_derived_rb: bool = False,
        emit_cmcd_cols: bool = False,
    ) -> _FinalizedNativeRequest | None:
        emit_assets = assets_rollup_write_enabled()
        emit_value = value_rollup_write_enabled()
        emit_cmcd_rollup = cmcd_rollup_write_enabled()
        want_session_rollup = session_rollup_write_enabled()
        emit_session_rollup = want_session_rollup and can_use_derived_rb and native_abi_version() >= 9
        want_weighted_rollups = _weighted_rollups_write_enabled()
        emit_weighted_rollups = want_weighted_rollups and native_abi_version() >= 10
        omit_v1 = emit_v2 and not effective_request_facts_v1_write_enabled() and native_abi_version() >= 13
        if want_weighted_rollups and not emit_weighted_rollups:
            logger.warning(
                "high-scale weighted rollup writes require ABI v10; skipping weighted rollup emit",
                extra={
                    "service_id": service_id,
                    "domain": domain,
                    "emit_weighted_rollups": True,
                    "native_abi_version": native_abi_version(),
                },
            )
        if want_session_rollup and not emit_session_rollup:
            logger.warning(
                "high-scale session rollup writes require ABI v9 derived RowBinary; skipping rollup emit",
                extra={
                    "service_id": service_id,
                    "domain": domain,
                    "emit_session_rollup": True,
                    "native_abi_version": native_abi_version(),
                },
            )
        derived_domains = (
            "request_aggregate",
            "origin_summary",
            "origin_dimensions",
            "performance_dimensions",
            "performance_summary",
            "performance_scatter",
            "security_dimensions",
            "network_dimensions",
            *(("assets_dims", "assets_hotspots") if emit_assets else ()),
            *(("value_summary",) if emit_value else ()),
            *(("cmcd_summary", "cmcd_dims", "cmcd_session_minute") if emit_cmcd_rollup else ()),
            *(("session_gap_buckets",) if emit_session_rollup else ()),
            "cmcd",
        )
        finalized: FinalizedRequestObject | None = None
        used_derived_rb = False
        derived_batch_uuids: dict[str, str] | None = None
        if can_use_derived_rb:
            derived_batch_uuids = {
                dom: publication_batch_uuid(
                    service_id,
                    dom,
                    str(owner_epoch),
                    build_batch_id_from_manifest_id(f"{publication_id}:{dom}"),
                )
                for dom in derived_domains
            }
            finalized = finalize_request_batch(
                prepared,
                source_indices,
                batch_uuid,
                ngwaf_bots=ngwaf_bots,
                max_chunk_bytes=max_chunk_bytes,
                emit_v2=emit_v2,
                emit_projections=True,
                emit_assets_rollup=emit_assets,
                derived_batch_uuids=derived_batch_uuids,
                omit_projections_json=True,
                emit_value_rollup=emit_value,
                emit_cmcd_rollup=emit_cmcd_rollup,
                emit_session_rollup=emit_session_rollup,
                emit_weighted_rollups=emit_weighted_rollups,
                emit_cmcd_cols=emit_cmcd_cols,
                omit_v1=omit_v1,
            )
            used_derived_rb = finalized is not None
        elif emit_value or emit_cmcd_rollup:
            logger.warning(
                "high-scale value/cmcd rollup writes require ABI v8 derived RowBinary; skipping rollup emit",
                extra={
                    "service_id": service_id,
                    "domain": domain,
                    "emit_value_rollup": emit_value,
                    "emit_cmcd_rollup": emit_cmcd_rollup,
                    "native_abi_version": native_abi_version(),
                },
            )
        if finalized is None:
            # Value/CMCD/session rollups have no JSON projection path and require derived_batch_uuids.
            if derived_batch_uuids is not None and (
                emit_value or emit_cmcd_rollup or emit_session_rollup or require_derived_rb
            ):
                finalized = finalize_request_batch(
                    prepared,
                    source_indices,
                    batch_uuid,
                    ngwaf_bots=ngwaf_bots,
                    max_chunk_bytes=max_chunk_bytes,
                    emit_v2=emit_v2,
                    emit_projections=True,
                    emit_assets_rollup=emit_assets,
                    derived_batch_uuids=derived_batch_uuids,
                    omit_projections_json=False,
                    emit_value_rollup=emit_value,
                    emit_cmcd_rollup=emit_cmcd_rollup,
                    emit_session_rollup=emit_session_rollup,
                    emit_weighted_rollups=emit_weighted_rollups,
                    emit_cmcd_cols=emit_cmcd_cols,
                    omit_v1=omit_v1,
                )
                used_derived_rb = finalized is not None
            elif not require_derived_rb:
                finalized = finalize_request_batch(
                    prepared,
                    source_indices,
                    batch_uuid,
                    ngwaf_bots=ngwaf_bots,
                    max_chunk_bytes=max_chunk_bytes,
                    emit_v2=emit_v2,
                    emit_projections=True,
                    emit_assets_rollup=emit_assets,
                    emit_weighted_rollups=emit_weighted_rollups,
                    omit_v1=omit_v1,
                )
        if (
            finalized is None
            or finalized.min_ts is None
            or finalized.max_ts is None
            or (require_derived_rb and not used_derived_rb)
            or (not used_derived_rb and finalized.projections is None)
            or finalized.row_count != expected_rows
            or (emit_v2 and sum(n for _, n in finalized.rb_zstd_chunks_v2) != expected_rows)
            or (omit_v1 and bool(finalized.rb_zstd_chunks))
        ):
            if emit_value or emit_cmcd_rollup or emit_session_rollup or emit_weighted_rollups:
                logger.warning(
                    "high-scale native finalize failed with value/cmcd/session/weighted rollup writes enabled; "
                    "falling back to Python without native-only rollups",
                    extra={
                        "service_id": service_id,
                        "domain": domain,
                        "emit_value_rollup": emit_value,
                        "emit_cmcd_rollup": emit_cmcd_rollup,
                        "emit_session_rollup": emit_session_rollup,
                        "emit_weighted_rollups": emit_weighted_rollups,
                    },
                )
            return None
        return _FinalizedNativeRequest(
            finalized=finalized,
            used_derived_rb=used_derived_rb,
            derived_domains=derived_domains,
            emit_assets=emit_assets,
        )

    def _publish_finalized_native_request(
        self,
        *,
        service_id: str,
        domain: str,
        publication_id: str,
        batch_id: str,
        owner_epoch: int,
        object_keys: tuple[str, ...],
        result: _FinalizedNativeRequest,
        can_coalesce_serving: bool,
        serving_adapter: Any,
        agg_adapter: Any,
        claim_fence: Callable[[], None] | None,
    ) -> tuple[PublicationResult, bool, str]:
        finalized = result.finalized
        used_derived_rb = result.used_derived_rb
        derived_domains = result.derived_domains
        emit_assets = result.emit_assets
        if finalized.min_ts is None or finalized.max_ts is None:
            raise RuntimeError("finalized native request batch is missing timestamp bounds")
        pre_encoded = PreEncodedRequestFacts(
            rb_zstd_chunks=() if not effective_request_facts_v1_write_enabled() else finalized.rb_zstd_chunks,
            digest=finalized.digest,
            row_count=finalized.row_count,
            min_ts=finalized.min_ts,
            max_ts=finalized.max_ts,
            rb_zstd_chunks_v2=finalized.rb_zstd_chunks_v2,
        )
        cmcd_events = finalized.cmcd_events
        try:
            if claim_fence is not None:
                claim_fence()
            agg_batches: list[HighScaleBatch] = []
            agg_pre_encoded: dict[str, PreEncodedDerivedTable] = {}
            agg_ok, agg_err = True, None
            cmcd_ok, cmcd_err = True, None
            cmcd_batch: HighScaleBatch | None = None
            cmcd_pre_encoded: PreEncodedDerivedTable | None = None
            cmcd_batch_id = build_batch_id_from_manifest_id(f"{publication_id}:cmcd")
            if can_coalesce_serving:
                if used_derived_rb:
                    derived_rb = finalized.derived_rb
                    if self._aggregates is not None:
                        epoch_str = str(owner_epoch)
                        for dom in derived_domains:
                            if dom == "cmcd":
                                continue
                            pre_dom = derived_rb.get(dom)
                            if pre_dom is None or pre_dom.row_count <= 0:
                                continue
                            dom_batch_id = build_batch_id_from_manifest_id(f"{publication_id}:{dom}")
                            agg_batches.append(
                                HighScaleBatch(dom_batch_id, service_id, dom, epoch_str, (), source_keys=object_keys)
                            )
                            agg_pre_encoded[dom_batch_id] = pre_dom
                    pre_cmcd = derived_rb.get("cmcd")
                    if pre_cmcd is not None and pre_cmcd.row_count > 0:
                        cmcd_batch = HighScaleBatch(
                            cmcd_batch_id, service_id, "cmcd", str(owner_epoch), (), source_keys=object_keys
                        )
                        cmcd_pre_encoded = pre_cmcd
                else:
                    if self._aggregates is not None:
                        try:
                            agg_batches = self._build_aggregate_batches(
                                service_id,
                                domain,
                                publication_id,
                                owner_epoch,
                                (),
                                source_keys=object_keys,
                                projections=finalized.projections,
                                row_count=finalized.row_count,
                                emit_assets_rollup=emit_assets,
                            )
                        except Exception as exc:
                            logger.exception(
                                "high-scale batch aggregate publish failed",
                                extra={"service_id": service_id, "domain": domain, "manifest_id": publication_id},
                            )
                            agg_ok, agg_err = False, str(exc)
                    try:
                        cmcd_batch = self._build_cmcd_batch(
                            service_id,
                            cmcd_batch_id,
                            owner_epoch,
                            cmcd_events,
                            source_keys=object_keys,
                        )
                    except Exception as exc:
                        logger.exception(
                            "high-scale cmcd projection publish failed",
                            extra={"service_id": service_id, "batch_id": cmcd_batch_id},
                        )
                        cmcd_ok, cmcd_err = False, str(exc)
                can_coalesce_agg = (
                    bool(agg_batches)
                    and isinstance(agg_adapter, BaseClickHouseBatchAdapter)
                    and getattr(agg_adapter, "_client", None) is getattr(serving_adapter, "_client", None)
                )
                coalesced_batches: list[HighScaleBatch] = [
                    HighScaleBatch(
                        batch_id,
                        service_id,
                        domain,
                        str(owner_epoch),
                        (),
                        source_keys=object_keys,
                    )
                ]
                pre_encoded_by_id: dict[str, PreEncodedRequestFacts | PreEncodedDerivedTable] = {batch_id: pre_encoded}
                publications_by_id: dict[str, ClickHousePublication] | None = None
                if can_coalesce_agg and self._aggregates is not None:
                    coalesced_batches.extend(agg_batches)
                    publications_by_id = {b.batch_id: self._aggregates for b in agg_batches}
                    pre_encoded_by_id.update(agg_pre_encoded)
                if cmcd_batch is not None:
                    coalesced_batches.append(cmcd_batch)
                    if cmcd_pre_encoded is not None:
                        pre_encoded_by_id[cmcd_batch.batch_id] = cmcd_pre_encoded
                if len(coalesced_batches) == 1:
                    publication = self._serving.publish(
                        replace(coalesced_batches[0], before_visible=claim_fence),
                        pre_encoded=pre_encoded,
                    )
                else:
                    results_by_id: dict[str, PublicationResult] = {}
                    errors_by_id: dict[str, BaseException] = {}
                    can_parallel_publish = "InMemory" not in type(getattr(self._serving, "_manifests", None)).__name__
                    max_workers = _publish_max_workers(len(coalesced_batches)) if can_parallel_publish else 1
                    try:
                        self._serving.publish_many(
                            coalesced_batches,
                            max_workers=max_workers,
                            pre_encoded_by_batch_id=pre_encoded_by_id,
                            publications_by_batch_id=publications_by_id,
                            before_visible=claim_fence,
                            required_batch_ids=frozenset({batch_id}),
                            results_by_batch_id=results_by_id,
                            errors_by_batch_id=errors_by_id,
                        )
                    except _StaleSourceClaimError:
                        raise
                    except Exception as exc:
                        if batch_id not in results_by_id:
                            raise
                        agg_ids = {b.batch_id for b in agg_batches}
                        for err_bid, err_exc in errors_by_id.items():
                            if err_bid in agg_ids:
                                logger.error(
                                    "high-scale batch aggregate publish failed",
                                    exc_info=err_exc,
                                    extra={
                                        "service_id": service_id,
                                        "domain": domain,
                                        "manifest_id": publication_id,
                                    },
                                )
                                if agg_ok:
                                    agg_ok, agg_err = False, str(err_exc)
                            elif err_bid == cmcd_batch_id:
                                logger.error(
                                    "high-scale cmcd projection publish failed",
                                    exc_info=err_exc,
                                    extra={"service_id": service_id, "batch_id": cmcd_batch_id},
                                )
                                if cmcd_ok:
                                    cmcd_ok, cmcd_err = False, str(err_exc)
                        if agg_ok and cmcd_ok:
                            agg_ok, agg_err = False, str(exc)
                    publication = results_by_id[batch_id]
                if agg_batches and not can_coalesce_agg:
                    agg_ok, agg_err = self._publish_aggregates_batch(
                        service_id,
                        domain,
                        publication_id,
                        owner_epoch,
                        (),
                        source_keys=object_keys,
                        projections=finalized.projections,
                        row_count=finalized.row_count,
                        emit_assets_rollup=emit_assets,
                        pre_encoded_batches=(agg_batches, agg_pre_encoded) if used_derived_rb else None,
                    )
            else:
                publication = self._serving.publish(
                    HighScaleBatch(
                        batch_id,
                        service_id,
                        domain,
                        str(owner_epoch),
                        (),
                        source_keys=object_keys,
                        before_visible=claim_fence,
                    ),
                    pre_encoded=pre_encoded,
                )
                agg_ok, agg_err = self._publish_aggregates_batch(
                    service_id,
                    domain,
                    publication_id,
                    owner_epoch,
                    (),
                    source_keys=object_keys,
                    projections=finalized.projections,
                    row_count=finalized.row_count,
                    emit_assets_rollup=emit_assets,
                )
                cmcd_ok, cmcd_err = self._publish_cmcd_projection(
                    service_id,
                    cmcd_batch_id,
                    owner_epoch,
                    cmcd_events,
                    source_keys=object_keys,
                    before_visible=claim_fence,
                )
            return publication, agg_ok and cmcd_ok, agg_err or cmcd_err or "derived publication failed"
        finally:
            cmcd_events.clear()

    def _publish_request_manifest_native(
        self,
        *,
        service_id: str,
        domain: str,
        manifest_id: str,
        batch_id: str,
        owner_epoch: int,
        object_keys: tuple[str, ...],
        expected_events: int,
        native_sources: Sequence[tuple[str, str, bytes]],
        ngwaf_bots: Mapping[str, tuple[Any, Any, Any]],
        transform_version: str,
        before_visible: Callable[[], None] | None,
    ) -> tuple[PublicationResult, bool, str] | None:
        if not isinstance(self._serving, ClickHousePublication) or not native_sources:
            return None
        can_coalesce_serving, can_use_derived_rb, serving_adapter, agg_adapter = self._derived_rb_capabilities()
        if not can_use_derived_rb:
            return None
        max_batch_decoded_bytes = (
            min(MAX_DECOMPRESSED_OBJECT_BYTES, HIGH_SCALE_BATCH_DECODED_MAX_BYTES)
            if len(native_sources) == 1
            else HIGH_SCALE_BATCH_DECODED_MAX_BYTES
        )
        try:
            prepared = prepare_request_batch(
                native_sources,
                service_id=service_id,
                transform_version=transform_version,
                max_batch_decoded_bytes=max_batch_decoded_bytes,
            )
        except ValueError:
            return None
        if prepared is None:
            return None
        with prepared:
            if (
                prepared.deferred_from_index is not None
                or any(
                    src.error is not None or src.decoded_bytes > MAX_DECOMPRESSED_OBJECT_BYTES
                    for src in prepared.sources
                )
                or sum(src.decoded_bytes for src in prepared.sources) > max_batch_decoded_bytes
            ):
                return None
            healthy_indices = list(range(len(prepared.sources)))
            total_accepted = sum(prepared.sources[idx].accepted_rows for idx in healthy_indices)
            if total_accepted == 0 or total_accepted != expected_events:
                return None
            emit_v2 = self._serving.supports_request_facts_v2_dual_write()
            max_chunk_bytes = self._serving.request_facts_max_chunk_bytes()
            batch_uuid = publication_batch_uuid(service_id, domain, str(owner_epoch), batch_id)
            emit_cmcd_cols = callable(getattr(serving_adapter, "_cmcd_direct_columns_ready", None)) and bool(
                serving_adapter._cmcd_direct_columns_ready()
            )
            finalized_res = self._finalize_native_request_batch(
                service_id=service_id,
                domain=domain,
                publication_id=manifest_id,
                batch_uuid=batch_uuid,
                owner_epoch=owner_epoch,
                prepared=prepared,
                source_indices=healthy_indices,
                expected_rows=total_accepted,
                ngwaf_bots=ngwaf_bots,
                max_chunk_bytes=max_chunk_bytes,
                emit_v2=emit_v2,
                can_use_derived_rb=can_use_derived_rb,
                require_derived_rb=True,
                emit_cmcd_cols=emit_cmcd_cols,
            )
            if finalized_res is None:
                return None
        return self._publish_finalized_native_request(
            service_id=service_id,
            domain=domain,
            publication_id=manifest_id,
            batch_id=batch_id,
            owner_epoch=owner_epoch,
            object_keys=object_keys,
            result=finalized_res,
            can_coalesce_serving=can_coalesce_serving,
            serving_adapter=serving_adapter,
            agg_adapter=agg_adapter,
            claim_fence=before_visible,
        )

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
        before_visible: Callable[[], None] | None = None,
        native_sources: Sequence[tuple[str, str, bytes]] | None = None,
        native_ngwaf_bots: Mapping[str, tuple[Any, Any, Any]] | None = None,
        transform_version: str | None = None,
    ) -> tuple[PublicationResult, bool, str]:
        """Publish a committed manifest's facts and derived projections under batch ids derived from the manifest.

        A fact publication failure raises; derived failures are reported so the caller can hold the sources.
        """
        normalized_keys = tuple(sorted({k for k in source_keys if k}))
        batch_id = build_batch_id_from_manifest_id(manifest_id)
        if domain == "request" and native_sources is not None:
            native_res = self._publish_request_manifest_native(
                service_id=service_id,
                domain=domain,
                manifest_id=manifest_id,
                batch_id=batch_id,
                owner_epoch=owner_epoch,
                object_keys=normalized_keys,
                expected_events=len(events),
                native_sources=native_sources,
                ngwaf_bots=native_ngwaf_bots or {},
                transform_version=transform_version or self._transform_version,
                before_visible=before_visible,
            )
            if native_res is not None:
                return native_res
        serving_rows = tuple(e for e in events if row_matches_serving_domain(domain, e))
        if serving_rows:
            publication = self._serving.publish(
                HighScaleBatch(
                    batch_id,
                    service_id,
                    domain,
                    str(owner_epoch),
                    serving_rows,
                    source_keys=normalized_keys,
                    before_visible=before_visible,
                )
            )
        else:
            publication = PublicationResult(batch_id, PublicationStatus.VISIBLE, 0, False)
        del serving_rows
        agg_ok, agg_err = self._publish_aggregates_batch(
            service_id, domain, manifest_id, owner_epoch, events, source_keys=normalized_keys
        )
        cmcd_ok, cmcd_err = True, None
        if domain == "request":
            cmcd_ok, cmcd_err = self._publish_cmcd_projection(
                service_id,
                build_batch_id_from_manifest_id(f"{manifest_id}:cmcd"),
                owner_epoch,
                events,
                source_keys=normalized_keys,
                before_visible=before_visible,
            )
        sibling = _RUM_SIBLING_DOMAIN.get(domain)
        sibling_ok, sibling_err = True, None
        if sibling is not None and sibling_events:
            sibling_batch_id = build_batch_id_from_manifest_id(f"{manifest_id}:{sibling}")
            try:
                self._serving.publish(
                    HighScaleBatch(
                        sibling_batch_id,
                        service_id,
                        sibling,
                        str(owner_epoch),
                        tuple(sibling_events),
                        source_keys=normalized_keys,
                        before_visible=before_visible,
                    )
                )
            except _StaleSourceClaimError:
                raise
            except Exception as exc:
                logger.exception(
                    "high-scale RUM sibling fact publication failed",
                    extra={"service_id": service_id, "domain": sibling, "manifest_id": manifest_id},
                )
                sibling_ok, sibling_err = False, str(exc)
            else:
                sibling_ok, sibling_err = self._publish_aggregates_batch(
                    service_id, sibling, manifest_id, owner_epoch, sibling_events, source_keys=normalized_keys
                )
        derived_ok = agg_ok and cmcd_ok and sibling_ok
        return publication, derived_ok, agg_err or cmcd_err or sibling_err or "derived publication failed"

    def _hold_sources_on_archive(
        self,
        service_id: str,
        object_keys: Sequence[str],
        manifest_id: str,
        owner_epoch: int,
        error: str,
        tokens_by_key: Mapping[str, Any],
    ) -> None:
        hold_sources_on_archive(self, service_id, object_keys, manifest_id, owner_epoch, error, tokens_by_key)

    def retry_archived_publications(
        self, service_id: str, *, limit: int = 4, min_idle_seconds: float = 30.0
    ) -> ArchiveRetryResult:
        """Republish committed manifests whose publication failed, from the archive artifact, under their original ids."""
        return retry_archived_publications(self, service_id, limit=limit, min_idle_seconds=min_idle_seconds)

    def _retry_archived_manifest(self, service_id: str, claim: Any, owner_epoch: int) -> str:
        return retry_archived_manifest(self, service_id, claim, owner_epoch)

    def _rebuild_archived_events(self, manifest: ArchiveManifest) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        """Re-decode the archived source lines so events match what the original ingest published.

        The rebuilt archive rows must reproduce the manifest's canonical digest, which proves the events are the
        ones the pending publications were built from; NGWAF enrichment is replayed from the archived marker.
        """
        return rebuild_archived_events(self, manifest)

    def _build_aggregate_batches(
        self,
        service_id: str,
        domain: str,
        manifest_id: str,
        owner_epoch: int,
        events: Sequence[dict[str, Any]],
        *,
        source_keys: Sequence[str] = (),
        projections: RequestProjections | None = None,
        row_count: int | None = None,
        emit_assets_rollup: bool | None = None,
    ) -> list[HighScaleBatch]:
        effective_row_count = len(events) if row_count is None else row_count
        if (
            self._aggregates is None
            or (projections is None and not events)
            or (projections is not None and effective_row_count == 0)
        ):
            return []
        normalized_keys = tuple(sorted({k for k in source_keys if k}))
        batches_to_publish: list[HighScaleBatch] = []
        epoch_str = str(owner_epoch)
        if domain == "request":
            resolved_projections = projections if projections is not None else build_request_projections(tuple(events))
            if resolved_projections.dimension_counts:
                agg_id = build_batch_id_from_manifest_id(f"{manifest_id}:{domain}_aggregate")
                batches_to_publish.append(
                    HighScaleBatch(
                        agg_id,
                        service_id,
                        f"{domain}_aggregate",
                        epoch_str,
                        resolved_projections.dimension_counts,
                        source_keys=normalized_keys,
                    )
                )
            sub_domains: list[tuple[str, tuple[dict[str, Any], ...]]] = [
                ("origin_summary", resolved_projections.origin.summary_rows),
                ("origin_dimensions", resolved_projections.origin.dimension_rows),
                ("performance_dimensions", resolved_projections.performance.dimension_rows),
                ("performance_summary", resolved_projections.performance.summary_rows),
                ("performance_scatter", resolved_projections.performance.scatter_rows),
                ("security_dimensions", resolved_projections.security.dimension_rows),
                ("network_dimensions", resolved_projections.network.dimension_rows),
            ]
            include_assets = assets_rollup_write_enabled() if emit_assets_rollup is None else emit_assets_rollup
            if include_assets:
                sub_domains.extend(
                    [
                        ("assets_dims", resolved_projections.assets.dimension_rows),
                        ("assets_hotspots", resolved_projections.assets.hotspot_rows),
                    ]
                )
            for sub_domain, rows in sub_domains:
                if rows:
                    sub_id = build_batch_id_from_manifest_id(f"{manifest_id}:{sub_domain}")
                    batches_to_publish.append(
                        HighScaleBatch(
                            sub_id,
                            service_id,
                            sub_domain,
                            epoch_str,
                            rows,
                            source_keys=normalized_keys,
                        )
                    )
            del resolved_projections
        else:
            counts = compute_dimension_counts(domain, tuple(events))
            if counts:
                agg_id = build_batch_id_from_manifest_id(f"{manifest_id}:{domain}_aggregate")
                batches_to_publish.append(
                    HighScaleBatch(
                        agg_id,
                        service_id,
                        f"{domain}_aggregate",
                        epoch_str,
                        counts,
                        source_keys=normalized_keys,
                    )
                )
        return batches_to_publish

    def _publish_aggregates_batch(
        self,
        service_id: str,
        domain: str,
        manifest_id: str,
        owner_epoch: int,
        events: Sequence[dict[str, Any]],
        *,
        source_keys: Sequence[str] = (),
        projections: RequestProjections | None = None,
        row_count: int | None = None,
        emit_assets_rollup: bool | None = None,
        pre_encoded_batches: tuple[list[HighScaleBatch], Mapping[str, PreEncodedDerivedTable]] | None = None,
    ) -> tuple[bool, str | None]:
        effective_row_count = len(events) if row_count is None else row_count
        if (
            self._aggregates is None
            or (pre_encoded_batches is None and projections is None and not events)
            or (projections is not None and effective_row_count == 0)
        ):
            return True, None
        try:
            pre_by_id: Mapping[str, PreEncodedDerivedTable] | None = None
            if pre_encoded_batches is not None:
                batches_to_publish, pre_by_id = pre_encoded_batches
                if not batches_to_publish:
                    return True, None
            else:
                batches_to_publish = self._build_aggregate_batches(
                    service_id,
                    domain,
                    manifest_id,
                    owner_epoch,
                    events,
                    source_keys=source_keys,
                    projections=projections,
                    row_count=row_count,
                    emit_assets_rollup=emit_assets_rollup,
                )
            can_parallel_publish = (
                len(batches_to_publish) > 1
                and effective_row_count >= 2000
                and "InMemory" not in type(getattr(self._aggregates, "_manifests", None)).__name__
            )
            publish_many = getattr(self._aggregates, "publish_many", None)
            if len(batches_to_publish) > 1 and callable(publish_many):
                max_workers = _publish_max_workers(len(batches_to_publish)) if can_parallel_publish else 1
                if pre_by_id is not None:
                    publish_many(batches_to_publish, max_workers=max_workers, pre_encoded_by_batch_id=pre_by_id)
                else:
                    publish_many(batches_to_publish, max_workers=max_workers)
            elif can_parallel_publish:
                with ThreadPoolExecutor(max_workers=_publish_max_workers(len(batches_to_publish))) as pub_pool:
                    futs = [
                        pub_pool.submit(self._aggregates.publish, b, pre_encoded=pre_by_id[b.batch_id])
                        if pre_by_id is not None
                        else pub_pool.submit(self._aggregates.publish, b)
                        for b in batches_to_publish
                    ]
                    for fut in futs:
                        fut.result()
            else:
                for b in batches_to_publish:
                    if pre_by_id is not None:
                        self._aggregates.publish(b, pre_encoded=pre_by_id[b.batch_id])
                    else:
                        self._aggregates.publish(b)
            return True, None
        except Exception as exc:
            logger.exception(
                "high-scale batch aggregate publish failed",
                extra={"service_id": service_id, "domain": domain, "manifest_id": manifest_id},
            )
            return False, str(exc)

    def _build_cmcd_batch(
        self,
        service_id: str,
        batch_id: str,
        owner_epoch: int,
        events: Sequence[dict[str, Any]],
        *,
        source_keys: Sequence[str] = (),
        before_visible: Callable[[], None] | None = None,
    ) -> HighScaleBatch | None:
        normalized_keys = tuple(sorted({k for k in source_keys if k}))
        rows: list[dict[str, Any]] = []
        skipped = 0
        for event in events:
            if not event.get("cmcd"):
                continue
            try:
                projection = project_cmcd(event)
            except ValueError:
                skipped += 1
                continue
            if projection is not None:
                rows.append(projection)
        if skipped:
            logger.warning(
                "high-scale cmcd projection skipped malformed events",
                extra={"service_id": service_id, "skipped": skipped},
            )
        if not rows:
            return None
        return HighScaleBatch(
            batch_id,
            service_id,
            "cmcd",
            str(owner_epoch),
            tuple(rows),
            source_keys=normalized_keys,
            before_visible=before_visible,
        )

    def _publish_cmcd_projection(
        self,
        service_id: str,
        batch_id: str,
        owner_epoch: int,
        events: Sequence[dict[str, Any]],
        *,
        source_keys: Sequence[str] = (),
        before_visible: Callable[[], None] | None = None,
    ) -> tuple[bool, str | None]:
        try:
            cmcd_batch = self._build_cmcd_batch(
                service_id,
                batch_id,
                owner_epoch,
                events,
                source_keys=source_keys,
                before_visible=before_visible,
            )
            if cmcd_batch is not None:
                self._serving.publish(cmcd_batch)
            return True, None
        except _StaleSourceClaimError:
            raise
        except Exception as exc:
            logger.exception(
                "high-scale cmcd projection publish failed", extra={"service_id": service_id, "batch_id": batch_id}
            )
            return False, str(exc)

    def _publish_control_manifest(self, manifest: ArchiveManifest, owner_epoch: int) -> None:
        if self._control is None:
            raise RuntimeError("self._control is unexpectedly None")
        accepts_state = False
        try:
            accepts_state = "state" in inspect.signature(self._control.register_archive_manifest).parameters
        except (TypeError, ValueError):
            accepts_state = False
        if accepts_state:
            reg_fn: Any = self._control.register_archive_manifest
            record = reg_fn(manifest, owner_epoch=owner_epoch, state=ArchiveState.MANIFEST_COMMITTED)
        else:
            record = self._control.register_archive_manifest(manifest, owner_epoch=owner_epoch)
        states = (
            ArchiveState.ARTIFACT_UPLOADING,
            ArchiveState.ARTIFACT_VERIFIED,
            ArchiveState.MANIFEST_PREPARED,
            ArchiveState.MANIFEST_COMMITTED,
        )
        state_index = states.index(record.state)
        for next_state in states[state_index + 1 :]:
            self._control.transition_archive_manifest(
                manifest.manifest_id,
                expected_state=states[state_index],
                next_state=next_state,
                expected_owner_epoch=owner_epoch,
            )
            state_index += 1


class SourceControlPlane(Protocol):
    def owner(self, service_id: str) -> Any: ...
    def source(self, service_id: str, object_key: str) -> Any: ...
    def source_cursor_for(self, service_id: str, domain: str, *, partition_id: str = "default") -> str: ...
    def acquire_discovery_page(
        self, service_id: str, domain: str, *, partition_id: str, min_interval_seconds: float
    ) -> tuple[str, datetime] | None: ...
    def commit_discovery_page(
        self,
        service_id: str,
        domain: str,
        *,
        partition_id: str,
        version: datetime,
        cursor: str,
        sweep_cursor: str | None,
        forward_pages: int | None,
        expected_owner: str,
        expected_owner_epoch: int,
    ) -> bool: ...
    def source_reinspection_state_for(
        self, service_id: str, domain: str, *, partition_id: str = "default"
    ) -> tuple[str, int]: ...
    def acquire_recent_scan(
        self, service_id: str, domain: str, *, partition_id: str, min_interval_seconds: float
    ) -> tuple[str, datetime] | None: ...
    def advance_recent_scan(
        self,
        service_id: str,
        domain: str,
        *,
        partition_id: str,
        listed_at: datetime,
        cursor: str,
        expected_owner: str,
        expected_owner_epoch: int,
    ) -> None: ...
    def advance_reinspection_state(
        self,
        service_id: str,
        domain: str,
        reinspection_cursor: str,
        forward_pages_since_reinspection: int,
        *,
        partition_id: str = "default",
        expected_owner: str,
        expected_owner_epoch: int,
    ) -> None: ...
    def discover_source(
        self,
        service_id: str,
        domain: str,
        object_key: str,
        checksum: str,
        *,
        size_bytes: int,
        version: str | None,
        expected_owner: str,
        expected_owner_epoch: int,
    ) -> Any: ...

    def advance_settled_watermark(
        self,
        service_id: str,
        domain: str,
        *,
        settled_through: datetime,
        source_cursor: str,
        expected_owner: str,
        expected_owner_epoch: int,
    ) -> tuple[datetime, int] | None: ...
    def claim_source(
        self,
        service_id: str,
        object_key: str,
        worker_id: str,
        *,
        expected_owner: str,
        expected_owner_epoch: int,
        lease_seconds: float,
        now: datetime | None = None,
    ) -> Any: ...


@dataclass(frozen=True)
class PageRun:
    cursor: str | None
    next_cursor: str | None
    discovered: int
    processed: int
    duplicates: int
    failed: int
    missing: int = 0


def _owner_fields(owner: Any) -> tuple[str, int, str | None]:
    return owner.current_owner, int(owner.owner_epoch), getattr(owner, "source_cursor", None)


class HighScaleWorkerCoordinator:
    """Runs bounded discovery and processing under an owner-epoch fence."""

    def __init__(
        self,
        *,
        lister: SourceObjectLister,
        reader: SourceObjectReader,
        controller: HighScaleIngestController,
        ownership: Any,
        ledger: Any,
        worker_id: str,
        control_plane: SourceControlPlane | None = None,
        page_size: int = 100,
        lease_seconds: float = 300.0,
        object_concurrency: int = 1,
        min_discovery_interval_seconds: float = 0.0,
    ) -> None:
        if not worker_id:
            raise ValueError("worker identity is required")
        if page_size <= 0 or page_size > MAX_SOURCE_PAGE_SIZE:
            raise ValueError(f"page_size must be between 1 and {MAX_SOURCE_PAGE_SIZE}")
        if lease_seconds <= 0:
            raise ValueError("lease_seconds must be positive")
        if object_concurrency <= 0:
            raise ValueError("object_concurrency must be positive")
        if min_discovery_interval_seconds < 0:
            raise ValueError("min_discovery_interval_seconds must be non-negative")
        self._lister = lister
        self._reader = reader
        self._controller = controller
        self._ownership = ownership
        self._ledger = ledger
        self._worker_id = worker_id
        self._control = control_plane
        self._page_size = page_size
        self._lease_seconds = lease_seconds
        self._object_concurrency = object_concurrency
        self._min_discovery_interval_seconds = float(min_discovery_interval_seconds)
        self._last_settled_hour: dict[tuple[str, str], datetime] = {}

    def retry_archived_publications(self, *, service_id: str, limit: int = 4) -> ArchiveRetryResult:
        return self._controller.retry_archived_publications(service_id, limit=limit)

    def run_page(
        self,
        *,
        service_id: str,
        domain: str,
        cursor: str | None = None,
        partition_id: str = "default",
        partition_prefix: str = "",
        now: datetime | None = None,
        skip_discovery: bool = False,
    ) -> PageRun:
        current_owner, epoch, persisted_cursor = _owner_fields(self._owner(service_id))
        self._require_high_scale(current_owner, service_id)
        has_discovery_slot = self._control is not None and (
            getattr(type(self._control), "try_acquire_discovery_slot", None) is not None
            or "try_acquire_discovery_slot" in vars(self._control)
        )
        should_list = not skip_discovery
        page_version: datetime | None = None
        if should_list and self._control is not None and hasattr(type(self._control), "acquire_discovery_page"):
            slot = self._control.acquire_discovery_page(
                service_id,
                domain,
                partition_id=partition_id,
                min_interval_seconds=self._min_discovery_interval_seconds if cursor is None else 0,
            )
            should_list = slot is not None
            if slot is not None:
                persisted_cursor, page_version = slot
        elif should_list and cursor is None and self._min_discovery_interval_seconds > 0 and has_discovery_slot:
            if self._control is None:
                raise RuntimeError("discovery slot support requires a control plane")
            should_list = bool(
                getattr(self._control, "try_acquire_discovery_slot")(
                    service_id,
                    domain,
                    partition_id=partition_id,
                    min_interval_seconds=self._min_discovery_interval_seconds,
                )
            )
        if should_list and cursor is None and page_version is None:
            cursor_reader = self._control if self._control is not None else self._ownership
            if hasattr(cursor_reader, "source_cursor_for"):
                if partition_id != "default":
                    try:
                        persisted_cursor = cursor_reader.source_cursor_for(
                            service_id, domain, partition_id=partition_id
                        )
                    except TypeError:
                        persisted_cursor = cursor_reader.source_cursor_for(service_id, domain)
                else:
                    persisted_cursor = cursor_reader.source_cursor_for(service_id, domain)
        listing_cursor = persisted_cursor if cursor is None else cursor
        recent_lister = (
            self._lister
            if isinstance(self._lister, S3SourceObjectLister)
            and self._control is not None
            and hasattr(type(self._control), "acquire_recent_scan")
            and cursor is None
            else None
        )
        has_reinspection = self._control is not None and (
            domain in RUM_SOURCE_DOMAINS or (domain == "request" and recent_lister is not None)
        )
        sweep_options = {"partition_id": partition_id} if partition_id != "default" else {}
        recent_slot: tuple[str, datetime] | None = None
        recent_cursor: str | None = None
        recent_error: Exception | None = None
        page: SourceObjectPage | None = None
        if should_list:
            listing_options: dict[str, Any] = {}
            if has_reinspection and self._control is not None:
                reinspection_cursor, fwd_pages = self._control.source_reinspection_state_for(
                    service_id, domain, **sweep_options
                )
                listing_options = {
                    "reinspection_cursor": reinspection_cursor,
                    "reinspect": fwd_pages >= RUM_REINSPECTION_INTERVAL,
                    "forward_pages_since_reinspection": fwd_pages,
                }
            if partition_prefix:
                listing_options["partition_prefix"] = partition_prefix
            if recent_lister is not None:
                listing_options["discovery_time"] = now or datetime.now(UTC)
                if self._control is not None:
                    continuation = (
                        listing_cursor
                        and listing_cursor != INITIAL_SOURCE_CURSOR
                        and not listing_cursor.startswith(TERMINAL_SOURCE_CURSOR_PREFIX)
                    )
                    recent_slot = self._control.acquire_recent_scan(
                        service_id,
                        domain,
                        partition_id=partition_id,
                        min_interval_seconds=self._min_discovery_interval_seconds if continuation else 0,
                    )
            page = self._lister.list_source_objects(
                service_id, domain, page_size=self._page_size, cursor=listing_cursor, **listing_options
            )
            objects = tuple(page.objects)
            if len(objects) > self._page_size:
                raise ValueError("source object listing exceeded page_size")
            # Only the forward page owns the forward token and the terminal high-water key.
            next_cursor = page.next_cursor
            if next_cursor is None:
                if objects:
                    next_cursor = f"{TERMINAL_SOURCE_CURSOR_PREFIX}{objects[-1].object_key}"
                if isinstance(listing_cursor, str) and listing_cursor.startswith(TERMINAL_SOURCE_CURSOR_PREFIX):
                    next_cursor = max(listing_cursor, next_cursor or "")
                elif not objects and listing_cursor and listing_cursor != INITIAL_SOURCE_CURSOR:
                    # The tail may have been deleted between pages. Legacy opaque tokens have no anchor.
                    anchor = _forward_anchor(listing_cursor)
                    next_cursor = TERMINAL_SOURCE_CURSOR_PREFIX + anchor if anchor else INITIAL_SOURCE_CURSOR
            if (
                recent_lister is not None
                and recent_slot is not None
                and (listing_cursor != INITIAL_SOURCE_CURSOR or page.next_cursor is not None)
            ):
                try:
                    recent = recent_lister.list_recent_objects(
                        domain,
                        partition_prefix=partition_prefix,
                        now=listing_options["discovery_time"],
                        cursor=recent_slot[0],
                        page_size=self._page_size,
                    )
                except Exception as exc:
                    # Report the failed LIST after committing the independent forward page.
                    recent_error = exc
                else:
                    recent_cursor = recent.next_cursor
                    unique = {obj.object_key: obj for obj in objects}
                    for obj in recent.objects:
                        if unique.setdefault(obj.object_key, obj) != obj:
                            raise ValueError(f"source identity changed for {obj.object_key}")
                    objects = tuple(unique.values())
                    logger.debug(
                        "high-scale recent discovery",
                        extra={
                            "service_id": service_id,
                            "domain": domain,
                            "recent_keys": len(recent.objects),
                            "additional_keys": len(objects) - len(page.objects),
                            "truncated": recent_cursor != INITIAL_SOURCE_CURSOR,
                        },
                    )
            expired_sources = self._expired_claim_descriptors(service_id, domain)
            if self._control is not None and (
                getattr(type(self._control), "discover_sources_batch", None) is not None
                or "discover_sources_batch" in vars(self._control)
            ):
                discovered_by_key = getattr(self._control, "discover_sources_batch")(
                    service_id, domain, objects, expected_owner=current_owner, expected_owner_epoch=epoch
                )
            else:
                discovered_by_key = {
                    s.object_key: self._discover(service_id, domain, s, current_owner, epoch) for s in objects
                }
        else:
            objects = ()
            expired_sources = self._expired_claim_descriptors(service_id, domain)
            discovered_by_key = {}
            next_cursor = listing_cursor

        has_postgres_queue = self._has_postgres_discovered_queue()
        processed = duplicates = failed = missing = 0
        active_sources: list[SourceObjectDescriptor] = list(expired_sources)
        active_keys = {s.object_key for s in active_sources}
        if has_postgres_queue:
            for s in self._queued_discovered_descriptors(service_id, domain):
                if s.object_key not in active_keys:
                    active_sources.append(s)
                    active_keys.add(s.object_key)
        for s in objects:
            if s.object_key in active_keys:
                continue
            rec_status = getattr(discovered_by_key.get(s.object_key), "status", None)
            is_terminal = (
                rec_status in _TERMINAL_SOURCE_STATES
                if isinstance(rec_status, str)
                else self._already_terminal(service_id, s.object_key)
            )
            if is_terminal:
                duplicates += 1
            else:
                active_sources.append(s)
                active_keys.add(s.object_key)

        is_final_chunk = True
        if active_sources:
            source_chunks = self._chunk_active_sources(active_sources, service_id=service_id, domain=domain)
            for chunk_idx, source_chunk in enumerate(source_chunks):
                is_final_chunk = chunk_idx == len(source_chunks) - 1
                unclaimable_keys: set[str] = set()
                claim_tokens_by_key: dict[str, Any] = {}
                if self._control is not None and (
                    getattr(type(self._control), "claim_sources_batch", None) is not None
                    or "claim_sources_batch" in vars(self._control)
                ):
                    claims = getattr(self._control, "claim_sources_batch")(
                        service_id,
                        tuple(s.object_key for s in source_chunk),
                        self._worker_id,
                        expected_owner=current_owner,
                        expected_owner_epoch=epoch,
                        lease_seconds=self._lease_seconds,
                        now=now,
                    )
                    claimed_keys = {c.object_key for c in claims}
                    claim_tokens_by_key = {c.object_key: c.claim_token for c in claims}
                elif self._control is not None:
                    claimed_keys = set()
                    for s in source_chunk:
                        try:
                            c = self._control.claim_source(
                                service_id,
                                s.object_key,
                                self._worker_id,
                                expected_owner=current_owner,
                                expected_owner_epoch=epoch,
                                lease_seconds=self._lease_seconds,
                                now=now,
                            )
                            if c.claimed:
                                claimed_keys.add(s.object_key)
                                if hasattr(self._control, "source"):
                                    source = self._control.source(service_id, s.object_key)
                                    claim_tokens_by_key[s.object_key] = source.claim_token
                        except ValueError:
                            if not self._already_terminal(service_id, s.object_key):
                                failed += 1
                                unclaimable_keys.add(s.object_key)
                else:
                    claimed_keys = {
                        s.object_key
                        for s in source_chunk
                        if self._ledger.claim(service_id, s.object_key, self._worker_id).claimed
                    }

                to_read: list[SourceObjectDescriptor] = []
                for s in source_chunk:
                    if s.object_key in claimed_keys:
                        to_read.append(s)
                    elif s.object_key not in unclaimable_keys:
                        duplicates += 1

                if to_read:
                    from contextlib import nullcontext

                    from backend.utils.telemetry import get_process_context, process_context_scope

                    outer_ctx = get_process_context() or ""

                    def read_one(
                        src: SourceObjectDescriptor,
                    ) -> tuple[SourceObjectDescriptor, bytes | None, str | None, bool]:
                        with process_context_scope(outer_ctx) if outer_ctx else nullcontext():
                            try:
                                return (
                                    src,
                                    self._reader.read_source_object(service_id, domain, src.object_key),
                                    None,
                                    False,
                                )
                            except SourceObjectMissingError as exc:
                                return (src, None, str(exc), True)
                            except Exception as exc:
                                return (src, None, str(exc), False)

                    workers = min(self._object_concurrency, len(to_read))
                    if workers <= 1:
                        read_results = [read_one(s) for s in to_read]
                    else:
                        with ThreadPoolExecutor(
                            max_workers=workers, thread_name_prefix="high-scale-batch-reader"
                        ) as pool:
                            read_results = list(pool.map(read_one, to_read))

                    valid_payloads: list[tuple[SourceObjectDescriptor, bytes]] = []
                    for src, data, err, is_missing in read_results:
                        if is_missing:
                            self._mark_missing(
                                service_id,
                                object_key=src.object_key,
                                expected_owner=current_owner,
                                expected_epoch=epoch,
                                error=err or "missing",
                                now=now,
                            )
                            missing += 1
                        elif err is not None:
                            logger.exception(
                                "high-scale source read failed",
                                extra={
                                    "service_id": service_id,
                                    "domain": domain,
                                    "object_key": src.object_key,
                                    "error": err,
                                },
                            )
                            failed += 1
                        elif data is not None:
                            valid_payloads.append((src, data))
                    del read_results

                    if valid_payloads:
                        released_keys: set[str] = set()
                        try:
                            ingest_kwargs: dict[str, Any] = {}
                            if partition_id != "default":
                                ingest_kwargs["partition_id"] = partition_id
                            batch_res = self._controller.ingest_batch(
                                service_id=service_id,
                                domain=domain,
                                sources_payloads=valid_payloads,
                                next_cursor=(
                                    next_cursor
                                    if should_list
                                    and page_version is None
                                    and is_final_chunk
                                    and failed == 0
                                    and (page is None or not page.reinspection_page)
                                    else None
                                ),
                                claim_tokens=(
                                    tuple(
                                        claim_tokens_by_key[src.object_key]
                                        for src, _ in valid_payloads
                                        if src.object_key in claim_tokens_by_key
                                    )
                                    if self._control is not None
                                    else ()
                                ),
                                now=now,
                                released_source_keys=released_keys,
                                **ingest_kwargs,
                            )
                            if getattr(batch_res, "derived_publication_complete", True):
                                processed += batch_res.sources_count
                            else:
                                failed += len(valid_payloads)
                        except Exception as exc:
                            err_text = str(exc)
                            if isinstance(exc, _BatchDecodedLimitExceeded) and len(valid_payloads) == 1:
                                src_desc, src_payload = valid_payloads[0]
                                err_text = (
                                    "single source object exceeds HIGH_SCALE_BATCH_DECODED_MAX_BYTES "
                                    f"({HIGH_SCALE_BATCH_DECODED_MAX_BYTES})"
                                )
                                logger.warning(
                                    "high-scale single source object exceeds HIGH_SCALE_BATCH_DECODED_MAX_BYTES; "
                                    "leaving object retriable without dropping rows",
                                    extra={
                                        "service_id": service_id,
                                        "domain": domain,
                                        "object_key": src_desc.object_key,
                                        "compressed_bytes": len(src_payload),
                                        "decoded_max_bytes": HIGH_SCALE_BATCH_DECODED_MAX_BYTES,
                                    },
                                )
                            elif isinstance(exc, _BatchDecodedLimitExceeded):
                                logger.warning(
                                    "high-scale batch decoded size exceeds HIGH_SCALE_BATCH_DECODED_MAX_BYTES; "
                                    "split batch or isolate oversized object",
                                    extra={
                                        "service_id": service_id,
                                        "domain": domain,
                                        "count": len(valid_payloads),
                                        "decoded_max_bytes": HIGH_SCALE_BATCH_DECODED_MAX_BYTES,
                                    },
                                )
                            else:
                                logger.exception(
                                    "high-scale batch ingest failed",
                                    extra={"service_id": service_id, "domain": domain, "count": len(valid_payloads)},
                                )
                            if (
                                isinstance(exc, ValueError)
                                and not isinstance(exc, _BatchDecodedLimitExceeded)
                                and len(valid_payloads) == 1
                            ):
                                try:
                                    self._mark_missing(
                                        service_id,
                                        object_key=valid_payloads[0][0].object_key,
                                        expected_owner=current_owner,
                                        expected_epoch=epoch,
                                        error=err_text,
                                        now=now,
                                    )
                                    failed += 1
                                    continue
                                except Exception:
                                    logger.debug("mark_missing after single-object ValueError failed", exc_info=True)
                            unreleased_keys = tuple(
                                src.object_key for src, _ in valid_payloads if src.object_key not in released_keys
                            )
                            if (
                                unreleased_keys
                                and self._control is not None
                                and hasattr(self._control, "fail_sources_batch")
                            ):
                                try:
                                    self._control.fail_sources_batch(
                                        service_id,
                                        unreleased_keys,
                                        expected_owner_epoch=epoch,
                                        error=err_text,
                                        claim_tokens=tuple(
                                            claim_tokens_by_key[key]
                                            for key in unreleased_keys
                                            if key in claim_tokens_by_key
                                        ),
                                    )
                                except Exception:
                                    logger.debug("fail_sources_batch after ingest_batch error failed", exc_info=True)
                            elif self._control is None and hasattr(self._ledger, "mark_failed"):
                                for src, _ in valid_payloads:
                                    if src.object_key in released_keys:
                                        continue
                                    cur = self._ledger.source(service_id, src.object_key)
                                    if cur is not None:
                                        self._ledger.mark_failed(
                                            service_id, src.object_key, cur.lease_generation, err_text
                                        )
                            failed += len(valid_payloads)
                    break

        if should_list and failed == 0 and (is_final_chunk or has_postgres_queue):
            if page is None:
                raise RuntimeError("source listing completed without a page")
            if (
                recent_slot is not None
                and recent_cursor is not None
                and recent_cursor != recent_slot[0]
                and self._control is not None
            ):
                self._control.advance_recent_scan(
                    service_id,
                    domain,
                    partition_id=partition_id,
                    listed_at=recent_slot[1],
                    cursor=recent_cursor,
                    expected_owner=current_owner,
                    expected_owner_epoch=epoch,
                )
            committed = True
            if page_version is not None and self._control is not None:
                committed = self._control.commit_discovery_page(
                    service_id,
                    domain,
                    partition_id=partition_id,
                    version=page_version,
                    cursor=next_cursor or INITIAL_SOURCE_CURSOR,
                    sweep_cursor=page.next_reinspection_cursor if has_reinspection else None,
                    forward_pages=page.forward_pages_since_reinspection if has_reinspection else None,
                    expected_owner=current_owner,
                    expected_owner_epoch=epoch,
                )
                if not committed:
                    logger.debug(
                        "high-scale discovery page superseded", extra={"service_id": service_id, "domain": domain}
                    )
            elif page.reinspection_page and has_reinspection and self._control is not None:
                self._control.advance_reinspection_state(
                    service_id,
                    domain,
                    page.next_reinspection_cursor or INITIAL_SOURCE_CURSOR,
                    page.forward_pages_since_reinspection or 0,
                    expected_owner=current_owner,
                    expected_owner_epoch=epoch,
                    **sweep_options,
                )
            else:
                self._advance_cursor(
                    service_id,
                    domain,
                    next_cursor or (INITIAL_SOURCE_CURSOR if listing_cursor == INITIAL_SOURCE_CURSOR else None),
                    current_owner,
                    epoch,
                    partition_id=partition_id,
                    reinspection_cursor=page.next_reinspection_cursor if has_reinspection else None,
                    forward_pages_since_reinspection=(
                        page.forward_pages_since_reinspection if has_reinspection else None
                    ),
                )
            if committed and not page.reinspection_page:
                if (
                    page.next_cursor is None
                    and recent_error is None
                    and self._control is not None
                    and hasattr(self._control, "advance_settled_watermark")
                    and next_cursor is not None
                    and next_cursor != INITIAL_SOURCE_CURSOR
                ):
                    observed = (now or datetime.now(UTC)).astimezone(UTC)
                    settled_through = observed.replace(minute=0, second=0, microsecond=0) - timedelta(hours=1)
                    if self._last_settled_hour.get((service_id, domain)) != settled_through:
                        advanced = self._control.advance_settled_watermark(
                            service_id,
                            domain,
                            settled_through=settled_through,
                            source_cursor=next_cursor,
                            expected_owner=current_owner,
                            expected_owner_epoch=epoch,
                        )
                        advanced_dt = advanced[0] if isinstance(advanced, tuple) and advanced else advanced
                        if isinstance(advanced_dt, datetime) and advanced_dt >= settled_through:
                            self._last_settled_hour[(service_id, domain)] = settled_through
                        logger.info(
                            "high-scale settled watermark",
                            extra={
                                "service_id": service_id,
                                "domain": domain,
                                "settled_through": settled_through.isoformat(),
                                "advanced": advanced is not None,
                            },
                        )
        if recent_error is not None:
            raise recent_error
        return PageRun(listing_cursor, next_cursor, len(objects), processed, duplicates, failed, missing)

    def flush_archive_snapshot(
        self,
        *,
        service_id: str,
        domain: str,
        snapshot_interval_minutes: int = 5,
        force: bool = False,
        now: datetime | None = None,
        max_objects: int | None = None,
        max_bytes: int | None = None,
    ) -> SnapshotFlushResult:
        """Delegate consolidated archive snapshot flushing to the ingest controller."""
        return self._controller.flush_archive_snapshot(
            service_id=service_id,
            domain=domain,
            reader=self._reader,
            snapshot_interval_minutes=snapshot_interval_minutes,
            force=force,
            now=now,
            max_objects=max_objects,
            max_bytes=max_bytes,
        )

    def _chunk_active_sources(
        self,
        active_sources: Sequence[SourceObjectDescriptor],
        *,
        service_id: str | None = None,
        domain: str | None = None,
    ) -> list[list[SourceObjectDescriptor]]:
        max_batch_objects = max(
            1, int(os.getenv("HIGH_SCALE_MAX_BATCH_OBJECTS", str(HIGH_SCALE_DEFAULT_MAX_BATCH_OBJECTS)))
        )
        max_batch_bytes = min(
            HIGH_SCALE_PAGE_MAX_BYTES,
            max(1, int(os.getenv("HIGH_SCALE_MAX_BATCH_BYTES", str(HIGH_SCALE_DEFAULT_MAX_BATCH_BYTES)))),
        )
        effective_max_batch_bytes = max_batch_bytes
        if service_id is not None and domain is not None:
            ratio_fn = getattr(self._controller, "observed_decoded_ratio", None)
            if callable(ratio_fn):
                candidate = ratio_fn(service_id, domain)
                if isinstance(candidate, (int, float)) and not isinstance(candidate, bool) and candidate > 0:
                    ratio = max(_MIN_DECODED_RATIO, min(_MAX_DECODED_RATIO, float(candidate)))
                    effective_max_batch_bytes = min(
                        max_batch_bytes,
                        max(1, int(HIGH_SCALE_BATCH_DECODED_MAX_BYTES / ratio)),
                    )
        chunks: list[list[SourceObjectDescriptor]] = []
        current: list[SourceObjectDescriptor] = []
        current_bytes = 0
        for src in active_sources:
            src_bytes = max(0, int(src.size_bytes or 0))
            if current and (
                len(current) >= max_batch_objects or (current_bytes + src_bytes) > effective_max_batch_bytes
            ):
                chunks.append(current)
                current = []
                current_bytes = 0
            current.append(src)
            current_bytes += src_bytes
        if current:
            chunks.append(current)
        return chunks

    def _has_postgres_discovered_queue(self) -> bool:
        from backend.high_scale.postgres_control import PostgresControlPlane

        return isinstance(self._control, PostgresControlPlane)

    def _queued_discovered_descriptors(self, service_id: str, domain: str) -> list[SourceObjectDescriptor]:
        from backend.high_scale.postgres_control import PostgresControlPlane

        if not isinstance(self._control, PostgresControlPlane):
            return []
        with self._control.transaction(read_only=True) as connection:
            rows = connection.execute(
                "SELECT object_key, checksum, size_bytes, version FROM high_scale_source_objects "
                "WHERE service_id=%s AND domain=%s AND status='discovered' AND lease_until IS NULL "
                "AND ("
                "(retry_after IS NOT NULL AND retry_after <= clock_timestamp()) "
                "OR (retry_after IS NULL AND (last_error IS NULL OR updated_at <= clock_timestamp() - interval '30 seconds'))"
                ") "
                "ORDER BY discovered_at, object_key LIMIT %s",
                (service_id, domain, self._page_size),
            ).fetchall()
        return [SourceObjectDescriptor(str(r[0]), str(r[1]), int(r[2] or 0), r[3]) for r in rows]

    def _expired_claim_descriptors(self, service_id: str, domain: str) -> list[SourceObjectDescriptor]:
        expired_claims = getattr(self._control if self._control is not None else self._ledger, "expired_claims", None)
        if expired_claims is None:
            return []
        return [
            SourceObjectDescriptor(s.object_key, s.checksum, s.size_bytes, s.version)
            for s in expired_claims(service_id, domain, limit=self._page_size)
        ]

    def _mark_missing(
        self,
        service_id: str,
        *,
        object_key: str,
        expected_owner: str,
        expected_epoch: int,
        error: str,
        now: datetime | None,
    ) -> None:
        if self._control is not None and hasattr(self._control, "mark_source_missing"):
            self._control.mark_source_missing(
                service_id,
                object_key,
                expected_owner=expected_owner,
                expected_owner_epoch=expected_epoch,
                error=error,
                now=now,
            )
        elif hasattr(self._ledger, "mark_source_missing"):
            self._ledger.mark_source_missing(service_id, object_key, error=error)

    def _owner(self, service_id: str) -> Any:
        return self._control.owner(service_id) if self._control is not None else self._ownership.get(service_id)

    def _discover(
        self, service_id: str, domain: str, source: SourceObjectDescriptor, expected_owner: str, epoch: int
    ) -> Any:
        if self._control is not None:
            return self._control.discover_source(
                service_id,
                domain,
                source.object_key,
                source.checksum,
                size_bytes=source.size_bytes,
                version=source.version,
                expected_owner=expected_owner,
                expected_owner_epoch=epoch,
            )
        return self._ledger.discover(
            service_id,
            domain,
            source.object_key,
            source.checksum,
            size_bytes=source.size_bytes,
            version=source.version,
        )

    def _advance_cursor(
        self,
        service_id: str,
        domain: str,
        cursor: str | None,
        owner: str,
        epoch: int,
        *,
        partition_id: str = "default",
        reinspection_cursor: str | None = None,
        forward_pages_since_reinspection: int | None = None,
    ) -> None:
        if cursor is None:
            return
        if self._control is not None and hasattr(self._control, "advance_source_cursor"):
            state_kwargs: dict[str, Any] = (
                {
                    "reinspection_cursor": reinspection_cursor,
                    "forward_pages_since_reinspection": forward_pages_since_reinspection,
                }
                if reinspection_cursor is not None and forward_pages_since_reinspection is not None
                else {}
            )
            if partition_id != "default":
                state_kwargs["partition_id"] = partition_id
            self._control.advance_source_cursor(
                service_id, cursor, expected_owner=owner, expected_owner_epoch=epoch, domain=domain, **state_kwargs
            )
        elif hasattr(self._ownership, "advance_cursor"):
            self._ownership.advance_cursor(
                service_id, cursor, expected_owner=owner, expected_epoch=epoch, domain=domain
            )

    def _already_terminal(self, service_id: str, object_key: str) -> bool:
        source = None
        if self._control is not None and hasattr(self._control, "source"):
            try:
                source = self._control.source(service_id, object_key)
            except KeyError:
                source = None
        elif hasattr(self._ledger, "source"):
            source = self._ledger.source(service_id, object_key)
        elif hasattr(self._ledger, "get_source"):
            source = self._ledger.get_source(service_id, object_key)
        return getattr(source, "status", None) in _TERMINAL_SOURCE_STATES

    @staticmethod
    def _require_high_scale(owner: str, service_id: str) -> None:
        if owner != "high_scale":
            raise RuntimeError(f"high-scale worker is not the owner for {service_id}")


_TERMINAL_SOURCE_STATES = frozenset({"appended", "archived", "acknowledged", "source_deleted", "source_missing"})
