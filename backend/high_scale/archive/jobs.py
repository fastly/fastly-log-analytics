"""Typed archive, deployment profile, serving-volume contracts, and verified archive publication for the high-scale plane."""

from __future__ import annotations

import sys
from collections.abc import Iterable
from dataclasses import dataclass
from typing import TYPE_CHECKING, Any

if TYPE_CHECKING:
    from backend.high_scale.cmcd import project_cmcd
    from backend.high_scale.origin import build_origin_projection_rows
    from backend.high_scale.performance import build_performance_projection_rows

import structlog

logger = structlog.get_logger("backend.high_scale.archive")

from backend.high_scale._common import (
    MAX_PARQUET_ARTIFACT_BYTES,
    MAX_PARQUET_ARTIFACT_ROWS,
    iter_bounded_parquet_rows,
)
from backend.high_scale.archive.clickhouse_batch import (
    ClickHousePublication,
    HighScaleBatch,
    PublicationStatus,
    row_matches_serving_domain,
)
from backend.high_scale.archive.manifests import (
    ArchiveManifest,
    ArchivePublication,
    PublicationResult,
    _restore_sparse_maps,
    event_digest,
)


@dataclass(frozen=True)
class ReplayResult:
    manifest_id: str
    rows_read: int
    publication: PublicationResult


@dataclass(frozen=True)
class ProjectionReplayResult:
    manifest_id: str
    rows_read: int
    rows_published: int


def _manifest_domain(manifest: ArchiveManifest) -> str:
    domain = getattr(manifest, "domain", None)
    if domain:
        return str(domain)
    source = getattr(manifest, "source", None)
    return str(source.domain) if source is not None and getattr(source, "domain", None) else "request"


def _manifest_service_id(manifest: ArchiveManifest) -> str:
    service_id = getattr(manifest, "service_id", None)
    if service_id:
        return str(service_id)
    source = getattr(manifest, "source", None)
    return str(source.service_id) if source is not None and getattr(source, "service_id", None) else ""


def replay_manifest(
    manifest: ArchiveManifest,
    archive: ArchivePublication,
    publication: ClickHousePublication,
    *,
    batch_id: str | None = None,
) -> ReplayResult:
    """Replay one archived manifest into ClickHouse."""
    rows = _read_manifest_rows(manifest, archive)
    manifest_domain = _manifest_domain(manifest)
    serving_rows = tuple(
        row
        for row in rows
        if row.get("_record_kind", "event") == "event" and row_matches_serving_domain(manifest_domain, row)
    )
    resolved_batch_id = batch_id or f"replay:{manifest.manifest_id}"
    if not serving_rows:
        return ReplayResult(
            manifest.manifest_id,
            0,
            PublicationResult(
                batch_id=resolved_batch_id, status=PublicationStatus.VISIBLE, rows_visible=0, duplicate=False
            ),
        )
    result = publication.publish(_batch_from_rows(resolved_batch_id, manifest, serving_rows))
    return ReplayResult(manifest.manifest_id, len(serving_rows), result)


def _load_manifest_request_events(
    manifest: ArchiveManifest, archive: ArchivePublication, *, projection_label: str
) -> tuple[dict[str, Any], ...]:
    if _manifest_domain(manifest) != "request":
        raise ValueError(f"{projection_label} projections can only be rebuilt from request manifests")
    return tuple(row for row in _read_manifest_rows(manifest, archive) if row.get("_record_kind", "event") == "event")


def _publish_projection_batches(
    manifest: ArchiveManifest,
    serving_rows: tuple[dict[str, Any], ...],
    publication: ClickHousePublication,
    batches: Iterable[tuple[str, str, tuple[dict[str, Any], ...]]],
) -> ProjectionReplayResult:
    published = sum(
        publication.publish(_batch_from_rows(batch_id, manifest, projected_rows, domain=domain)).rows_visible
        for batch_id, domain, projected_rows in batches
        if projected_rows
    )
    return ProjectionReplayResult(manifest.manifest_id, len(serving_rows), published)


def replay_origin_projections(
    manifest: ArchiveManifest, archive: ArchivePublication, publication: ClickHousePublication, *, rebuild_id: str
) -> ProjectionReplayResult:
    serving_rows = _load_manifest_request_events(manifest, archive, projection_label="Origin")
    projection = build_origin_projection_rows(serving_rows)
    prefix = f"rebuild-origin:{rebuild_id}:{manifest.manifest_id}"
    return _publish_projection_batches(
        manifest,
        serving_rows,
        publication,
        (
            (f"{prefix}:summary", "origin_summary", projection.summary_rows),
            (f"{prefix}:dimensions", "origin_dimensions", projection.dimension_rows),
        ),
    )


def replay_performance_projections(
    manifest: ArchiveManifest,
    archive: ArchivePublication,
    publication: ClickHousePublication,
    *,
    rebuild_id: str,
    include_all_dimensions: bool = False,
    emit_weighted: bool = False,
) -> ProjectionReplayResult:
    """Rebuild the Performance waterfall, scatter and ASN-dimension (or all-dimension) projections."""
    serving_rows = _load_manifest_request_events(manifest, archive, projection_label="Performance")
    if include_all_dimensions:
        from backend.high_scale.ingest_controller import _enrich_high_scale_ngwaf_bots

        _enrich_high_scale_ngwaf_bots(serving_rows)
    if emit_weighted:
        from backend.high_scale.request_projections import build_request_projections

        projection = build_request_projections(serving_rows, emit_weighted=True).performance
    else:
        projection = build_performance_projection_rows(serving_rows)
    prefix = f"rebuild-performance:{rebuild_id}:{manifest.manifest_id}"
    if include_all_dimensions:
        dim_batch = (f"{prefix}:dimensions", "performance_dimensions", projection.dimension_rows)
    else:
        asn_rows = tuple(row for row in projection.dimension_rows if row["dimension"] == "asn")
        dim_batch = (f"{prefix}:asn", "performance_dimensions", asn_rows)
    return _publish_projection_batches(
        manifest,
        serving_rows,
        publication,
        (
            (f"{prefix}:summary", "performance_summary", projection.summary_rows),
            (f"{prefix}:scatter", "performance_scatter", projection.scatter_rows),
            dim_batch,
        ),
    )


def replay_cmcd_projections(
    manifest: ArchiveManifest, archive: ArchivePublication, publication: ClickHousePublication, *, rebuild_id: str
) -> ProjectionReplayResult:
    """Rebuild one request manifest's ``cmcd_projection_facts`` rows from the archive."""
    serving_rows = _load_manifest_request_events(manifest, archive, projection_label="CMCD")
    projected: list[dict[str, Any]] = []
    for row in serving_rows:
        fields = {key: value for key, value in (row.get("cmcd") or {}).items() if value is not None}
        if fields and (projection := project_cmcd({**row, "cmcd": fields})) is not None:
            projected.append(projection)
    return _publish_projection_batches(
        manifest,
        serving_rows,
        publication,
        ((f"rebuild-cmcd:{rebuild_id}:{manifest.manifest_id}", "cmcd", tuple(projected)),),
    )


def _read_manifest_rows(manifest: ArchiveManifest, archive: ArchivePublication) -> tuple[dict[str, Any], ...]:
    payload = archive.read_artifact(manifest)
    rows = tuple(
        iter_bounded_parquet_rows(
            payload,
            max_rows=MAX_PARQUET_ARTIFACT_ROWS,
            max_bytes=MAX_PARQUET_ARTIFACT_BYTES,
        )
    )
    if len(rows) != manifest.artifact.row_count:
        raise ValueError("replay row count does not match archive manifest")
    expected = manifest.artifact.canonical_digest
    if event_digest(rows) == expected:
        return rows
    if not _restore_sparse_maps(rows) or event_digest(rows) != expected:
        raise ValueError("replay event digest does not match archive manifest")
    return rows


def _batch_from_rows(
    batch_id: str, manifest: ArchiveManifest, rows: tuple[dict[str, Any], ...], *, domain: str | None = None
):
    return HighScaleBatch(
        batch_id,
        _manifest_service_id(manifest),
        domain or _manifest_domain(manifest),
        str(manifest.archive_epoch),
        rows,
    )


_self_mod = sys.modules[__name__]
_hs_pkg = sys.modules.get("backend.high_scale")
