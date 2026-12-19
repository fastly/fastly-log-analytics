"""Fenced source-object controller, aggregate batch adapter, assets, and service registry for high-scale.

Compatibility shim re-exporting symbols from ``ngwaf_enrichment``, ``fos_lister``,
``deferred_archive``, and ``batch_coordinator`` while forwarding attribute mutations
across all submodules via :func:`install_shim_module`.
"""

from __future__ import annotations

import base64  # noqa: F401
import hashlib  # noqa: F401
import inspect  # noqa: F401
import json  # noqa: F401
import logging
import os  # noqa: F401
import tempfile  # noqa: F401
import time  # noqa: F401
from collections import OrderedDict  # noqa: F401
from collections.abc import Mapping, Sequence  # noqa: F401
from concurrent.futures import ThreadPoolExecutor  # noqa: F401
from dataclasses import dataclass, replace  # noqa: F401
from datetime import UTC, datetime, timedelta  # noqa: F401
from pathlib import Path  # noqa: F401
from typing import TYPE_CHECKING, Any, Protocol  # noqa: F401

if TYPE_CHECKING:
    from backend.high_scale.cmcd import project_cmcd  # noqa: F401
    from backend.high_scale.network import build_network_projection_rows  # noqa: F401
    from backend.high_scale.origin import build_origin_projection_rows  # noqa: F401
    from backend.high_scale.performance import build_performance_projection_rows  # noqa: F401
    from backend.high_scale.security import build_security_projection_rows  # noqa: F401

from backend.high_scale._common import (  # noqa: F401
    _BOOLEAN,
    _COLUMNS,
    _DOMAIN_IDENT_RE,
    _LOG_GAMMA,
    _ROUNDED,
    _TIMESERIES_METRICS,
    _UNSUPPORTED,
    GAMMA,
    MAX_PAGE_SIZE,
    RELATIVE_ERROR,
    VISIBLE_PUBLICATION_FENCE_SQL,
    ArchiveManifestCatalog,
    KeysetCursor,
    _b64,
    _bucket,
    _bucket_case,
    _centroid,
    _column,
    _row_timestamp,
    _unb64,
    build_clickhouse_filters,
    build_published_facts_where,
    build_published_projection_where,
    finite_float,
    format_iso_utc,
    format_iso_utc_or_empty,
    inclusive_minute_end,
    optional_int,
    parse_time_window,
    percentiles,
    range_value,
    read_bounded_s3_body,
    request_filter_clauses,
    sketch,
    text,
    visible_fact_clauses,
    visible_publication_fence_sql,
)
from backend.high_scale.archive import (  # noqa: F401
    ArchiveManifest,
    ArchivePublication,
    ArchiveSourceObject,
    ArchiveState,
    ClickHousePublication,
    HighScaleBatch,
    PublicationResult,
    PublicationStatus,
    _read_manifest_rows,
    build_batch_id_from_manifest_id,
    event_digest,
    row_matches_serving_domain,
    write_batch_archive_checkpoint,
)
from backend.high_scale.ingest_controller import batch_coordinator as _batch_coordinator_mod
from backend.high_scale.ingest_controller import deferred_archive as _deferred_archive_mod
from backend.high_scale.ingest_controller import fos_lister as _fos_lister_mod
from backend.high_scale.ingest_controller import ngwaf_enrichment as _ngwaf_enrichment_mod
from backend.high_scale.ingest_controller.batch_coordinator import (  # noqa: F401
    _TERMINAL_SOURCE_STATES,
    HIGH_SCALE_DEFAULT_MAX_BATCH_BYTES,
    HIGH_SCALE_DEFAULT_MAX_BATCH_OBJECTS,
    HIGH_SCALE_MAX_DEAD_LETTER_RATIO,
    BatchIngestResult,
    HighScaleControlPlane,
    HighScaleIngestController,
    HighScaleWorkerCoordinator,
    PageRun,
    SourceControlPlane,
    _build_ingest_publication_id,
    _owner_fields,
)
from backend.high_scale.ingest_controller.deferred_archive import (  # noqa: F401
    _PUBLICATION_RETRY_BACKOFF_SECONDS,
    _PUBLICATION_RETRY_MAX_BACKOFF_SECONDS,
    _RUM_SIBLING_DOMAIN,
    HIGH_SCALE_BATCH_DECODED_MAX_BYTES,
    HIGH_SCALE_PAGE_MAX_BYTES,
    HIGH_SCALE_SNAPSHOT_CACHE_DEFAULT_MAX_BYTES,
    HIGH_SCALE_SNAPSHOT_DEFAULT_MAX_BYTES,
    HIGH_SCALE_SNAPSHOT_DEFAULT_MAX_OBJECTS,
    ArchiveRetryResult,
    SnapshotFlushResult,
    _BatchDecodedLimitExceeded,
    _decode_with_budget,
)
from backend.high_scale.ingest_controller.fos_lister import (  # noqa: F401
    _FORWARD_CURSOR,
    _SWEEP_CURSOR,
    HIGH_SCALE_S3_OBJECT_MAX_BYTES,
    INITIAL_SOURCE_CURSOR,
    MAX_SOURCE_PAGE_SIZE,
    RUM_REINSPECTION_INTERVAL,
    RUM_SOURCE_DOMAINS,
    TERMINAL_SOURCE_CURSOR_PREFIX,
    S3SourceObjectLister,
    S3SourceObjectReader,
    SourceObjectDescriptor,
    SourceObjectLister,
    SourceObjectMissingError,
    SourceObjectPage,
    SourceObjectReader,
    _client_error_code,
    _forward_anchor,
    _next_continuation_token,
    _source_checksum,
    _source_descriptors,
)
from backend.high_scale.ingest_controller.ngwaf_enrichment import (  # noqa: F401
    _NGWAF_ENRICHMENT_KEY,
    _apply_high_scale_ngwaf_bots,
    _apply_ngwaf_bot,
    _enrich_high_scale_ngwaf_bots,
    _lookup_high_scale_ngwaf_bots,
    _mark_ngwaf_enrichment,
)
from backend.high_scale.ingest_controller.service import compute_dimension_counts  # noqa: F401
from backend.high_scale.query import MAX_DECOMPRESSED_OBJECT_BYTES  # noqa: F401
from backend.high_scale.query_service import DecodeResult, decode_source_object  # noqa: F401
from backend.utils.module_shim import install_shim_module

logger = logging.getLogger("backend.high_scale.ingest_controller")

_SUBMODULES = (
    _ngwaf_enrichment_mod,
    _fos_lister_mod,
    _deferred_archive_mod,
    _batch_coordinator_mod,
)
_ShimModule = install_shim_module(__name__, _SUBMODULES)
