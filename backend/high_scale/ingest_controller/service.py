"""Fenced source-object controller, aggregate batch adapter, assets, and service registry for high-scale."""

from __future__ import annotations

import contextvars
import logging
import os
from collections import Counter, defaultdict
from collections.abc import Callable, Iterable, Mapping
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import UTC, datetime, timedelta
from typing import TYPE_CHECKING, Any, Literal, Protocol

if TYPE_CHECKING:
    from backend.high_scale._native import PreEncodedDerivedTable
    from backend.high_scale.query_service import QueryClient

from backend.core.cache_state import _CH_WHITESPACE, _SUFFIX_RUN, _base_regex, ch_outcome_in
from backend.core.catalog import get_hs_dimension_sources, get_hs_field_dimensions, get_virtual_csv_columns
from backend.core.clickhouse.client import validate_insert_target
from backend.core.clickhouse.constants import (
    ASSETS_DIMS_TABLE,
    ASSETS_HOTSPOTS_TABLE,
    CMCD_DIMS_TABLE,
    CMCD_SESSION_MINUTE_TABLE,
    CMCD_SUMMARY_TABLE,
    PERFORMANCE_DIMENSIONS_V2_TABLE,
    REQUEST_AGGREGATES_V2_TABLE,
    REQUEST_FACTS_V2_TABLE,
    ROLLUP_HOUR_DIMENSIONS,
    SESSION_GAP_BUCKETS_TABLE,
    VALUE_SUMMARY_TABLE,
    _uses_batch_only_publication_fence,
    agg_v2_dual_write_enabled,
    agg_v2_read_enabled,
    assets_rollup_read_enabled,
    perf_dims_v2_dual_write_enabled,
    perf_dims_v2_read_enabled,
    request_aggregates_read_table,
    request_facts_read_table,
)
from backend.core.sql_validator import escape_sql_literal
from backend.high_scale._common import (  # noqa: F401
    _BOOLEAN,
    _COLUMNS,
    _DOMAIN_IDENT_RE,
    _LOG_GAMMA,
    _ROUNDED,
    _SENTINEL_EMPTY_VALUES,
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
    event_time_order,
    finite_float,
    format_iso_utc,
    format_iso_utc_or_empty,
    inclusive_minute_end,
    is_plain_request_dimension,
    is_real_clickhouse_client,
    normalize_request_dimension_values,
    optional_int,
    parse_time_window,
    percentiles,
    range_value,
    request_filter_clauses,
    sketch,
    text,
    visible_fact_clauses,
    visible_publication_fence_sql,
)
from backend.high_scale.archive import (
    ArchivePublication,
    BaseClickHouseBatchAdapter,
    HighScaleBatch,
    InsertReceipt,
    S3ObjectStore,
    ServingWatermark,
    _batch_uuid,
)
from backend.high_scale.archive.clickhouse_batch import (
    PreEncodedRequestFacts,
    _PreparedTableInsert,
    _validate_pre_encoded_derived,
)
from backend.high_scale.capture import capture_mask
from backend.high_scale.sampling import (
    _weighted_rollups_write_enabled,
    request_sample_weight,
    rum_sample_weight,
)
from backend.models.analytics import AssetsAggregatesResponse, AssetsRequest
from backend.repositories.utils.response_cache import (
    ResponseMemo,
    client_cache_token,
    serialize_filters_for_key,
    service_digest_key,
)
from backend.utils.bounded_cache import BoundedTTLCache
from backend.utils.bounded_cache import CacheRegistry as _CacheRegistry
from backend.utils.date_utils import ensure_utc, parse_iso_utc
from backend.utils.runtime_modes import agg_v1_write_enabled, perf_dims_v1_write_enabled

logger = logging.getLogger("backend.high_scale.ingest_controller")

_WATERMARK_CACHE_TTL = float(os.getenv("HS_WATERMARK_CACHE_TTL_SECONDS", "10"))
_WATERMARK_CACHE: BoundedTTLCache[tuple[int, str, str, int, str], ServingWatermark] = BoundedTTLCache(
    maxsize=256, ttl_seconds=_WATERMARK_CACHE_TTL
)
_CacheRegistry.register("hs_watermark_cache", _WATERMARK_CACHE)

from backend.high_scale.query_service import QueryClient  # noqa: E402


def _resolve_watermark(wm: ServingWatermark | Callable[[], ServingWatermark]) -> ServingWatermark:
    value = wm() if callable(wm) else wm
    value.validate()
    return value


@dataclass(frozen=True)
class HighScaleService:
    service_id: str
    client: QueryClient
    cursor_secret: bytes
    request_watermark: ServingWatermark | Callable[[], ServingWatermark]
    rum_watermarks: Mapping[str, ServingWatermark | Callable[[], ServingWatermark]] = field(default_factory=dict)
    cmcd_watermark: ServingWatermark | Callable[[], ServingWatermark] | None = None
    manifest_catalog: ArchiveManifestCatalog | None = None
    archive: ArchivePublication | None = None

    def watermark(self) -> ServingWatermark:
        return _resolve_watermark(self.request_watermark)

    def watermark_for(self, domain: str) -> ServingWatermark:
        if domain == "request":
            return self.watermark()
        if domain == "cmcd" and self.cmcd_watermark is not None:
            return _resolve_watermark(self.cmcd_watermark)
        value = self.rum_watermarks.get(domain)
        if value is None:
            raise KeyError(domain)
        return _resolve_watermark(value)


class HighScaleServiceRegistryProtocol(Protocol):
    def resolve(self, service_id: str) -> HighScaleService | None: ...


@dataclass(frozen=True)
class HighScaleServiceRegistration:
    service_id: str
    source_bucket: str = ""
    source_prefix: str = ""
    delete_raw_after_commit: bool = True


def _cursor_secret_from_environment() -> bytes:
    value = os.getenv("HIGH_SCALE_CURSOR_SECRET")
    if not value:
        raise ValueError("HIGH_SCALE_CURSOR_SECRET is required for high-scale pagination")
    return value.encode("utf-8")


class HighScaleServiceRegistry:
    """Small injectable registry; services opt in by explicit registration."""

    def __init__(self, services: Mapping[str, HighScaleService] | None = None) -> None:
        self._services = dict(services or {})

    def register(self, service: HighScaleService | HighScaleServiceRegistration) -> None:
        if isinstance(service, HighScaleServiceRegistration):
            if not service.service_id:
                raise ValueError("high-scale service id is required")
            from backend.core.clickhouse import get_clickhouse_client

            client = get_clickhouse_client()
            if client is not None:
                cursor_secret = _cursor_secret_from_environment()
                try:
                    manifest_catalog = _default_control_factory() if os.getenv("METADATA_DSN") else None
                except Exception:
                    manifest_catalog = None

                def _archive_for(sid: str) -> ArchivePublication | None:
                    try:
                        return _default_archive_factory(sid)
                    except Exception:
                        logger.warning("high-scale cold-tier archive wiring failed for %s", sid, exc_info=True)
                        return None

                register_high_scale_services(
                    self,
                    client=client,
                    service_ids=(service.service_id,),
                    cursor_secret=cursor_secret,
                    owner_epoch=int(os.getenv("HIGH_SCALE_OWNER_EPOCH", "1")),
                    manifest_catalog=manifest_catalog,
                    archive_for=_archive_for if manifest_catalog is not None else None,
                )
            return
        if not service.service_id:
            raise ValueError("high-scale service id is required")
        if not service.cursor_secret:
            raise ValueError("high-scale cursor secret is required")
        self._services[service.service_id] = service

    def resolve(self, service_id: str) -> HighScaleService | None:
        service = self._services.get(service_id)
        if service is not None and service.service_id == service_id:
            return service
        return self._resolve_from_config(service_id)

    def get(self, service_id: str) -> HighScaleService | None:
        return self.resolve(service_id)

    def _resolve_from_config(self, service_id: str) -> HighScaleService | None:
        if not service_id:
            return None
        try:
            from backend import config as app_config
            from backend.core.clickhouse import get_clickhouse_client

            if app_config.load_config(service_id) is None:
                return None
            client = get_clickhouse_client()
            if client is None or not os.getenv("HIGH_SCALE_CURSOR_SECRET"):
                return None
            cursor_secret = _cursor_secret_from_environment()
            manifest_catalog = _default_control_factory()

            def _archive_for(sid: str) -> ArchivePublication | None:
                try:
                    return _default_archive_factory(sid)
                except Exception:
                    logger.warning("high-scale cold-tier archive wiring failed for %s", sid, exc_info=True)
                    return None

            register_high_scale_services(
                self,
                client=client,
                service_ids=(service_id,),
                cursor_secret=cursor_secret,
                owner_epoch=int(os.getenv("HIGH_SCALE_OWNER_EPOCH", "1")),
                manifest_catalog=manifest_catalog,
                archive_for=_archive_for,
            )
            return self._services.get(service_id)
        except Exception:
            logger.debug("high-scale on-the-fly service registration skipped for %s", service_id, exc_info=True)
            return None


_registry = HighScaleServiceRegistry()


def get_high_scale_service_registry() -> HighScaleServiceRegistry:
    """FastAPI dependency for explicit high-scale service bindings."""
    return _registry


class ServingClient(Protocol):
    def execute(
        self, sql: str, params: dict[str, Any] | None = None, *, settings: Mapping[str, str] | None = None
    ) -> list[dict[str, Any]]: ...


_WATERMARK_TABLES = {
    "request": "request_facts",
    "rum_vitals": "rum_vitals_facts",
    "rum_errors": "rum_error_facts",
    "cmcd": "cmcd_projection_facts",
}


def register_high_scale_services(
    registry: HighScaleServiceRegistry,
    *,
    client: ServingClient,
    service_ids: Iterable[str],
    cursor_secret: bytes,
    owner_epoch: int = 1,
    manifest_catalog: ArchiveManifestCatalog | None = None,
    archive_for: Callable[[str], ArchivePublication | None] | None = None,
) -> None:
    if not cursor_secret:
        raise ValueError("high-scale cursor secret is required")
    if owner_epoch < 0:
        raise ValueError("high-scale owner epoch must be non-negative")
    for service_id in service_ids:
        if not service_id:
            raise ValueError("high-scale service id is required")

        def _watermark_for(domain: str, bound_service_id: str = service_id) -> Callable[[], ServingWatermark]:
            return lambda: _watermark(client, bound_service_id, domain, owner_epoch=owner_epoch)

        watermarks = {domain: _watermark_for(domain) for domain in _WATERMARK_TABLES}
        archive = archive_for(service_id) if archive_for is not None else None
        registry.register(
            HighScaleService(
                service_id=service_id,
                client=client,
                cursor_secret=cursor_secret,
                request_watermark=watermarks["request"],
                rum_watermarks={"rum_vitals": watermarks["rum_vitals"], "rum_errors": watermarks["rum_errors"]},
                cmcd_watermark=watermarks["cmcd"],
                manifest_catalog=manifest_catalog if archive is not None else None,
                archive=archive,
            )
        )


def register_high_scale_services_from_environment(
    registry: HighScaleServiceRegistry,
    *,
    client: ServingClient | None,
    control_factory: Callable[[], ArchiveManifestCatalog] | None = None,
    archive_factory: Callable[[str], ArchivePublication | None] | None = None,
    allow_empty: bool = False,
) -> tuple[str, ...]:
    if client is None:
        raise RuntimeError("high-scale mode requires a ClickHouse client")
    service_ids = tuple(s.strip() for s in os.getenv("HIGH_SCALE_SERVICE_IDS", "").split(",") if s.strip())
    if not service_ids:
        from backend import config as app_config

        service_ids = tuple(
            cfg["service_id"] for cfg in app_config.list_configs() if isinstance(cfg, dict) and cfg.get("service_id")
        )
    if not service_ids:
        if allow_empty:
            return ()
        raise ValueError("HIGH_SCALE_SERVICE_IDS must contain at least one service id (none found in configs/)")
    cursor_secret = _cursor_secret_from_environment()
    manifest_catalog = (control_factory or _default_control_factory)()

    def _archive_for(service_id: str) -> ArchivePublication | None:
        try:
            return (archive_factory or _default_archive_factory)(service_id)
        except Exception:
            logger.warning("high-scale cold-tier archive wiring failed for %s", service_id, exc_info=True)
            return None

    register_high_scale_services(
        registry,
        client=client,
        service_ids=service_ids,
        cursor_secret=cursor_secret,
        owner_epoch=int(os.getenv("HIGH_SCALE_OWNER_EPOCH", "1")),
        manifest_catalog=manifest_catalog,
        archive_for=_archive_for,
    )
    return service_ids


def _default_control_factory() -> ArchiveManifestCatalog:
    from backend.high_scale.postgres_control import PostgresControlPlane

    return PostgresControlPlane()


def _default_archive_factory(service_id: str) -> ArchivePublication | None:
    from backend.core.fos_client import _get_fos_client, get_source_for_service

    source = get_source_for_service(service_id)
    bucket = source.get("bucket") if source is not None else None
    if not isinstance(bucket, str) or not bucket or source is None:
        return None
    archive_prefix = os.getenv("HIGH_SCALE_ARCHIVE_PREFIX", "high-scale/archive")
    return ArchivePublication(S3ObjectStore(_get_fos_client(source), bucket=bucket, prefix=archive_prefix))


def _watermark_part_bounds(client: ServingClient, table: str) -> tuple[datetime | None, datetime | None, int] | None:
    if not is_real_clickhouse_client(client):
        return None
    if not _DOMAIN_IDENT_RE.fullmatch(table):
        return None
    rows = client.execute(
        "SELECT toTimeZone(min(min_time), 'UTC') AS min_t, toTimeZone(max(max_time), 'UTC') AS max_t, "
        "count() AS part_count "
        f"FROM system.parts WHERE database = currentDatabase() AND table = '{table}' AND active AND rows > 0",
        {},
    )
    if not rows:
        return (None, None, 0)
    row = rows[0]
    part_count = int(row.get("part_count") or 0)
    if part_count == 0:
        return (None, None, 0)
    return (_datetime_or_none(row.get("min_t")), _datetime_or_none(row.get("max_t")), part_count)


def _watermark(client: ServingClient, service_id: str, domain: str, *, owner_epoch: int) -> ServingWatermark:
    table = request_facts_read_table() if domain == "request" else _WATERMARK_TABLES[domain]
    cache_key = (client_cache_token(client), service_id, domain, int(owner_epoch), table)
    can_cache = not hasattr(client, "responses") and not hasattr(client, "request_coverage_end")
    if can_cache and (cached := _WATERMARK_CACHE.get(cache_key)) is not None:
        return cached
    if not _DOMAIN_IDENT_RE.fullmatch(domain):
        raise ValueError(f"Invalid publication domain identifier: {domain!r}")
    params: dict[str, Any] = {"service_id": service_id, "wm_domain": domain}
    unpub_fn = getattr(client, "unpublished_batch_clause", None)
    unpub_clause = unpub_fn(service_id, domain, "wm_domain") if callable(unpub_fn) else None
    if unpub_clause is not None:
        batch_fence = f"NOT ({unpub_clause})"
    else:
        batch_fence = (
            "batch_id NOT IN ("
            "SELECT toUUID(batch_id) FROM high_scale_batch_publications "
            "PREWHERE service_id={service_id:String} AND domain={wm_domain:String} "
            "WHERE (domain, generation, batch_id) IN ("
            "SELECT domain, generation, batch_id FROM high_scale_batch_publications "
            "PREWHERE service_id={service_id:String} AND domain={wm_domain:String} AND publication_state='pending'"
            ") GROUP BY domain, generation, batch_id "
            "HAVING argMax(publication_state, manifest_version) != 'visible')"
        )
    fence_sql = (
        batch_fence
        if _uses_batch_only_publication_fence(domain, table)
        else f"publication_state='visible' AND {batch_fence}"
    )
    event_id_column = "projection_key" if domain == "cmcd" else "event_id"
    published = (
        f"SELECT event_timestamp, toString({event_id_column}) AS row_id FROM {table} "
        f"WHERE service_id={{service_id:String}} AND {fence_sql}"
    )
    part_bounds = _watermark_part_bounds(client, table)
    if part_bounds is not None and part_bounds[2] == 0:
        edges: dict[str, Any] = {}
    elif part_bounds is not None and (min_t := part_bounds[0]) is not None and (max_t := part_bounds[1]) is not None:
        # Bounding each edge to its outer part window avoids opening every active part during heavy ingest.
        bound_params = {
            **params,
            "wm_first_hi": min_t + timedelta(hours=1),
            "wm_last_lo": max_t - timedelta(seconds=60),
        }
        rows = client.execute(
            f"SELECT 'first' AS edge, event_timestamp, row_id FROM "
            f"({published} AND event_timestamp < {{wm_first_hi:DateTime64(3)}} ORDER BY {event_time_order('ASC')} LIMIT 1) "
            f"UNION ALL "
            f"SELECT 'last' AS edge, event_timestamp, row_id FROM "
            f"({published} AND event_timestamp >= {{wm_last_lo:DateTime64(3)}} ORDER BY {event_time_order('DESC')} LIMIT 1)",
            bound_params,
        )
        edges = {row["edge"]: row for row in rows}
        fallback_legs: tuple[tuple[str, Literal["ASC", "DESC"]], ...] = (("first", "ASC"), ("last", "DESC"))
        for edge_name, direction in fallback_legs:
            if edge_name not in edges:
                fb_rows = client.execute(
                    f"SELECT '{edge_name}' AS edge, event_timestamp, row_id FROM "
                    f"({published} ORDER BY {event_time_order(direction)} LIMIT 1)",
                    params,
                )
                for row in fb_rows:
                    edges[row["edge"]] = row
    else:
        rows = client.execute(
            f"SELECT 'first' AS edge, event_timestamp, row_id FROM "
            f"({published} ORDER BY {event_time_order('ASC')} LIMIT 1) UNION ALL "
            f"SELECT 'last' AS edge, event_timestamp, row_id FROM "
            f"({published} ORDER BY {event_time_order('DESC')} LIMIT 1)",
            params,
        )
        edges = {row["edge"]: row for row in rows}
    first, last = edges.get("first", {}), edges.get("last", {})
    wm = ServingWatermark(
        service_id=service_id,
        domain=domain,
        owner_epoch=owner_epoch,
        coverage_start=_datetime_or_none(first.get("event_timestamp")),
        coverage_end=_datetime_or_none(last.get("event_timestamp")),
        last_accepted_cursor=None,
        last_archived_event_id=None,
        last_visible_event_id=_string_or_none(last.get("row_id")),
        exact=True,
    )
    if can_cache:
        _WATERMARK_CACHE.set(cache_key, wm)
    return wm


def _datetime_or_none(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        return value if value.tzinfo is not None else value.replace(tzinfo=UTC)
    if isinstance(value, str):
        normalized = value.replace(" ", "T", 1)
        if not normalized.endswith(("Z", "+00:00")):
            normalized += "+00:00"
        try:
            return datetime.fromisoformat(normalized).astimezone(UTC)
        except ValueError:
            return None
    return None


def _string_or_none(value: Any) -> str | None:
    return None if value is None else str(value)


DIMENSIONS_BY_DOMAIN: dict[str, tuple[str, ...]] = {
    "request": tuple(get_hs_field_dimensions().values()),
    "rum_vitals": ("metric_name",),
    "rum_errors": ("error_message",),
    "cmcd": ("cmcd_session",),
}
_SOURCE_FIELD_OVERRIDES: dict[str, str] = {
    **{dim: src for dim, src in get_hs_dimension_sources().items() if dim != src},
    "cmcd_session": "sid",
    **get_virtual_csv_columns(),
}


_REQUEST_DIMENSION_SPECS: tuple[tuple[str, str, bool], ...] = tuple(
    (dim, _SOURCE_FIELD_OVERRIDES.get(dim, dim), is_plain_request_dimension(dim))
    for dim in DIMENSIONS_BY_DOMAIN["request"]
)


@dataclass
class _RequestDimensionState:
    by_bkt: dict[datetime, list[Mapping[str, Any]]] | None
    counts: Counter[tuple[str, str, datetime]] | None
    emit_weighted: bool = False
    w_counts: dict[tuple[str, str, datetime], float] | None = None


def _init_request_dimension_state(row_count: int, *, emit_weighted: bool | None = None) -> _RequestDimensionState:
    weighted = _weighted_rollups_write_enabled() if emit_weighted is None else emit_weighted
    if row_count >= 500:
        return _RequestDimensionState(by_bkt={}, counts=None, emit_weighted=weighted, w_counts=None)
    return _RequestDimensionState(
        by_bkt=None,
        counts=Counter(),
        emit_weighted=weighted,
        w_counts=defaultdict(float) if weighted else None,
    )


def _accumulate_request_dimension_row(state: _RequestDimensionState, row: Mapping[str, Any], bkt: datetime) -> None:
    by_bkt = state.by_bkt
    if by_bkt is not None:
        bkt_rows = by_bkt.get(bkt)
        if bkt_rows is None:
            by_bkt[bkt] = [row]
        else:
            bkt_rows.append(row)
        return
    counts = state.counts
    if counts is None:
        raise RuntimeError("request dimension state missing counts counter")
    w_counts = state.w_counts
    w = request_sample_weight(row) if w_counts is not None else 1.0
    sent = _SENTINEL_EMPTY_VALUES
    for dimension, src_key, is_plain in _REQUEST_DIMENSION_SPECS:
        val = row.get(src_key)
        if val is None:
            continue
        if is_plain:
            s = val if type(val) is str else str(val)
            if s in sent:
                continue
            stripped = s.strip()
            if stripped is not s and stripped in sent:
                continue
            key = (dimension, s, bkt)
            counts[key] += 1
            if w_counts is not None:
                w_counts[key] += w
        else:
            for norm_val in normalize_request_dimension_values(dimension, val):
                key = (dimension, norm_val, bkt)
                counts[key] += 1
                if w_counts is not None:
                    w_counts[key] += w


def _finalize_request_dimension_counts(state: _RequestDimensionState) -> tuple[dict[str, Any], ...]:
    by_bkt = state.by_bkt
    emit_weighted = state.emit_weighted
    if by_bkt is not None:
        out: list[dict[str, Any]] = []
        sent = _SENTINEL_EMPTY_VALUES
        for bkt, bkt_rows in by_bkt.items():
            bkt_iso = bkt.isoformat()
            row_weights = [request_sample_weight(r) for r in bkt_rows] if emit_weighted else None
            for dimension, src_key, is_plain in _REQUEST_DIMENSION_SPECS:
                # Group raw strings in C first so normalization runs once per unique value per bucket.
                raw_vals = [str(r.get(src_key)) for r in bkt_rows]
                if row_weights is None:
                    raw = Counter(raw_vals)
                    if is_plain:
                        for val, cnt in raw.items():
                            if val in sent:
                                continue
                            stripped = val.strip()
                            if stripped is not val and stripped in sent:
                                continue
                            out.append({"dimension": dimension, "value": val, "bucket_start": bkt_iso, "count": cnt})
                    else:
                        col_counts: Counter[str] = Counter()
                        for val, cnt in raw.items():
                            if val in sent:
                                continue
                            for norm_val in normalize_request_dimension_values(dimension, val):
                                col_counts[norm_val] += cnt
                        if col_counts:
                            out.extend(
                                {"dimension": dimension, "value": val, "bucket_start": bkt_iso, "count": cnt}
                                for val, cnt in col_counts.items()
                            )
                else:
                    raw_w: dict[str, tuple[int, float]] = {}
                    for val, w in zip(raw_vals, row_weights, strict=True):
                        prev = raw_w.get(val)
                        if prev is None:
                            raw_w[val] = (1, w)
                        else:
                            raw_w[val] = (prev[0] + 1, prev[1] + w)
                    if is_plain:
                        for val, (cnt, w_cnt) in raw_w.items():
                            if val in sent:
                                continue
                            stripped = val.strip()
                            if stripped is not val and stripped in sent:
                                continue
                            out.append(
                                {
                                    "dimension": dimension,
                                    "value": val,
                                    "bucket_start": bkt_iso,
                                    "count": cnt,
                                    "w_count": w_cnt,
                                }
                            )
                    else:
                        col_w_counts: dict[str, tuple[int, float]] = {}
                        for val, (cnt, w_cnt) in raw_w.items():
                            if val in sent:
                                continue
                            for norm_val in normalize_request_dimension_values(dimension, val):
                                prev = col_w_counts.get(norm_val)
                                if prev is None:
                                    col_w_counts[norm_val] = (cnt, w_cnt)
                                else:
                                    col_w_counts[norm_val] = (prev[0] + cnt, prev[1] + w_cnt)
                        if col_w_counts:
                            out.extend(
                                {
                                    "dimension": dimension,
                                    "value": val,
                                    "bucket_start": bkt_iso,
                                    "count": cnt,
                                    "w_count": w_cnt,
                                }
                                for val, (cnt, w_cnt) in col_w_counts.items()
                            )
        return tuple(out)
    counts = state.counts
    if counts is None:
        raise RuntimeError("request dimension state missing counts counter")
    w_counts = state.w_counts
    if w_counts is not None:
        return tuple(
            {
                "dimension": dimension,
                "value": value,
                "bucket_start": bkt.isoformat(),
                "count": count,
                "w_count": w_counts[(dimension, value, bkt)],
            }
            for (dimension, value, bkt), count in counts.items()
        )
    return tuple(
        {"dimension": dimension, "value": value, "bucket_start": bkt.isoformat(), "count": count}
        for (dimension, value, bkt), count in counts.items()
    )


def compute_dimension_counts(
    domain: str,
    rows: tuple[Mapping[str, Any], ...],
    *,
    emit_weighted: bool | None = None,
) -> tuple[dict[str, Any], ...]:
    """Count occurrences of each configured dimension's value, per minute bucket."""
    if domain not in DIMENSIONS_BY_DOMAIN:
        raise ValueError(f"unsupported aggregate write domain: {domain}")
    weighted = _weighted_rollups_write_enabled() if emit_weighted is None else emit_weighted
    dimensions = DIMENSIONS_BY_DOMAIN[domain]
    if domain == "request":
        state = _init_request_dimension_state(len(rows), emit_weighted=weighted)
        for row in rows:
            bkt = _bucket(row.get("timestamp"))
            if bkt is not None:
                _accumulate_request_dimension_row(state, row, bkt)
        return _finalize_request_dimension_counts(state)
    use_rum_weight = weighted and domain in ("rum_vitals", "rum_errors")
    if len(rows) >= 500:
        rows_by_bkt = defaultdict(list)
        for row in rows:
            bkt = _bucket(row.get("timestamp"))
            if bkt is not None:
                rows_by_bkt[bkt].append(row)
        dim_pairs = tuple((dim, _SOURCE_FIELD_OVERRIDES.get(dim, dim)) for dim in dimensions)
        out: list[dict[str, Any]] = []
        for bkt, bkt_rows in rows_by_bkt.items():
            bkt_iso = bkt.isoformat()
            if not use_rum_weight:
                for dimension, src_key in dim_pairs:
                    col_counts = Counter(
                        s
                        for r in bkt_rows
                        if (v := r.get(src_key)) is not None and (s := (v if type(v) is str else str(v))) != ""
                    )
                    out.extend(
                        {"dimension": dimension, "value": val, "bucket_start": bkt_iso, "count": cnt}
                        for val, cnt in col_counts.items()
                    )
            else:
                row_weights = [rum_sample_weight(r) for r in bkt_rows]
                for dimension, src_key in dim_pairs:
                    col_w: dict[str, tuple[int, float]] = {}
                    for r, w in zip(bkt_rows, row_weights, strict=True):
                        v = r.get(src_key)
                        if v is None:
                            continue
                        s = v if type(v) is str else str(v)
                        if s == "":
                            continue
                        prev = col_w.get(s)
                        if prev is None:
                            col_w[s] = (1, w)
                        else:
                            col_w[s] = (prev[0] + 1, prev[1] + w)
                    out.extend(
                        {"dimension": dimension, "value": val, "bucket_start": bkt_iso, "count": cnt, "w_count": w_cnt}
                        for val, (cnt, w_cnt) in col_w.items()
                    )
        return tuple(out)
    counts: Counter[tuple[str, str, datetime]] = Counter()
    w_counts: dict[tuple[str, str, datetime], float] = defaultdict(float)
    for row in rows:
        bkt = _bucket(row.get("timestamp"))
        if bkt is None:
            continue
        w = rum_sample_weight(row) if use_rum_weight else 1.0
        for dimension in dimensions:
            v = row.get(_SOURCE_FIELD_OVERRIDES.get(dimension, dimension))
            if v is not None:
                s = v if type(v) is str else str(v)
                if s != "":
                    key = (dimension, s, bkt)
                    counts[key] += 1
                    if use_rum_weight:
                        w_counts[key] += w
    if use_rum_weight:
        return tuple(
            {
                "dimension": dimension,
                "value": value,
                "bucket_start": bkt.isoformat(),
                "count": count,
                "w_count": w_counts[(dimension, value, bkt)],
            }
            for (dimension, value, bkt), count in counts.items()
        )
    return tuple(
        {"dimension": dimension, "value": value, "bucket_start": bkt.isoformat(), "count": count}
        for (dimension, value, bkt), count in counts.items()
    )


_AGGREGATE_TABLES: dict[str, tuple[str, str]] = {
    "request_aggregate": ("request_aggregates", "request_count"),
    "rum_vitals_aggregate": ("rum_vitals_aggregates", "event_count"),
    "rum_errors_aggregate": ("rum_error_aggregates", "error_count"),
    "cmcd_aggregate": ("cmcd_aggregates", "event_count"),
}
_WEIGHTED_AGGREGATE_COLUMNS: dict[str, tuple[str, ...]] = {
    "request_aggregate": ("w_request_count",),
    "rum_vitals_aggregate": ("w_event_count",),
    "rum_errors_aggregate": ("w_error_count",),
}
_WEIGHTED_ORIGIN_COLUMNS: dict[str, tuple[str, ...]] = {
    "origin_summary": (
        "w_requests",
        "w_misses",
        "w_passes",
        "w_origin_5xx",
        "w_status_count",
        "w_origin_bytes",
        "w_latency_count",
        "w_ttlb_count",
        "w_overhead_count",
        "w_origin_bytes_count",
        "latency_sk_wf",
        "ttlb_sk_wf",
        "overhead_sk_wf",
        "origin_bytes_sk_wf",
    ),
    "origin_dimensions": (
        "w_requests",
        "w_origin_5xx",
        "w_origin_bytes",
        "w_latency_count",
        "latency_sk_wf",
    ),
    "performance_dimensions": (
        "w_requests",
        "w_latency_count",
        "w_latency_sum_ms",
        "latency_sk_wf",
    ),
    "performance_summary": (
        "w_component_count",
        "w_first_byte_count",
        "w_last_byte_count",
        "w_edge_processing_sum_ms",
        "w_origin_wait_sum_ms",
        "w_origin_download_sum_ms",
        "w_client_download_sum_ms",
        "w_ttl_lt_60s",
        "w_ttl_1m_1h",
        "w_ttl_1h_1d",
        "w_ttl_gt_1d",
    ),
    "assets_dims": (
        "w_requests",
        "w_bytes",
        "w_missing_ttl",
        "w_missing_encoding",
    ),
    "assets_hotspots": (
        "w_requests",
        "w_bytes",
        "w_ttl_sum",
        "w_ttl_count",
    ),
    "security_dimensions": (
        "w_requests",
        "w_verified_count",
        "w_impersonator_count",
        "w_unverified_count",
    ),
    "network_dimensions": (
        "w_requests",
        "w_errors",
        "w_tcp_rtt_count",
        "w_ploss_count",
        "w_bytes",
        "w_cache_hits",
        "w_cache_cacheable",
        "w_delivery_rate_sum",
        "w_delivery_rate_count",
        "w_non_tq_count",
        "w_retrans_pos_count",
        "w_retrans_unverified_count",
        "w_tcp_count",
        "w_ttfb_count",
        "w_tcp_rtt_sum",
        "w_ploss_sum",
        "tcp_rtt_sk_wf",
        "ttfb_sk_wf",
        "rtt_min_sk_wf",
        "rtt_cong_sk_wf",
        "rtt_var_sk_wf",
        "throughput_sk_wf",
    ),
    "value_summary": (
        "w_requests",
        "w_hit_cnt",
        "w_miss_cnt",
        "w_pass_cnt",
        "w_synth_cnt",
        "w_origin_cnt",
        "w_shield_hit",
        "w_shield_cacheable",
        "w_bandwidth_saved",
        "w_total_bytes",
        "w_sum_hit_elapsed",
        "w_cnt_hit_elapsed",
        "w_sum_miss_elapsed",
        "w_cnt_miss_elapsed",
        "w_waf_sample_cnt",
        "w_waf_inspected",
        "w_waf_blocked",
        "w_waf_logged",
        "w_waf_passed",
        "w_waf_sig_cnt",
        "w_proto_sample_cnt",
        "w_http3_cnt",
        "w_h2_cnt",
        "w_h11_cnt",
        "w_tls_sample_cnt",
        "w_tls_cnt",
        "w_ipv6_sample_cnt",
        "w_ipv6_cnt",
        "w_bot_requests",
        "w_verified_bots",
        "w_ua_cnt",
        "w_elapsed_hist",
    ),
    "cmcd_summary": (
        "w_events",
        "w_bs_true_cnt",
        "w_su_true_cnt",
        "w_br_sum",
        "w_br_cnt",
        "w_bl_sum",
        "w_bl_cnt",
        "w_util_sum",
        "w_util_cnt",
        "w_bl_hist",
        "w_mtp_hist",
    ),
    "cmcd_dims": (
        "w_request_count",
        "w_bs_true_cnt",
        "w_br_sum",
        "w_br_cnt",
    ),
    "cmcd_session_minute": (
        "w_events",
        "w_bs_true_cnt",
        "w_br_sum_v",
        "w_br_cnt_v",
        "w_br_sum_all",
        "w_br_cnt_all",
        "w_bl_sum_v",
        "w_bl_cnt_v",
        "w_bl_sum_all",
        "w_bl_cnt_all",
        "w_mtp_hist_v",
        "w_mtp_hist_all",
    ),
    "session_gap_buckets": ("w_b_reqs",),
}
_WEIGHTED_MAP_COLUMNS: frozenset[str] = frozenset(
    {"w_elapsed_hist", "w_bl_hist", "w_mtp_hist", "w_mtp_hist_v", "w_mtp_hist_all"}
)


def _weighted_default(col: str) -> Any:
    if col.endswith("_sk_wf"):
        return []
    if col in _WEIGHTED_MAP_COLUMNS:
        return {}
    return 0.0


_ORIGIN_COLUMNS: dict[str, tuple[str, tuple[str, ...]]] = {
    "origin_summary": (
        "origin_minute_summary",
        (
            "capture_v1",
            "requests",
            "misses",
            "passes",
            "origin_5xx",
            "status_count",
            "origin_bytes",
            "latency_count",
            "ttlb_count",
            "overhead_count",
            "origin_bytes_count",
            "latency_p50_us",
            "latency_p75_us",
            "latency_p95_us",
            "latency_p99_us",
            "ttlb_p50_us",
            "ttlb_p95_us",
            "cdn_overhead_p50_us",
            "origin_bytes_p50",
            "latency_sk_v",
            "latency_sk_w",
            "ttlb_sk_v",
            "ttlb_sk_w",
            "overhead_sk_v",
            "overhead_sk_w",
            "origin_bytes_sk_v",
            "origin_bytes_sk_w",
            "semantic_version",
        ),
    ),
    "origin_dimensions": (
        "origin_minute_dimensions",
        (
            "capture_v1",
            "dimension",
            "value",
            "requests",
            "origin_5xx",
            "origin_bytes",
            "latency_count",
            "latency_p50_us",
            "latency_p95_us",
            "latency_p99_us",
            "latency_sk_v",
            "latency_sk_w",
            "semantic_version",
        ),
    ),
    "performance_dimensions": (
        "performance_minute_dimensions",
        (
            "dimension",
            "value",
            "requests",
            "latency_count",
            "latency_sum_ms",
            "latency_p50_ms",
            "latency_p95_ms",
            "latency_p99_ms",
            "latency_min_us",
            "latency_max_us",
            "latency_sk_v",
            "latency_sk_w",
            "semantic_version",
        ),
    ),
    "performance_summary": (
        "performance_minute_summary",
        (
            "component_count",
            "first_byte_count",
            "last_byte_count",
            "semantic_version",
            "edge_processing_sum_ms",
            "origin_wait_sum_ms",
            "origin_download_sum_ms",
            "client_download_sum_ms",
            "ttl_lt_60s",
            "ttl_1m_1h",
            "ttl_1h_1d",
            "ttl_gt_1d",
            "ttl_semantic_version",
        ),
    ),
    "performance_scatter": (
        "performance_scatter_samples",
        ("sample_key", "origin_ms", "edge_ms", "cache", "semantic_version"),
    ),
    "assets_dims": (
        ASSETS_DIMS_TABLE,
        (
            "asset_type",
            "cache_status",
            "content_encoding_norm",
            "is_compressed",
            "is_compressible",
            "requests",
            "bytes",
            "missing_ttl",
            "missing_encoding",
            "capture_v1",
            "semantic_version",
        ),
    ),
    "assets_hotspots": (
        ASSETS_HOTSPOTS_TABLE,
        (
            "kind",
            "url",
            "status",
            "asset_type",
            "requests",
            "bytes",
            "ttl_sum",
            "ttl_count",
            "semantic_version",
        ),
    ),
    "security_dimensions": (
        "security_minute_dimensions",
        (
            "dimension",
            "value",
            "requests",
            "wellknown_bot_name",
            "bot_category",
            "verified_count",
            "impersonator_count",
            "unverified_count",
        ),
    ),
    "network_dimensions": (
        "network_minute_dimensions",
        (
            "dimension",
            "value",
            "c_speed",
            "requests",
            "errors",
            "tcp_rtt_count",
            "tcp_rtt_sum",
            "tcp_rtt_p50_us",
            "tcp_rtt_p95_us",
            "tcp_rtt_p99_us",
            "ploss_sum",
            "ploss_count",
            "ttfb_p50_us",
            "ttfb_p95_us",
            "bytes",
            "cache_hits",
            "cache_cacheable",
            "delivery_rate_sum",
            "delivery_rate_count",
            "non_tq_count",
            "retrans_pos_count",
            "retrans_unverified_count",
            "tcp_count",
            "lat",
            "lon",
            "ttfb_count",
            "tcp_rtt_sk_v",
            "tcp_rtt_sk_w",
            "ttfb_sk_v",
            "ttfb_sk_w",
            "rtt_min_sk_v",
            "rtt_min_sk_w",
            "rtt_cong_sk_v",
            "rtt_cong_sk_w",
            "rtt_var_sk_v",
            "rtt_var_sk_w",
            "throughput_sk_v",
            "throughput_sk_w",
            "semantic_version",
        ),
    ),
    "value_summary": (
        VALUE_SUMMARY_TABLE,
        (
            "semantic_version",
            "requests",
            "hit_cnt",
            "miss_cnt",
            "pass_cnt",
            "synth_cnt",
            "origin_cnt",
            "shield_hit",
            "shield_cacheable",
            "bandwidth_saved",
            "total_bytes",
            "sum_hit_elapsed",
            "cnt_hit_elapsed",
            "sum_miss_elapsed",
            "cnt_miss_elapsed",
            "elapsed_hist",
            "waf_sample_cnt",
            "waf_inspected",
            "waf_blocked",
            "waf_logged",
            "waf_passed",
            "waf_sig_cnt",
            "proto_sample_cnt",
            "http3_cnt",
            "h2_cnt",
            "h11_cnt",
            "tls_sample_cnt",
            "tls_cnt",
            "ipv6_sample_cnt",
            "ipv6_cnt",
            "bot_requests",
            "verified_bots",
            "ua_cnt",
        ),
    ),
    "cmcd_summary": (
        CMCD_SUMMARY_TABLE,
        (
            "ot",
            "semantic_version",
            "events",
            "presence_bits",
            "bs_true_cnt",
            "su_true_cnt",
            "br_sum",
            "br_cnt",
            "bl_sum",
            "bl_cnt",
            "util_sum",
            "util_cnt",
            "bl_hist",
            "mtp_hist",
        ),
    ),
    "cmcd_dims": (
        CMCD_DIMS_TABLE,
        (
            "dimension",
            "value",
            "semantic_version",
            "request_count",
            "bs_true_cnt",
            "br_sum",
            "br_cnt",
        ),
    ),
    "cmcd_session_minute": (
        CMCD_SESSION_MINUTE_TABLE,
        (
            "sid_h",
            "cid",
            "country",
            "asn",
            "sf",
            "st",
            "semantic_version",
            "first_ts_ms",
            "last_ts_ms",
            "events",
            "bs_true_cnt",
            "ladder_mask",
            "br_sum_v",
            "br_cnt_v",
            "br_sum_all",
            "br_cnt_all",
            "bl_sum_v",
            "bl_cnt_v",
            "bl_sum_all",
            "bl_cnt_all",
            "mtp_hist_v",
            "mtp_hist_all",
        ),
    ),
    "session_gap_buckets": (
        SESSION_GAP_BUCKETS_TABLE,
        (
            "has_ip",
            "client_ip",
            "ja4",
            "b_min_ms",
            "b_max_ms",
            "b_reqs",
        ),
    ),
}


def _bucket_start(value: Any) -> datetime:
    """Batch rows carry bucket_start as an ISO string (HighScaleBatch.digest requires JSON-serializable row values)."""
    return value if isinstance(value, datetime) else datetime.fromisoformat(str(value))


class AggregateBatchAdapter(BaseClickHouseBatchAdapter):
    def insert(
        self,
        batch: HighScaleBatch,
        *,
        pre_encoded: PreEncodedRequestFacts | PreEncodedDerivedTable | None = None,
    ) -> InsertReceipt:
        batch_uuid = _batch_uuid(batch)
        with self._batch_lock(batch_uuid):
            return self._insert_locked(batch, batch_uuid, pre_encoded=pre_encoded)

    def insert_pre_encoded(
        self,
        batch: HighScaleBatch,
        pre_encoded: PreEncodedRequestFacts | PreEncodedDerivedTable,
    ) -> InsertReceipt:
        """Insert a pre-encoded aggregate batch without computing ``batch.digest`` or re-encoding."""
        return self.insert(batch, pre_encoded=pre_encoded)

    def preflight_insert(
        self,
        batch: HighScaleBatch,
        *,
        pre_encoded: PreEncodedRequestFacts | PreEncodedDerivedTable | None = None,
    ) -> None:
        if batch.domain not in _AGGREGATE_TABLES and batch.domain not in _ORIGIN_COLUMNS:
            raise ValueError(f"unsupported aggregate domain: {batch.domain}")
        if pre_encoded is not None:
            _validate_pre_encoded_derived(pre_encoded, batch.domain)
            if not callable(getattr(self._client, "insert_rowbinary", None)):
                raise ValueError("ClickHouse client does not support insert_rowbinary for pre-encoded batches")
            if batch.domain == "request_aggregate" and isinstance(pre_encoded, PreEncodedRequestFacts):
                raise ValueError("request_aggregate requires PreEncodedDerivedTable with touched_hours")
        elif not batch.rows:
            raise ValueError("aggregate batch must contain at least one row")
        secondary_tables: tuple[str, ...] = ()
        if batch.domain in _ORIGIN_COLUMNS:
            table, metric_columns = _ORIGIN_COLUMNS[batch.domain]
            if batch.domain == "performance_dimensions":
                v2_write = perf_dims_v2_dual_write_enabled()
                v2_read = perf_dims_v2_read_enabled()
                if not perf_dims_v1_write_enabled() and v2_write and v2_read:
                    table = PERFORMANCE_DIMENSIONS_V2_TABLE
                elif v2_write:
                    secondary_tables = (PERFORMANCE_DIMENSIONS_V2_TABLE,)
            time_col = "gap_bucket" if batch.domain == "session_gap_buckets" else "bucket_start"
            weighted_cols = _WEIGHTED_ORIGIN_COLUMNS.get(batch.domain, ())
            has_weighted = bool(weighted_cols) and (
                bool(getattr(pre_encoded, "weighted", False))
                if pre_encoded is not None
                else any(col in row for row in batch.rows for col in weighted_cols)
            )
            effective_metric_columns = (*metric_columns, *weighted_cols) if has_weighted else metric_columns
            columns = ["service_id", time_col, *effective_metric_columns, "batch_id", "publication_state"]
        else:
            table, metric_col = _AGGREGATE_TABLES[batch.domain]
            if batch.domain == "request_aggregate":
                v2_write = agg_v2_dual_write_enabled()
                v2_read = agg_v2_read_enabled()
                if not agg_v1_write_enabled() and v2_write and v2_read:
                    table = REQUEST_AGGREGATES_V2_TABLE
                elif v2_write:
                    secondary_tables = (REQUEST_AGGREGATES_V2_TABLE,)
            weighted_cols = _WEIGHTED_AGGREGATE_COLUMNS.get(batch.domain, ())
            has_weighted = bool(weighted_cols) and (
                bool(getattr(pre_encoded, "weighted", False))
                if pre_encoded is not None
                else any("w_count" in row for row in batch.rows)
            )
            columns = [
                "service_id",
                "bucket_start",
                "dimension",
                "value",
                metric_col,
                *(weighted_cols if has_weighted else ()),
                "batch_id",
                "publication_state",
            ]
        validate_insert_target(table, columns)
        for sec_table in secondary_tables:
            validate_insert_target(sec_table, columns)

    def _prepare_batch_insert_with_pre_encoded(
        self,
        batch: HighScaleBatch,
        batch_uuid: str,
        pre_encoded: PreEncodedRequestFacts | PreEncodedDerivedTable | None,
    ) -> _PreparedTableInsert:
        return self._prepare_batch_insert(batch, batch_uuid, pre_encoded=pre_encoded)

    def _prepare_batch_insert(
        self,
        batch: HighScaleBatch,
        batch_uuid: str,
        *,
        pre_encoded: PreEncodedRequestFacts | PreEncodedDerivedTable | None = None,
    ) -> _PreparedTableInsert:
        if batch.domain not in _AGGREGATE_TABLES and batch.domain not in _ORIGIN_COLUMNS:
            raise ValueError(f"unsupported aggregate domain: {batch.domain}")
        if pre_encoded is not None:
            _validate_pre_encoded_derived(pre_encoded, batch.domain)
            if not callable(getattr(self._client, "insert_rowbinary", None)):
                raise ValueError("ClickHouse client does not support insert_rowbinary for pre-encoded batches")
            if batch.domain == "request_aggregate" and isinstance(pre_encoded, PreEncodedRequestFacts):
                raise ValueError("request_aggregate requires PreEncodedDerivedTable with touched_hours")
        elif not batch.rows:
            raise ValueError("aggregate batch must contain at least one row")
        secondary_tables: tuple[str, ...] = ()
        mapped_rows: list[tuple[Any, ...]] | None = None
        if batch.domain in _ORIGIN_COLUMNS:
            table, metric_columns = _ORIGIN_COLUMNS[batch.domain]
            if batch.domain == "performance_dimensions":
                v2_write = perf_dims_v2_dual_write_enabled()
                v2_read = perf_dims_v2_read_enabled()
                if not perf_dims_v1_write_enabled():
                    if v2_write and v2_read:
                        table = PERFORMANCE_DIMENSIONS_V2_TABLE
                    else:
                        logger.warning(
                            "HIGH_SCALE_PERF_DIMS_V1_WRITE=false ignored unless "
                            "HIGH_SCALE_PERF_DIMS_V2_DUAL_WRITE and HIGH_SCALE_PERF_DIMS_V2_READ are both enabled"
                        )
                        if v2_write:
                            secondary_tables = (PERFORMANCE_DIMENSIONS_V2_TABLE,)
                elif v2_write:
                    secondary_tables = (PERFORMANCE_DIMENSIONS_V2_TABLE,)
            time_col = "gap_bucket" if batch.domain == "session_gap_buckets" else "bucket_start"
            weighted_cols = _WEIGHTED_ORIGIN_COLUMNS.get(batch.domain, ())
            has_weighted = bool(weighted_cols) and (
                bool(getattr(pre_encoded, "weighted", False))
                if pre_encoded is not None
                else any(col in row for row in batch.rows for col in weighted_cols)
            )
            effective_metric_columns = (*metric_columns, *weighted_cols) if has_weighted else metric_columns
            columns = ["service_id", time_col, *effective_metric_columns, "batch_id", "publication_state"]
            if pre_encoded is None:
                defaults: dict[str, Any] = (
                    {
                        "first_byte_count": 0,
                        "last_byte_count": 0,
                        "semantic_version": 1,
                        "ttl_lt_60s": 0,
                        "ttl_1m_1h": 0,
                        "ttl_1h_1d": 0,
                        "ttl_gt_1d": 0,
                        "ttl_semantic_version": 0,
                    }
                    if batch.domain == "performance_summary"
                    else {"latency_min_us": None, "latency_max_us": None, "semantic_version": 1}
                    if batch.domain == "performance_dimensions"
                    else {"capture_v1": 0, "semantic_version": 1}
                    if batch.domain in ("origin_summary", "origin_dimensions", "assets_dims")
                    else {"semantic_version": 1}
                    if batch.domain == "assets_hotspots"
                    else {
                        "bytes": 0,
                        "cache_hits": 0,
                        "cache_cacheable": 0,
                        "delivery_rate_sum": 0.0,
                        "delivery_rate_count": 0,
                        "non_tq_count": 0,
                        "retrans_pos_count": 0,
                        "retrans_unverified_count": 0,
                        "tcp_count": 0,
                        "lat": None,
                        "lon": None,
                        "ttfb_count": 0,
                        "tcp_rtt_sk_v": [],
                        "tcp_rtt_sk_w": [],
                        "ttfb_sk_v": [],
                        "ttfb_sk_w": [],
                        "rtt_min_sk_v": [],
                        "rtt_min_sk_w": [],
                        "rtt_cong_sk_v": [],
                        "rtt_cong_sk_w": [],
                        "rtt_var_sk_v": [],
                        "rtt_var_sk_w": [],
                        "throughput_sk_v": [],
                        "throughput_sk_w": [],
                        "semantic_version": 1,
                    }
                    if batch.domain == "network_dimensions"
                    else {}
                )
                if has_weighted:
                    defaults = {**defaults, **{col: _weighted_default(col) for col in weighted_cols}}
                mapped_rows = [
                    (
                        batch.service_id,
                        _bucket_start(row[time_col]),
                        *(
                            row[col] if col not in defaults else row.get(col, defaults[col])
                            for col in effective_metric_columns
                        ),
                        batch_uuid,
                        "visible",
                    )
                    for row in batch.rows
                ]
        else:
            table, metric_col = _AGGREGATE_TABLES[batch.domain]
            weighted_cols = _WEIGHTED_AGGREGATE_COLUMNS.get(batch.domain, ())
            has_weighted = bool(weighted_cols) and (
                bool(getattr(pre_encoded, "weighted", False))
                if pre_encoded is not None
                else any("w_count" in row for row in batch.rows)
            )
            columns = [
                "service_id",
                "bucket_start",
                "dimension",
                "value",
                metric_col,
                *(weighted_cols if has_weighted else ()),
                "batch_id",
                "publication_state",
            ]
            if pre_encoded is None:
                # Readers find the hours a half-written batch touches by these rows, so they must land before the rest.
                ordered = sorted(batch.rows, key=lambda row: row["dimension"] not in ROLLUP_HOUR_DIMENSIONS)
                mapped_rows = [
                    (
                        batch.service_id,
                        _bucket_start(row["bucket_start"]),
                        str(row["dimension"]),
                        str(row["value"]),
                        int(row["count"]),
                        *((float(row.get("w_count", row["count"])),) if has_weighted else ()),
                        batch_uuid,
                        "visible",
                    )
                    for row in ordered
                ]
            else:
                ordered = []
            if batch.domain == "request_aggregate":
                from dataclasses import replace

                from backend.high_scale.hourly_rollup import _hour_settled, _hour_utc, mark_hours_dirty

                v2_write = agg_v2_dual_write_enabled()
                v2_read = agg_v2_read_enabled()
                if not agg_v1_write_enabled():
                    if v2_write and v2_read:
                        table = REQUEST_AGGREGATES_V2_TABLE
                    else:
                        logger.warning(
                            "HIGH_SCALE_AGG_V1_WRITE=false ignored unless "
                            "HIGH_SCALE_AGG_V2_DUAL_WRITE and HIGH_SCALE_AGG_V2_READ are both enabled"
                        )
                        if v2_write:
                            secondary_tables = (REQUEST_AGGREGATES_V2_TABLE,)
                elif v2_write:
                    secondary_tables = (REQUEST_AGGREGATES_V2_TABLE,)
                touched_hours = (
                    {_hour_utc(h) for h in pre_encoded.touched_hours}
                    if pre_encoded is not None and not isinstance(pre_encoded, PreEncodedRequestFacts)
                    else {_hour_utc(_bucket_start(row["bucket_start"])) for row in ordered}
                )
                orig_before_visible = batch.before_visible

                def _mark_dirty_then_fence() -> None:
                    now = datetime.now(UTC)
                    closed_hours = [hour for hour in touched_hours if _hour_settled(hour, now, 0)]
                    if closed_hours:
                        mark_hours_dirty(self._client, batch.service_id, closed_hours, now=now)
                    if orig_before_visible is not None:
                        orig_before_visible()

                batch = replace(batch, before_visible=_mark_dirty_then_fence)
        if batch.domain == "session_gap_buckets":
            from dataclasses import replace

            from backend.high_scale.session_settled_rollup import (
                _GAP_BUCKET_SECONDS,
                _bucket_settled,
                _bucket_utc,
                mark_session_buckets_dirty,
            )

            touched_buckets: set[datetime] = set()
            if pre_encoded is not None:
                cur = _bucket_utc(pre_encoded.min_ts)
                end = _bucket_utc(pre_encoded.max_ts)
                while cur <= end:
                    touched_buckets.add(cur)
                    cur += timedelta(seconds=_GAP_BUCKET_SECONDS)
            else:
                touched_buckets = {_bucket_utc(_bucket_start(row["gap_bucket"])) for row in batch.rows}
            if touched_buckets:
                orig_sess_before_visible = batch.before_visible

                def _mark_session_dirty_then_fence() -> None:
                    now = datetime.now(UTC)
                    closed_buckets = [b for b in touched_buckets if _bucket_settled(b, now, 0, skip_recent_buckets=0)]
                    if closed_buckets:
                        mark_session_buckets_dirty(self._client, batch.service_id, closed_buckets, now=now)
                    if orig_sess_before_visible is not None:
                        orig_sess_before_visible()

                batch = replace(batch, before_visible=_mark_session_dirty_then_fence)
        if batch.domain == "network_dimensions":
            from dataclasses import replace

            from backend.high_scale.hourly_rollup import _hour_settled, _hour_utc
            from backend.high_scale.network_hourly_rollup import mark_network_hours_dirty

            touched_net_hours = (
                {_hour_utc(h) for h in pre_encoded.touched_hours}
                if pre_encoded is not None and not isinstance(pre_encoded, PreEncodedRequestFacts)
                else {_hour_utc(_bucket_start(row["bucket_start"])) for row in batch.rows}
            )
            if touched_net_hours:
                orig_net_before_visible = batch.before_visible

                def _mark_network_dirty_then_fence() -> None:
                    now = datetime.now(UTC)
                    closed_hours = [hour for hour in touched_net_hours if _hour_settled(hour, now, 0)]
                    if closed_hours:
                        mark_network_hours_dirty(self._client, batch.service_id, closed_hours, now=now)
                    if orig_net_before_visible is not None:
                        orig_net_before_visible()

                batch = replace(batch, before_visible=_mark_network_dirty_then_fence)
        if batch.domain == "performance_dimensions":
            from dataclasses import replace

            from backend.high_scale.hourly_rollup import _hour_settled, _hour_utc
            from backend.high_scale.performance_hourly_rollup import mark_perf_hours_dirty

            touched_perf_hours = (
                {_hour_utc(h) for h in pre_encoded.touched_hours}
                if pre_encoded is not None and not isinstance(pre_encoded, PreEncodedRequestFacts)
                else {_hour_utc(_bucket_start(row["bucket_start"])) for row in batch.rows}
            )
            if touched_perf_hours:
                orig_perf_before_visible = batch.before_visible

                def _mark_perf_dirty_then_fence() -> None:
                    now = datetime.now(UTC)
                    closed_hours = [hour for hour in touched_perf_hours if _hour_settled(hour, now, 0)]
                    if closed_hours:
                        mark_perf_hours_dirty(self._client, batch.service_id, closed_hours, now=now)
                    if orig_perf_before_visible is not None:
                        orig_perf_before_visible()

                batch = replace(batch, before_visible=_mark_perf_dirty_then_fence)
        if batch.domain == "origin_dimensions":
            from dataclasses import replace

            from backend.high_scale.hourly_rollup import _hour_settled, _hour_utc
            from backend.high_scale.origin_hourly_rollup import mark_origin_hours_dirty

            touched_origin_hours = (
                {_hour_utc(h) for h in pre_encoded.touched_hours}
                if pre_encoded is not None and not isinstance(pre_encoded, PreEncodedRequestFacts)
                else {_hour_utc(_bucket_start(row["bucket_start"])) for row in batch.rows}
            )
            if touched_origin_hours:
                orig_origin_before_visible = batch.before_visible

                def _mark_origin_dirty_then_fence() -> None:
                    now = datetime.now(UTC)
                    closed_hours = [hour for hour in touched_origin_hours if _hour_settled(hour, now, 0)]
                    if closed_hours:
                        mark_origin_hours_dirty(self._client, batch.service_id, closed_hours, now=now)
                    if orig_origin_before_visible is not None:
                        orig_origin_before_visible()

                batch = replace(batch, before_visible=_mark_origin_dirty_then_fence)
        if batch.domain == "cmcd_session_minute":
            from dataclasses import replace

            from backend.high_scale.cmcd_session_hourly_rollup import mark_cmcd_session_hours_dirty
            from backend.high_scale.hourly_rollup import _hour_settled, _hour_utc

            touched_cmcd_hours = (
                {_hour_utc(h) for h in pre_encoded.touched_hours}
                if pre_encoded is not None and not isinstance(pre_encoded, PreEncodedRequestFacts)
                else {_hour_utc(_bucket_start(row["bucket_start"])) for row in batch.rows}
            )
            if touched_cmcd_hours:
                orig_cmcd_before_visible = batch.before_visible

                def _mark_cmcd_session_dirty_then_fence() -> None:
                    now = datetime.now(UTC)
                    closed_hours = [hour for hour in touched_cmcd_hours if _hour_settled(hour, now, 0)]
                    if closed_hours:
                        mark_cmcd_session_hours_dirty(self._client, batch.service_id, closed_hours, now=now)
                    if orig_cmcd_before_visible is not None:
                        orig_cmcd_before_visible()

                batch = replace(batch, before_visible=_mark_cmcd_session_dirty_then_fence)
        return _PreparedTableInsert(
            table=table,
            columns=columns,
            mapped_rows=mapped_rows,
            batch=batch,
            batch_uuid=batch_uuid,
            secondary_tables=secondary_tables,
            pre_encoded=pre_encoded,
        )

    def _insert_locked(
        self,
        batch: HighScaleBatch,
        batch_uuid: str,
        *,
        pre_encoded: PreEncodedRequestFacts | PreEncodedDerivedTable | None = None,
    ) -> InsertReceipt:
        prepared = self._prepare_batch_insert(batch, batch_uuid, pre_encoded=pre_encoded)
        return self._publish_table_rows(
            table=prepared.table,
            columns=prepared.columns,
            mapped_rows=prepared.mapped_rows,
            batch=prepared.batch,
            batch_uuid=prepared.batch_uuid,
            pre_encoded=prepared.pre_encoded,
            secondary_tables=prepared.secondary_tables,
        )


_memo = ResponseMemo(ttl=30.0, maxsize=128, prewarmer=False, invalidate_on_ingest=False)
_response_cache = _memo.cache
_CacheRegistry.register("high_scale.assets._response_cache", _response_cache)
_ASSET_TYPE_CASE = """multiIf(
    _asset_ext IN ('png', 'jpg', 'jpeg', 'gif', 'svg', 'webp', 'ico'), 'Images',
    _asset_ext IN ('pdf', 'doc', 'docx', 'xls', 'xlsx', 'ppt', 'pptx', 'txt', 'csv', 'zip', 'tar', 'gz', 'tgz', 'rar', '7z'), 'Documents',
    _asset_ext IN ('js', 'mjs', 'css'), 'JavaScript/CSS',
    _asset_ext IN ('woff', 'woff2', 'ttf', 'otf', 'eot'), 'Fonts',
    _asset_ext IN ('m3u8', 'ts', 'mp4', 'm4s', 'webm'), 'Video',
    'API/Dynamic'
)"""


def _asset_miss_sql(column: str) -> str:
    """ClickHouse miss predicate for a value already uppercased and trimmed of ``_CH_WHITESPACE``."""
    suffix_esc = escape_sql_literal(_SUFFIX_RUN)
    regex = _base_regex(lambda outcome, _: outcome == "miss")
    if regex == "^(?:(?:MISS)$)":
        return f"({column} = 'MISS' OR (startsWith({column}, 'MISS-') AND match({column}, '^MISS{suffix_esc}+$')))"
    if regex is None:
        return "0"
    return f"match(replaceRegexpOne({column}, '{suffix_esc}+$', ''), '{escape_sql_literal(regex)}')"


_EXT_WITH_CTE = f"""WITH
    substringIndex(substringIndex(url, '?', 1), '#', 1) AS _asset_path,
    substringIndex(_asset_path, '/', -1) AS _asset_fname,
    if(position(_asset_fname, '.') > 0, lower(substringIndex(_asset_fname, '.', -1)), '') AS _asset_ext,
    if(trimBoth(custom_fields['cache'], {_CH_WHITESPACE}) != '', upper(trimBoth(custom_fields['cache'], {_CH_WHITESPACE})), 'UNKNOWN') AS _asset_cache,
    {_ASSET_TYPE_CASE} AS asset_type"""
_COMPRESSIBLE_EXTS = "('js', 'mjs', 'css', 'svg', 'html', 'json')"
_STATIC_ASSET_EXTS = (
    "('png', 'jpg', 'jpeg', 'gif', 'svg', 'webp', 'ico', "
    "'pdf', 'doc', 'docx', 'xls', 'xlsx', 'ppt', 'pptx', 'txt', 'csv', 'zip', 'tar', 'gz', 'tgz', 'rar', '7z', "
    "'js', 'mjs', 'css', 'woff', 'woff2', 'ttf', 'otf', 'eot', 'm3u8', 'ts', 'mp4', 'm4s', 'webm')"
)


def _assets_from_clause(
    base_clauses: list[str],
    filter_clauses: list[str],
    branch_clauses: list[str],
    *,
    is_real_ch: bool,
    table: str | None = None,
) -> str:
    target = request_facts_read_table() if table is None else table
    where_clauses = [*filter_clauses, *branch_clauses]
    if is_real_ch:
        where_sql = f" WHERE {' AND '.join(where_clauses)}" if where_clauses else ""
        return f"FROM {target} PREWHERE {' AND '.join(base_clauses)}{where_sql}"
    all_clauses = [*base_clauses, *where_clauses]
    return f"FROM {target} WHERE {' AND '.join(all_clauses)}"


def _asset_cf_exprs(table: str) -> dict[str, str]:
    if table == REQUEST_FACTS_V2_TABLE:
        return {
            "status_code": "toInt32(ifNull(`_cf_status`, 200))",
            "status_not_304_204": "ifNull(toInt32(`_cf_status`), 200) NOT IN (304, 204)",
            "missing_encoding": "(`_cf__fla_encoding_captured_v1` != 1)",
            "resp_bytes_u64": "toUInt64(ifNull(`_cf_resp_bytes`, 0))",
            "resp_bytes_i64": "toInt64(ifNull(`_cf_resp_bytes`, 0))",
            "low_ttl_val": "if(_is_low_ttl, `_cf_ttl`, CAST(NULL, 'Nullable(Float64)'))",
            "ttl_val": "`_cf_ttl`",
        }
    return {
        "status_code": "toInt32(if(custom_fields['status'] != '', toInt32OrZero(custom_fields['status']), 200))",
        "status_not_304_204": (
            "if(custom_fields['status'] != '', toInt32OrZero(custom_fields['status']), 200) NOT IN (304, 204)"
        ),
        "missing_encoding": "(custom_fields['_fla_encoding_captured_v1'] != '1')",
        "resp_bytes_u64": "toUInt64(greatest(toInt64OrZero(custom_fields['resp_bytes']), toInt64(0)))",
        "resp_bytes_i64": "toInt64OrZero(custom_fields['resp_bytes'])",
        "low_ttl_val": (
            "if(_is_low_ttl AND custom_fields['ttl'] != '', toFloat64OrNull(custom_fields['ttl']), "
            "CAST(NULL, 'Nullable(Float64)'))"
        ),
        "ttl_val": "toFloat64OrNull(custom_fields['ttl'])",
    }


from backend.repositories.utils.response_shaping.domains import compute_summary_from_dims  # noqa: E402


def _with_assets_settings(service_id: str, payload: Mapping[str, Any]) -> dict[str, Any]:
    """Report required asset log fields missing from service settings without memo staleness."""
    from backend import config as svcconfig

    try:
        cfg = svcconfig.load_config(service_id) or {}
    except Exception:
        cfg = {}
    enabled = set(svcconfig.active_log_field_ids(cfg))
    gaps = payload.get("missing_fields", ())
    missing: list[str] = []
    if "ttl" not in enabled or "ttl" in gaps:
        missing.append("ttl")
    if "resp_header_content_encoding" in gaps or not enabled.intersection(
        {"resp_header_content_encoding", "content_encoding"}
    ):
        missing.append("resp_header_content_encoding")
    out = {**payload, "missing_fields": missing}
    if "ttl" in missing:
        out["low_ttl_assets"] = []
    if "resp_header_content_encoding" in missing:
        out["compression_performance"] = []
        out["large_uncompressed_assets"] = []
        out["asset_type_breakdown"] = [{**row, "compression_rate": None} for row in payload["asset_type_breakdown"]]
    return out


ASSETS_ROLLUP_SEMANTIC_VERSION = 1
_ASSETS_MAX_UNCOVERED_MINUTES = 120
_ASSET_TYPE_GROUPS: tuple[tuple[str, tuple[str, ...]], ...] = (
    ("Images", ("png", "jpg", "jpeg", "gif", "svg", "webp", "ico")),
    (
        "Documents",
        ("pdf", "doc", "docx", "xls", "xlsx", "ppt", "pptx", "txt", "csv", "zip", "tar", "gz", "tgz", "rar", "7z"),
    ),
    ("JavaScript/CSS", ("js", "mjs", "css")),
    ("Fonts", ("woff", "woff2", "ttf", "otf", "eot")),
    ("Video", ("m3u8", "ts", "mp4", "m4s", "webm")),
)
_ASSET_TYPE_BY_EXT: dict[str, str] = {ext: asset_type for asset_type, exts in _ASSET_TYPE_GROUPS for ext in exts}
_COMPRESSED_ENCODINGS: frozenset[str] = frozenset({"gzip", "br", "deflate", "zstd"})
_COMPRESSIBLE_EXT_SET: frozenset[str] = frozenset({"js", "mjs", "css", "svg", "html", "json"})


def _assets_edge_split(start_dt: datetime, end_dt: datetime) -> tuple[datetime, datetime, dict[str, datetime]] | None:
    edge_params: dict[str, datetime] = {}
    if start_dt.second or start_dt.microsecond:
        edge_params["edge_start"] = start_dt
        full_start = start_dt.replace(second=0, microsecond=0) + timedelta(minutes=1)
    else:
        full_start = start_dt
    if end_dt.second or end_dt.microsecond:
        edge_params["edge_end"] = end_dt
        full_end = end_dt.replace(second=0, microsecond=0)
    else:
        full_end = end_dt
    if full_start >= full_end:
        return None
    return full_start, full_end, edge_params


def _assets_parse_aligned_buckets(
    raw_buckets: Any, full_start: datetime, full_end: datetime, step: timedelta
) -> list[datetime] | None:
    if not isinstance(raw_buckets, list):
        return None
    win_start = ensure_utc(full_start)
    win_end = ensure_utc(full_end)
    parsed: list[datetime] = []
    for raw in raw_buckets:
        if not isinstance(raw, str):
            return None
        dt = parse_iso_utc(raw)
        if dt is None or dt.second != 0 or dt.microsecond != 0:
            return None
        if step == timedelta(minutes=1):
            if not (win_start <= dt < win_end):
                return None
        elif step == timedelta(hours=1):
            if dt.minute != 0 or not (dt < win_end and dt + step > win_start):
                return None
        elif dt.hour != 0 or dt.minute != 0 or not (dt < win_end and dt + step > win_start):
            return None
        parsed.append(dt)
    return parsed


def _assets_parse_minute_buckets(raw_buckets: Any, full_start: datetime, full_end: datetime) -> list[datetime] | None:
    return _assets_parse_aligned_buckets(raw_buckets, full_start, full_end, timedelta(minutes=1))


def _assets_coalesce_spans(spans: list[tuple[datetime, datetime]]) -> list[tuple[datetime, datetime]]:
    if not spans:
        return []
    ordered = sorted(spans)
    merged: list[tuple[datetime, datetime]] = [ordered[0]]
    for lo, hi in ordered[1:]:
        if lo <= merged[-1][1]:
            if hi > merged[-1][1]:
                merged[-1] = (merged[-1][0], hi)
        else:
            merged.append((lo, hi))
    return merged


def _assets_source_spans(
    cov: Mapping[str, Any],
    *,
    count_key: str,
    minute_key: str,
    hour_key: str,
    day_key: str,
    full_start: datetime,
    full_end: datetime,
    allow_missing_count: bool = False,
) -> tuple[list[tuple[datetime, datetime]], list[tuple[datetime, datetime]], list[tuple[datetime, datetime]]] | None:
    win_start = ensure_utc(full_start)
    win_end = ensure_utc(full_end)
    raw_count = cov.get(count_key)
    raw_min = cov.get(minute_key)
    raw_hr = cov.get(hour_key)
    raw_day = cov.get(day_key)
    if raw_count is None:
        if raw_min is None and raw_hr is None and raw_day is None:
            return ([], [], [])
        if not allow_missing_count or not isinstance(raw_min, list):
            return None
        count = len(raw_min)
    else:
        count = int(raw_count or 0)
        if count < 0:
            return None
        if count == 0:
            if raw_min is None:
                return ([], [], [])
            if not isinstance(raw_min, list) or raw_min:
                return None
            return ([], [], [])

    minute_spans: list[tuple[datetime, datetime]] = []
    hour_spans: list[tuple[datetime, datetime]] = []
    day_spans: list[tuple[datetime, datetime]] = []
    if count <= _ASSETS_MAX_UNCOVERED_MINUTES:
        if not isinstance(raw_min, list) or len(raw_min) != count:
            return None
        parsed_min = _assets_parse_aligned_buckets(raw_min, win_start, win_end, timedelta(minutes=1))
        if parsed_min is None:
            return None
        uniq_min = set(parsed_min)
        if len(uniq_min) != count:
            return None
        one_min = timedelta(minutes=1)
        minute_spans = [(dt, dt + one_min) for dt in uniq_min]
    if raw_hr is not None:
        if isinstance(raw_hr, list) and len(raw_hr) <= _ASSETS_MAX_UNCOVERED_MINUTES:
            parsed_hr = _assets_parse_aligned_buckets(raw_hr, win_start, win_end, timedelta(hours=1))
            if parsed_hr is None:
                return None
            one_hr = timedelta(hours=1)
            hour_spans = [(max(dt, win_start), min(dt + one_hr, win_end)) for dt in set(parsed_hr)]
    if raw_day is not None:
        if isinstance(raw_day, list) and len(raw_day) <= _ASSETS_MAX_UNCOVERED_MINUTES:
            parsed_day = _assets_parse_aligned_buckets(raw_day, win_start, win_end, timedelta(days=1))
            if parsed_day is None:
                return None
            one_day = timedelta(days=1)
            day_spans = [(max(dt, win_start), min(dt + one_day, win_end)) for dt in set(parsed_day)]
    if not minute_spans and not hour_spans and not day_spans:
        return None
    return minute_spans, hour_spans, day_spans


def _assets_uncovered_ranges(
    cov: Mapping[str, Any], full_start: datetime, full_end: datetime
) -> list[tuple[datetime, datetime]] | None:
    if any(int(cov.get(k) or 0) != 0 for k in ("dim_legacy", "hs_legacy")):
        return None
    if int(cov.get("pending_hotspots") or 0) != 0 and cov.get("pending_hotspot_buckets") is None:
        return None

    dim_src = _assets_source_spans(
        cov,
        count_key="uncovered_minutes",
        minute_key="uncovered_buckets",
        hour_key="uncovered_hour_buckets",
        day_key="uncovered_day_buckets",
        full_start=full_start,
        full_end=full_end,
    )
    if dim_src is None:
        return None
    hs_src = _assets_source_spans(
        cov,
        count_key="hs_dirty_minutes",
        minute_key="hs_dirty_buckets",
        hour_key="hs_dirty_hour_buckets",
        day_key="hs_dirty_day_buckets",
        full_start=full_start,
        full_end=full_end,
    )
    if hs_src is None:
        return None
    pending_src = _assets_source_spans(
        cov,
        count_key="pending_hotspots",
        minute_key="pending_hotspot_buckets",
        hour_key="pending_hotspot_hour_buckets",
        day_key="pending_hotspot_day_buckets",
        full_start=full_start,
        full_end=full_end,
        allow_missing_count=True,
    )
    if pending_src is None:
        return None

    sources = (dim_src, hs_src, pending_src)
    for level in (0, 1, 2):
        level_spans: list[tuple[datetime, datetime]] = []
        complete = True
        for src in sources:
            has_any = bool(src[0] or src[1] or src[2])
            if not has_any:
                continue
            chosen = src[level]
            if not chosen:
                # Preserve exact coverage by widening an empty coarser list only from a finer populated level.
                finer = next((src[i] for i in range(level - 1, -1, -1) if src[i]), [])
                if not finer:
                    complete = False
                    break
                chosen = finer
            level_spans.extend(chosen)
        if not complete:
            continue
        merged = _assets_coalesce_spans(level_spans)
        if len(merged) <= _ASSETS_MAX_UNCOVERED_MINUTES:
            return merged
    return None


def _assets_rollup_rows(
    service: HighScaleService, start_dt: datetime, end_dt: datetime
) -> tuple[list[dict[str, Any]], list[dict[str, Any]]] | None:
    split = _assets_edge_split(start_dt, end_dt)
    if split is None:
        return None
    full_start, full_end, edge_params = split
    dims_where = (
        f"service_id={{service_id:String}} AND {visible_publication_fence_sql('assets_dims')} "
        "AND bucket_start >= {full_start:DateTime64(3)} AND bucket_start < {full_end:DateTime64(3)}"
    )
    hs_visible_fence = visible_publication_fence_sql("assets_hotspots")
    hs_where = (
        f"service_id={{service_id:String}} AND {hs_visible_fence} "
        "AND kind IN ('large', 'low_ttl') "
        "AND bucket_start >= {full_start:DateTime64(3)} AND bucket_start < {full_end:DateTime64(3)}"
    )
    hs_base_where = (
        "service_id={service_id:String} AND kind IN ('large', 'low_ttl') "
        "AND bucket_start >= {full_start:DateTime64(3)} AND bucket_start < {full_end:DateTime64(3)}"
    )
    hs_pending_subquery = (
        "SELECT toUUID(batch_id) FROM high_scale_batch_publications "
        "PREWHERE updated_at >= now() - INTERVAL 300 SECOND "
        "WHERE service_id={service_id:String} AND domain='assets_hotspots' "
        "GROUP BY generation, batch_id "
        "HAVING argMax(publication_state, manifest_version) != 'visible'"
    )
    agg_table = request_aggregates_read_table()
    agg_where = (
        f"service_id={{service_id:String}} AND {visible_publication_fence_sql('request_aggregate')} "
        "AND bucket_start >= {full_start:DateTime64(3)} AND bucket_start < {full_end:DateTime64(3)}"
    )
    params: dict[str, Any] = {
        "service_id": service.service_id,
        "full_start": full_start,
        "full_end": full_end,
        "sem_ver": ASSETS_ROLLUP_SEMANTIC_VERSION,
        **edge_params,
    }
    cap_plus_one = _ASSETS_MAX_UNCOVERED_MINUTES + 1
    dim_dirty_cond = "(has_agg = 1 AND has_dim = 0) OR d_legacy > 0"
    cov_sql = f"""
        /* assets:rollup_coverage */
        SELECT
            dim_agg.dim_rows AS dim_rows,
            dim_agg.uncovered_minutes AS uncovered_minutes,
            dim_agg.uncovered_buckets AS uncovered_buckets,
            dim_agg.uncovered_hour_buckets AS uncovered_hour_buckets,
            dim_agg.uncovered_day_buckets AS uncovered_day_buckets,
            hs_agg.hs_dirty_minutes AS hs_dirty_minutes,
            hs_agg.hs_dirty_buckets AS hs_dirty_buckets,
            hs_agg.hs_dirty_hour_buckets AS hs_dirty_hour_buckets,
            hs_agg.hs_dirty_day_buckets AS hs_dirty_day_buckets
        FROM (
            SELECT
                sum(d_rows) AS dim_rows,
                countIf({dim_dirty_cond}) AS uncovered_minutes,
                arraySort(
                    groupArrayIf({cap_plus_one})(
                        formatDateTime(bucket_start, '%Y-%m-%dT%H:%i:%SZ', 'UTC'),
                        {dim_dirty_cond}
                    )
                ) AS uncovered_buckets,
                arraySort(
                    groupUniqArrayIf({cap_plus_one})(
                        formatDateTime(toStartOfHour(bucket_start), '%Y-%m-%dT%H:%i:%SZ', 'UTC'),
                        {dim_dirty_cond}
                    )
                ) AS uncovered_hour_buckets,
                arraySort(
                    groupUniqArrayIf({cap_plus_one})(
                        formatDateTime(toStartOfDay(bucket_start, 'UTC'), '%Y-%m-%dT%H:%i:%SZ', 'UTC'),
                        {dim_dirty_cond}
                    )
                ) AS uncovered_day_buckets
            FROM (
                SELECT
                    bucket_start,
                    max(has_dim) AS has_dim,
                    max(has_agg) AS has_agg,
                    sum(d_rows) AS d_rows,
                    sum(d_legacy) AS d_legacy
                FROM (
                    SELECT bucket_start, toUInt8(1) AS has_dim, toUInt8(0) AS has_agg,
                           count() AS d_rows,
                           countIf(semantic_version < {{sem_ver:UInt8}}) AS d_legacy
                    FROM {ASSETS_DIMS_TABLE}
                    WHERE {dims_where}
                    GROUP BY bucket_start
                    UNION ALL
                    SELECT bucket_start, toUInt8(0) AS has_dim, toUInt8(1) AS has_agg,
                           toUInt64(0) AS d_rows,
                           toUInt64(0) AS d_legacy
                    FROM {agg_table}
                    WHERE {agg_where} AND dimension = 'status'
                    GROUP BY bucket_start
                )
                GROUP BY bucket_start
            )
        ) AS dim_agg
        CROSS JOIN (
            SELECT
                uniqExact(bucket_start) AS hs_dirty_minutes,
                arraySort(groupUniqArray({cap_plus_one})(
                    formatDateTime(bucket_start, '%Y-%m-%dT%H:%i:%SZ', 'UTC')
                )) AS hs_dirty_buckets,
                arraySort(groupUniqArray({cap_plus_one})(
                    formatDateTime(toStartOfHour(bucket_start), '%Y-%m-%dT%H:%i:%SZ', 'UTC')
                )) AS hs_dirty_hour_buckets,
                arraySort(groupUniqArray({cap_plus_one})(
                    formatDateTime(toStartOfDay(bucket_start, 'UTC'), '%Y-%m-%dT%H:%i:%SZ', 'UTC')
                )) AS hs_dirty_day_buckets
            FROM {ASSETS_HOTSPOTS_TABLE}
            WHERE {hs_base_where}
              AND (
                  (semantic_version < {{sem_ver:UInt8}} AND {hs_visible_fence})
                  OR batch_id IN ({hs_pending_subquery})
              )
        ) AS hs_agg
    """

    def _rollup_union_legs(dims_w: str, hs_w: str) -> list[str]:
        return [
            (
                "SELECT 'dim' AS kind, toString(asset_type) AS out_asset_type, toString(cache_status) AS cache_status, "
                "toString(content_encoding_norm) AS content_encoding_norm, is_compressed, is_compressible, "
                "missing_ttl, missing_encoding, requests, bytes, '' AS url, toInt32(0) AS status, "
                "toFloat64(0) AS ttl_sum, toUInt64(0) AS ttl_count "
                f"FROM {ASSETS_DIMS_TABLE} WHERE {dims_w}"
            ),
            (
                "SELECT toString(kind) AS kind, toString(asset_type) AS out_asset_type, '' AS cache_status, "
                "'' AS content_encoding_norm, toUInt8(0) AS is_compressed, toUInt8(0) AS is_compressible, "
                "toUInt64(0) AS missing_ttl, toUInt64(0) AS missing_encoding, requests, bytes, "
                "url, status, ttl_sum, ttl_count "
                f"FROM {ASSETS_HOTSPOTS_TABLE} WHERE {hs_w}"
            ),
        ]

    def _build_combined_sql(legs: list[str], *, tag: str) -> str:
        union_sql = " UNION ALL ".join(legs)
        return f"""
        /* {tag} */
        SELECT kind, out_asset_type AS asset_type, cache_status, content_encoding_norm, is_compressed, is_compressible,
               toInt64(out_missing_ttl) AS missing_ttl, toInt64(out_missing_encoding) AS missing_encoding,
               toInt64(out_requests) AS requests, toInt64(out_bytes) AS bytes, url, metric_float,
               toInt64(out_bytes) AS total_bytes, status
        FROM (
            SELECT kind, out_asset_type, cache_status, content_encoding_norm, is_compressed, is_compressible,
                   out_missing_ttl, out_missing_encoding, out_requests, out_bytes, url, metric_float, status,
                   row_number() OVER (
                       PARTITION BY kind
                       ORDER BY multiIf(
                           kind = 'large', out_bytes,
                           kind = 'low_ttl', out_requests,
                           toUInt64(0)
                       ) DESC, url ASC
                   ) AS rn
            FROM (
                SELECT
                    kind,
                    out_asset_type,
                    cache_status,
                    content_encoding_norm,
                    is_compressed,
                    is_compressible,
                    sum(missing_ttl) AS out_missing_ttl,
                    sum(missing_encoding) AS out_missing_encoding,
                    sum(requests) AS out_requests,
                    sum(bytes) AS out_bytes,
                    url,
                    multiIf(
                        kind = 'large', toFloat64(sum(bytes)) / nullIf(toFloat64(sum(requests)), 0.0),
                        kind = 'low_ttl', sum(ttl_sum) / nullIf(toFloat64(sum(ttl_count)), 0.0),
                        toFloat64(0)
                    ) AS metric_float,
                    status
                FROM ({union_sql})
                GROUP BY kind, out_asset_type, cache_status, content_encoding_norm, is_compressed, is_compressible, url, status
            )
            WHERE (kind = 'dim' AND out_requests > 0)
               OR (kind = 'large' AND url != '' AND metric_float >= 10240)
               OR (kind = 'low_ttl' AND url != '' AND isNotNull(metric_float) AND metric_float < 3600)
        )
        WHERE kind = 'dim' OR rn <= 20
        ORDER BY kind ASC, rn ASC
    """

    def _split_combined_rows(rows: list[dict[str, Any]]) -> tuple[list[dict[str, Any]], list[dict[str, Any]]]:
        return (
            [d for d in rows if d.get("kind") == "dim"],
            [d for d in rows if d.get("kind") in ("large", "low_ttl")],
        )

    cov_fallback = object()
    cov_empty = object()

    def _evaluate_coverage(cov_rows: list[dict[str, Any]]) -> list[tuple[datetime, datetime]] | object:
        if not cov_rows:
            return cov_fallback
        cov = cov_rows[0]
        uncovered = _assets_uncovered_ranges(cov, full_start, full_end)
        if uncovered is None:
            return cov_fallback
        if int(cov.get("dim_rows") or 0) == 0:
            return cov_fallback if (edge_params or uncovered) else cov_empty
        raw_seconds = sum((hi - lo).total_seconds() for lo, hi in uncovered)
        if "edge_start" in edge_params:
            raw_seconds += (full_start - ensure_utc(edge_params["edge_start"])).total_seconds()
        if "edge_end" in edge_params:
            raw_seconds += (ensure_utc(edge_params["edge_end"]) - full_end).total_seconds()
        total_seconds = (ensure_utc(end_dt) - ensure_utc(start_dt)).total_seconds()
        if total_seconds <= 0 or raw_seconds * 2 > total_seconds:
            return cov_fallback
        return uncovered

    def _discard_spec(spec_fut: Any) -> None:
        if spec_fut.cancel():
            return
        try:
            spec_fut.result()
        except Exception:
            logger.debug("discarded speculative assets rollup query failed", exc_info=True)

    uncovered_ranges: list[tuple[datetime, datetime]]
    if not edge_params:
        # Pure-rollup top-20 cannot be merged with partial-minute edges without risking rank/threshold drift.
        from backend.utils.telemetry.metrics import get_queries

        spec_sql = _build_combined_sql(_rollup_union_legs(dims_where, hs_where), tag="assets:rollup_speculative")
        get_queries()
        with ThreadPoolExecutor(max_workers=2, thread_name_prefix="hs-assets-rollup") as pool:
            cov_fut = pool.submit(contextvars.copy_context().run, service.client.execute, cov_sql, params)
            spec_fut = pool.submit(contextvars.copy_context().run, service.client.execute, spec_sql, params)
            try:
                cov_rows = cov_fut.result()
            except Exception:
                _discard_spec(spec_fut)
                raise
            verdict = _evaluate_coverage(cov_rows)
            if verdict is cov_fallback:
                _discard_spec(spec_fut)
                return None
            if verdict is cov_empty:
                _discard_spec(spec_fut)
                return ([], [])
            if not isinstance(verdict, list):
                _discard_spec(spec_fut)
                return None
            uncovered_ranges = verdict
            if not uncovered_ranges:
                return _split_combined_rows(spec_fut.result())
            _discard_spec(spec_fut)
    else:
        cov_rows = service.client.execute(cov_sql, params)
        verdict = _evaluate_coverage(cov_rows)
        if verdict is cov_fallback:
            return None
        if verdict is cov_empty:
            return ([], [])
        if not isinstance(verdict, list):
            return None
        uncovered_ranges = verdict

    if uncovered_ranges:
        gap_bucket_preds = [
            f"(bucket_start >= toDateTime('{gap_start:%Y-%m-%d %H:%M:%S}', 'UTC') "
            f"AND bucket_start < toDateTime('{gap_end:%Y-%m-%d %H:%M:%S}', 'UTC'))"
            for gap_start, gap_end in uncovered_ranges
        ]
        gap_exclude_sql = (
            f" AND NOT {gap_bucket_preds[0]}"
            if len(gap_bucket_preds) == 1
            else f" AND NOT ({' OR '.join(gap_bucket_preds)})"
        )
    else:
        gap_exclude_sql = ""
    rollup_dims_where = f"{dims_where}{gap_exclude_sql}"
    # Also exclude uncovered dim minutes from hotspots to prevent double-counting if hotspots landed alone or concurrently.
    rollup_hs_where = f"{hs_where}{gap_exclude_sql}"

    union_legs = _rollup_union_legs(rollup_dims_where, rollup_hs_where)
    raw_preds: list[str] = []
    if "edge_start" in edge_params:
        raw_preds.append(
            "(event_timestamp >= {edge_start:DateTime64(3)} AND event_timestamp < {full_start:DateTime64(3)})"
        )
    if "edge_end" in edge_params:
        raw_preds.append("(event_timestamp >= {full_end:DateTime64(3)} AND event_timestamp < {edge_end:DateTime64(3)})")
    for gap_start, gap_end in uncovered_ranges:
        raw_preds.append(
            f"(event_timestamp >= toDateTime64('{gap_start:%Y-%m-%d %H:%M:%S}.000', 3, 'UTC') "
            f"AND event_timestamp < toDateTime64('{gap_end:%Y-%m-%d %H:%M:%S}.000', 3, 'UTC'))"
        )
    if raw_preds:
        raw_table = request_facts_read_table()
        cf_expr = _asset_cf_exprs(raw_table)
        raw_time_sql = raw_preds[0] if len(raw_preds) == 1 else f"({' OR '.join(raw_preds)})"
        edge_from = _assets_from_clause(
            [*visible_fact_clauses("request", table=raw_table), raw_time_sql, "url != ''"],
            [],
            [],
            is_real_ch=True,
            table=raw_table,
        )
        union_legs.append(
            f"""SELECT
                multiIf(
                    grouping(_large_url) = 0, 'large',
                    grouping(_ttl_url) = 0, 'low_ttl',
                    'dim'
                ) AS kind,
                multiIf(
                    grouping(_large_url) = 0, any(asset_type),
                    grouping(_ttl_url) = 0, _ttl_asset_type,
                    asset_type
                ) AS out_asset_type,
                if(grouping(_large_url) = 0 OR grouping(_ttl_url) = 0, '', _raw_cache) AS cache_status,
                if(grouping(_large_url) = 0 OR grouping(_ttl_url) = 0, '', _raw_enc_norm) AS content_encoding_norm,
                toUInt8(if(grouping(_large_url) = 0 OR grouping(_ttl_url) = 0, 0, _raw_is_compressed)) AS is_compressed,
                toUInt8(if(grouping(_large_url) = 0 OR grouping(_ttl_url) = 0, 0, _raw_is_compressible)) AS is_compressible,
                toUInt64(if(grouping(_large_url) = 0 OR grouping(_ttl_url) = 0, 0, sum(_missing_ttl))) AS missing_ttl,
                toUInt64(if(grouping(_large_url) = 0 OR grouping(_ttl_url) = 0, 0, sum(_missing_encoding))) AS missing_encoding,
                toUInt64(count()) AS requests,
                toUInt64(if(grouping(_ttl_url) = 0, 0, sum(_resp_bytes))) AS bytes,
                multiIf(
                    grouping(_large_url) = 0, _large_url,
                    grouping(_ttl_url) = 0, _ttl_url,
                    ''
                ) AS url,
                toInt32(if(grouping(_large_url) = 0, _large_status, toInt32(0))) AS status,
                toFloat64(if(grouping(_ttl_url) = 0, sumIf(ifNull(_ttl_val, 0.0), isNotNull(_ttl_val)), 0.0)) AS ttl_sum,
                toUInt64(if(grouping(_ttl_url) = 0, countIf(isNotNull(_ttl_val)), 0)) AS ttl_count
            FROM (
                {_EXT_WITH_CTE},
                custom_fields['resp_header_content_encoding'] AS _enc_raw,
                lower(_enc_raw) AS _enc_lower,
                toUInt8(if(_enc_lower IN ('gzip', 'br', 'deflate', 'zstd'), 1, 0)) AS _is_compressed,
                toUInt8(if(_asset_ext IN {_COMPRESSIBLE_EXTS}, 1, 0)) AS _is_compressible,
                {cf_expr["status_code"]} AS _status_code,
                (_is_compressible = 1 AND _is_compressed = 0 AND _status_code NOT IN (304, 204)) AS _is_large,
                ({_asset_miss_sql("_asset_cache")} AND asset_type != 'API/Dynamic') AS _is_low_ttl
                SELECT
                    url,
                    asset_type,
                    _asset_cache AS _raw_cache,
                    multiIf(
                        position(_enc_lower, 'br') > 0, 'br',
                        position(_enc_lower, 'gzip') > 0, 'gzip',
                        position(_enc_lower, 'zstd') > 0, 'zstd',
                        _enc_raw != '', _enc_raw,
                        'uncompressed'
                    ) AS _raw_enc_norm,
                    _is_compressed AS _raw_is_compressed,
                    _is_compressible AS _raw_is_compressible,
                    toUInt64(bitAnd(capture_v1, {capture_mask("ttl")}) = 0) AS _missing_ttl,
                    toUInt64{cf_expr["missing_encoding"]} AS _missing_encoding,
                    {cf_expr["resp_bytes_u64"]} AS _resp_bytes,
                    {cf_expr["low_ttl_val"]} AS _ttl_val,
                    if(_is_large, url, '') AS _large_url,
                    toInt32(if(_is_large, _status_code, 0)) AS _large_status,
                    if(_is_low_ttl, url, '') AS _ttl_url,
                    if(_is_low_ttl, asset_type, '') AS _ttl_asset_type
                {edge_from}
            )
            GROUP BY GROUPING SETS (
                (asset_type, _raw_cache, _raw_enc_norm, _raw_is_compressed, _raw_is_compressible),
                (_large_url, _large_status),
                (_ttl_url, _ttl_asset_type)
            )
            HAVING (grouping(_large_url) = 1 AND grouping(_ttl_url) = 1)
                OR (grouping(_large_url) = 0 AND _large_url != '')
                OR (grouping(_ttl_url) = 0 AND _ttl_url != '')"""
        )

    combined_sql = _build_combined_sql(union_legs, tag="assets:rollup_combined")
    return _split_combined_rows(service.client.execute(combined_sql, params))


def assets_aggregates(
    service: HighScaleService, req: AssetsRequest, start_time: str | None, end_time: str | None
) -> AssetsAggregatesResponse:
    start_dt, end_dt = parse_time_window(start_time, end_time)
    from backend.high_scale._common import normalize_cache_bound

    is_real_ch = is_real_clickhouse_client(service.client)
    use_rollup_flag = assets_rollup_read_enabled()
    table = request_facts_read_table()
    cache_key = service_digest_key(
        service.service_id,
        {
            "svc": service.service_id,
            "s": normalize_cache_bound(start_dt) if is_real_ch else start_dt.isoformat(),
            "e": normalize_cache_bound(end_dt) if is_real_ch else end_dt.isoformat(),
            "f": serialize_filters_for_key(req.filters),
            "t": ASSETS_DIMS_TABLE if use_rollup_flag else table,
            "rt": table,
        },
    )
    cached = _memo.get_with_telemetry(cache_key)
    if cached is not None:
        return AssetsAggregatesResponse.with_telemetry(**_with_assets_settings(service.service_id, cached))

    def _compute_assets() -> dict[str, Any]:
        if (cached_inner := _memo.get_with_telemetry(cache_key)) is not None:
            return cached_inner
        filter_clauses, filter_params = request_filter_clauses(req.filters, service_id=service.service_id, table=table)
        rollup_result = (
            _assets_rollup_rows(service, start_dt, end_dt)
            if use_rollup_flag and is_real_ch and not filter_clauses
            else None
        )
        if rollup_result is not None:
            dim_dicts, hotspot_dicts = rollup_result
        else:
            cf_expr = _asset_cf_exprs(table)
            base_clauses = [
                *visible_fact_clauses("request", table=table),
                "event_timestamp >= {start_time:DateTime64(3)}",
                "event_timestamp < {end_time:DateTime64(3)}",
            ]
            params: dict[str, Any] = {
                "service_id": service.service_id,
                "start_time": start_dt,
                "end_time": end_dt,
                **filter_params,
            }
            dims_from = _assets_from_clause(
                [*base_clauses, "url != ''"], filter_clauses, [], is_real_ch=is_real_ch, table=table
            )
            if is_real_ch:
                # Single-pass GROUPING SETS keeps url and _cf_* columns on one scan across dims and both hotspots.
                combined_sql = f"""
                    /* assets:combined */
                    SELECT kind, out_asset_type AS asset_type, cache_status, content_encoding_norm, is_compressed, is_compressible,
                           missing_ttl, missing_encoding, requests, bytes, url, metric_float, bytes AS total_bytes, status
                    FROM (
                        SELECT kind, out_asset_type, cache_status, content_encoding_norm, is_compressed, is_compressible,
                               missing_ttl, missing_encoding, requests, bytes, url, metric_float, status,
                               row_number() OVER (
                                   PARTITION BY kind
                                   ORDER BY multiIf(
                                       kind = 'large', bytes,
                                       kind = 'low_ttl', requests,
                                       toInt64(0)
                                   ) DESC, url ASC
                               ) AS rn
                        FROM (
                            SELECT
                                multiIf(
                                    grouping(_large_url) = 0, 'large',
                                    grouping(_ttl_url) = 0, 'low_ttl',
                                    'dim'
                                ) AS kind,
                                multiIf(
                                    grouping(_large_url) = 0, any(asset_type),
                                    grouping(_ttl_url) = 0, _ttl_asset_type,
                                    asset_type
                                ) AS out_asset_type,
                                _asset_cache AS cache_status,
                                content_encoding_norm,
                                is_compressed,
                                is_compressible,
                                sum(_missing_ttl) AS missing_ttl,
                                sum(_missing_encoding) AS missing_encoding,
                                toInt64(count()) AS requests,
                                toInt64(sum(_resp_bytes)) AS bytes,
                                multiIf(
                                    grouping(_large_url) = 0, _large_url,
                                    grouping(_ttl_url) = 0, _ttl_url,
                                    ''
                                ) AS url,
                                multiIf(
                                    grouping(_large_url) = 0, toFloat64(sum(_resp_bytes)) / nullIf(toFloat64(count()), 0.0),
                                    grouping(_ttl_url) = 0, avg(_ttl_val),
                                    toFloat64(0)
                                ) AS metric_float,
                                toInt32(if(grouping(_large_url) = 0, _large_status, toInt32(0))) AS status
                            FROM (
                                {_EXT_WITH_CTE},
                                custom_fields['resp_header_content_encoding'] AS _enc_raw,
                                lower(_enc_raw) AS _enc_lower,
                                if(_enc_lower IN ('gzip', 'br', 'deflate', 'zstd'), 1, 0) AS _is_compressed,
                                if(_asset_ext IN {_COMPRESSIBLE_EXTS}, 1, 0) AS _is_compressible,
                                {cf_expr["status_code"]} AS _status_code,
                                (_is_compressible = 1 AND _is_compressed = 0 AND _status_code NOT IN (304, 204)) AS _is_large,
                                ({_asset_miss_sql("_asset_cache")} AND asset_type != 'API/Dynamic') AS _is_low_ttl
                                SELECT
                                    url,
                                    asset_type,
                                    _asset_cache,
                                    multiIf(
                                        position(_enc_lower, 'br') > 0, 'br',
                                        position(_enc_lower, 'gzip') > 0, 'gzip',
                                        position(_enc_lower, 'zstd') > 0, 'zstd',
                                        _enc_raw != '', _enc_raw,
                                        'uncompressed'
                                    ) AS content_encoding_norm,
                                    _is_compressed AS is_compressed,
                                    _is_compressible AS is_compressible,
                                    (bitAnd(capture_v1, {capture_mask("ttl")}) = 0) AS _missing_ttl,
                                    {cf_expr["missing_encoding"]} AS _missing_encoding,
                                    {cf_expr["resp_bytes_i64"]} AS _resp_bytes,
                                    {cf_expr["low_ttl_val"]} AS _ttl_val,
                                    if(_is_large, url, '') AS _large_url,
                                    toInt32(if(_is_large, _status_code, 0)) AS _large_status,
                                    if(_is_low_ttl, url, '') AS _ttl_url,
                                    if(_is_low_ttl, asset_type, '') AS _ttl_asset_type
                                {dims_from}
                            )
                            GROUP BY GROUPING SETS (
                                (asset_type, _asset_cache, content_encoding_norm, is_compressed, is_compressible),
                                (_large_url, _large_status),
                                (_ttl_url, _ttl_asset_type)
                            )
                        )
                        WHERE (kind = 'dim')
                           OR (kind = 'large' AND url != '' AND metric_float >= 10240)
                           OR (kind = 'low_ttl' AND url != '' AND isNotNull(metric_float) AND metric_float < 3600)
                    )
                    WHERE kind = 'dim' OR rn <= 20
                    ORDER BY kind ASC, rn ASC
                """
                combined_rows = service.client.execute(combined_sql, params)
                dim_dicts = [d for d in combined_rows if d.get("kind") == "dim"]
                hotspot_dicts = [d for d in combined_rows if d.get("kind") in ("large", "low_ttl")]
            else:
                # Both extension allowlists exclude empty URLs. Read URLs only after filtering candidate rows.
                large_from = _assets_from_clause(
                    [
                        *base_clauses,
                        "lower(custom_fields['resp_header_content_encoding']) NOT IN ('gzip', 'br', 'deflate', 'zstd')",
                        cf_expr["status_not_304_204"],
                    ],
                    filter_clauses,
                    [f"_asset_ext IN {_COMPRESSIBLE_EXTS}"],
                    is_real_ch=is_real_ch,
                    table=table,
                )
                low_ttl_from = _assets_from_clause(
                    [*base_clauses, ch_outcome_in("_asset_cache", "miss")],
                    filter_clauses,
                    [
                        f"_asset_ext IN {_STATIC_ASSET_EXTS}",
                        "asset_type != 'API/Dynamic'",
                    ],
                    is_real_ch=is_real_ch,
                    table=table,
                )
                dims_sql = f"""
                    /* assets:summary_dims */
                    {_EXT_WITH_CTE}
                    SELECT asset_type,
                           _asset_cache AS cache_status,
                           CASE WHEN lower(custom_fields['resp_header_content_encoding']) LIKE '%br%' THEN 'br'
                                WHEN lower(custom_fields['resp_header_content_encoding']) LIKE '%gzip%' THEN 'gzip'
                                WHEN lower(custom_fields['resp_header_content_encoding']) LIKE '%zstd%' THEN 'zstd'
                                WHEN custom_fields['resp_header_content_encoding'] != '' THEN custom_fields['resp_header_content_encoding']
                                ELSE 'uncompressed' END AS content_encoding_norm,
                           if(lower(custom_fields['resp_header_content_encoding']) IN ('gzip', 'br', 'deflate', 'zstd'), 1, 0) AS is_compressed,
                           if(_asset_ext IN {_COMPRESSIBLE_EXTS}, 1, 0) AS is_compressible,
                           countIf(bitAnd(capture_v1, {capture_mask("ttl")}) = 0) AS missing_ttl,
                           countIf{cf_expr["missing_encoding"]} AS missing_encoding,
                           toInt64(count()) AS requests,
                           toInt64(sum({cf_expr["resp_bytes_i64"]})) AS bytes
                    {dims_from}
                    GROUP BY asset_type, cache_status, content_encoding_norm, is_compressed, is_compressible
                """
                hotspots_sql = f"""
                    /* assets:hotspots */
                    {_EXT_WITH_CTE}
                    SELECT kind, url, requests, metric_float, total_bytes, status, asset_type FROM (
                        SELECT 'large' AS kind, url, toInt64(count()) AS requests,
                               toFloat64(sum({cf_expr["resp_bytes_i64"]})) / nullIf(toFloat64(count()), 0.0) AS metric_float,
                               toInt64(sum({cf_expr["resp_bytes_i64"]})) AS total_bytes,
                               {cf_expr["status_code"]} AS status,
                               any(asset_type) AS asset_type
                        {large_from}
                        GROUP BY url, status HAVING metric_float >= 10240 ORDER BY total_bytes DESC LIMIT 20
                    )
                    UNION ALL
                    SELECT kind, url, requests, metric_float, total_bytes, status, asset_type FROM (
                        SELECT 'low_ttl' AS kind, url, toInt64(count()) AS requests,
                               toFloat64(sum(coalesce({cf_expr["ttl_val"]}, 0.0))) / nullIf(toFloat64(countIf({cf_expr["ttl_val"]} IS NOT NULL)), 0.0) AS metric_float,
                               toInt64(0) AS total_bytes, toInt32(0) AS status, asset_type
                        {low_ttl_from}
                        GROUP BY url, asset_type HAVING countIf({cf_expr["ttl_val"]} IS NOT NULL) > 0 AND metric_float < 3600 ORDER BY requests DESC LIMIT 20
                    )
                """
                with ThreadPoolExecutor(max_workers=2, thread_name_prefix="hs-assets") as pool:
                    fut_dims = pool.submit(
                        contextvars.copy_context().run, lambda: service.client.execute(dims_sql, params)
                    )
                    fut_hotspots = pool.submit(
                        contextvars.copy_context().run, lambda: service.client.execute(hotspots_sql, params)
                    )
                    dim_dicts, hotspot_dicts = fut_dims.result(), fut_hotspots.result()
        dim_tuples = [
            (
                str(d["asset_type"]),
                str(d["cache_status"]),
                str(d["content_encoding_norm"]),
                int(d["is_compressed"] or 0),
                int(d["is_compressible"] or 0),
                int(d["requests"] or 0),
                int(d["bytes"] or 0),
            )
            for d in dim_dicts
        ]
        asset_type_breakdown, cache_performance, compression_performance = compute_summary_from_dims(dim_tuples)
        large_uncompressed_assets: list[dict[str, Any]] = []
        low_ttl_assets: list[dict[str, Any]] = []
        for d in hotspot_dicts:
            if d.get("kind") == "large":
                avg_bytes_val = round(float(d["metric_float"] or 0.0), 1)
                large_uncompressed_assets.append(
                    {
                        "url": str(d["url"]),
                        "asset_type": str(d.get("asset_type") or "API/Dynamic"),
                        "content_encoding": "uncompressed",
                        "requests": int(d["requests"] or 0),
                        "avg_size_bytes": avg_bytes_val,
                        "avg_bytes": avg_bytes_val,
                        "total_bytes": int(d["total_bytes"] or 0),
                        "status": int(d["status"] or 200),
                    }
                )
            elif d.get("kind") == "low_ttl":
                avg_ttl_val = round(float(d["metric_float"] or 0.0), 1)
                low_ttl_assets.append(
                    {
                        "url": str(d["url"]),
                        "asset_type": str(d["asset_type"]),
                        "cache_status": "MISS",
                        "requests": int(d["requests"] or 0),
                        "avg_ttl_seconds": avg_ttl_val,
                        "avg_ttl": avg_ttl_val,
                        "hit_ratio_pct": 0.0,
                    }
                )
        payload = {
            "asset_type_breakdown": asset_type_breakdown,
            "cache_performance": cache_performance,
            "compression_performance": compression_performance,
            "large_uncompressed_assets": large_uncompressed_assets,
            "low_ttl_assets": low_ttl_assets,
            "missing_fields": [
                name
                for name, column in (("ttl", "missing_ttl"), ("resp_header_content_encoding", "missing_encoding"))
                if any(d.get(column) is None or int(d[column]) != 0 for d in dim_dicts)
            ],
        }
        _memo.put(cache_key, payload)
        return payload

    if is_real_ch:
        return AssetsAggregatesResponse.with_telemetry(
            **_with_assets_settings(service.service_id, _memo.coalesce(f"hs_assets_agg:{cache_key}", _compute_assets))
        )
    return AssetsAggregatesResponse.with_telemetry(**_with_assets_settings(service.service_id, _compute_assets()))
