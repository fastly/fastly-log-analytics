"""Fenced source-object controller, aggregate batch adapter, assets, and service registry for high-scale."""

from __future__ import annotations

import contextvars
import logging
import os
from collections import Counter, defaultdict
from collections.abc import Callable, Iterable, Mapping
from concurrent.futures import ThreadPoolExecutor
from dataclasses import dataclass, field
from datetime import UTC, datetime
from typing import TYPE_CHECKING, Any, Protocol

if TYPE_CHECKING:
    from backend.high_scale.query_service import QueryClient

from backend.core.cache_state import ch_outcome_in
from backend.core.catalog import get_hs_dimension_sources, get_hs_field_dimensions, get_virtual_csv_columns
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
from backend.high_scale.capture import capture_mask
from backend.models.analytics import AssetsAggregatesResponse, AssetsRequest
from backend.repositories.utils.response_cache import (
    ResponseMemo,
    client_cache_token,
    serialize_filters_for_key,
    service_digest_key,
)
from backend.utils.bounded_cache import BoundedTTLCache
from backend.utils.bounded_cache import CacheRegistry as _CacheRegistry

logger = logging.getLogger("backend.high_scale.ingest_controller")

_WATERMARK_CACHE_TTL = float(os.getenv("HS_WATERMARK_CACHE_TTL_SECONDS", "10"))
_WATERMARK_CACHE: BoundedTTLCache[tuple[int, str, str, int], ServingWatermark] = BoundedTTLCache(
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


def _watermark(client: ServingClient, service_id: str, domain: str, *, owner_epoch: int) -> ServingWatermark:
    cache_key = (client_cache_token(client), service_id, domain, int(owner_epoch))
    can_cache = not hasattr(client, "responses") and not hasattr(client, "request_coverage_end")
    if can_cache and (cached := _WATERMARK_CACHE.get(cache_key)) is not None:
        return cached
    table = _WATERMARK_TABLES[domain]
    params: dict[str, Any] = {"service_id": service_id}
    fence_sql = visible_publication_fence_sql(domain)
    if hasattr(client, "rewrite_publication_fence"):
        fence_sql = client.rewrite_publication_fence(fence_sql, params)
    event_id_column = "projection_key" if domain == "cmcd" else "event_id"
    is_real_ch = is_real_clickhouse_client(client)
    if is_real_ch and "batch_id NOT IN" in fence_sql:
        rows = client.execute(
            f"WITH bounds AS ("
            f"SELECT min(event_timestamp) AS min_ts, max(event_timestamp) AS max_ts "
            f"FROM {table} WHERE service_id={{service_id:String}}"
            f") "
            f"SELECT "
            f"(SELECT min(event_timestamp) FROM {table} "
            f" WHERE service_id={{service_id:String}} AND event_timestamp <= (SELECT min_ts + INTERVAL 2 MINUTE FROM bounds) AND {fence_sql}) AS coverage_start, "
            f"(SELECT max(event_timestamp) FROM {table} "
            f" WHERE service_id={{service_id:String}} AND event_timestamp >= (SELECT max_ts - INTERVAL 2 MINUTE FROM bounds) AND {fence_sql}) AS coverage_end",
            params,
        )
    else:
        rows = client.execute(
            f"SELECT min(event_timestamp) AS coverage_start, max(event_timestamp) AS coverage_end FROM {table} "
            f"WHERE service_id={{service_id:String}} AND {fence_sql}",
            params,
        )
    row = rows[0] if rows else {}
    coverage_end = _datetime_or_none(row.get("coverage_end"))
    last_visible_event_id: str | None = None
    if coverage_end is not None:
        latest_rows = client.execute(
            f"SELECT toString({event_id_column}) AS last_visible_event_id FROM {table} "
            f"WHERE service_id={{service_id:String}} AND {fence_sql} "
            f"AND event_timestamp={{coverage_end:DateTime64(3)}} ORDER BY {event_id_column} DESC LIMIT 1",
            {**params, "coverage_end": coverage_end},
        )
        last_visible_event_id = _string_or_none((latest_rows[0] if latest_rows else {}).get("last_visible_event_id"))
    wm = ServingWatermark(
        service_id=service_id,
        domain=domain,
        owner_epoch=owner_epoch,
        coverage_start=_datetime_or_none(row.get("coverage_start")),
        coverage_end=coverage_end,
        last_accepted_cursor=None,
        last_archived_event_id=None,
        last_visible_event_id=last_visible_event_id,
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


def compute_dimension_counts(domain: str, rows: tuple[Mapping[str, Any], ...]) -> tuple[dict[str, Any], ...]:
    """Count occurrences of each configured dimension's value, per minute bucket."""
    if domain not in DIMENSIONS_BY_DOMAIN:
        raise ValueError(f"unsupported aggregate write domain: {domain}")
    dimensions = DIMENSIONS_BY_DOMAIN[domain]
    if domain == "request":
        dim_pairs = tuple((dim, _SOURCE_FIELD_OVERRIDES.get(dim, dim)) for dim in dimensions)
        if len(rows) >= 500:
            rows_by_bkt: dict[datetime, list[Mapping[str, Any]]] = defaultdict(list)
            for row in rows:
                bkt = _bucket(row.get("timestamp"))
                if bkt is not None:
                    rows_by_bkt[bkt].append(row)
            out: list[dict[str, Any]] = []
            for bkt, bkt_rows in rows_by_bkt.items():
                bkt_iso = bkt.isoformat()
                for dimension, src_key in dim_pairs:
                    col_counts: Counter[str] = Counter()
                    for r in bkt_rows:
                        for norm_val in normalize_request_dimension_values(dimension, r.get(src_key)):
                            col_counts[norm_val] += 1
                    out.extend(
                        {"dimension": dimension, "value": val, "bucket_start": bkt_iso, "count": cnt}
                        for val, cnt in col_counts.items()
                    )
            return tuple(out)
        counts: Counter[tuple[str, str, datetime]] = Counter()
        for row in rows:
            bkt = _bucket(row.get("timestamp"))
            if bkt is None:
                continue
            for dimension, src_key in dim_pairs:
                for norm_val in normalize_request_dimension_values(dimension, row.get(src_key)):
                    counts[(dimension, norm_val, bkt)] += 1
        return tuple(
            {"dimension": dimension, "value": value, "bucket_start": bkt.isoformat(), "count": count}
            for (dimension, value, bkt), count in counts.items()
        )
    if len(rows) >= 500:
        rows_by_bkt = defaultdict(list)
        for row in rows:
            bkt = _bucket(row.get("timestamp"))
            if bkt is not None:
                rows_by_bkt[bkt].append(row)
        dim_pairs = tuple((dim, _SOURCE_FIELD_OVERRIDES.get(dim, dim)) for dim in dimensions)
        out = []
        for bkt, bkt_rows in rows_by_bkt.items():
            bkt_iso = bkt.isoformat()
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
        return tuple(out)
    counts = Counter()
    for row in rows:
        bkt = _bucket(row.get("timestamp"))
        if bkt is None:
            continue
        for dimension in dimensions:
            v = row.get(_SOURCE_FIELD_OVERRIDES.get(dimension, dimension))
            if v is not None:
                s = v if type(v) is str else str(v)
                if s != "":
                    counts[(dimension, s, bkt)] += 1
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
        ),
    ),
    "performance_scatter": (
        "performance_scatter_samples",
        ("sample_key", "origin_ms", "edge_ms", "cache", "semantic_version"),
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
        ),
    ),
}


def _bucket_start(value: Any) -> datetime:
    """Batch rows carry bucket_start as an ISO string (HighScaleBatch.digest requires JSON-serializable row values)."""
    return value if isinstance(value, datetime) else datetime.fromisoformat(str(value))


class AggregateBatchAdapter(BaseClickHouseBatchAdapter):
    def insert(self, batch: HighScaleBatch) -> InsertReceipt:
        if batch.domain not in _AGGREGATE_TABLES and batch.domain not in _ORIGIN_COLUMNS:
            raise ValueError(f"unsupported aggregate domain: {batch.domain}")
        if not batch.rows:
            raise ValueError("aggregate batch must contain at least one row")
        batch_uuid = _batch_uuid(batch)
        with self._batch_lock(batch_uuid):
            return self._insert_locked(batch, batch_uuid)

    def _insert_locked(self, batch: HighScaleBatch, batch_uuid: str) -> InsertReceipt:
        if batch.domain in _ORIGIN_COLUMNS:
            table, metric_columns = _ORIGIN_COLUMNS[batch.domain]
            columns = ["service_id", "bucket_start", *metric_columns, "batch_id", "publication_state"]
            defaults: dict[str, Any] = (
                {"first_byte_count": 0, "last_byte_count": 0, "semantic_version": 1}
                if batch.domain == "performance_summary"
                else {"latency_min_us": None, "latency_max_us": None, "semantic_version": 1}
                if batch.domain == "performance_dimensions"
                else {"capture_v1": 0, "semantic_version": 1}
                if batch.domain in ("origin_summary", "origin_dimensions")
                else {}
            )
            mapped_rows = [
                (
                    batch.service_id,
                    _bucket_start(row["bucket_start"]),
                    *(row[col] if col not in defaults else row.get(col, defaults[col]) for col in metric_columns),
                    batch_uuid,
                    "visible",
                )
                for row in batch.rows
            ]
        else:
            table, metric_col = _AGGREGATE_TABLES[batch.domain]
            columns = ["service_id", "bucket_start", "dimension", "value", metric_col, "batch_id", "publication_state"]
            mapped_rows = [
                (
                    batch.service_id,
                    _bucket_start(row["bucket_start"]),
                    str(row["dimension"]),
                    str(row["value"]),
                    int(row["count"]),
                    batch_uuid,
                    "visible",
                )
                for row in batch.rows
            ]
        return self._publish_table_rows(
            table=table, columns=columns, mapped_rows=mapped_rows, batch=batch, batch_uuid=batch_uuid
        )


_memo = ResponseMemo(ttl=30.0, maxsize=128)
_response_cache = _memo.cache
_CacheRegistry.register("high_scale.assets._response_cache", _response_cache)
_ASSET_TYPE_CASE = """CASE
    WHEN path_lower LIKE '%.png' OR path_lower LIKE '%.jpg' OR path_lower LIKE '%.jpeg' OR path_lower LIKE '%.gif' OR path_lower LIKE '%.svg' OR path_lower LIKE '%.webp' OR path_lower LIKE '%.ico' THEN 'Images'
    WHEN path_lower LIKE '%.pdf' OR path_lower LIKE '%.doc' OR path_lower LIKE '%.docx' OR path_lower LIKE '%.xls' OR path_lower LIKE '%.xlsx' OR path_lower LIKE '%.ppt' OR path_lower LIKE '%.pptx' OR path_lower LIKE '%.txt' OR path_lower LIKE '%.csv' OR path_lower LIKE '%.zip' OR path_lower LIKE '%.tar' OR path_lower LIKE '%.gz' OR path_lower LIKE '%.tgz' OR path_lower LIKE '%.rar' OR path_lower LIKE '%.7z' THEN 'Documents'
    WHEN path_lower LIKE '%.js' OR path_lower LIKE '%.mjs' OR path_lower LIKE '%.css' THEN 'JavaScript/CSS'
    WHEN path_lower LIKE '%.woff' OR path_lower LIKE '%.woff2' OR path_lower LIKE '%.ttf' OR path_lower LIKE '%.otf' OR path_lower LIKE '%.eot' THEN 'Fonts'
    WHEN path_lower LIKE '%.m3u8' OR path_lower LIKE '%.ts' OR path_lower LIKE '%.mp4' OR path_lower LIKE '%.m4s' OR path_lower LIKE '%.webm' THEN 'Video'
    ELSE 'API/Dynamic'
END"""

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


def assets_aggregates(
    service: HighScaleService, req: AssetsRequest, start_time: str | None, end_time: str | None
) -> AssetsAggregatesResponse:
    start_dt, end_dt = parse_time_window(start_time, end_time)
    from backend.high_scale._common import normalize_cache_bound

    is_real_ch = is_real_clickhouse_client(service.client)
    cache_key = service_digest_key(
        service.service_id,
        {
            "svc": service.service_id,
            "s": normalize_cache_bound(start_dt) if is_real_ch else start_dt.isoformat(),
            "e": normalize_cache_bound(end_dt) if is_real_ch else end_dt.isoformat(),
            "f": serialize_filters_for_key(req.filters),
        },
    )
    cached = _memo.get_with_telemetry(cache_key)
    if cached is not None:
        return AssetsAggregatesResponse.with_telemetry(**_with_assets_settings(service.service_id, cached))

    def _compute_assets() -> dict[str, Any]:
        if (cached_inner := _memo.get_with_telemetry(cache_key)) is not None:
            return cached_inner
        filter_clauses, filter_params = request_filter_clauses(req.filters, service_id=service.service_id)
        base_clauses = [
            *visible_fact_clauses("request"),
            "event_timestamp >= {start_time:DateTime64(3)}",
            "event_timestamp < {end_time:DateTime64(3)}",
            "url != ''",
        ]
        if is_real_ch:
            where_extra = f" WHERE {' AND '.join(filter_clauses)}" if filter_clauses else ""
            raw_from = f"FROM request_facts PREWHERE {' AND '.join(base_clauses)}{where_extra}"
        else:
            where = " AND ".join([*base_clauses, *filter_clauses])
            raw_from = f"FROM request_facts WHERE {where}"
        params: dict[str, Any] = {
            "service_id": service.service_id,
            "start_time": start_dt,
            "end_time": end_dt,
            **filter_params,
        }
        enriched_cte = f"""
            WITH grouped_raw AS (
                SELECT url,
                       if(trimBoth(custom_fields['cache']) != '', upper(trimBoth(custom_fields['cache'])), 'UNKNOWN') AS cache,
                       custom_fields['resp_header_content_encoding'] AS content_encoding,
                       if(custom_fields['status'] != '', toInt32OrZero(custom_fields['status']), 200) AS status,
                       count() AS req_cnt, sum(toInt64OrZero(custom_fields['resp_bytes'])) AS sum_bytes,
                       countIf(bitAnd(capture_v1, {capture_mask("ttl")}) = 0) AS ttl_gaps,
                       countIf(custom_fields['_fla_encoding_captured_v1'] != '1') AS encoding_gaps,
                       sum(coalesce(toFloat64OrNull(custom_fields['ttl']), 0.0)) AS sum_ttl,
                       countIf(toFloat64OrNull(custom_fields['ttl']) IS NOT NULL) AS cnt_ttl
                {raw_from} GROUP BY url, cache, content_encoding, status
            ),
            grouped_base AS (
                SELECT url, cache, content_encoding, status, req_cnt, sum_bytes, sum_ttl, cnt_ttl,
                       ttl_gaps, encoding_gaps,
                       lower(url) AS url_lower,
                       lower(splitByChar('#', splitByChar('?', url)[1])[1]) AS path_lower,
                       lower(content_encoding) AS enc_lower
                FROM grouped_raw
            ),
            assets_enriched AS (
                SELECT url, path_lower, cache, content_encoding, status, req_cnt, sum_bytes, sum_ttl, cnt_ttl,
                       ttl_gaps, encoding_gaps,
                       {_ASSET_TYPE_CASE} AS asset_type,
                       if(enc_lower IN ('gzip', 'br', 'deflate', 'zstd'), 1, 0) AS is_compressed,
                       if(path_lower LIKE '%.js' OR path_lower LIKE '%.mjs' OR path_lower LIKE '%.css'
                          OR path_lower LIKE '%.svg' OR path_lower LIKE '%.html' OR path_lower LIKE '%.json', 1, 0) AS is_compressible
                FROM grouped_base
            )"""
        dims_sql = f"""
            /* assets:summary_dims */
            {enriched_cte}
            SELECT asset_type, cache AS cache_status,
                   CASE WHEN lower(content_encoding) LIKE '%br%' THEN 'br'
                        WHEN lower(content_encoding) LIKE '%gzip%' THEN 'gzip'
                        WHEN lower(content_encoding) LIKE '%zstd%' THEN 'zstd'
                        WHEN content_encoding != '' THEN content_encoding
                        ELSE 'uncompressed' END AS content_encoding_norm,
                   is_compressed, is_compressible,
                   sum(ttl_gaps) AS missing_ttl, sum(encoding_gaps) AS missing_encoding,
                   toInt64(sum(req_cnt)) AS requests, toInt64(sum(sum_bytes)) AS bytes
            FROM assets_enriched
            GROUP BY asset_type, cache_status, content_encoding_norm, is_compressed, is_compressible
        """
        hotspots_sql = f"""
            /* assets:hotspots */
            {enriched_cte}
            SELECT kind, url, requests, metric_float, total_bytes, status, asset_type FROM (
                SELECT 'large' AS kind, url, toInt64(sum(req_cnt)) AS requests,
                       toFloat64(sum(sum_bytes)) / nullIf(toFloat64(sum(req_cnt)), 0.0) AS metric_float,
                       toInt64(sum(sum_bytes)) AS total_bytes, toInt32(status) AS status,
                       any(asset_type) AS asset_type
                FROM assets_enriched
                WHERE is_compressed = 0 AND is_compressible = 1 AND status NOT IN (304, 204)
                  AND (path_lower LIKE '%.js'
                       OR path_lower LIKE '%.mjs'
                       OR path_lower LIKE '%.css'
                       OR path_lower LIKE '%.svg'
                       OR path_lower LIKE '%.html'
                       OR path_lower LIKE '%.json')
                GROUP BY url, status HAVING metric_float >= 10240 ORDER BY total_bytes DESC LIMIT 20
            )
            UNION ALL
            SELECT kind, url, requests, metric_float, total_bytes, status, asset_type FROM (
                SELECT 'low_ttl' AS kind, url, toInt64(sum(req_cnt)) AS requests,
                       toFloat64(sum(sum_ttl)) / nullIf(toFloat64(sum(cnt_ttl)), 0.0) AS metric_float,
                       toInt64(0) AS total_bytes, toInt32(0) AS status, asset_type
                FROM assets_enriched
                WHERE {ch_outcome_in("cache", "miss")} AND asset_type != 'API/Dynamic'
                GROUP BY url, asset_type HAVING sum(cnt_ttl) > 0 AND metric_float < 3600 ORDER BY requests DESC LIMIT 20
            )
        """
        with ThreadPoolExecutor(max_workers=2, thread_name_prefix="hs-assets") as pool:
            fut_dims = pool.submit(contextvars.copy_context().run, lambda: service.client.execute(dims_sql, params))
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
