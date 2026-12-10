"""Typed archive, deployment profile, serving-volume contracts, and verified archive publication for the high-scale plane."""

from __future__ import annotations

import hashlib
import itertools
import json
import logging
import math
import os
import re
import threading
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, date, datetime, timedelta
from enum import StrEnum
from functools import cached_property
from pathlib import Path
from typing import Any, Protocol
from uuid import UUID, uuid5

import structlog
from cachetools import LRUCache

from backend.core import json_compat
from backend.core.clickhouse import CLICKHOUSE_HIGH_SCALE_TABLES, get_clickhouse_client
from backend.core.clickhouse import ClickHouseClient as HttpClickHouseClient

logger = structlog.get_logger("backend.high_scale.archive")

from backend.high_scale._common import _parse_iso_utc_cached, recover_request_timestamp
from backend.high_scale._common import finite_float as _finite
from backend.high_scale.archive.manifests import PublicationResult, build_cmcd_projection_key

_SCHEMA_FILES = [
    "publication_schema.sql",
    "request_schema.sql",
    "rum_schema.sql",
    "cmcd_schema.sql",
    "rum_aggregate_schema.sql",
    "cmcd_aggregate_schema.sql",
    "origin_schema.sql",
    "network_schema.sql",
    "security_schema.sql",
    "performance_schema.sql",
    "slo_burn_mv.sql",
]


def prepare_schema_sql(content: str, *, replicated: bool | None = None) -> str:
    """Adapt replicated ClickHouse DDL to standalone engines when not running in HA mode."""
    if replicated is None:
        from backend.high_scale.archive.topology import topology_from_environment

        replicated = topology_from_environment().production_ha
    if replicated:
        return content
    content = re.sub(
        r"ReplicatedReplacingMergeTree\((.*?)\)\s*\('/clickhouse/[^']+',\s*'[^']+'\)",
        r"ReplacingMergeTree(\1)",
        content,
    )
    content = re.sub(r"ReplicatedMergeTree\('/clickhouse/[^']+',\s*'[^']+'\)", "MergeTree()", content)
    content = re.sub(r"ReplicatedSummingMergeTree\('/clickhouse/[^']+',\s*'[^']+'\)", "SummingMergeTree()", content)
    return re.sub(
        r"ReplicatedReplacingMergeTree\(([^)]+)\)\n\s*\('[^']+',\s*'[^']+'\)", r"ReplacingMergeTree(\1)", content
    )


def install_clickhouse_schema(client: HttpClickHouseClient | None = None) -> None:
    """Install the idempotent ClickHouse schema required by high-scale workers."""
    client = client or get_clickhouse_client()
    if not client:
        return
    sql_root = Path(__file__).resolve().parent.parent / "sql"
    for filename in _SCHEMA_FILES:
        path = sql_root / filename
        if not path.exists():
            continue
        content = prepare_schema_sql(path.read_text("utf-8"))
        for raw_stmt in content.split(";"):
            lines = [line for line in raw_stmt.splitlines() if not line.lstrip().startswith("--")]
            stmt = "\n".join(lines).strip()
            if stmt:
                try:
                    client.execute(stmt)
                except Exception as e:
                    fallback_stmt = re.sub(
                        r",\s*(?:map_serialization_version|map_serialization_version_for_zero_level_parts|map_buckets_strategy|max_buckets_in_map|map_buckets_min_avg_size)\s*=\s*[^,;\n]+",
                        "",
                        stmt,
                    )
                    if fallback_stmt != stmt:
                        try:
                            client.execute(fallback_stmt)
                            continue
                        except Exception:
                            pass
                    logging.getLogger(__name__).warning("Failed to install schema %s: %s", filename, e)
    try:
        from backend.core.catalog import get_materialized_cf_specs
        from backend.core.clickhouse.client import _MATERIALIZED_CF_KEYS, _SYSTEM_MATERIALIZED_CF_SPECS

        cf_specs = {**_SYSTEM_MATERIALIZED_CF_SPECS, **get_materialized_cf_specs()}
        existing_cf_rows = (
            client.execute(
                "SELECT name FROM system.columns "
                "WHERE database = currentDatabase() AND table = 'request_facts' AND name LIKE '\\_cf\\_%'"
            )
            or []
        )
        existing_cf_cols = {str(r["name"]) for r in existing_cf_rows if isinstance(r, dict) and r.get("name")}
        if existing_cf_cols:
            for key, col_type in sorted(cf_specs.items()):
                col_name = f"_cf_{key}"
                if col_name not in existing_cf_cols:
                    try:
                        client.execute(
                            f"ALTER TABLE request_facts ADD COLUMN IF NOT EXISTS `{col_name}` {col_type} "
                            f"MATERIALIZED custom_fields['{key}']"
                        )
                    except Exception as exc:
                        logging.getLogger(__name__).warning("Failed to add %s: %s", col_name, exc)

        active_rows = (
            client.execute(
                "SELECT count() AS active_parts "
                "FROM system.parts "
                "WHERE database = currentDatabase() AND table = 'request_facts' AND active = 1"
            )
            or []
        )
        active_parts = (
            int(active_rows[0].get("active_parts") or 0) if active_rows and isinstance(active_rows[0], dict) else 0
        )
        mut_rows = (
            client.execute(
                "SELECT command FROM system.mutations "
                "WHERE database = currentDatabase() AND table = 'request_facts' AND is_done = 0"
            )
            or []
        )
        mutating_cols: set[str] = set()
        for mr in mut_rows:
            if isinstance(mr, dict):
                cmd = str(mr.get("command") or "")
                mutating_cols.update(re.findall(r"\b_cf_[A-Za-z0-9_]+\b", cmd))
        part_rows = (
            client.execute(
                "SELECT column, count() AS with_col "
                "FROM system.parts_columns "
                "WHERE database = currentDatabase() AND table = 'request_facts' "
                "AND active = 1 AND column LIKE '_cf_%' "
                "GROUP BY column"
            )
            or []
        )
        if not active_parts and part_rows and isinstance(part_rows[0], dict) and "active_parts" in part_rows[0]:
            active_parts = int(part_rows[0].get("active_parts") or 0)
        if active_parts > 0:
            if part_rows and any(isinstance(r, dict) and not r.get("column") and "with_col" in r for r in part_rows):
                with_col = int(part_rows[0].get("with_col") or 0)
                pending_muts = int(part_rows[0].get("pending_muts") or 0)
                if with_col < active_parts and pending_muts == 0:
                    try:
                        client.execute(
                            "ALTER TABLE request_facts MATERIALIZE COLUMN _cf_sample_prob SETTINGS mutations_sync=0"
                        )
                    except Exception as exc:
                        logging.getLogger(__name__).warning("Failed to materialize _cf_sample_prob: %s", exc)
            else:
                col_counts = {
                    str(r["column"]): int(r.get("with_col") or 0)
                    for r in part_rows
                    if isinstance(r, dict) and r.get("column")
                }
                for key in sorted(_MATERIALIZED_CF_KEYS):
                    col_name = f"_cf_{key}"
                    if col_counts.get(col_name, 0) < active_parts and col_name not in mutating_cols:
                        try:
                            client.execute(
                                f"ALTER TABLE request_facts MATERIALIZE COLUMN {col_name} SETTINGS mutations_sync=0"
                            )
                        except Exception as exc:
                            logging.getLogger(__name__).warning("Failed to materialize %s: %s", col_name, exc)
    except Exception as exc:
        logging.getLogger(__name__).warning("Failed to inspect request_facts materialized _cf_* parts: %s", exc)


_MAX_CACHED_BATCH_LOCKS = 1024
_PUBLICATION_TABLE = "high_scale_batch_publications"
_PUBLICATION_COLUMNS = (
    "batch_id",
    "service_id",
    "domain",
    "generation",
    "batch_digest",
    "expected_rows",
    "visible_rows",
    "quorum_acked",
    "publication_state",
    "manifest_version",
    "updated_at",
)


_DEFAULT_TABLE_TTL_DAYS = 30
_TABLE_TTL_DAYS: dict[str, int] = {"request_aggregates_1h": 90}
_TTL_BOUNDARY_GRACE = timedelta(minutes=10)


def _count_ttl_expired_rows(
    table: str,
    columns: Sequence[str],
    mapped_rows: Sequence[tuple[Any, ...]],
    *,
    now: datetime | None = None,
) -> int:
    if not mapped_rows:
        return 0
    ts_idx: int | None = None
    for ts_col in ("event_timestamp", "bucket_start"):
        if ts_col in columns:
            ts_idx = columns.index(ts_col)
            break
    if ts_idx is None:
        return 0
    ttl_days = _TABLE_TTL_DAYS.get(table, _DEFAULT_TABLE_TTL_DAYS)
    cutoff = (now or datetime.now(UTC)) - timedelta(days=ttl_days) + _TTL_BOUNDARY_GRACE
    expired = 0
    for row in mapped_rows:
        ts = row[ts_idx]
        if isinstance(ts, datetime):
            ts_utc = ts.replace(tzinfo=UTC) if ts.tzinfo is None else ts.astimezone(UTC)
            if ts_utc <= cutoff:
                expired += 1
    return expired


class BaseClickHouseBatchAdapter:
    """Shared idempotent insert-behind-a-publication-row mechanics."""

    def __init__(self, client: HttpClickHouseClient) -> None:
        self._client = client
        self._batch_locks: LRUCache[str, threading.Lock] = LRUCache(maxsize=_MAX_CACHED_BATCH_LOCKS)
        self._batch_locks_guard = threading.Lock()

    def delete_batch_rows(self, table: str, batch_id: str) -> None:
        self._client.delete_batch_rows(table, batch_id)

    def _batch_lock(self, batch_uuid: str) -> threading.Lock:
        with self._batch_locks_guard:
            lock = self._batch_locks.get(batch_uuid)
            if lock is None:
                lock = threading.Lock()
                self._batch_locks[batch_uuid] = lock
            return lock

    def _publish_table_rows(
        self,
        *,
        table: str,
        columns: list[str],
        mapped_rows: Sequence[tuple[Any, ...]],
        batch: HighScaleBatch,
        batch_uuid: str,
    ) -> InsertReceipt:
        existing = self._existing_publication(batch, batch_uuid)
        if existing is not None:
            self._validate_publication(existing, batch)
            if existing["publication_state"] == "visible":
                vis = int(existing.get("visible_rows", len(batch.rows)))
                return InsertReceipt(batch.batch_id, vis, batch.digest, ttl_expired_rows=max(0, len(batch.rows) - vis))
            version = int(existing["manifest_version"])
        else:
            self._insert_publication(batch, batch_uuid, version=1, state="pending", visible_rows=0)
            version = 1

        expected = len(batch.rows)
        existing_rows = self._count_rows(table, batch, batch_uuid, columns=columns, mapped_rows=mapped_rows)
        if existing_rows not in (0, expected):
            if existing is not None:
                expired_candidates = _count_ttl_expired_rows(table, columns, mapped_rows)
                if expired_candidates > 0 and (expected - expired_candidates) <= existing_rows < expected:
                    ttl_expired = expected - existing_rows
                    logger.warning(
                        "clickhouse.ttl_evicted_rows",
                        table=table,
                        batch_id=batch.batch_id,
                        expected_rows=expected,
                        visible_rows=existing_rows,
                        ttl_expired_rows=ttl_expired,
                    )
                    self._insert_publication(
                        batch, batch_uuid, version=version + 1, state="visible", visible_rows=existing_rows
                    )
                    return InsertReceipt(batch.batch_id, existing_rows, batch.digest, ttl_expired_rows=ttl_expired)
            self._client.delete_batch_rows(table, batch_uuid)
            raise PartialInsert(existing_rows)
        if existing_rows == 0:
            chunk_size = max(1, int(os.getenv("HIGH_SCALE_INSERT_CHUNK_ROWS", "50000")))
            inserted_any = False
            try:
                for chunk in itertools.batched(mapped_rows, chunk_size) if mapped_rows else ((),):
                    self._client.insert_rows(table, columns, list(chunk))
                    inserted_any = True
            except Exception:
                if inserted_any:
                    try:
                        self._client.delete_batch_rows(table, batch_uuid)
                    except Exception:
                        logger.debug("cleanup after chunked insert failure failed", exc_info=True)
                raise
            existing_rows = self._count_rows(table, batch, batch_uuid, columns=columns, mapped_rows=mapped_rows)
        if existing_rows != expected:
            expired_candidates = _count_ttl_expired_rows(table, columns, mapped_rows)
            if expired_candidates > 0 and (expected - expired_candidates) <= existing_rows < expected:
                ttl_expired = expected - existing_rows
                logger.warning(
                    "clickhouse.ttl_evicted_rows",
                    table=table,
                    batch_id=batch.batch_id,
                    expected_rows=expected,
                    visible_rows=existing_rows,
                    ttl_expired_rows=ttl_expired,
                )
                self._insert_publication(
                    batch, batch_uuid, version=version + 1, state="visible", visible_rows=existing_rows
                )
                return InsertReceipt(batch.batch_id, existing_rows, batch.digest, ttl_expired_rows=ttl_expired)
            self._client.delete_batch_rows(table, batch_uuid)
            raise PartialInsert(existing_rows)

        self._insert_publication(batch, batch_uuid, version=version + 1, state="visible", visible_rows=expected)
        return InsertReceipt(batch.batch_id, expected, batch.digest)

    def _existing_publication(self, batch: HighScaleBatch, batch_uuid: str) -> dict[str, Any] | None:
        rows = self._client.execute(
            "SELECT batch_id, service_id, domain, generation, batch_digest, expected_rows, "
            "visible_rows, publication_state, manifest_version FROM high_scale_batch_publications FINAL "
            "WHERE service_id={service_id:String} AND domain={domain:String} "
            "AND generation={generation:String} AND batch_id={batch_id:String}",
            {
                "service_id": batch.service_id,
                "domain": batch.domain,
                "generation": batch.generation,
                "batch_id": batch_uuid,
            },
        )
        if not rows:
            return None
        if len(rows) != 1:
            raise ValueError("ClickHouse publication receipt is ambiguous")
        return rows[0]

    def _count_rows(
        self,
        table: str,
        batch: HighScaleBatch,
        batch_uuid: str,
        *,
        columns: Sequence[str] = (),
        mapped_rows: Sequence[tuple[Any, ...]] = (),
    ) -> int:
        where_sql = "WHERE service_id={service_id:String} AND batch_id={batch_id:UUID}"
        params: dict[str, Any] = {"service_id": batch.service_id, "batch_id": batch_uuid}
        if mapped_rows:
            for ts_col in ("event_timestamp", "bucket_start"):
                if ts_col in columns:
                    idx = columns.index(ts_col)
                    ts_vals = [r[idx] for r in mapped_rows if isinstance(r[idx], datetime)]
                    if ts_vals:
                        if ts_col == "bucket_start":
                            where_sql += (
                                " AND bucket_start >= toDateTime({min_ts:DateTime64(3, 'UTC')})"
                                " AND bucket_start <= toDateTime({max_ts:DateTime64(3, 'UTC')})"
                            )
                        else:
                            where_sql += (
                                f" AND {ts_col} >= {{min_ts:DateTime64(3, 'UTC')}}"
                                f" AND {ts_col} <= {{max_ts:DateTime64(3, 'UTC')}}"
                            )
                        min_ts = min(ts_vals)
                        if table == "request_facts" and ts_col == "event_timestamp":
                            min_ts = min_ts.replace(microsecond=0)
                        params["min_ts"] = min_ts
                        params["max_ts"] = max(ts_vals)
                    break
        rows = self._client.execute(
            f"SELECT count() AS row_count FROM `{table}` {where_sql}",
            params,
        )
        if len(rows) != 1 or not isinstance(rows[0].get("row_count"), int):
            raise ValueError("ClickHouse insert receipt is invalid")
        return rows[0]["row_count"]

    def _insert_publication(
        self, batch: HighScaleBatch, batch_uuid: str, *, version: int, state: str, visible_rows: int
    ) -> None:
        row = (
            batch_uuid,
            batch.service_id,
            batch.domain,
            batch.generation,
            batch.digest,
            len(batch.rows),
            visible_rows,
            1 if state == "visible" else 0,
            state,
            version,
            datetime.now(UTC),
        )
        self._client.insert_rows(_PUBLICATION_TABLE, list(_PUBLICATION_COLUMNS), [row])

    @staticmethod
    def _validate_publication(existing: dict[str, Any], batch: HighScaleBatch) -> None:
        if (
            existing.get("service_id") != batch.service_id
            or existing.get("domain") != batch.domain
            or existing.get("generation") != batch.generation
            or existing.get("batch_digest") != batch.digest
            or existing.get("expected_rows") != len(batch.rows)
        ):
            raise ValueError("ClickHouse publication identity or digest mismatch")
        if existing.get("publication_state") not in {"pending", "visible"}:
            raise ValueError("ClickHouse publication state is invalid")


_TEXT_ALIASES: dict[str, tuple[str, ...]] = {
    "country": ("country", "geo_country_code"),
    "browser": ("browser",),
    "os": ("os",),
    "device": ("device",),
    "city": ("city", "geo_city"),
    "region": ("region", "geo_region"),
    "pop": ("pop", "server_pop"),
    "tls": ("tls", "tls_version"),
}
_TTFB_KEYS = ("ttfb", "time_to_first_byte")


def _text(value: Any) -> str:
    return "" if value is None or isinstance(value, bool) else str(value).strip()


def _first_text(row: Mapping[str, Any], keys: tuple[str, ...]) -> str:
    for key in keys:
        if text := _text(row.get(key)):
            return text
    return ""


def rum_environment(row: Mapping[str, Any]) -> dict[str, Any]:
    """Text environment fields plus ``ttfb`` (None when absent or not finite)."""
    env: dict[str, Any] = {name: _first_text(row, keys) for name, keys in _TEXT_ALIASES.items()}
    env["ttfb"] = next((val for key in _TTFB_KEYS if (val := _finite(row.get(key))) is not None), None)
    env["resource_url"] = _text(row.get("resource_url"))
    env["asn"] = _text(row.get("asn"))
    sample_rate = _finite(row.get("sample_rate"))
    env["sample_rate"] = sample_rate if sample_rate is not None and 0.0 < sample_rate <= 1.0 else 1.0
    return env


def _position(row: Mapping[str, Any], keys: tuple[str, ...]) -> int:
    for key in keys:
        number = _finite(row.get(key))
        if number is not None and number >= 0:
            return int(number)
    return 0


def rum_error_position(row: Mapping[str, Any]) -> tuple[int, int]:
    """``(line, column)`` of a JavaScript error; ``0`` when the beacon did not report one."""
    return _position(row, ("rum_error_line", "error_line")), _position(row, ("rum_error_col", "error_col"))


_BATCH_NAMESPACE = UUID("f3e6bd14-9df9-5f8a-9d92-7a4f1fd36d9a")
_EVENT_NAMESPACE = UUID("8e5d1e37-4e66-5b66-9f4c-73d7c4a3f0d8")
_DOMAIN_TABLES = {
    "request": "request_facts",
    "rum_vitals": "rum_vitals_facts",
    "rum_errors": "rum_error_facts",
    "cmcd": "cmcd_projection_facts",
}
_COMMON_FACT_COLUMNS = (
    "service_id",
    "event_id",
    "event_timestamp",
    "ingest_timestamp",
    "source_object_key",
    "source_object_version",
    "line_ordinal",
    "transform_version",
    "batch_id",
    "publication_state",
)
_RUM_ENV_TAIL_COLUMNS = (
    "browser",
    "os",
    "device",
    "city",
    "region",
    "pop",
    "tls",
    "ttfb",
    "resource_url",
    "asn",
    "sample_rate",
)
_DOMAIN_COLUMNS = {
    "request": (*_COMMON_FACT_COLUMNS, "country", "client_ip", "url", "custom_fields", "cmcd"),
    "rum_vitals": (
        *_COMMON_FACT_COLUMNS,
        "client_id",
        "request_event_id",
        "req_id",
        "edge_sid",
        "trace_id",
        "metric_name",
        "metric_value",
        "metric_rating",
        "pathname",
        "country",
        *_RUM_ENV_TAIL_COLUMNS,
    ),
    "rum_errors": (
        *_COMMON_FACT_COLUMNS,
        "client_id",
        "request_event_id",
        "req_id",
        "edge_sid",
        "trace_id",
        "error_message",
        "error_file",
        "pathname",
        "country",
        "error_line",
        "error_col",
        *_RUM_ENV_TAIL_COLUMNS,
    ),
    "cmcd": (
        "service_id",
        "projection_key",
        "request_event_id",
        "event_timestamp",
        "batch_id",
        "publication_state",
        "cmcd",
        "country",
        "asn",
    ),
}


class PublicationStatus(StrEnum):
    PENDING = "pending"
    VISIBLE = "visible"
    # Postgres bookkeeping only: a failed attempt whose sources were later published under another batch.
    SUPERSEDED = "superseded"
    # Postgres bookkeeping only: an operator retired a pending publication whose data can no longer be published.
    ABANDONED = "abandoned"


class SupersededPublication(RuntimeError):
    def __init__(self, batch_id: str) -> None:
        super().__init__(f"publication {batch_id} was superseded by a replacement batch; refusing to publish it")


class PartialInsert(RuntimeError):
    def __init__(self, rows_inserted: int) -> None:
        super().__init__(f"partial ClickHouse insert: {rows_inserted} rows")
        self.rows_inserted = rows_inserted


@dataclass(frozen=True)
class HighScaleBatch:
    batch_id: str
    service_id: str
    domain: str
    generation: str
    rows: tuple[dict[str, Any], ...]
    source_keys: tuple[str, ...] = ()

    @cached_property
    def digest(self) -> str:
        h = hashlib.sha256()
        for i, row in enumerate(self.rows):
            if i > 0:
                h.update(b"\n")
            try:
                h.update(json_compat.dumps(row, sort_keys=True))
            except (TypeError, ValueError):
                h.update(json.dumps(row, sort_keys=True, separators=(",", ":"), ensure_ascii=False).encode("utf-8"))
        return f"sha256:{h.hexdigest()}"


@dataclass(frozen=True)
class BatchManifest:
    batch_id: str
    service_id: str
    domain: str
    generation: str
    digest: str
    expected_rows: int
    status: PublicationStatus
    visible_rows: int = 0
    source_keys: tuple[str, ...] = ()


@dataclass(frozen=True)
class InsertReceipt:
    batch_id: str
    rows_inserted: int
    digest: str
    ttl_expired_rows: int = 0


class BatchManifestStore(Protocol):
    def get(self, batch_id: str) -> BatchManifest | None: ...
    def put(self, manifest: BatchManifest) -> None: ...


class ClickHouseClient(Protocol):
    """Client contract: retries with one batch_id must not duplicate rows."""

    def insert(self, batch: HighScaleBatch) -> InsertReceipt: ...
    def delete_batch_rows(self, table: str, batch_id: str) -> None: ...


class ClickHouseBatchAdapter(BaseClickHouseBatchAdapter):
    """Adapt high-scale batches to the allowlisted ClickHouse HTTP client."""

    def insert(self, batch: HighScaleBatch) -> InsertReceipt:
        batch_uuid = _batch_uuid(batch)
        with self._batch_lock(batch_uuid):
            return self._insert_locked(batch, batch_uuid)

    def _insert_locked(self, batch: HighScaleBatch, batch_uuid: str) -> InsertReceipt:
        table = _DOMAIN_TABLES.get(batch.domain)
        if table is None or table not in CLICKHOUSE_HIGH_SCALE_TABLES:
            raise ValueError(f"unsupported high-scale domain: {batch.domain}")
        if not batch.rows:
            raise ValueError("high-scale batch must contain at least one row")
        return self._publish_table_rows(
            table=table,
            columns=list(_DOMAIN_COLUMNS[batch.domain]),
            mapped_rows=_rows_for_domain(batch, batch_uuid),
            batch=batch,
            batch_uuid=batch_uuid,
        )


def _batch_uuid(batch: HighScaleBatch) -> str:
    return publication_batch_uuid(batch.service_id, batch.domain, batch.generation, batch.batch_id)


def publication_batch_uuid(service_id: str, domain: str, generation: str, batch_id: str) -> str:
    """The ``batch_id`` a publication's ClickHouse rows and receipt carry."""
    return str(uuid5(_BATCH_NAMESPACE, "\0".join((service_id, domain, generation, batch_id))))


def _event_uuid(value: Any, *, field: str) -> str:
    if not isinstance(value, str) or not value:
        raise ValueError(f"{field} must be a non-empty string")
    return str(uuid5(_EVENT_NAMESPACE, f"{field}:{value}"))


def _required_string(row: Mapping[str, Any], field: str, *, default: str | None = None) -> str:
    value = row.get(field, default)
    if not isinstance(value, str):
        raise ValueError(f"{field} must be a string")
    return value


def _required_nonnegative_int(row: Mapping[str, Any], field: str) -> int:
    value = row.get(field)
    if not isinstance(value, int) or isinstance(value, bool) or value < 0:
        raise ValueError(f"{field} must be a non-negative integer")
    return value


def _timestamp(row: Mapping[str, Any], field: str) -> datetime:
    value = row.get(field)
    if isinstance(value, str):
        s = value.strip()
        if not s:
            raise ValueError(f"{field} must be an ISO timestamp")
        try:
            return _parse_iso_utc_cached(s)
        except ValueError:
            raise ValueError(f"{field} must be an ISO timestamp") from None
    if isinstance(value, datetime):
        parsed = value
    elif isinstance(value, date):
        parsed = datetime.combine(value, datetime.min.time())
    else:
        raise ValueError(f"{field} must be an ISO timestamp")
    return (parsed.replace(tzinfo=UTC) if parsed.tzinfo is None else parsed).astimezone(UTC)


def _rum_environment_values(row: Mapping[str, Any], *, with_error_position: bool = False) -> tuple[Any, ...]:
    env = rum_environment(row)
    position = rum_error_position(row) if with_error_position else ()
    return (env["country"], *position, *(env[col] for col in _RUM_ENV_TAIL_COLUMNS))


def _optional_asn(value: Any) -> int | None:
    return value if isinstance(value, int) and not isinstance(value, bool) and value > 0 else None


def _string_map(row: Mapping[str, Any], field: str) -> dict[str, str]:
    value = row.get(field) or {}
    if not isinstance(value, Mapping):
        raise ValueError(f"{field} must be a mapping")
    result: dict[str, str] = {}
    for key, item in value.items():
        if not isinstance(key, str) or not isinstance(item, str):
            raise ValueError(f"{field} keys and values must be strings")
        result[key] = item
    return result


def _common_values(batch: HighScaleBatch, row: Mapping[str, Any], batch_uuid: str) -> tuple[Any, ...]:
    event_id = row.get("event_id")
    if not isinstance(event_id, str) or not event_id:
        raise ValueError("event_id must be a non-empty string")
    timestamp = _timestamp(row, "timestamp")
    ts_ms = row.get("ts_ms")
    if batch.domain == "request" and isinstance(ts_ms, int) and not isinstance(ts_ms, bool):
        timestamp = recover_request_timestamp(timestamp, ts_ms)
    return (
        batch.service_id,
        _event_uuid(event_id, field="event_id"),
        timestamp,
        _timestamp(row, "ingest_timestamp") if "ingest_timestamp" in row else timestamp,
        _required_string(row, "source_object_key"),
        _required_string(row, "source_object_version"),
        _required_nonnegative_int(row, "line_ordinal"),
        _required_string(row, "transform_version"),
        batch_uuid,
        "visible",
    )


def row_matches_serving_domain(domain: str, row: Mapping[str, Any]) -> bool:
    """Return True if ``row`` carries the shape ``domain``'s fact table needs."""
    if domain in {"rum_vitals", "rum_errors"}:
        kind = row.get("_rum_kind")
        if kind is not None and kind != ("vitals" if domain == "rum_vitals" else "errors"):
            return False
    if domain == "rum_vitals":
        val = row.get("metric_value")
        return isinstance(val, (int, float)) and not isinstance(val, bool) and math.isfinite(val)
    if domain == "rum_errors":
        msg = row.get("error_message")
        return isinstance(msg, str) and bool(msg)
    return True


_CORE_FACT_KEYS = frozenset(
    {
        "event_id",
        "timestamp",
        "ingest_timestamp",
        "source_object_key",
        "source_object_version",
        "line_ordinal",
        "transform_version",
        "country",
        "client_ip",
        "ip",
        "url",
        "custom_fields",
        "cmcd",
        "service_id",
        "domain",
        "raw_json",
        "ngwaf_bot_verification_state",
    }
)


def _extract_custom_fields(row: Mapping[str, Any]) -> dict[str, str]:
    nested = row.get("custom_fields") or {}
    if not isinstance(nested, Mapping):
        raise ValueError("custom_fields must be a mapping")
    base: dict[str, str] = {}
    for key, value in nested.items():
        if not isinstance(key, str):
            raise ValueError("custom_fields keys and values must be scalar strings or numbers")
        if value is None:
            base[key] = ""
        elif isinstance(value, (str, int, float, bool)):
            base[key] = str(value)
        else:
            raise ValueError("custom_fields keys and values must be scalar strings or numbers")
    for k, v in row.items():
        if k not in _CORE_FACT_KEYS and not k.startswith("_"):
            if isinstance(v, (str, int, float, bool)) and v not in (None, ""):
                base[k] = str(v)
    return base


def _rows_for_domain(batch: HighScaleBatch, batch_uuid: str) -> list[tuple[Any, ...]]:
    rows: list[tuple[Any, ...]] = []
    for row in batch.rows:
        if not isinstance(row, Mapping):
            raise ValueError("high-scale batch rows must be mappings")
        if batch.domain == "request":
            rows.append(
                _common_values(batch, row, batch_uuid)
                + (
                    _required_string(row, "country", default=""),
                    _required_string({"client_ip": row.get("client_ip") or row.get("ip")}, "client_ip", default=""),
                    _required_string(row, "url", default=""),
                    _extract_custom_fields(row),
                    _string_map(row, "cmcd"),
                )
            )
        elif batch.domain in {"rum_vitals", "rum_errors"}:
            common = _common_values(batch, row, batch_uuid)
            req_id = row.get("request_event_id")
            req_uuid = None if req_id is None else _event_uuid(req_id, field="event_id")
            receipt_id = "" if row.get("req_id") is None else _required_string(row, "req_id")
            edge_sid = _text(row.get("edge_sid")) or None
            trace_id = _text(row.get("trace_id")) or None
            client_id = _required_string(row, "client_id", default="")
            if batch.domain == "rum_vitals":
                val = row.get("metric_value")
                if not isinstance(val, (int, float)) or isinstance(val, bool) or not math.isfinite(val):
                    raise ValueError("metric_value must be finite")
                tail = (
                    _required_string(row, "metric_name"),
                    float(val),
                    _required_string(row, "metric_rating", default=""),
                    _required_string(row, "pathname", default=""),
                    *_rum_environment_values(row),
                )
            else:
                tail = (
                    _required_string(row, "error_message", default=""),
                    _required_string(row, "error_file", default=""),
                    _required_string(row, "pathname", default=""),
                    *_rum_environment_values(row, with_error_position=True),
                )
            rows.append((*common, client_id, req_uuid, receipt_id, edge_sid, trace_id, *tail))
        elif batch.domain == "cmcd":
            request_event_id = row.get("request_event_id")
            if not isinstance(request_event_id, str) or not request_event_id:
                raise ValueError("request_event_id must be a non-empty string")
            projection_key = row.get("projection_key") or build_cmcd_projection_key(
                {"request_event_id": request_event_id}
            )
            rows.append(
                (
                    batch.service_id,
                    _event_uuid(projection_key, field="projection_key"),
                    _event_uuid(request_event_id, field="event_id"),
                    _timestamp(row, "timestamp"),
                    batch_uuid,
                    "visible",
                    _string_map({"cmcd": row.get("fields", row.get("cmcd"))}, "cmcd"),
                    _required_string(row, "country", default=""),
                    _optional_asn(row.get("asn")),
                )
            )
    return rows


class InMemoryBatchManifestStore:
    def __init__(self) -> None:
        self._manifests: dict[str, BatchManifest] = {}

    def get(self, batch_id: str) -> BatchManifest | None:
        return self._manifests.get(batch_id)

    def put(self, manifest: BatchManifest) -> None:
        self._manifests[manifest.batch_id] = manifest


class PostgresBatchManifestStore:
    """Durable manifest storage backed by the high-scale control plane."""

    def __init__(self, control_plane: Any) -> None:
        self._control_plane = control_plane

    def get(self, batch_id: str) -> BatchManifest | None:
        return self._control_plane.get_batch_manifest(batch_id)

    def put(self, manifest: BatchManifest) -> None:
        self._control_plane.put_batch_manifest(manifest)


class ClickHousePublication:
    def __init__(self, manifests: BatchManifestStore, client: ClickHouseClient) -> None:
        self._manifests, self._client = manifests, client

    def publish(self, batch: HighScaleBatch) -> PublicationResult:
        manifest = self._manifests.get(batch.batch_id)
        if manifest is None:
            manifest = BatchManifest(
                batch.batch_id,
                batch.service_id,
                batch.domain,
                batch.generation,
                batch.digest,
                len(batch.rows),
                PublicationStatus.PENDING,
                source_keys=batch.source_keys,
            )
            self._manifests.put(manifest)
        else:
            self._validate_existing(manifest, batch)
            if manifest.status in (PublicationStatus.SUPERSEDED, PublicationStatus.ABANDONED):
                raise SupersededPublication(batch.batch_id)
            if manifest.status is PublicationStatus.VISIBLE:
                return PublicationResult(batch.batch_id, manifest.status, manifest.visible_rows, True)

        receipt = self._client.insert(batch)
        if receipt.batch_id != batch.batch_id:
            raise ValueError("ClickHouse receipt batch id mismatch")
        if receipt.digest != batch.digest:
            raise ValueError("ClickHouse receipt digest mismatch")
        if receipt.ttl_expired_rows < 0 or (receipt.rows_inserted + receipt.ttl_expired_rows) != len(batch.rows):
            raise PartialInsert(receipt.rows_inserted)

        self._manifests.put(
            BatchManifest(
                manifest.batch_id,
                manifest.service_id,
                manifest.domain,
                manifest.generation,
                manifest.digest,
                manifest.expected_rows,
                PublicationStatus.VISIBLE,
                receipt.rows_inserted,
                source_keys=manifest.source_keys or batch.source_keys,
            )
        )
        return PublicationResult(batch.batch_id, PublicationStatus.VISIBLE, receipt.rows_inserted, False)

    @staticmethod
    def _validate_existing(manifest: BatchManifest, batch: HighScaleBatch) -> None:
        if (
            manifest.service_id != batch.service_id
            or manifest.domain != batch.domain
            or manifest.generation != batch.generation
        ):
            raise ValueError("batch identity does not match existing manifest")
        if manifest.digest != batch.digest:
            raise ValueError("batch digest does not match existing manifest")
