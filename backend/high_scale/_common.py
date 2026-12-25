"""Shared high-scale helpers, constants, filter builders, and types."""

from __future__ import annotations

import base64
import bisect
import hashlib
import hmac
import json
import math
import os
import re
from collections import Counter
from collections.abc import Iterable, Iterator, Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from decimal import ROUND_CEILING, ROUND_FLOOR, Decimal
from functools import lru_cache
from typing import TYPE_CHECKING, Any, Literal, Protocol, overload
from urllib.parse import unquote

import pyarrow as pa
import pyarrow.parquet as pq

from backend.core.catalog import (
    get_boolean_field_ids,
    get_catalog_duckdb_types,
    get_hs_field_dimensions,
    get_int_card_field_ids,
    get_lf_config,
    get_rounded_int_field_ids,
    get_vcl_enum_decode_map,
    get_virtual_csv_columns,
    get_virtual_field_ids,
)
from backend.core.clickhouse.constants import REQUEST_FACTS_V2_TABLE, request_facts_read_table
from backend.core.sql_validator import SAFE_IDENT_RE
from backend.repositories.utils.filters import filter_spec_attr, iter_filter_specs, normalize_filter_key
from backend.utils.date_utils import ensure_utc, safe_iso

if TYPE_CHECKING:
    from backend.high_scale.archive import ArchiveManifest

GAMMA: float = 1.02
RELATIVE_ERROR: float = (GAMMA - 1.0) / (GAMMA + 1.0)
_LOG_GAMMA: float = math.log(GAMMA)
HIST_BUCKETS: int = 672
_LN_600K: float = math.log(600_000.0)
HIST_BOUNDS: tuple[int, ...] = tuple(
    60_000_000 if i == HIST_BUCKETS else math.floor(100.0 * (600_000.0 ** (i / HIST_BUCKETS)) + 0.5)
    for i in range(HIST_BUCKETS + 1)
)
HIST_MIDS: tuple[float, ...] = tuple(math.sqrt(HIST_BOUNDS[i] * HIST_BOUNDS[i + 1]) for i in range(HIST_BUCKETS))
HIST_BOUNDS_SQL: str = ", ".join(str(b) for b in HIST_BOUNDS)
REQUEST_TIMESTAMP_SQL = (
    "fromUnixTimestamp64Milli("
    "if(toUnixTimestamp64Milli(event_timestamp) % 1000 = 0 "
    "AND toInt64OrNull(custom_fields['ts_ms']) >= toUnixTimestamp64Milli(event_timestamp) "
    "AND toInt64OrNull(custom_fields['ts_ms']) < toUnixTimestamp64Milli(event_timestamp) + 1000, "
    "ifNull(toInt64OrNull(custom_fields['ts_ms']), toUnixTimestamp64Milli(event_timestamp)), "
    "toUnixTimestamp64Milli(event_timestamp)), 'UTC')"
)


def request_timestamp_sql(table: str | None = None) -> str:
    """Return the event timestamp SQL expression for ``table`` (defaulting to the active request read table)."""
    target = request_facts_read_table() if table is None else table
    return "event_timestamp" if target == REQUEST_FACTS_V2_TABLE else REQUEST_TIMESTAMP_SQL


def recover_request_timestamp(timestamp: datetime, ts_ms: int | str | None) -> datetime:
    if timestamp.microsecond or isinstance(ts_ms, bool):
        return timestamp
    if isinstance(ts_ms, str):
        if len(ts_ms) > 20 or not re.fullmatch(r"[+-]?[0-9]+", ts_ms):
            return timestamp
        ts_ms = int(ts_ms)
    if not isinstance(ts_ms, int) or not -(2**63) <= ts_ms < 2**63:
        return timestamp
    epoch = datetime(1970, 1, 1, tzinfo=UTC)
    delta = ensure_utc(timestamp) - epoch
    whole_second_ms = (delta.days * 86400 + delta.seconds) * 1000
    if whole_second_ms <= ts_ms < whole_second_ms + 1000:
        return timestamp + timedelta(milliseconds=ts_ms - whole_second_ms)
    return timestamp


def _centroid(value: float) -> float:
    """Map an observation onto the Cloud-compatible 672-bucket log histogram geometric midpoint."""
    if value == 0.0:
        return 0.0
    mag = abs(value)
    if 100.0 <= mag < 60_000_000.0:
        slot = min(bisect.bisect_right(HIST_BOUNDS, mag) - 1, HIST_BUCKETS - 1)
        mid = HIST_MIDS[slot]
    else:
        raw_slot = math.floor((math.log(mag / 100.0) / _LN_600K) * HIST_BUCKETS)
        slot = min(-1, raw_slot) if mag < 100.0 else max(HIST_BUCKETS, raw_slot)
        mid = 100.0 * (600_000.0 ** ((slot + 0.5) / HIST_BUCKETS))
    return math.copysign(mid, value)


def sketch(values: list[float]) -> tuple[list[float], list[int]]:
    """Return ``(centroids, counts)`` sorted by centroid; every observation is counted once."""
    histogram = Counter(_centroid(value) for value in values)
    centroids = sorted(histogram)
    return centroids, [histogram[centroid] for centroid in centroids]


@lru_cache(maxsize=8192)
def _parse_iso_cached(stripped: str) -> datetime:
    return datetime.fromisoformat(stripped.replace("Z", "+00:00"))


@lru_cache(maxsize=8192)
def _parse_iso_utc_cached(stripped: str) -> datetime:
    dt = _parse_iso_cached(stripped)
    return dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt.astimezone(UTC)


@lru_cache(maxsize=8192)
def _bucket_str_cached(value: str) -> datetime | None:
    try:
        timestamp = datetime.fromisoformat(value.replace("Z", "+00:00")).astimezone(UTC)
    except ValueError:
        return None
    return timestamp.replace(second=0, microsecond=0)


@overload
def range_value(value: str | datetime) -> datetime: ...
@overload
def range_value(value: None) -> None: ...
def range_value(value: str | datetime | None) -> datetime | None:
    """Parse an ISO-8601 bound as-is: ``Z`` becomes ``+00:00``; naive input stays naive."""
    if value is None:
        return None
    if isinstance(value, datetime):
        return value
    stripped = value.strip() if isinstance(value, str) else str(value).strip()
    if not stripped:
        return None
    return _parse_iso_cached(stripped)


def normalize_cache_bound(value: str | datetime | None) -> str | None:
    """Return a canonical ISO-8601 cache-key bound without raising on empty or malformed input."""
    if value is None:
        return None
    if isinstance(value, datetime):
        return value.isoformat()
    stripped = str(value).strip()
    if not stripped:
        return None
    try:
        parsed = range_value(stripped)
        return parsed.isoformat() if parsed is not None else None
    except (ValueError, TypeError):
        return stripped


def decode_pct(value: Any) -> str:
    """Percent-decode string values only when ``%`` is present."""
    text_val = str(value or "")
    return unquote(text_val) if "%" in text_val else text_val


def is_real_clickhouse_client(client: Any) -> bool:
    """Return True when ``client`` carries a non-MockTransport HTTP transport."""
    return hasattr(client, "_http") and "MockTransport" not in type(client._http._transport).__name__


def is_live_clickhouse_client(client: Any) -> bool:
    """Return True when real-ClickHouse optimized SQL paths should run outside pytest."""
    return is_real_clickhouse_client(client) and not os.getenv("PYTEST_CURRENT_TEST")


def pk_range_or_expr(windows: Sequence[tuple[int, int]], *, column: str = "event_timestamp") -> str:
    """Render a parenthesized ClickHouse OR disjunction of ``[lo, hi)`` UTC timestamp predicates."""
    clauses = [
        f"({column} >= toDateTime({w_start}, 'UTC') AND {column} < toDateTime({w_end}, 'UTC'))"
        for w_start, w_end in windows
    ]
    return f"({' OR '.join(clauses)})"


def bucket(value: object) -> datetime | None:
    """Floor a datetime or ISO string to its UTC minute; ``None`` when unparseable."""
    if isinstance(value, str):
        return _bucket_str_cached(value)
    if isinstance(value, datetime):
        return value.astimezone(UTC).replace(second=0, microsecond=0)
    return None


_bucket = bucket


def text(value: object) -> str:
    return value.strip() if isinstance(value, str) else ""


def finite_float(value: object) -> float | None:
    if type(value) is float:
        return value if math.isfinite(value) else None
    if isinstance(value, bool) or value in (None, ""):
        return None
    try:
        parsed = float(value) if type(value) is int else float(str(value))
    except (OverflowError, TypeError, ValueError):
        return None
    return parsed if math.isfinite(parsed) else None


def clickhouse_string_literal(value: str) -> str:
    return "'" + value.replace("\\", "\\\\").replace("'", "\\'") + "'"


def _flt(value: Any, *, precision: int | None = None) -> float:
    if value is None or value == "":
        return 0.0
    parsed = float(value)
    if not math.isfinite(parsed):
        return 0.0
    return round(parsed, precision) if precision is not None else parsed


def optional_int(value: object) -> int | None:
    parsed = finite_float(value)
    return int(parsed) if parsed is not None and parsed.is_integer() else None


def percentiles(values: list[float], qs: tuple[float, ...]) -> list[float | None]:
    """Linear-interpolated percentiles (each ``q`` in [0, 1]) from a single sort of ``values``."""
    if not values:
        return [None] * len(qs)
    ordered = sorted(values)
    out: list[float | None] = []
    for q in qs:
        pos = (len(ordered) - 1) * q
        lo, hi = math.floor(pos), math.ceil(pos)
        if lo == hi:
            out.append(ordered[lo])
        else:
            out.append(ordered[lo] + (ordered[hi] - ordered[lo]) * (pos - lo))
    return out


MAX_PAGE_SIZE = 500


@dataclass(frozen=True)
class KeysetCursor:
    timestamp: datetime
    event_id: str
    service_id: str
    domain: str

    def encode(self, secret: bytes) -> str:
        if not secret:
            raise ValueError("cursor signing secret is required")
        raw = {
            "timestamp": self.timestamp.astimezone(UTC).isoformat(),
            "event_id": self.event_id,
            "service_id": self.service_id,
            "domain": self.domain,
        }
        payload = json.dumps(raw, sort_keys=True, separators=(",", ":")).encode()
        signature = hmac.new(secret, payload, hashlib.sha256).digest()
        return f"{_b64(payload)}.{_b64(signature)}"

    @classmethod
    def decode(cls, token: str, secret: bytes) -> KeysetCursor:
        if not secret:
            raise ValueError("cursor signing secret is required")
        try:
            payload_token, signature_token = token.split(".", 1)
            payload, signature = _unb64(payload_token), _unb64(signature_token)
            if not hmac.compare_digest(signature, hmac.new(secret, payload, hashlib.sha256).digest()):
                raise ValueError("cursor signature mismatch")
            raw = json.loads(payload)
            timestamp = datetime.fromisoformat(raw["timestamp"]).astimezone(UTC)
            if not all(isinstance(raw[k], str) and raw[k] for k in ("event_id", "service_id", "domain")):
                raise ValueError("cursor fields are invalid")
            return cls(timestamp, raw["event_id"], raw["service_id"], raw["domain"])
        except (ValueError, KeyError, TypeError, UnicodeError, json.JSONDecodeError) as exc:
            raise ValueError("invalid cursor") from exc


def _b64(value: bytes) -> str:
    return base64.urlsafe_b64encode(value).decode("ascii").rstrip("=")


def _unb64(value: str) -> bytes:
    return base64.urlsafe_b64decode(value + "=" * (-len(value) % 4))


class ArchiveManifestCatalog(Protocol):
    def manifests_covering(
        self, service_id: str, domain: str, start: datetime, end: datetime
    ) -> tuple[ArchiveManifest, ...]: ...


MAX_PARQUET_ARTIFACT_ROWS = 500_000
MAX_PARQUET_ARTIFACT_BYTES = 256 * 1024 * 1024
_S3_READ_CHUNK_BYTES = 256 * 1024


def read_bounded_s3_body(
    body: Any,
    max_bytes: int,
    *,
    content_length: Any = None,
    label: str = "S3 object",
) -> bytes:
    """Read an S3 response body in bounded chunks, always closing the stream."""
    if max_bytes <= 0:
        raise ValueError("max_bytes must be positive")
    try:
        if isinstance(content_length, int) and not isinstance(content_length, bool) and content_length > max_bytes:
            raise ValueError(f"{label} size {content_length} exceeds maximum allowed {max_bytes} bytes")
        chunks: list[bytes] = []
        total = 0
        while True:
            try:
                chunk = body.read(_S3_READ_CHUNK_BYTES)
            except TypeError:
                if total != 0:
                    raise
                data = body.read()
                if len(data) > max_bytes:
                    raise ValueError(f"{label} size {len(data)} exceeds maximum allowed {max_bytes} bytes")
                return data
            if not chunk:
                break
            total += len(chunk)
            if total > max_bytes:
                raise ValueError(f"{label} exceeds maximum allowed {max_bytes} bytes")
            chunks.append(chunk)
        return b"".join(chunks)
    finally:
        close = getattr(body, "close", None)
        if callable(close):
            close()


def iter_bounded_parquet_rows(
    payload: bytes,
    *,
    max_rows: int = MAX_PARQUET_ARTIFACT_ROWS,
    max_bytes: int = MAX_PARQUET_ARTIFACT_BYTES,
    batch_size: int = 8192,
) -> Iterator[dict[str, Any]]:
    """Validate Parquet metadata bounds and stream rows via ``iter_batches``."""
    pf = pq.ParquetFile(pa.BufferReader(payload))
    meta = pf.metadata
    if meta.num_rows > max_rows:
        raise ValueError(f"Parquet artifact row count {meta.num_rows} exceeds maximum {max_rows}")
    total_byte_size = sum(meta.row_group(i).total_byte_size for i in range(meta.num_row_groups))
    if total_byte_size > max_bytes:
        raise ValueError(f"Parquet artifact uncompressed size {total_byte_size} exceeds maximum {max_bytes}")
    rows_seen = 0
    bytes_seen = 0
    for batch in pf.iter_batches(batch_size=batch_size):
        rows_seen += batch.num_rows
        if rows_seen > max_rows:
            raise ValueError(f"Parquet artifact decoded row count {rows_seen} exceeds maximum {max_rows}")
        bytes_seen += batch.nbytes
        if bytes_seen > max_bytes:
            raise ValueError(f"Parquet artifact decoded size {bytes_seen} exceeds maximum {max_bytes}")
        yield from batch.to_pylist()


def _row_timestamp(row: Mapping[str, Any]) -> datetime | None:
    value = row.get("timestamp")
    if isinstance(value, str):
        stripped = value.strip()
        return _parse_iso_utc_cached(stripped) if stripped else None
    if isinstance(value, datetime):
        return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)
    return None


_DOMAIN_IDENT_RE = re.compile(r"^[a-z0-9_]+$")
_VISIBLE_BATCH_PUBLICATION_FENCE_SQL = (
    "batch_id IN ("
    "SELECT batch_id FROM high_scale_batch_publications "
    "WHERE service_id={service_id:String} "
    "GROUP BY domain, generation, batch_id HAVING argMax(publication_state, manifest_version) = 'visible')"
)
VISIBLE_PUBLICATION_FENCE_SQL = f"publication_state='visible' AND {_VISIBLE_BATCH_PUBLICATION_FENCE_SQL}"


def _uses_batch_only_publication_fence(domain: str | None, table: str | None) -> bool:
    if table is not None:
        return table == REQUEST_FACTS_V2_TABLE
    return domain == "request" and request_facts_read_table() == REQUEST_FACTS_V2_TABLE


def visible_publication_fence_sql(
    domain: str | None = None, *, client: Any = None, service_id: str | None = None, table: str | None = None
) -> str:
    """Return the publication-fence SQL predicate, optionally scoped to ``domain``."""
    batch_only = _uses_batch_only_publication_fence(domain, table)
    if domain is None:
        return _VISIBLE_BATCH_PUBLICATION_FENCE_SQL if batch_only else VISIBLE_PUBLICATION_FENCE_SQL
    batch_fence = visible_rollup_publication_fence_sql(domain)
    return batch_fence if batch_only else f"publication_state='visible' AND {batch_fence}"


def visible_rollup_publication_fence_sql(domain: str) -> str:
    """Fence rollup rows by publication receipt."""
    if not _DOMAIN_IDENT_RE.fullmatch(domain):
        raise ValueError(f"Invalid publication domain identifier: {domain!r}")
    return (
        "batch_id IN (SELECT batch_id FROM high_scale_batch_publications "
        f"WHERE service_id={{service_id:String}} AND domain='{domain}' "
        "GROUP BY generation, batch_id HAVING argMax(publication_state, manifest_version) = 'visible')"
    )


def visible_literal_publication_fence_sql(service_id: str, domain: str) -> str:
    """Return a publication fence with literal ``service_id`` and ``domain`` for settings filters."""
    if not _DOMAIN_IDENT_RE.fullmatch(domain):
        raise ValueError(f"Invalid publication domain identifier: {domain!r}")
    return (
        "batch_id IN (SELECT batch_id FROM high_scale_batch_publications "
        f"WHERE service_id = {clickhouse_string_literal(service_id)} AND domain = '{domain}' "
        "GROUP BY generation, batch_id HAVING argMax(publication_state, manifest_version) = 'visible')"
    )


def unpublished_batch_fence_sql(domain_param: str) -> str:
    """Return a ``batch_id`` predicate matching batches whose latest receipt is not visible."""
    if not SAFE_IDENT_RE.fullmatch(domain_param):
        raise ValueError(f"Invalid publication domain parameter: {domain_param!r}")
    return (
        "batch_id IN (SELECT toUUID(batch_id) FROM high_scale_batch_publications "
        f"WHERE service_id={{service_id:String}} AND domain={{{domain_param}:String}} "
        "GROUP BY generation, batch_id HAVING argMax(publication_state, manifest_version) != 'visible')"
    )


def visible_fact_clauses(
    domain: str, *, client: Any = None, service_id: str | None = None, table: str | None = None
) -> list[str]:
    """Predicates (with a ``{service_id:String}`` parameter) limiting a fact table to visible batches of ``domain``."""
    batch_fence = visible_rollup_publication_fence_sql(domain)
    if _uses_batch_only_publication_fence(domain, table):
        return ["service_id={service_id:String}", batch_fence]
    return ["service_id={service_id:String}", "publication_state='visible'", batch_fence]


def event_time_order(direction: Literal["ASC", "DESC"]) -> str:
    """ORDER BY terms for fact rows by time, spelled like the tables' sort key so a LIMIT stops at the first rows.

    Ordering by ``event_timestamp`` alone reads the time of every row the service has, and one more term after these
    reads most of them.
    """
    return f"toStartOfHour(event_timestamp) {direction}, event_timestamp {direction}"


def parse_time_window(
    start_time: str | None,
    end_time: str | None,
    default: timedelta = timedelta(days=1),
    *,
    utc: bool = False,
    now: datetime | None = None,
) -> tuple[datetime, datetime]:
    """Parse ``(start_time, end_time)`` ISO bounds, defaulting ``end`` to ``now`` and ``start`` to ``end - default``."""
    end = range_value(end_time) if end_time else (now or datetime.now(UTC))
    if utc:
        end = end.replace(tzinfo=UTC) if end.tzinfo is None else end.astimezone(UTC)
    start = range_value(start_time) if start_time else (end - default)
    if utc:
        start = start.replace(tzinfo=UTC) if start.tzinfo is None else start.astimezone(UTC)
    return start, end


def inclusive_minute_end(end: datetime) -> datetime:
    """Extend a whole-minute upper bound by 1 minute so ``event_timestamp < end_upper`` includes the minute."""
    if end.second == 0 and end.microsecond == 0:
        return end + timedelta(minutes=1)
    return end


_TIMESERIES_METRICS: dict[tuple[str, str], tuple[str, float]] = {
    ("ttfb", "p50"): ("latency_us", 0.5),
    ("ttfb", "p95"): ("latency_us", 0.95),
    ("ttfb", "p99"): ("latency_us", 0.99),
    ("ttlb", "p50"): ("ottlb_us", 0.5),
    ("ttlb", "p95"): ("ottlb_us", 0.95),
    ("ttlb", "p99"): ("ottlb_us", 0.99),
}


def format_iso_utc(value: Any) -> str | None:
    """Format a datetime or timestamp value as an ISO-8601 UTC ``...Z`` string."""
    if isinstance(value, datetime):
        stamp = value.astimezone(UTC) if value.tzinfo else value.replace(tzinfo=UTC)
        return stamp.isoformat().replace("+00:00", "Z")
    return safe_iso(value)


def format_iso_utc_or_empty(value: Any) -> str:
    """Format a datetime or timestamp value as an ISO-8601 UTC ``...Z`` string (or ``""``)."""
    return format_iso_utc(value) or ""


def _bucket_case(column: str, buckets: Iterable[Any], last: str) -> str:
    bucket_list = list(buckets)
    if bucket_list and isinstance(bucket_list[0], str):
        from backend.repositories.utils.response_shaping.domains import PERF_TTL_BUCKET_EDGES

        bucket_list = list(PERF_TTL_BUCKET_EDGES)
    arms = ", ".join(f"{column} <= {limit}, '{label}'" for limit, label in bucket_list)
    return f"multiIf({arms}, '{last}')"


def resolve_asn_display_labels(service_id: str, asns: Iterable[int]) -> dict[int, str]:
    """Return ``{asn: formatted_display_label}`` for the requested ASN numbers."""
    asn_list = list(asns)
    if not asn_list:
        return {}
    from backend.core import fos_client as _db

    try:
        names = _db.get_asn_names(service_id, asn_list)
    except Exception:
        names = {}
    return {asn: _db.format_asn_label(asn, names.get(asn, "")) for asn in asn_list}


_SENTINEL_EMPTY_VALUES: frozenset[str] = frozenset({"", "None", "none", "null", "NULL"})
_BOOLEAN_DIMENSIONS: frozenset[str] = get_boolean_field_ids()
_ROUNDED_INT_DIMENSIONS: frozenset[str] = get_rounded_int_field_ids()
_INT_CARD_FIELDS: frozenset[str] = get_int_card_field_ids()
_VCL_ENUM_DECODE_MAP: dict[str, dict[str, str]] = get_vcl_enum_decode_map()
_CONN_REQUESTS_RANGES: dict[str, tuple[str, str]] = {
    "2\u20135": ("2\u20135", "BETWEEN 2 AND 5"),
    "2-5": ("2\u20135", "BETWEEN 2 AND 5"),
    "6\u201320": ("6\u201320", "BETWEEN 6 AND 20"),
    "6-20": ("6\u201320", "BETWEEN 6 AND 20"),
    "21+": ("21+", ">= 21"),
}


def conn_requests_bucket(val: Any) -> str | None:
    """Map raw positive ``conn_requests`` integers to Cloud's display bucket labels."""
    if val is None or isinstance(val, bool):
        return None
    s = str(val).strip()
    if s in _SENTINEL_EMPTY_VALUES:
        return None
    if s in _CONN_REQUESTS_RANGES:
        return _CONN_REQUESTS_RANGES[s][0]
    try:
        num = float(s)
    except (ValueError, TypeError):
        return None
    if not math.isfinite(num) or num <= 0:
        return None
    n = int(round(num))
    if n <= 0:
        return None
    if n == 1:
        return "1"
    if n <= 5:
        return "2\u20135"
    if n <= 20:
        return "6\u201320"
    return "21+"


_CONTENT_TYPE_SENTINELS: frozenset[str] = frozenset({"-", "(null)", "null", "none", "unknown"})
_NORMALIZED_CONTENT_TYPES: frozenset[str] = frozenset(
    {
        "html",
        "json",
        "js",
        "css",
        "image",
        "video",
        "audio",
        "font",
        "xml",
        "text",
        "binary",
        "form",
        "other",
    }
)
_CONTENT_TYPE_RULES: tuple[tuple[re.Pattern[str], str], ...] = (
    (re.compile(r"^(?:text/html$|application/xhtml)", re.IGNORECASE | re.ASCII), "html"),
    (
        re.compile(
            r"^(?:text/json$|model/gltf\+json$|application/(?:(?:json|ndjson|x-ndjson|json-seq|csp-report)|[a-z0-9.+-]+\+json)$)",
            re.IGNORECASE | re.ASCII,
        ),
        "json",
    ),
    (
        re.compile(
            r"^(?:text|application)/(?:x-)?(?:(?:java|ecma)script|typescript)$",
            re.IGNORECASE | re.ASCII,
        ),
        "js",
    ),
    (re.compile(r"^text/css$", re.IGNORECASE | re.ASCII), "css"),
    (re.compile(r"^image/", re.IGNORECASE | re.ASCII), "image"),
    (
        re.compile(
            r"^(?:video/|application/(?:vnd\.apple\.mpegurl|x-mpegurl|dash\+xml|vnd\.ms-sstr\+xml)$|audio/(?:x-)?mpegurl$)",
            re.IGNORECASE | re.ASCII,
        ),
        "video",
    ),
    (re.compile(r"^audio/", re.IGNORECASE | re.ASCII), "audio"),
    (
        re.compile(
            r"^(?:font/|application/(?:font|x-font|vnd\.ms-fontobject$|vnd\.ms-opentype$|(?:[a-z0-9.+-]*-)?(?:woff2?|ttf|otf)$))",
            re.IGNORECASE | re.ASCII,
        ),
        "font",
    ),
    (
        re.compile(
            r"^(?:text/xml$|application/(?:xml|[a-z0-9.+-]+\+xml)$)",
            re.IGNORECASE | re.ASCII,
        ),
        "xml",
    ),
    (
        re.compile(
            r"^(?:application/x-www-form-urlencoded$|multipart/)",
            re.IGNORECASE | re.ASCII,
        ),
        "form",
    ),
    (
        re.compile(
            r"^(?:text/|application/(?:graphql|sql|yaml|x-yaml|toml|sdp)$|message/http$)",
            re.IGNORECASE | re.ASCII,
        ),
        "text",
    ),
    (
        re.compile(
            r"^(?:model/gltf-binary$|application/(?:(?:octet-stream|x-binary|pdf|rtf|epub\+zip|zip|x-zip-compressed|gzip|x-gzip|x-tar|x-bzip2|x-xz|x-7z-compressed|zstd|x-zstd|x-rar-compressed|brotli|wasm|protobuf|x-protobuf|msgpack|x-msgpack|cbor|avro|parquet|vnd\.apache\.parquet|java-archive|x-msdownload|x-apple-diskimage|vnd\.android\.package-archive|msword|vnd\.ms-excel|vnd\.ms-powerpoint|x-shockwave-flash|ocsp-response|pkix-cert|x-x509-ca-cert|dns-message)$|grpc|vnd\.openxmlformats-officedocument\.|pgp-|pkcs))",
            re.IGNORECASE | re.ASCII,
        ),
        "binary",
    ),
)
_CC_TOKEN_SPLIT = re.compile(r"[,\s]+")
_VARY_COMMA_WS = re.compile(r"\s*,\s*")


def normalize_content_type(raw: str) -> str:
    """Classify a raw Content-Type header into a low-cardinality category; idempotent."""
    s = raw.split(";", 1)[0].strip()
    if not s:
        return ""
    if s.isascii():
        low = s.lower()
        if low in _CONTENT_TYPE_SENTINELS:
            return ""
        if low in _NORMALIZED_CONTENT_TYPES:
            return low
    for pattern, label in _CONTENT_TYPE_RULES:
        if pattern.match(s):
            return label
    return "other"


def normalize_cc_flags(raw: str) -> str:
    """Extract canonical Cache-Control flags in fixed order; idempotent."""
    s = raw.strip()
    if not s:
        return ""
    found: set[str] = set()
    for tok in _CC_TOKEN_SPLIT.split(s.lower()):
        if not tok:
            continue
        if tok in ("no-store", "private", "public", "must-revalidate", "immutable"):
            found.add(tok)
        elif tok == "no-cache" or tok.startswith("no-cache="):
            found.add("no-cache")
        elif tok in ("stale-while-revalidate", "swr") or tok.startswith("stale-while-revalidate="):
            found.add("swr")
    return ",".join(
        flag
        for flag in ("no-store", "private", "public", "no-cache", "must-revalidate", "immutable", "swr")
        if flag in found
    )


def normalize_resp_vary(raw: str) -> str:
    """Lowercase, trim around commas, and cap a Vary header at 64 chars; idempotent."""
    s = raw.strip()
    if not s:
        return ""
    return _VARY_COMMA_WS.sub(",", s).lower()[:64]


REQUEST_FIELD_NORMALIZERS: dict[str, Any] = {
    "content_type": normalize_content_type,
    "cc_flags": normalize_cc_flags,
    "resp_vary": normalize_resp_vary,
}


def is_plain_request_dimension(dimension: str) -> bool:
    """Return True when ``dimension`` uses plain sentinel-filtering normalization."""
    return (
        dimension not in _VIRTUAL_CSV_COLUMNS
        and dimension != "conn_requests"
        and dimension not in _BOOLEAN_DIMENSIONS
        and dimension not in _ROUNDED_INT_DIMENSIONS
        and dimension not in _VCL_ENUM_DECODE_MAP
        and dimension not in REQUEST_FIELD_NORMALIZERS
    )


def normalize_plain_request_dimension_value(val: Any) -> str | None:
    """Normalize a non-special request dimension value, returning ``None`` for empty sentinels."""
    if val is None:
        return None
    s = val if type(val) is str else str(val)
    if s in _SENTINEL_EMPTY_VALUES:
        return None
    stripped = s.strip()
    if stripped is not s and stripped in _SENTINEL_EMPTY_VALUES:
        return None
    return s


def normalize_request_dimension_values(dimension: str, val: Any) -> tuple[str, ...]:
    """Normalize a raw request log field into zero or more clean dimension strings."""
    if val is None:
        return ()
    if dimension in _VIRTUAL_CSV_COLUMNS:
        raw_s = str(val).strip()
        if raw_s in _SENTINEL_EMPTY_VALUES:
            return ()
        return tuple(tok for part in raw_s.split(",") if (tok := part.strip()) and tok not in _SENTINEL_EMPTY_VALUES)
    if dimension == "conn_requests":
        bucket_val = conn_requests_bucket(val)
        return (bucket_val,) if bucket_val is not None else ()
    if dimension in _BOOLEAN_DIMENSIONS:
        if isinstance(val, bool):
            return ("true" if val else "false",)
        s = str(val).strip()
        if s in _SENTINEL_EMPTY_VALUES:
            return ()
        low = s.lower()
        if low in ("true", "1", "t", "yes"):
            return ("true",)
        if low in ("false", "0", "f", "no"):
            return ("false",)
        return (s,)
    if dimension in _ROUNDED_INT_DIMENSIONS:
        if isinstance(val, bool):
            return ()
        s = str(val).strip()
        if s in _SENTINEL_EMPTY_VALUES:
            return ()
        try:
            f = float(s)
        except (ValueError, TypeError):
            return ()
        if not math.isfinite(f):
            return ()
        return (str(int(round(f))),)
    if dimension in _VCL_ENUM_DECODE_MAP:
        s = str(val).strip()
        if s in _SENTINEL_EMPTY_VALUES:
            return ()
        return (_VCL_ENUM_DECODE_MAP[dimension].get(s, s),)
    if dimension in REQUEST_FIELD_NORMALIZERS:
        s = str(val).strip()
        if s in _SENTINEL_EMPTY_VALUES:
            return ()
        norm = REQUEST_FIELD_NORMALIZERS[dimension](s)
        return (norm,) if norm else ()
    plain = normalize_plain_request_dimension_value(val)
    return (plain,) if plain is not None else ()


def coerce_dashboard_card_value(field: str, norm_str: str) -> str | int | bool:
    """Coerce a normalized card dimension string to the scalar type expected by UI card tables."""
    if field in _BOOLEAN_DIMENSIONS:
        if norm_str == "true":
            return True
        if norm_str == "false":
            return False
        return norm_str
    if field in _INT_CARD_FIELDS:
        try:
            return int(norm_str)
        except ValueError:
            return norm_str
    return norm_str


_COLUMNS = {"client_ip": "client_ip", "ip": "client_ip", "country": "country", "url": "url"}
# request_facts_v2 stores client_ip as Nullable(IPv6), where comparing against '' or match() raises ClickHouse type errors.
REQUEST_FACTS_V2_CLIENT_IP_SQL = (
    r"replaceRegexpOne(ifNull(IPv6NumToString(client_ip), ''), "
    r"'^::ffff:([0-9]+\.[0-9]+\.[0-9]+\.[0-9]+)$', '\1')"
)
# Typed (non-String) promoted _cf_* columns in backend/high_scale/sql/request_facts_v2_schema.sql.
_V2_BOOL_NON_NULL_KEYS: frozenset[str] = frozenset({"_fla_encoding_captured_v1"})
_V2_BOOL_NULL_KEYS: frozenset[str] = frozenset(
    {"ddos_detected", "edge", "ipv6", "is_bot", "is_ipv6", "is_shield", "is_ssl", "req_is_range", "waf"}
)
_V2_BOOL_CF_KEYS: frozenset[str] = _V2_BOOL_NON_NULL_KEYS | _V2_BOOL_NULL_KEYS
_V2_INT_NON_NULL_KEYS: frozenset[str] = frozenset({"_fla_insight_capture_v1"})
_V2_INT_NULL_KEYS: frozenset[str] = frozenset(
    {
        "asn",
        "bytes",
        "conn_requests",
        "data_segs_out",
        "delivery_rate",
        "edge_score_exec_us",
        "edge_score_rtt_us",
        "elapsed",
        "hits",
        "metro",
        "obytes",
        "oconnect_ms",
        "oretries",
        "ost",
        "ottfb",
        "ottlb",
        "req_bytes",
        "req_header_bytes",
        "resp_bytes",
        "retrans",
        "rtt_min",
        "rtt_var",
        "status",
        "tcp_rtt",
        "vcl_generation",
        "waf_ms",
        "waf_resp",
    }
)
_V2_INT_CF_KEYS: frozenset[str] = _V2_INT_NON_NULL_KEYS | _V2_INT_NULL_KEYS
_V2_FLOAT_NULL_KEYS: frozenset[str] = frozenset(
    {"age", "edge_score", "edge_score_l1", "edge_score_l2", "lat", "lon", "ploss", "sample_prob", "ttfb", "ttl"}
)
_V2_NUMERIC_CF_KEYS: frozenset[str] = _V2_INT_CF_KEYS | _V2_FLOAT_NULL_KEYS
_V2_TYPED_CF_KEYS: frozenset[str] = _V2_BOOL_CF_KEYS | _V2_NUMERIC_CF_KEYS
_INT_LITERAL_RE = re.compile(r"-?[0-9]+")
_ROUNDED = _ROUNDED_INT_DIMENSIONS
_BOOLEAN = _BOOLEAN_DIMENSIONS
_VIRTUAL_CSV_COLUMNS = get_virtual_csv_columns()
_UNSUPPORTED = (frozenset(get_virtual_field_ids()) - frozenset(_VIRTUAL_CSV_COLUMNS)) | frozenset({"_tunnel_requests"})


def v2_typed_cf_string_expr(key: str) -> str | None:
    """Return a String ClickHouse expression for a typed ``request_facts_v2`` ``_cf_*`` column."""
    if key not in _V2_TYPED_CF_KEYS:
        return None
    col = f"`_cf_{key}`"
    if key in _V2_BOOL_NON_NULL_KEYS or key in _V2_INT_NON_NULL_KEYS:
        return f"toString({col})"
    if key in _V2_BOOL_NULL_KEYS:
        return f"multiIf({col} = 1, 'true', {col} = 0, 'false', '')"
    if key in _ROUNDED:
        return f"ifNull(if(isFinite({col}), toString(toInt64(round({col}))), ''), '')"
    return f"ifNull(toString({col}), '')"


def _column(key: str, params: dict[str, Any], param: str, *, table: str | None = None) -> str:
    if key in _COLUMNS:
        col = _COLUMNS[key]
        if col == "client_ip" and table == REQUEST_FACTS_V2_TABLE:
            return REQUEST_FACTS_V2_CLIENT_IP_SQL
        return col
    if table == REQUEST_FACTS_V2_TABLE and (typed_expr := v2_typed_cf_string_expr(key)) is not None:
        return typed_expr
    params[param] = key
    lookup = f"custom_fields[{{{param}:String}}]"
    if key in _ROUNDED:
        return f"ifNull(toString(toInt64(round(toFloat64OrNull({lookup})))), '')"
    if key in _BOOLEAN:
        return f"if(lower({lookup}) IN ('true', '1'), 'true', if(lower({lookup}) IN ('false', '0'), 'false', {lookup}))"
    return lookup


_BUILTIN_FIELDS = frozenset(get_catalog_duckdb_types())
_INTEGRAL_DECIMAL = re.compile(r"(-?(?:0|[1-9][0-9]{0,18}))(?:\.0+)?")


def _integral_decimal(value: Any) -> int | None:
    if type(value) is int:
        return value
    if isinstance(value, float):
        return int(value) if value.is_integer() and abs(value) < 2**53 else None
    if isinstance(value, str) and (match := _INTEGRAL_DECIMAL.fullmatch(value)):
        return int(match[1])
    return None


def _custom_filter_types(service_id: str) -> dict[str, str]:
    from backend import config as svcconfig

    lf = get_lf_config(svcconfig.load_config(service_id) or {})
    return {
        field["name"]: field["sql_type"]
        for field in lf.get("custom_fields", [])
        if isinstance(field, dict) and field.get("enabled", True) and field.get("name") and field.get("sql_type")
    }


def request_filter_clauses(
    filters: Mapping[str, Any] | None,
    *,
    prefix: str = "flt",
    service_id: str | None = None,
    table: str | None = None,
) -> tuple[list[str], dict[str, Any]]:
    """Return ``(clauses, params)`` AND-ing every non-empty filter in ``filters``."""
    clauses: list[str] = []
    params: dict[str, Any] = {}
    custom_types: dict[str, str] | None = None
    flattened = [
        (k, s) for k, raw_spec in (filters or {}).items() if k != "filter_mode" for s in iter_filter_specs(raw_spec)
    ]
    for i, (raw_key, spec) in enumerate(flattened):
        key = normalize_filter_key(raw_key)
        mode = str(filter_spec_attr(spec, "mode") or "include")
        raw_values = filter_spec_attr(spec, "values") or []
        values = [v for v in raw_values if not (isinstance(v, str) and v.strip() == "")]
        if not values:
            continue
        if key in _UNSUPPORTED or not key:
            raise ValueError(f"high-scale request readers do not support filtering on {raw_key!r}")
        concrete = [v for v in values if v is not None]
        include = mode != "exclude"
        if key in _VIRTUAL_CSV_COLUMNS:
            backing_key = _VIRTUAL_CSV_COLUMNS[key]
            key_param = f"{prefix}_k{i}"
            params[key_param] = backing_key
            lookup = f"custom_fields[{{{key_param}:String}}]"
            parts: list[str] = []
            if mode in ("~", "!~"):
                regex_preds: list[str] = []
                for j, value in enumerate(concrete):
                    name = f"{prefix}_{i}_{j}"
                    params[name] = str(value)
                    pred = f"arrayExists(x -> match(trimBoth(x), {{{name}:String}}), splitByChar(',', {lookup}))"
                    regex_preds.append(pred if mode == "~" else f"NOT {pred}")
                parts.extend(regex_preds)
                is_inc = mode == "~"
                if len(concrete) != len(values):
                    eq_op = "=" if is_inc else "!="
                    parts.append(f"{lookup} {eq_op} ''")
                joiner = " OR " if is_inc else " AND "
                clauses.append(f"({joiner.join(parts)})")
                continue
            if mode in (">", "<", ">=", "<="):
                raise ValueError(f"numeric comparison mode {mode!r} is not supported for {raw_key!r}")
            names: list[str] = []
            for j, value in enumerate(concrete):
                name = f"{prefix}_{i}_{j}"
                params[name] = str(value)
                names.append(f"{{{name}:String}}")
            if names:
                arr_expr = f"arrayExists(x -> trimBoth(x) IN ({', '.join(names)}), splitByChar(',', {lookup}))"
                parts.append(arr_expr if include else f"NOT {arr_expr}")
            if len(concrete) != len(values):
                eq_op = "=" if include else "!="
                parts.append(f"{lookup} {eq_op} ''")
            joiner = " OR " if include else " AND "
            clauses.append(f"({joiner.join(parts)})")
            continue
        custom_type = None
        is_custom = key not in _BUILTIN_FIELDS and key not in _COLUMNS
        if (
            service_id
            and is_custom
            and mode not in ("~", "!~")
            and any(str(v).strip().lower() in ("true", "false") or finite_float(v) is not None for v in concrete)
        ):
            if custom_types is None:
                custom_types = _custom_filter_types(service_id)
            custom_type = custom_types.get(key)
        is_v2_typed = table == REQUEST_FACTS_V2_TABLE and key in _V2_TYPED_CF_KEYS
        if mode in (">", "<", ">=", "<="):
            if is_v2_typed:
                typed_col = f"`_cf_{key}`"
                raw_num_col = ""
            elif key in _COLUMNS:
                typed_col = ""
                raw_num_col = (
                    REQUEST_FACTS_V2_CLIENT_IP_SQL
                    if _COLUMNS[key] == "client_ip" and table == REQUEST_FACTS_V2_TABLE
                    else _COLUMNS[key]
                )
            else:
                typed_col = ""
                key_param = f"{prefix}_k{i}"
                params[key_param] = key
                raw_num_col = f"custom_fields[{{{key_param}:String}}]"
            num_preds: list[str] = []
            for j, value in enumerate(concrete):
                if isinstance(value, bool):
                    raise ValueError(f"numeric comparison requires a number, got {value!r}")
                try:
                    num_val = float(value)
                except (TypeError, ValueError) as exc:
                    raise ValueError(f"numeric comparison requires a number, got {value!r}") from exc
                if not math.isfinite(num_val):
                    raise ValueError(f"numeric comparison requires a finite number, got {value!r}")
                name = f"{prefix}_{i}_{j}"
                if custom_type in ("INTEGER", "BIGINT"):
                    rounding = ROUND_FLOOR if mode in (">", "<=") else ROUND_CEILING
                    threshold = Decimal(str(value)).to_integral_value(rounding=rounding)
                    params[name] = int(max(Decimal(-(2**63) - 1), min(threshold, Decimal(2**63))))
                    if is_v2_typed and key in _V2_INT_CF_KEYS:
                        integer = f"toInt128({typed_col})"
                    elif is_v2_typed:
                        integer = f"toInt128OrNull(replaceRegexpOne(ifNull(toString({typed_col}), ''), '[.]0+$', ''))"
                    else:
                        integer = f"toInt128OrNull(replaceRegexpOne({raw_num_col}, '[.]0+$', ''))"
                    num_preds.append(f"{integer} {mode} {{{name}:Int128}}")
                    continue
                params[name] = num_val
                if is_v2_typed:
                    num_preds.append(f"toFloat64({typed_col}) {mode} {{{name}:Float64}}")
                else:
                    num_preds.append(f"toFloat64OrNull({raw_num_col}) {mode} {{{name}:Float64}}")
            if len(concrete) != len(values):
                num_preds.append(f"isNull({typed_col})" if is_v2_typed else f"{raw_num_col} = ''")
            if num_preds:
                clauses.append(f"({' OR '.join(num_preds)})")
            continue
        if mode in ("~", "!~"):
            column = _column(key, params, f"{prefix}_k{i}", table=table)
            is_inc = mode == "~"
            regex_preds = []
            for j, value in enumerate(concrete):
                name = f"{prefix}_{i}_{j}"
                params[name] = str(value)
                pred = f"match({column}, {{{name}:String}})"
                regex_preds.append(pred if is_inc else f"NOT {pred}")
            parts = list(regex_preds)
            if len(concrete) != len(values):
                eq_op = "=" if is_inc else "!="
                parts.append(f"{column} {eq_op} ''")
            joiner = " OR " if is_inc else " AND "
            clauses.append(f"({joiner.join(parts)})")
            continue
        if key == "conn_requests":
            column = _column(key, params, f"{prefix}_k{i}", table=table)
            range_col = "toInt64(`_cf_conn_requests`)" if is_v2_typed else f"toInt64OrNull({column})"
            bucket_preds: list[str] = []
            exact_names: list[str] = []
            for j, value in enumerate(concrete):
                str_val = str(value).strip()
                range_spec = _CONN_REQUESTS_RANGES.get(str_val)
                if range_spec is not None:
                    pred = f"{range_col} {range_spec[1]}"
                    bucket_preds.append(pred if include else f"NOT coalesce({pred}, false)")
                else:
                    name = f"{prefix}_{i}_{j}"
                    params[name] = str_val
                    exact_names.append(f"{{{name}:String}}")
            parts = []
            if exact_names:
                op = "IN" if include else "NOT IN"
                parts.append(f"{column} {op} ({', '.join(exact_names)})")
            parts.extend(bucket_preds)
            if len(concrete) != len(values):
                eq_op = "=" if include else "!="
                parts.append(f"{column} {eq_op} ''")
            joiner = " OR " if include else " AND "
            clauses.append(f"({joiner.join(parts)})")
            continue
        names = []
        typed_vals: list[str] = []
        typed_col = f"`_cf_{key}`" if is_v2_typed else ""
        column = _column(key, params, f"{prefix}_k{i}", table=table)
        parts = []
        for j, value in enumerate(concrete):
            name = f"{prefix}_{i}_{j}"
            str_val = str(value)
            if is_custom and "*" in str_val:
                params[name] = "^" + ".*".join(re.escape(part) for part in str_val.split("*")) + "$"
                predicate = f"({column} != '' AND match({column}, {{{name}:String}}))"
                parts.append(predicate if include else f"NOT {predicate}")
                continue
            if custom_type == "BOOLEAN" and (lowered := str_val.strip().lower()) in ("true", "1", "false", "0"):
                params[name] = "true" if lowered in ("true", "1") else "false"
                alias = "1" if params[name] == "true" else "0"
                op = "IN" if include else "NOT IN"
                parts.append(f"lower(trimBoth({column})) {op} ({{{name}:String}}, '{alias}')")
                continue
            if custom_type == "DOUBLE" and (numeric := finite_float(value)) is not None:
                params[name] = numeric
                if is_v2_typed and key in _V2_NUMERIC_CF_KEYS:
                    predicate = f"ifNull(toFloat64({typed_col}) = {{{name}:Float64}}, false)"
                else:
                    predicate = f"ifNull(toFloat64OrNull(trimBoth({column})) = {{{name}:Float64}}, false)"
                parts.append(predicate if include else f"NOT {predicate}")
                continue
            if custom_type in ("INTEGER", "BIGINT") and (number := _integral_decimal(value)) is not None:
                limit = 2**63 if custom_type == "BIGINT" else 2**31
                if -limit <= number < limit:
                    if is_v2_typed and key in _V2_INT_CF_KEYS:
                        params[name] = number
                        predicate = f"ifNull(toInt128({typed_col}) = {{{name}:Int128}}, false)"
                    else:
                        # The Map retains the source spelling. Never round BIGINTs through Float64.
                        digits = "-?0" if number == 0 else str(number)
                        params[name] = f"^{digits}([.]0+)?$"
                        predicate = f"match({column}, {{{name}:String}})"
                    parts.append(predicate if include else f"NOT {predicate}")
                    continue
            if is_v2_typed and key in _V2_BOOL_CF_KEYS:
                lowered = str_val.strip().lower()
                if lowered in ("true", "1"):
                    typed_vals.append("1")
                elif lowered in ("false", "0"):
                    typed_vals.append("0")
                continue
            if is_v2_typed and key in _V2_INT_CF_KEYS:
                if _INT_LITERAL_RE.fullmatch(str_val):
                    int_val = int(str_val)
                    if -(2**127) <= int_val < 2**127:
                        params[name] = int_val
                        typed_vals.append(f"{{{name}:Int128}}")
                continue
            if key in _BOOLEAN:
                lowered = str_val.strip().lower()
                if lowered in ("true", "1"):
                    str_val = "true"
                elif lowered in ("false", "0"):
                    str_val = "false"
            params[name] = str_val
            names.append(f"{{{name}:String}}")
        if is_v2_typed and (key in _V2_BOOL_CF_KEYS or key in _V2_INT_CF_KEYS):
            if typed_vals:
                target_expr = f"toInt128({typed_col})" if key in _V2_INT_CF_KEYS else typed_col
                if include:
                    parts.append(f"{target_expr} IN ({', '.join(typed_vals)})")
                else:
                    parts.append(f"ifNull({target_expr} NOT IN ({', '.join(typed_vals)}), true)")
            if len(concrete) != len(values):
                parts.append(f"isNull({typed_col})" if include else f"isNotNull({typed_col})")
            elif not parts:
                parts.append("0 = 1" if include else "1 = 1")
        else:
            if names:
                op = "IN" if include else "NOT IN"
                parts.append(f"{column} {op} ({', '.join(names)})")
            if len(concrete) != len(values):
                eq_op = "=" if include else "!="
                parts.append(f"{column} {eq_op} ''")
        joiner = " OR " if include else " AND "
        clauses.append(f"({joiner.join(parts)})")
    return clauses, params


def build_clickhouse_filters(
    filters: Mapping[str, Any] | None,
    *,
    prefix: str = "filter",
    service_id: str | None = None,
    table: str | None = None,
) -> tuple[str, dict[str, Any]]:
    """Return ``(sql, params)`` where ``sql`` is ``1=1`` when no filter is active."""
    clauses, params = request_filter_clauses(filters, prefix=prefix, service_id=service_id, table=table)
    return (" AND ".join(clauses) if clauses else "1=1"), params


def build_published_projection_where(
    service_id: str, domain: str, start_time: str | None, end_time: str | None, *, dimension: str | None = None
) -> tuple[str, dict[str, Any]]:
    """Build ClickHouse WHERE predicate and params for published minute projections."""
    clauses = [
        "service_id={service_id:String}",
        "publication_state='visible'",
        "batch_id IN (SELECT batch_id FROM high_scale_batch_publications "
        "WHERE service_id={service_id:String} AND domain={publication_domain:String} "
        "GROUP BY generation, batch_id HAVING argMax(publication_state, manifest_version) = 'visible')",
    ]
    params: dict[str, Any] = {"service_id": service_id, "publication_domain": domain}
    start, end = range_value(start_time), range_value(end_time)
    if start is not None:
        clauses.append("bucket_start >= {start:DateTime64(3)}")
        params["start"] = start
    if end is not None:
        clauses.append("bucket_start < {end:DateTime64(3)}")
        params["end"] = end
    if dimension is not None:
        clauses.append("dimension={dimension:String}")
        params["dimension"] = dimension
    return " AND ".join(clauses), params


def build_published_facts_where(
    service_id: str,
    start_time: str | None,
    end_time: str | None,
    filters: Mapping[str, Any] | None = None,
    *,
    end_inclusive: bool = True,
    domain: str = "request",
    table: str | None = None,
) -> tuple[str, dict[str, Any]]:
    """Build ClickHouse WHERE predicate and params for published fact rows."""
    filter_sql, filter_params = build_clickhouse_filters(filters, service_id=service_id, table=table)
    clauses = ["service_id={service_id:String}", visible_publication_fence_sql(domain, table=table), filter_sql]
    params: dict[str, Any] = {"service_id": service_id, **filter_params}
    start, end = range_value(start_time), range_value(end_time)
    if start is not None:
        clauses.append("event_timestamp >= {start:DateTime64(3)}")
        params["start"] = start
    if end is not None:
        cmp_op = "<=" if end_inclusive else "<"
        clauses.append(f"event_timestamp {cmp_op} {{end:DateTime64(3)}}")
        params["end"] = end
    return " AND ".join(clauses), params


_FIELD_DIMENSIONS: dict[str, str] = get_hs_field_dimensions()
