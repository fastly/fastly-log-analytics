"""Paginated FOS/S3 source listing (forward, recent, and bounded sweep tracks) and bounded reading."""

from __future__ import annotations

import json
import logging
import time
from collections.abc import Mapping, Sequence
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any, Protocol

from backend.high_scale._common import read_bounded_s3_body

logger = logging.getLogger("backend.high_scale.ingest_controller")

HIGH_SCALE_S3_OBJECT_MAX_BYTES = 128 * 1024 * 1024
MAX_SOURCE_PAGE_SIZE = 500
INITIAL_SOURCE_CURSOR = "__initial__"
TERMINAL_SOURCE_CURSOR_PREFIX = "__terminal__:"
_FORWARD_CURSOR = "__forward_v1__:"
_SWEEP_CURSOR = "__sweep_v1__:"
RUM_REINSPECTION_INTERVAL = 10
RUM_SOURCE_DOMAINS = frozenset({"rum_vitals", "rum_errors"})


def _forward_anchor(cursor: str | None) -> str | None:
    if cursor and cursor.startswith(TERMINAL_SOURCE_CURSOR_PREFIX):
        return cursor.removeprefix(TERMINAL_SOURCE_CURSOR_PREFIX)
    if cursor and cursor.startswith(_FORWARD_CURSOR):
        return json.loads(cursor.removeprefix(_FORWARD_CURSOR))[1]
    return None


class SourceObjectMissingError(RuntimeError):
    """Raised when a claimed source object is confirmed gone from storage."""


@dataclass(frozen=True)
class SourceObjectDescriptor:
    object_key: str
    checksum: str
    size_bytes: int = 0
    version: str | None = None


@dataclass(frozen=True)
class SourceObjectPage:
    objects: Sequence[SourceObjectDescriptor]
    next_cursor: str | None
    next_reinspection_cursor: str | None = None
    forward_pages_since_reinspection: int | None = None
    reinspection_page: bool = False


class SourceObjectLister(Protocol):
    def list_source_objects(
        self,
        service_id: str,
        domain: str,
        *,
        page_size: int,
        cursor: str | None,
        reinspection_cursor: str | None = None,
        reinspect: bool = False,
        forward_pages_since_reinspection: int = 0,
        partition_prefix: str = "",
    ) -> SourceObjectPage: ...


class S3SourceObjectLister:
    """Paginated S3-compatible source listing for the high-scale worker plane."""

    _PREFIXES = {"request": "raw/request/", "rum_vitals": "raw/rum/", "rum_errors": "raw/rum/"}

    def __init__(self, client: Any, *, bucket: str, prefix: str = "") -> None:
        if not bucket:
            raise ValueError("bucket is required")
        self._client = client
        self._bucket = bucket
        self._prefix = prefix.strip("/")
        self._minute_backscans: dict[str, tuple[int, float]] = {}

    def _should_backscan_minute(self, start_after: str) -> bool:
        now_mono = time.monotonic()
        count, last_mono = self._minute_backscans.get(start_after, (0, 0.0))
        if count >= 2 or (count > 0 and now_mono - last_mono < 1.5):
            return False
        self._minute_backscans[start_after] = (count + 1, now_mono)
        if len(self._minute_backscans) > 256:
            oldest_key = next(iter(self._minute_backscans))
            self._minute_backscans.pop(oldest_key, None)
        return True

    def list_source_objects(
        self,
        service_id: str,
        domain: str,
        *,
        page_size: int,
        cursor: str | None,
        reinspection_cursor: str | None = None,
        reinspect: bool = False,
        forward_pages_since_reinspection: int = 0,
        partition_prefix: str = "",
        discovery_time: datetime | None = None,
    ) -> SourceObjectPage:
        del service_id
        if page_size <= 0 or page_size > MAX_SOURCE_PAGE_SIZE:
            raise ValueError(f"page_size must be between 1 and {MAX_SOURCE_PAGE_SIZE}")
        domain_prefix = self._PREFIXES.get(domain)
        if domain_prefix is None:
            raise ValueError(f"unsupported source domain: {domain}")
        if forward_pages_since_reinspection < 0:
            raise ValueError("forward_pages_since_reinspection cannot be negative")
        sub_prefix = partition_prefix.lstrip("/")
        combined_prefix = f"{domain_prefix.rstrip('/')}/{sub_prefix}" if sub_prefix else domain_prefix
        resolved_prefix = self._key(combined_prefix)
        listing_cursor = (reinspection_cursor or INITIAL_SOURCE_CURSOR) if reinspect else cursor
        sweep_end = None
        if reinspect and listing_cursor and listing_cursor.startswith(_SWEEP_CURSOR):
            after, sweep_end = json.loads(listing_cursor.removeprefix(_SWEEP_CURSOR))
            if after.startswith(resolved_prefix) and sweep_end.startswith(resolved_prefix):
                listing_cursor = TERMINAL_SOURCE_CURSOR_PREFIX + after
            else:
                listing_cursor, sweep_end = INITIAL_SOURCE_CURSOR, None
        if reinspect and discovery_time is not None and sweep_end is None:
            sweep_end = _forward_anchor(cursor)
            if not sweep_end or not sweep_end.startswith(resolved_prefix):
                sweep_end = resolved_prefix + discovery_time.astimezone(UTC).strftime(
                    "year=%Y/month=%m/day=%d/hour=%H/minute=%M/"
                )
        request: dict[str, Any] = {
            "Bucket": self._bucket,
            "Prefix": resolved_prefix,
            "PaginationConfig": {"PageSize": page_size},
        }
        if listing_cursor and listing_cursor != INITIAL_SOURCE_CURSOR:
            if listing_cursor.startswith(TERMINAL_SOURCE_CURSOR_PREFIX):
                start_after = listing_cursor.removeprefix(TERMINAL_SOURCE_CURSOR_PREFIX)
                if start_after.startswith(resolved_prefix):
                    request["StartAfter"] = start_after
            elif listing_cursor.startswith(_FORWARD_CURSOR):
                token, anchor = json.loads(listing_cursor.removeprefix(_FORWARD_CURSOR))
                if anchor.startswith(resolved_prefix):
                    request["ContinuationToken"] = token
            else:
                request["ContinuationToken"] = listing_cursor
        page = self._list_first_page(request, domain=domain)
        objects = _source_descriptors(page)
        # Raw ListObjectsV2 pages carry NextContinuationToken; botocore only synthesizes NextToken in build_full_result().
        next_cursor = _next_continuation_token(page)
        if (
            discovery_time is None
            and not objects
            and next_cursor is None
            and not reinspect
            and listing_cursor
            and listing_cursor.startswith(TERMINAL_SOURCE_CURSOR_PREFIX)
        ):
            start_after = listing_cursor.removeprefix(TERMINAL_SOURCE_CURSOR_PREFIX)
            if "/minute=" in start_after and start_after.startswith(resolved_prefix):
                minute_prefix = start_after.rsplit("/", 1)[0] + "/"
                if self._should_backscan_minute(start_after):
                    backscan_req: dict[str, Any] = {
                        "Bucket": self._bucket,
                        "Prefix": resolved_prefix,
                        "StartAfter": minute_prefix,
                        "PaginationConfig": {"PageSize": page_size},
                    }
                    backscan_page = next(iter(self._client.get_paginator("list_objects_v2").paginate(**backscan_req)))
                    objects = _source_descriptors(backscan_page)
                    next_cursor = _next_continuation_token(backscan_page)
        if discovery_time is not None and not reinspect and next_cursor and objects:
            next_cursor = _FORWARD_CURSOR + json.dumps((next_cursor, objects[-1].object_key))
        if domain not in RUM_SOURCE_DOMAINS and not reinspect and reinspection_cursor is None:
            return SourceObjectPage(objects, next_cursor)
        if reinspect:
            has_more = bool(page.get("NextContinuationToken"))
            next_reinspection = INITIAL_SOURCE_CURSOR
            if sweep_end is not None:
                if has_more and objects and objects[-1].object_key < sweep_end:
                    next_reinspection = _SWEEP_CURSOR + json.dumps((objects[-1].object_key, sweep_end))
                objects = tuple(obj for obj in objects if obj.object_key <= sweep_end)
            elif has_more and objects:
                next_reinspection = TERMINAL_SOURCE_CURSOR_PREFIX + objects[-1].object_key
            return SourceObjectPage(
                objects,
                cursor or INITIAL_SOURCE_CURSOR,
                next_reinspection_cursor=next_reinspection,
                forward_pages_since_reinspection=0,
                reinspection_page=True,
            )
        return SourceObjectPage(
            objects,
            next_cursor,
            next_reinspection_cursor=reinspection_cursor or INITIAL_SOURCE_CURSOR,
            forward_pages_since_reinspection=forward_pages_since_reinspection + 1,
        )

    def list_recent_objects(
        self,
        domain: str,
        *,
        partition_prefix: str,
        now: datetime,
        cursor: str,
        page_size: int,
    ) -> SourceObjectPage:
        """A keyset scan with a fixed end so new arrivals cannot prevent a wrap."""
        if not 0 < page_size <= MAX_SOURCE_PAGE_SIZE:
            raise ValueError(f"page_size must be between 1 and {MAX_SOURCE_PAGE_SIZE}")
        prefix = self._key(self._PREFIXES[domain] + partition_prefix.lstrip("/"))
        minute = now.astimezone(UTC)
        layout = "year=%Y/month=%m/day=%d/hour=%H/minute=%M/"
        after = prefix + (minute - timedelta(minutes=1)).strftime(layout)
        before = prefix + (minute + timedelta(minutes=1)).strftime(layout)
        if cursor != INITIAL_SOURCE_CURSOR:
            saved_after, saved_before = json.loads(cursor)
            if saved_after.startswith(prefix) and saved_before.startswith(prefix):
                after, before = saved_after, saved_before
        page = self._list_first_page(
            {
                "Bucket": self._bucket,
                "Prefix": prefix,
                "StartAfter": after,
                "PaginationConfig": {"PageSize": page_size},
            },
            domain=domain,
        )
        objects = _source_descriptors(page)
        if len(objects) > page_size or any(
            not obj.object_key.startswith(prefix) or obj.object_key <= after for obj in objects
        ):
            raise ValueError("invalid recent source listing")
        if page.get("IsTruncated") and not objects:
            raise ValueError("truncated recent source listing did not advance")
        next_cursor = INITIAL_SOURCE_CURSOR
        if page.get("IsTruncated") and objects[-1].object_key < before:
            next_cursor = json.dumps((objects[-1].object_key, before))
        return SourceObjectPage(tuple(obj for obj in objects if obj.object_key < before), next_cursor)

    def _list_first_page(self, request: dict[str, Any], *, domain: str) -> Mapping[str, Any]:
        try:
            return next(iter(self._client.get_paginator("list_objects_v2").paginate(**request)))
        except Exception as exc:
            if "ContinuationToken" not in request or _client_error_code(exc) != "InvalidArgument":
                raise
        # A saved token goes stale when the bucket or prefix changes or the token expires; relisting
        # from the prefix start is safe because already-ingested sources are deduplicated downstream.
        logger.warning(
            "high-scale source listing rejected saved continuation token; relisting from prefix start",
            extra={"bucket": self._bucket, "prefix": request["Prefix"], "domain": domain},
        )
        fresh_request = {key: value for key, value in request.items() if key != "ContinuationToken"}
        return next(iter(self._client.get_paginator("list_objects_v2").paginate(**fresh_request)))

    def _key(self, key: str) -> str:
        normalized = key.lstrip("/")
        return f"{self._prefix}/{normalized}" if self._prefix else normalized


class S3SourceObjectReader:
    """Reads immutable source objects from an S3-compatible bucket."""

    def __init__(self, client: Any, *, bucket: str) -> None:
        if not bucket:
            raise ValueError("bucket is required")
        self._client = client
        self._bucket = bucket

    def read_source_object(
        self,
        service_id: str,
        domain: str,
        object_key: str,
        *,
        max_bytes: int = HIGH_SCALE_S3_OBJECT_MAX_BYTES,
    ) -> bytes:
        del service_id, domain
        try:
            response = self._client.get_object(Bucket=self._bucket, Key=object_key)
        except Exception as exc:
            if _client_error_code(exc) in {"NoSuchKey", "404"}:
                raise SourceObjectMissingError(f"source object is missing from storage: {object_key}") from exc
            raise
        return read_bounded_s3_body(
            response["Body"],
            max_bytes,
            content_length=response.get("ContentLength"),
            label=f"source object {object_key}",
        )


def _client_error_code(exc: Exception) -> str | None:
    """Extract the S3/boto3 error code without importing botocore directly."""
    response = getattr(exc, "response", None)
    error = response.get("Error") if isinstance(response, dict) else None
    code = error.get("Code") if isinstance(error, dict) else None
    return code if isinstance(code, str) else None


def _source_checksum(item: dict[str, object]) -> str:
    checksum = item.get("ChecksumSHA256") or item.get("ChecksumSHA1")
    if isinstance(checksum, str) and checksum:
        return checksum if ":" in checksum else f"checksum:{checksum}"
    etag = item.get("ETag")
    if isinstance(etag, str) and etag:
        return f"etag:{etag.strip(chr(34))}"
    raise ValueError("source object listing item has no checksum or ETag")


def _source_descriptors(page: Mapping[str, Any]) -> tuple[SourceObjectDescriptor, ...]:
    return tuple(
        SourceObjectDescriptor(
            object_key=item["Key"],
            checksum=_source_checksum(item),
            size_bytes=int(item.get("Size", 0)),
            version=item.get("VersionId") or item.get("ETag"),
        )
        for item in page.get("Contents", [])
        if isinstance(item.get("Key"), str)
    )


def _next_continuation_token(page: Mapping[str, Any]) -> str | None:
    token = page.get("NextContinuationToken") if page.get("IsTruncated") else None
    return token if isinstance(token, str) and token else None


class SourceObjectReader(Protocol):
    def read_source_object(self, service_id: str, domain: str, object_key: str) -> bytes: ...
