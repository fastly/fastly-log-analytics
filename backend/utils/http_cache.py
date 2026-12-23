"""Shared browser HTTP caching helpers (ETag, 304 Not Modified, Cache-Control)."""

from __future__ import annotations

import hashlib
import json
import os
from collections.abc import Mapping
from typing import Any

from fastapi import Request, Response
from fastapi.encoders import jsonable_encoder
from pydantic import BaseModel

NO_STORE_CACHE_CONTROL = "private, no-store"
NO_STORE_SURROGATE_CONTROL = "no-store"
CATALOG_IMMUTABLE_CACHE_CONTROL = "private, max-age=31536000, immutable"
CATALOG_IMMUTABLE_SURROGATE_CONTROL = "max-age=31536000, immutable"
CATALOG_FALLBACK_CACHE_CONTROL = "private, max-age=3600, stale-while-revalidate=86400"
CATALOG_FALLBACK_SURROGATE_CONTROL = "max-age=3600, stale-while-revalidate=86400"
BOOTSTRAP_CACHE_CONTROL = "private, no-cache"
METADATA_CACHE_CONTROL = "private, max-age=30, stale-while-revalidate=120"
METADATA_SURROGATE_CONTROL = "max-age=30, stale-while-revalidate=120"
PRESETS_CACHE_CONTROL = "private, max-age=300, stale-while-revalidate=600"
PRESETS_SURROGATE_CONTROL = "max-age=300, stale-while-revalidate=600"
SYNC_STATUS_CACHE_CONTROL = "private, max-age=30, stale-while-revalidate=15"
SYNC_STATUS_SURROGATE_CONTROL = "max-age=30, stale-while-revalidate=15"
EXTENTS_CACHE_CONTROL = "private, max-age=15, stale-while-revalidate=30"
EXTENTS_SURROGATE_CONTROL = "max-age=15, stale-while-revalidate=30"
REALTIME_SEED_CACHE_CONTROL = "private, max-age=10"
REALTIME_SEED_SURROGATE_CONTROL = "max-age=10"
SERVICE_VARY = "x-fastly-service-id, x-service-id"
VOLATILE_TELEMETRY_KEYS = frozenset(
    {
        "_section_timings",
        "_debug_queries",
        "_debug_calls",
        "_debug_sqlite",
        "_debug_postgres",
        "_response_cache",
        "_is_cached",
    }
)


def current_build_sha() -> str | None:
    """Return the running build SHA when injected via environment, else None."""
    for name in ("FLA_BUILD_SHA", "BUILD_SHA", "GIT_SHA"):
        value = (os.getenv(name) or "").strip()
        if value:
            return value
    return None


def catalog_cache_control(version_param: str | None) -> str:
    """Return immutable Cache-Control only when ?v matches the running build SHA."""
    build_sha = current_build_sha()
    if version_param and build_sha and version_param.strip() == build_sha:
        return CATALOG_IMMUTABLE_CACHE_CONTROL
    return CATALOG_FALLBACK_CACHE_CONTROL


def is_fresh_request(request: Request | None) -> bool:
    """Return True when the caller opts out of caching via ?fresh=true."""
    if request is None:
        return False
    query_params = getattr(request, "query_params", None)
    if not isinstance(query_params, Mapping):
        return False
    raw = str(query_params.get("fresh") or "").strip().lower()
    return raw in ("true", "1")


def _encode_payload(payload: Any, *, by_alias: bool = True, exclude_unset: bool = False) -> Any:
    if isinstance(payload, BaseModel):
        return payload.model_dump(mode="json", by_alias=by_alias, exclude_unset=exclude_unset)
    if isinstance(payload, list) and any(isinstance(item, BaseModel) for item in payload):
        return [
            item.model_dump(mode="json", by_alias=by_alias, exclude_unset=exclude_unset)
            if isinstance(item, BaseModel)
            else jsonable_encoder(item)
            for item in payload
        ]
    return jsonable_encoder(payload)


def _canonical_json_bytes(encoded: Any) -> bytes:
    return json.dumps(
        encoded,
        sort_keys=True,
        separators=(",", ":"),
        ensure_ascii=False,
        allow_nan=False,
    ).encode("utf-8")


def compute_etag(
    payload: Any,
    *,
    by_alias: bool = True,
    exclude_unset: bool = False,
    exclude_keys: frozenset[str] | None = None,
) -> str:
    """Compute a strong quoted SHA-256 ETag over canonical JSON bytes."""
    encoded = _encode_payload(payload, by_alias=by_alias, exclude_unset=exclude_unset)
    if exclude_keys and isinstance(encoded, dict):
        encoded = {k: v for k, v in encoded.items() if k not in exclude_keys}
    digest = hashlib.sha256(_canonical_json_bytes(encoded)).hexdigest()
    return f'"{digest}"'


def _split_if_none_match(header_value: str) -> list[str]:
    parts: list[str] = []
    buf: list[str] = []
    in_quotes = False
    escaped = False
    for ch in header_value:
        if escaped:
            buf.append(ch)
            escaped = False
        elif ch == "\\" and in_quotes:
            buf.append(ch)
            escaped = True
        elif ch == '"':
            buf.append(ch)
            in_quotes = not in_quotes
        elif ch == "," and not in_quotes:
            token = "".join(buf).strip()
            if token:
                parts.append(token)
            buf = []
        else:
            buf.append(ch)
    tail = "".join(buf).strip()
    if tail:
        parts.append(tail)
    return parts


def if_none_match_matches(header_value: str | None, etag: str) -> bool:
    """Return True if an If-None-Match header matches etag per RFC 9110 weak comparison."""
    if not header_value:
        return False
    target = etag.strip()
    if target.startswith("W/"):
        target = target[2:].strip()
    for token in _split_if_none_match(header_value):
        if token == "*":
            return True
        candidate = token[2:].strip() if token.startswith("W/") else token
        if candidate == target:
            return True
    return False


def _header_value(request: Request | None, name: str) -> str | None:
    if request is None:
        return None
    req_headers = getattr(request, "headers", None)
    if req_headers is None:
        return None
    value = req_headers.get(name)
    if value is None and isinstance(req_headers, Mapping):
        lower = name.lower()
        for k, v in req_headers.items():
            if str(k).lower() == lower:
                return str(v)
    return str(value) if value is not None else None


def surrogate_control_from_cache_control(cache_control: str) -> str:
    """Strip browser-only private directive for a matching Surrogate-Control value."""
    parts = [part.strip() for part in cache_control.split(",") if part.strip()]
    filtered = [part for part in parts if part.lower() != "private"]
    return ", ".join(filtered) if filtered else NO_STORE_SURROGATE_CONTROL


def cached_json_response(
    request: Request | None,
    payload: Any,
    *,
    cache_control: str,
    surrogate_control: str | None = None,
    surrogate_key: str | None = None,
    vary: str | None = None,
    by_alias: bool = True,
    exclude_unset: bool = False,
    etag_exclude_keys: frozenset[str] | None = VOLATILE_TELEMETRY_KEYS,
    status_code: int = 200,
) -> Response:
    """Serialize payload as canonical JSON with ETag/Cache-Control and 304 handling."""
    headers: dict[str, str] = {}
    if vary:
        headers["Vary"] = vary

    encoded = _encode_payload(payload, by_alias=by_alias, exclude_unset=exclude_unset)
    body_bytes = _canonical_json_bytes(encoded)

    if is_fresh_request(request):
        headers["Cache-Control"] = NO_STORE_CACHE_CONTROL
        headers["Surrogate-Control"] = NO_STORE_SURROGATE_CONTROL
        return Response(
            content=body_bytes,
            status_code=status_code,
            media_type="application/json",
            headers=headers,
        )

    if etag_exclude_keys and isinstance(encoded, dict):
        hash_bytes = _canonical_json_bytes({k: v for k, v in encoded.items() if k not in etag_exclude_keys})
    else:
        hash_bytes = body_bytes
    etag = f'"{hashlib.sha256(hash_bytes).hexdigest()}"'

    headers["ETag"] = etag
    headers["Cache-Control"] = cache_control
    if surrogate_control is not None:
        headers["Surrogate-Control"] = surrogate_control
    if surrogate_key:
        headers["Surrogate-Key"] = surrogate_key

    if if_none_match_matches(_header_value(request, "if-none-match"), etag):
        return Response(status_code=304, headers=headers)

    return Response(
        content=body_bytes,
        status_code=status_code,
        media_type="application/json",
        headers=headers,
    )
