"""In-process FOS usage metering on botocore events: one usage-ledger row per HTTP attempt."""

from __future__ import annotations

import contextvars
import logging
import threading
import time
import urllib.parse
from typing import Any

from botocore.exceptions import ConnectTimeoutError, ReadTimeoutError

from backend.utils.telemetry.log_flusher import _submit_log_write

logger = logging.getLogger("backend.utils.telemetry.fos_metering")

# Per-call caller-hint override written into the ledger's caller column instead of
# ``boto3.<op>``. Paginators keep the token set for the whole paginate() iteration
# (backend/core/fos_client.py:_ProxyPaginatorShim).
_BOTO3_CALLER_HINT: contextvars.ContextVar[str | None] = contextvars.ContextVar("fos_boto3_caller_hint", default=None)

_HEALTH_CONTEXTS = ("/api/admin/health", "/api/health")
_pending = threading.local()


def _process_context(hint: str | None) -> str:
    try:
        from backend.utils.telemetry import get_process_context, get_process_context_with_fallback

        ctx = get_process_context() or ""
        if not ctx and hint not in ("ingest_download", "ingest_scan"):
            ctx = get_process_context_with_fallback() or ""
    except Exception:
        ctx = ""
    return ctx or f"untagged:{threading.current_thread().name}"


def _build_details(x_cache: str | None, caller: str) -> str:
    return " · ".join([x_cache, caller] if x_cache else [caller])


def _response_bytes(response_dict: dict) -> int:
    body = response_dict.get("body")
    if isinstance(body, bytes | bytearray):
        return len(body)
    try:
        return int((response_dict.get("headers") or {}).get("content-length") or 0)
    except (TypeError, ValueError):
        return 0


def install_fos_metering(client: Any, *, service_id: str, service: str, cdn_secret: str = "") -> None:
    """Meter every HTTP attempt `client` makes into the usage ledger as `service` ("FOS" or "CDN").

    On a CDN client, `cdn_secret` is sent as ``x-fastly-key``.
    """

    def _before_send(request: Any, event_name: str = "", **_kwargs: Any) -> None:
        hint = _BOTO3_CALLER_HINT.get()
        op = event_name.rsplit(".", 1)[-1].lower() if event_name else "unknown"
        if cdn_secret:
            request.headers["x-fastly-key"] = cdn_secret
        parts = urllib.parse.urlsplit(request.url)
        stack = getattr(_pending, "stack", None)
        if stack is None:
            stack = _pending.stack = []
        stack.append(
            (
                time.time(),
                request.method,
                parts.path,
                parts.query,
                hint or f"boto3.{op}",
                _process_context(hint),
            )
        )

    def _response_received(response_dict: dict | None = None, exception: Exception | None = None, **_kwargs: Any):
        stack = getattr(_pending, "stack", None)
        if not stack:
            return
        t0, method, path, query, caller, process_context = stack.pop()
        elapsed_ms = round((time.time() - t0) * 1000, 2)
        if response_dict is not None:
            code: int | None = response_dict.get("status_code")
            x_cache = (response_dict.get("headers") or {}).get("x-cache")
            nbytes = _response_bytes(response_dict)
        else:
            code = 504 if isinstance(exception, ConnectTimeoutError | ReadTimeoutError) else 502
            x_cache, nbytes = None, 0
        status = "OK" if code and 200 <= code < 300 else f"HTTP {code}"
        path_qs = f"{path}?{query}" if query else path
        billing_method = "LIST_OBJECTS_V2" if service == "FOS" and method == "GET" and "list-type=" in query else method
        _submit_log_write(
            service_id,
            {
                "method": billing_method,
                "path": path_qs,
                "bytes": nbytes,
                "status": status,
                "service": service,
                "details": _build_details(x_cache, caller),
                "caller": caller,
                "time_ms": elapsed_ms,
            },
            process_context,
        )
        if (
            service == "FOS"
            and method in ("GET", "HEAD")
            and process_context.startswith("api:")
            and not any(h in process_context for h in _HEALTH_CONTEXTS)
        ):
            logger.warning(
                "[fos-metering] dashboard context hitting FOS: %s %s ctx=%s", method, path_qs, process_context
            )

        from backend.utils.telemetry import build_cdn_miss_synth_details, is_full_miss

        if service == "CDN" and is_full_miss(x_cache):
            _submit_log_write(
                service_id,
                {
                    "method": "GET_OBJECT",
                    "path": path_qs,
                    "bytes": nbytes,
                    "status": status,
                    "service": "FOS",
                    "details": build_cdn_miss_synth_details(nbytes or None),
                    "caller": "cdn.miss",
                    "time_ms": elapsed_ms,
                },
                process_context,
            )

    client.meta.events.register("before-send.s3.*", _before_send)
    client.meta.events.register("response-received.s3.*", _response_received)
