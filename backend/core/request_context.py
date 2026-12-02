"""RequestContext — one object per request, owns everything per-request.

Design constraints (ADR-02):

- **No re-resolution mid-request.** ``service_id`` / ``source``
  resolved once at construction, fixed for the request lifetime.
- **Tenancy is structural.** A ``RequestContext`` cannot be obtained
  without passing through ``require_service_access`` enforcement first.
  No route ever needs to call it explicitly.
"""

from __future__ import annotations

import base64
import hashlib
import json
import logging
import os
import re
import secrets
import sys
import threading
from collections.abc import Mapping
from dataclasses import dataclass, field
from typing import TYPE_CHECKING, Annotated, Final, Protocol

from cryptography.exceptions import InvalidTag
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from fastapi import Depends, Header, HTTPException, Path, Query, Request

from backend import config as svcconfig
from backend.config import SERVICE_ID_PATTERN
from backend.core import fos_client as db
from backend.core.request_telemetry import RequestTelemetry

if TYPE_CHECKING:
    from backend.high_scale.ingest_controller import HighScaleService
    from backend.utils.remote_access import TimeBounds

# Ensure the root project directory (parent of backend/) is on sys.path so
# that the backend package is importable.
_ROOT = os.path.dirname(os.path.dirname(os.path.abspath(__file__)))
if _ROOT not in sys.path:
    sys.path.insert(0, _ROOT)

logger = logging.getLogger(__name__)

ServiceId = Annotated[str, Path(pattern=SERVICE_ID_PATTERN)]
ACTIVE_SERVICE_COOKIE: Final[str] = "fla.activeServiceId"
MAX_SERVICE_ID_LEN: Final[int] = 64
_SERVICE_ID_RE: Final[re.Pattern[str]] = re.compile(r"^[A-Za-z0-9_-]{1,64}$", re.ASCII)


def _is_valid_service_id(value: object) -> bool:
    return isinstance(value, str) and len(value) <= MAX_SERVICE_ID_LEN and bool(_SERVICE_ID_RE.fullmatch(value))


def _str_param(value: object) -> str | None:
    return value if isinstance(value, str) and value != "" else None


def _valid_cookie_service_id(request: Request) -> str | None:
    cookies = getattr(request, "cookies", None)
    if not isinstance(cookies, Mapping):
        return None
    raw = cookies.get(ACTIVE_SERVICE_COOKIE)
    return raw if _is_valid_service_id(raw) else None


# ── Service resolution ────────────────────────────────────────────────────────


def get_service_id(
    request: Request,
    service: str | None = Query(default=None),
    sid: str | None = Query(default=None, alias="service_id"),
    x_fastly_service_id: str | None = Header(default=None, alias="x-fastly-service-id"),
    x_service_id: str | None = Header(default=None, alias="x-service-id"),
) -> str | None:
    """Resolve the active service ID from headers, query params or the first configured service."""
    path_params = getattr(request, "path_params", None) or {}
    query_params = getattr(request, "query_params", None) or {}
    headers = getattr(request, "headers", None) or {}
    res_sid = (
        _str_param(path_params.get("service_id"))
        or _str_param(service)
        or _str_param(query_params.get("service") if not isinstance(service, str) and service is not None else None)
        or _str_param(sid)
        or _str_param(query_params.get("service_id") if not isinstance(sid, str) and sid is not None else None)
        or _str_param(x_fastly_service_id)
        or _str_param(
            headers.get("x-fastly-service-id")
            if not isinstance(x_fastly_service_id, str) and x_fastly_service_id is not None
            else None
        )
        or _str_param(x_service_id)
        or _str_param(
            headers.get("x-service-id") if not isinstance(x_service_id, str) and x_service_id is not None else None
        )
    )
    if res_sid is not None:
        if not _is_valid_service_id(res_sid):
            return None
        if svcconfig.load_config(res_sid):
            return res_sid
        mapped = svcconfig.get_cdn_service_id_map().get(res_sid, res_sid)
        return mapped if _is_valid_service_id(mapped) else None

    cookie_sid = _valid_cookie_service_id(request)
    if cookie_sid:
        cookie_cfg = svcconfig.load_config(cookie_sid)
        resolved_cookie = cookie_sid if cookie_cfg else svcconfig.get_cdn_service_id_map().get(cookie_sid, cookie_sid)
        if _is_valid_service_id(resolved_cookie):
            analyst_session = getattr(getattr(request, "state", None), "analyst_session", None)
            if analyst_session is None or resolved_cookie in set(analyst_session.service_ids or []):
                resolved_cfg = cookie_cfg if resolved_cookie == cookie_sid else svcconfig.load_config(resolved_cookie)
                if resolved_cfg or svcconfig.get_active_service_id() is None:
                    return resolved_cookie

    active_sid = svcconfig.get_active_service_id()
    analyst_session = getattr(getattr(request, "state", None), "analyst_session", None)
    if analyst_session is not None:
        allowed_sids = [s for s in (analyst_session.service_ids or []) if _is_valid_service_id(s)]
        if active_sid not in set(allowed_sids):
            for cand_sid in allowed_sids:
                if svcconfig.load_config(cand_sid):
                    return cand_sid
            return allowed_sids[0] if allowed_sids else None
    return active_sid if _is_valid_service_id(active_sid) else None


def _resolve_source_or_400(service_id: str | None) -> dict:
    """Look up ``service_id``'s source dict, or raise 400 with the canonical
    ``no_service`` detail the frontend checks for."""
    if service_id:
        src = db.get_source_for_service(service_id)
        if src:
            return src
    raise HTTPException(
        status_code=400,
        detail={"error": "No active service configured. Please configure a service first.", "no_service": True},
    )


def get_source(service_id: str | None = Depends(get_service_id)) -> dict:
    """Return the source config dict for the active service.

    Raises 400 if no service is configured.
    """
    return _resolve_source_or_400(service_id)


# ── Tenant-scope enforcement (security) ─────────────


def _resolve_candidate_service_id(raw_sid: str) -> str:
    if svcconfig.load_config(raw_sid):
        return raw_sid
    return svcconfig.get_cdn_service_id_map().get(raw_sid, raw_sid)


def _request_service_candidates(request: Request) -> list[str]:
    path_params = getattr(request, "path_params", None) or {}
    query_params = getattr(request, "query_params", None) or {}
    headers = getattr(request, "headers", None) or {}
    raw_candidates = (
        path_params.get("service_id"),
        query_params.get("service_id"),
        query_params.get("service"),
        headers.get("x-service-id"),
        headers.get("x-fastly-service-id"),
    )
    return [c for c in raw_candidates if c]


def require_service_access(
    request: Request,
    service_id: str | None = Depends(get_service_id),
) -> str | None:
    """Reject the request with 403 if the caller (analyst session) does not
    have access to the requested ``service_id``."""
    analyst_session = getattr(request.state, "analyst_session", None)
    if analyst_session is None:
        return service_id  # admin / local — unrestricted
    allowed = set(analyst_session.service_ids or [])
    for raw_sid in _request_service_candidates(request):
        res_sid = _resolve_candidate_service_id(raw_sid)
        if res_sid not in allowed:
            raise HTTPException(
                status_code=403,
                detail={"error": "service_not_authorized", "service": raw_sid},
            )
        if service_id is None:
            service_id = res_sid
    if service_id is None:
        return next(iter(allowed), None)
    if service_id not in allowed:
        raise HTTPException(
            status_code=403,
            detail={"error": "service_not_authorized", "service": service_id},
        )

    return service_id


def require_admin(request: Request) -> None:
    """Reject analyst sessions and remote callers with 403 — admin-only endpoints."""
    analyst_session = getattr(request.state, "analyst_session", None)
    if analyst_session is not None or getattr(request.state, "is_remote", False) is True:
        raise HTTPException(
            status_code=403,
            detail={"error": "admin_only", "message": "This operation requires admin access."},
        )
    if (
        isinstance(request, Request)
        or getattr(request, "client", None) is not None
        or bool(getattr(request, "headers", None))
    ):
        from backend.utils.remote_access import is_request_remote

        if is_request_remote(request):
            raise HTTPException(
                status_code=403,
                detail={"error": "admin_only", "message": "This operation requires admin access."},
            )


class RangeWindowRequest(Protocol):
    """Structural type for request bodies that carry a (relative or absolute) window."""

    range_token: str | None
    anchor: str | None
    start_time: str | None
    end_time: str | None


@dataclass(slots=True)
class RequestContext:
    """Per-request context object held on ``request.state.ctx``."""

    service_id: str
    source: dict
    telemetry: RequestTelemetry
    analyst_session: object | None = None
    read_only: bool = True
    cached_temps: dict = field(default_factory=dict)
    time_bounds: TimeBounds | None = None

    @property
    def high_scale(self) -> HighScaleService | None:
        """The high-scale (ClickHouse) service registered for this request's service, if any."""
        from backend.high_scale.ingest_controller import get_high_scale_service_registry

        return get_high_scale_service_registry().resolve(self.service_id)

    def resolve_window(self, req: RangeWindowRequest) -> tuple[str | None, str | None]:
        """Resolve a request's scan window, then clamp it to the invite ceiling."""
        from backend import config as svcconfig
        from backend.utils.time_window import is_valid_range_token, resolve_window

        if is_valid_range_token(req.range_token):
            earliest_log_at = (
                svcconfig.get_status(self.source["name"]).get("earliest_log_at") if req.range_token == "auto" else None
            )
            resolved_start, resolved_end = resolve_window(req.range_token, req.anchor, earliest_log_at=earliest_log_at)
            return self.clamp(resolved_start, resolved_end)
        return self.clamp(req.start_time, req.end_time)

    def clamp(self, start: str | None, end: str | None) -> tuple[str | None, str | None]:
        """Clamp a request's start/end against this request's analyst window."""
        from backend.utils.remote_access import TimeBounds, clamp_or_400

        tb = self.time_bounds if self.time_bounds is not None else TimeBounds()
        return clamp_or_400(tb, start, end, analyst_session=self.analyst_session)


def _enforce_service_access(
    request: Request,
    service_id: str | None,
) -> str:
    """Inline service access enforcement during context construction."""
    candidates = _request_service_candidates(request)
    analyst_session = getattr(request.state, "analyst_session", None)
    if analyst_session is None:
        if not service_id and candidates:
            cand = _resolve_candidate_service_id(candidates[0])
            if _is_valid_service_id(cand):
                service_id = cand
        if not service_id:
            raise HTTPException(
                status_code=400,
                detail={"error": "no_service", "no_service": True},
            )
        return service_id

    allowed = set(analyst_session.service_ids or [])
    for raw_sid in candidates:
        res_sid = _resolve_candidate_service_id(raw_sid)
        if res_sid not in allowed:
            raise HTTPException(
                status_code=403,
                detail={"error": "service_not_authorized", "service": raw_sid},
            )
        if service_id is None:
            service_id = res_sid
    if service_id is None:
        chosen = next(iter(allowed), None)
        if chosen is None:
            raise HTTPException(
                status_code=400,
                detail={"error": "no_service", "no_service": True},
            )
        return chosen
    if service_id not in allowed:
        raise HTTPException(
            status_code=403,
            detail={"error": "service_not_authorized", "service": service_id},
        )
    return service_id


def build_request_context(
    request: Request,
    service_id: str | None = Depends(get_service_id),
):
    """FastAPI dependency that constructs (and yields) a RequestContext."""
    resolved_sid = _enforce_service_access(request, service_id)
    source = _resolve_source(resolved_sid)

    route = request.scope.get("route")
    route_template = getattr(route, "path", None) or request.url.path
    telemetry = RequestTelemetry(
        request_method=request.method,
        request_path=route_template,
    )
    telemetry.start_request()

    analyst_session = getattr(request.state, "analyst_session", None)
    from backend.utils.remote_access import get_analyst_time_bounds

    time_bounds = get_analyst_time_bounds(request)
    ctx = RequestContext(
        service_id=resolved_sid,
        source=source,
        telemetry=telemetry,
        analyst_session=analyst_session,
        read_only=True,
        time_bounds=time_bounds,
    )
    request.state.ctx = ctx

    try:
        yield ctx
    except HTTPException as exc:
        telemetry.end_request(status_code=exc.status_code)
        raise
    finally:
        telemetry.end_request()


def _resolve_source(service_id: str) -> dict:
    """Thin alias for :func:`_resolve_source_or_400`."""
    return _resolve_source_or_400(service_id)


# ── Opaque AES-GCM session-reference token (formerly backend.core.session_token) ──

NONCE_BYTES: Final[int] = 12
KEY_BYTES: Final[int] = 32  # AES-256
GCM_TAG_BYTES: Final[int] = 16
_ENV_SECRET: Final[str] = "SESSION_TOKEN_SECRET"


class SessionTokenError(Exception):
    """Raised when a session token is malformed, tampered with, minted for a
    different service, or sealed under a key this process no longer holds."""


_key: bytes | None = None
_key_lock = threading.Lock()


def _resolve_key() -> bytes:
    """Lazily resolve (and cache) the 32-byte AES key."""
    global _key
    if _key is None:
        with _key_lock:
            if _key is None:
                env = os.getenv(_ENV_SECRET, "").strip()
                if env:
                    _key = hashlib.sha256(env.encode("utf-8")).digest()
                else:
                    fallback = ""
                    for fallback_name in ("HIGH_SCALE_CURSOR_SECRET", "CURSOR_SECRET"):
                        cand = os.getenv(fallback_name, "").strip()
                        if cand:
                            fallback = cand
                            break
                    if fallback:
                        _key = hashlib.sha256(b"fla-session-token-v1:" + fallback.encode("utf-8")).digest()
                    else:
                        logger.warning(
                            "[session_token] %s is unset; falling back to per-process ephemeral key",
                            _ENV_SECRET,
                        )
                        _key = secrets.token_bytes(KEY_BYTES)
    return _key


def _b64url_encode(data: bytes) -> str:
    """Base64URL without padding — URL/JSON-safe, RFC 4648 §5."""
    return base64.urlsafe_b64encode(data).rstrip(b"=").decode("ascii")


def _b64url_decode(s: str) -> bytes:
    pad = "=" * (-len(s) % 4)
    return base64.urlsafe_b64decode((s + pad).encode("ascii"))


def seal_aes_gcm(key: bytes, payload: object, aad: bytes) -> str:
    """JSON-serialize and seal ``payload`` with AES-256-GCM + ``aad`` into a base64url token."""
    raw = json.dumps(payload, separators=(",", ":")).encode("utf-8")
    nonce = os.urandom(NONCE_BYTES)
    ciphertext = AESGCM(key).encrypt(nonce, raw, aad)
    return _b64url_encode(nonce + ciphertext)


def unseal_aes_gcm(key: bytes, token: str, aad: bytes, error_cls: type[Exception]) -> object:
    """Inverse of :func:`seal_aes_gcm`, raising ``error_cls`` on any decode or AEAD error."""
    try:
        raw = _b64url_decode(token)
    except Exception as e:
        raise error_cls(f"base64url decode failed: {e}") from e
    if len(raw) < NONCE_BYTES + GCM_TAG_BYTES:
        raise error_cls(f"token too short: {len(raw)} bytes")
    nonce, ciphertext = raw[:NONCE_BYTES], raw[NONCE_BYTES:]
    try:
        plaintext = AESGCM(key).decrypt(nonce, ciphertext, aad)
    except InvalidTag as e:
        raise error_cls("AEAD verification failed") from e
    try:
        return json.loads(plaintext)
    except (ValueError, TypeError) as e:
        raise error_cls(f"payload decode failed: {e}") from e


def seal_session_token(
    ip: str,
    ja4: str | None,
    session_start: str,
    session_end: str,
    *,
    service_id: str,
) -> str:
    """Seal a session identity tuple into an opaque token bound to ``service_id``."""
    return seal_aes_gcm(_resolve_key(), [ip, ja4, session_start, session_end], service_id.encode("utf-8"))


def open_session_token(token: str, *, service_id: str) -> tuple[str, str | None, str, str]:
    """Inverse of :func:`seal_session_token`. Returns ``(ip, ja4, start, end)``."""
    decoded = unseal_aes_gcm(_resolve_key(), token, service_id.encode("utf-8"), SessionTokenError)
    if not isinstance(decoded, list) or len(decoded) != 4:
        raise SessionTokenError("payload decode failed: expected 4 elements")
    ip, ja4, start, end = decoded
    return str(ip), (str(ja4) if ja4 is not None else None), str(start), str(end)


def verify_session_token(token: str, service_id: str = "") -> tuple[str, str | None] | None:
    """Compatibility helper returning ``(ip, ja4)`` or ``None`` on invalid token."""
    try:
        ip, ja4, _start, _end = open_session_token(token, service_id=service_id)
        return ip, ja4
    except SessionTokenError:
        return None
