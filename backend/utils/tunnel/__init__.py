"""Direct-mode share manager + analyst session orchestration.

Singleton ``TunnelManager`` owns:
- the registered public HTTPS endpoint (direct-mode only)
- in-memory ``AnalystSession`` dict (rehydrated from ``share_db`` at
  startup)
- sliding-window login rate limiters (per client IP and per submitted email)
- session timeout enforcement (2h idle / 24h absolute)
- multi-device boot (one active session per invite at a time, unless the
  invite opts into shared logins via ``allow_concurrent_sessions``)
- direct-mode state persistence so a backend restart re-arms the public
  endpoint automatically

Use :func:`get_tunnel_manager` to access the singleton.
"""

from __future__ import annotations

import hashlib
import logging
import os
import re
import secrets
import threading
from dataclasses import asdict, dataclass, field
from datetime import UTC, datetime
from urllib.parse import urlsplit, urlunsplit

from backend.core import share_db
from backend.core.product_role import compatibility_pii_policy, parse_invitable_role
from backend.provision.opaque_names import public_host_for_domain
from backend.utils.date_utils import iso_z_now, parse_iso_utc
from backend.utils.rate_limit import SlidingWindowLimiter, normalize_rate_limit_ip

logger = logging.getLogger(__name__)

IDLE_TIMEOUT_S = 2 * 60 * 60
ABSOLUTE_TIMEOUT_S = 24 * 60 * 60

LOGIN_FAILURE_WINDOW_S = 60
LOGIN_FAILURE_THRESHOLD = 5
LOGIN_LOCKOUT_S = 5 * 60
MAX_TRACKED_IPS = 10000
# Per-email lockout bounds passcode guessing by a client that rotates (or
# spoofs) its IP past the per-IP limiter. It also lets anyone who knows an
# analyst's email lock that email out for EMAIL_LOGIN_LOCKOUT_S, so it is looser
# than the per-IP limit.
EMAIL_LOGIN_FAILURE_WINDOW_S = 15 * 60
EMAIL_LOGIN_FAILURE_THRESHOLD = 10
EMAIL_LOGIN_LOCKOUT_S = 15 * 60
MAX_TRACKED_LOGIN_EMAILS = 10000
CLAIM_RATE_LIMIT = 10
CLAIM_RATE_WINDOW_S = 60.0
OAUTH_RATE_LIMIT = 20
OAUTH_RATE_WINDOW_S = 60.0

_UA_RE = re.compile(r"(Chrome|Firefox|Safari|Edge|OPR)/(\d+)")
_OS_RE = re.compile(r"(Macintosh|Mac OS X|Windows|Linux|X11|iPhone|iPad|Android)")


def compute_fingerprint(headers: dict[str, str]) -> str:
    """Narrowed SHA-256 over browser family + major version + OS family."""
    ua = headers.get("user-agent", "") or headers.get("User-Agent", "") or ""
    browser_match = _UA_RE.search(ua)
    os_match = _OS_RE.search(ua)
    parts = [
        browser_match.group(1) if browser_match else "unknown-browser",
        browser_match.group(2) if browser_match else "0",
        os_match.group(1) if os_match else "unknown-os",
    ]
    return hashlib.sha256("|".join(parts).encode("utf-8")).hexdigest()


@dataclass
class AnalystSession:
    session_id: str
    invite_id: str
    name: str
    email: str
    ip_address: str
    user_agent: str
    fingerprint_signature: str
    pii_policy: dict
    query_window_hours: int | None
    query_start_time: str | None
    query_end_time: str | None
    login_time: str
    last_active_time: str
    role: str = "analyst"
    last_activity: str | None = None
    tos_pending: bool = False
    service_ids: list[str] = field(default_factory=list)
    auth_method: str = "passcode"
    oauth_provider: str | None = None

    def to_dict(self) -> dict:
        return asdict(self)

    @classmethod
    def from_row(cls, row: dict) -> AnalystSession:
        return cls(
            session_id=row["session_id"],
            invite_id=row["invite_id"],
            name=row["name"],
            email=row["email"],
            ip_address=row["ip_address"],
            user_agent=row["user_agent"],
            fingerprint_signature=row["fingerprint_signature"],
            role=parse_invitable_role(row.get("role"), pii_policy=row.get("pii_policy")).value,
            pii_policy=compatibility_pii_policy(
                parse_invitable_role(row.get("role"), pii_policy=row.get("pii_policy"))
            ),
            query_window_hours=row.get("query_window_hours"),
            query_start_time=row.get("query_start_time"),
            query_end_time=row.get("query_end_time"),
            login_time=row["login_time"],
            last_active_time=row["last_active_time"],
            last_activity=row.get("last_activity"),
            tos_pending=row.get("tos_pending", False),
            service_ids=row.get("service_ids", []),
            auth_method=row.get("auth_method", "passcode"),
            oauth_provider=row.get("oauth_provider"),
        )


@dataclass
class TunnelState:
    public_endpoint: str | None = None
    started_at: str | None = None
    forward_port: int = 3000


def _state_file_path() -> str:
    from backend.config import DATA_DIR

    return str(DATA_DIR / "tunnel_state.json")


def persist_direct_state(state: TunnelState) -> None:
    """Persist the minimum fields needed to restore direct-mode on restart."""
    try:
        import json

        with open(_state_file_path(), "w") as f:
            json.dump(
                {
                    "public_endpoint": state.public_endpoint,
                    "forward_port": state.forward_port,
                },
                f,
            )
    except Exception:
        logger.exception("[tunnel] failed to persist direct-mode state")


def persist_stopped_state(state: TunnelState) -> None:
    """Persist an explicit stop so restart cannot fall back to legacy config."""
    try:
        import json

        with open(_state_file_path(), "w") as f:
            json.dump(
                {
                    "public_endpoint": None,
                    "forward_port": state.forward_port,
                    "stopped": True,
                    "disabled_at": iso_z_now(),
                },
                f,
            )
    except Exception:
        logger.exception("[tunnel] failed to persist stopped state")


def _normalize_public_endpoint(endpoint: str) -> str:
    parsed = urlsplit(endpoint)
    if not parsed.hostname:
        return endpoint
    host = public_host_for_domain(parsed.hostname)
    if host == parsed.hostname:
        return endpoint
    userinfo = ""
    if parsed.username is not None:
        userinfo = parsed.username
        if parsed.password is not None:
            userinfo += f":{parsed.password}"
        userinfo += "@"
    port = f":{parsed.port}" if parsed.port is not None else ""
    return urlunsplit((parsed.scheme, f"{userinfo}{host}{port}", parsed.path, parsed.query, parsed.fragment))


def restore_direct_state(state: TunnelState) -> bool:
    """Reload persisted direct-mode state into ``state`` in-place.

    Returns ``True`` iff a public_endpoint was successfully restored.
    """
    try:
        import json

        db_enabled: bool | None = None
        db_endpoint: str | None = None
        try:
            db_enabled = share_db.get_sharing_enabled(bypass_cache=True)
            if db_enabled is False:
                return False
            db_endpoint = share_db.get_sharing_public_endpoint(bypass_cache=True)
        except Exception:
            logger.debug("restore_direct_state: db sharing_enabled check failed (ignored)", exc_info=True)

        path = _state_file_path()
        if not os.path.exists(path):
            if db_enabled is True and db_endpoint and db_endpoint.lower().startswith("https://"):
                state.public_endpoint = _normalize_public_endpoint(db_endpoint)
                state.forward_port = 3000
                state.started_at = iso_z_now()
                logger.info("[tunnel] restored direct-mode share state from share_db for %s", state.public_endpoint)
                return True
            try:
                from backend import config

                for cfg in config.list_configs():
                    rf = cfg.get("remote_frontend")
                    if isinstance(rf, dict) and rf.get("domain_name"):
                        domain = public_host_for_domain(rf["domain_name"].strip())
                        state.public_endpoint = f"https://{domain}"
                        state.forward_port = 3000
                        state.started_at = iso_z_now()
                        logger.info(
                            "[tunnel] restored direct-mode share state from remote_frontend config for %s",
                            state.public_endpoint,
                        )
                        return True
            except Exception:
                logger.debug("restore_direct_state: step failed (ignored)", exc_info=True)
            return False
        with open(path) as f:
            data = json.load(f)
        if data.get("stopped") is True:
            return False
        endpoint = data.get("public_endpoint")
        if not endpoint:
            return False
        state.public_endpoint = _normalize_public_endpoint(endpoint)
        state.forward_port = data.get("forward_port", 3000)
        state.started_at = iso_z_now()
        logger.info("[tunnel] restored direct-mode share state for %s", state.public_endpoint)
        return True
    except Exception:
        logger.exception("[tunnel] failed to restore direct-mode state")
        return False


class TunnelCapacityError(Exception):
    """Raised by :meth:`TunnelManager.create_session` when ``cap`` is at capacity.

    Carries the observed count so the caller can build the same
    ``capacity_exceeded`` error body it used before this was atomic.
    """

    def __init__(self, current: int, cap: int) -> None:
        super().__init__(f"session capacity exceeded: {current} >= {cap}")
        self.current = current
        self.cap = cap


class TunnelManager:
    """Process-wide singleton. Use ``get_tunnel_manager()`` to access."""

    def __init__(self) -> None:
        self._lock = threading.RLock()
        self._sessions: dict[str, AnalystSession] = {}
        self._rate_limiter = _LoginRateLimiter()
        self._email_login_limiter = SlidingWindowLimiter(
            window_s=EMAIL_LOGIN_FAILURE_WINDOW_S, max_keys=MAX_TRACKED_LOGIN_EMAILS, fail_open_on_overflow=True
        )
        self._claim_limiter = SlidingWindowLimiter(window_s=CLAIM_RATE_WINDOW_S, max_keys=MAX_TRACKED_IPS)
        self._oauth_limiter = SlidingWindowLimiter(window_s=OAUTH_RATE_WINDOW_S, max_keys=MAX_TRACKED_IPS)
        self._state = TunnelState()
        restore_direct_state(self._state)
        self._known_public_endpoint: str | None = self._state.public_endpoint
        if self._known_public_endpoint is None:
            try:
                self._known_public_endpoint = share_db.get_sharing_public_endpoint(bypass_cache=True)
            except Exception:
                logger.debug("TunnelManager.__init__: known_public_endpoint lookup failed (ignored)", exc_info=True)
        # Observability counters. In-memory only; reset on process restart.
        # `_heartbeat_unauth_count` increments every time /api/share/heartbeat
        # returns 401/403, i.e. every time an analyst gets bounced to the
        # login page. Lets the admin distinguish "session expired naturally"
        # from "tunnel died" without parsing the audit log.
        # `_tunnel_uptime_history` stores past sharing-session durations so
        # the admin can spot flakiness even before the current share is
        # stopped.
        self._heartbeat_unauth_count: int = 0
        self._tunnel_uptime_history: list[dict] = []  # [{started, ended, duration_s}]

    def rehydrate_sessions(self) -> int:
        """Reload persisted sessions from share_db and prune expired rows.

        Returns count rehydrated (after pruning). Called at startup so a
        uvicorn --reload bounce doesn't log every analyst out.
        """
        kept = 0
        rows = share_db.get_all_sessions()
        now = datetime.now(UTC)
        with self._lock:
            for row in rows:
                login = parse_iso_utc(row["login_time"])
                last = parse_iso_utc(row["last_active_time"])
                if login is None or last is None:
                    share_db.delete_session(row["session_id"])
                    continue
                if (now - login).total_seconds() > ABSOLUTE_TIMEOUT_S:
                    share_db.log_share_audit_event(
                        event_type="SESSION_TIMEOUT",
                        email=row.get("email"),
                        ip_address=row.get("ip_address", "0.0.0.0"),
                        details="expired during backend restart (absolute lifetime)",
                    )
                    share_db.delete_session(row["session_id"])
                    continue
                if (now - last).total_seconds() > IDLE_TIMEOUT_S:
                    share_db.log_share_audit_event(
                        event_type="SESSION_TIMEOUT",
                        email=row.get("email"),
                        ip_address=row.get("ip_address", "0.0.0.0"),
                        details="expired during backend restart (idle)",
                    )
                    share_db.delete_session(row["session_id"])
                    continue
                session = AnalystSession.from_row(row)
                session.service_ids = share_db.get_remote_invite_services(row["invite_id"])
                self._sessions[session.session_id] = session
                kept += 1
        return kept

    def _rehydrate_row(self, row: dict) -> AnalystSession | None:
        try:
            rehydrated = AnalystSession.from_row(row)
            rehydrated.service_ids = share_db.get_remote_invite_services(row["invite_id"])
            return rehydrated
        except Exception:
            logger.exception("[tunnel] failed to rehydrate session row")
            return None

    def get_session(self, session_id: str | None) -> AnalystSession | None:
        if not session_id:
            return None
        if self._sync_share_state_from_db() is False:
            return None
        try:
            db_row = share_db.get_session(session_id)
        except Exception:
            db_row = None
        with self._lock:
            if db_row is None:
                self._sessions.pop(session_id, None)
                return None
            cached = self._sessions.get(session_id)
            if cached is not None:
                return cached
            rehydrated = self._rehydrate_row(db_row)
            if rehydrated is not None:
                self._sessions[session_id] = rehydrated
            return rehydrated

    def list_sessions(self) -> list[AnalystSession]:
        with self._lock:
            return list(self._sessions.values())

    def active_session_count(self) -> int:
        with self._lock:
            return len(self._sessions)

    def create_session(
        self,
        *,
        invite: dict,
        ip_address: str,
        user_agent: str,
        headers: dict[str, str],
        cap: int | None = None,
    ) -> AnalystSession:
        """Register a new session, booting any existing one for the same invite.

        If ``cap`` is given, the capacity check and the session insert happen
        under the SAME lock acquisition, closing a TOCTOU window where two
        concurrent logins (valid credentials, an invite with
        ``allow_concurrent_sessions``, or two distinct invites) could both
        observe ``active_session_count() < cap`` and both proceed, transiently
        overshooting the configured cap. Raises :class:`TunnelCapacityError` instead of inserting when at capacity —
        callers that previously pre-checked ``active_session_count() >= cap``
        themselves should pass ``cap`` here instead and drop that check.
        """
        invite_id = invite["id"]
        with self._lock:
            if cap is not None and len(self._sessions) >= cap:
                raise TunnelCapacityError(len(self._sessions), cap)
            # Multi-device boot — single-seat invites only. When the invite opts
            # into shared logins (allow_concurrent_sessions), skip the boot so
            # several analysts can be active under one invite at once (still
            # bounded by the global max_concurrent_analyst_sessions cap the
            # caller enforces).
            if not invite.get("allow_concurrent_sessions"):
                booted = [s for s in self._sessions.values() if s.invite_id == invite_id]
                for prev in booted:
                    self._sessions.pop(prev.session_id, None)
                    try:
                        share_db.delete_session(prev.session_id)
                        share_db.log_share_audit_event(
                            event_type="SESSION_BOOT",
                            email=prev.email,
                            ip_address=prev.ip_address,
                            details="concurrent login booted previous session",
                        )
                    except Exception:
                        logger.exception("[tunnel] failed to record SESSION_BOOT for %s", prev.session_id)
                try:
                    share_db.delete_sessions_for_invite(invite_id)
                except Exception:
                    logger.exception("[tunnel] failed to delete cross-pod sessions for invite %s", invite_id)

            now = iso_z_now()
            session = AnalystSession(
                session_id=secrets.token_urlsafe(32),
                invite_id=invite_id,
                name=invite.get("name", ""),
                email=invite.get("email", ""),
                ip_address=ip_address,
                user_agent=user_agent,
                fingerprint_signature=compute_fingerprint(headers),
                role=parse_invitable_role(invite.get("role"), pii_policy=invite.get("pii_policy")).value,
                pii_policy=compatibility_pii_policy(
                    parse_invitable_role(invite.get("role"), pii_policy=invite.get("pii_policy"))
                ),
                query_window_hours=invite.get("query_window_hours"),
                query_start_time=invite.get("query_start_time"),
                query_end_time=invite.get("query_end_time"),
                login_time=now,
                last_active_time=now,
                last_activity=None,
                service_ids=invite.get("service_ids", []) or [],
                auth_method=invite.get("auth_method", "passcode"),
                oauth_provider=invite.get("oauth_provider"),
            )
            self._sessions[session.session_id] = session
            try:
                share_db.upsert_session(session.to_dict())
            except Exception:
                logger.exception("[tunnel] failed to persist new session")
            return session

    def touch_session(
        self,
        session_id: str,
        *,
        last_activity: str | None = None,
        action: str | None = None,
        new_ip: str | None = None,
        new_ua: str | None = None,
        bump_active: bool = True,
    ) -> bool:
        """Bump ``last_active_time`` (and optionally last_activity / ip).

        ``bump_active=False`` updates the row (e.g. a roamed ``new_ip``) WITHOUT
        resetting the idle clock. A network IP change is not user activity — and
        on a rotating-egress proxy (per-request NAT) it fires on nearly every
        request, so bumping there would defeat the idle timeout regardless of
        the X-User-Active gate.
        """
        act = last_activity if last_activity is not None else action
        with self._lock:
            session = self._sessions.get(session_id)
            if session is None:
                return False
            if bump_active:
                session.last_active_time = iso_z_now()
            if act is not None:
                session.last_activity = act
            if new_ip is not None and new_ip != session.ip_address:
                session.ip_address = new_ip
            if new_ua is not None and new_ua != session.user_agent:
                session.user_agent = new_ua
            snap_ip = session.ip_address
            snap_ua = session.user_agent
            snap_active = session.last_active_time
            snap_act = session.last_activity
        try:
            updated = share_db.update_session_activity(
                session_id,
                ip_address=snap_ip,
                user_agent=snap_ua,
                last_active_time=snap_active,
                last_activity=snap_act,
            )
            if not updated:
                with self._lock:
                    self._sessions.pop(session_id, None)
                return False
        except Exception:
            logger.exception("[tunnel] failed to persist touched session %s", session_id[:8])
        return True

    def validate_session(self, session_id: str | None) -> AnalystSession | None:
        """Return the session iff it's still valid; otherwise evict + None.

        Verifies idle + absolute timeouts and that the linked invite is still
        unrevoked and unexpired. Re-syncs the mutable permission fields from
        the current invite so an admin who tightens an analyst's
        ``pii_policy`` / ``query_window_hours`` / ``query_start_time`` /
        ``query_end_time`` / ``service_ids`` sees those bounds enforced on
        the very next request (rather than waiting for the session to
        naturally time out).
        """
        if not session_id:
            return None
        if self._sync_share_state_from_db() is False:
            return None
        try:
            db_row = share_db.get_session(session_id)
        except Exception:
            logger.debug("[tunnel] on-demand session lookup failed for %s", session_id[:8], exc_info=True)
            db_row = None
        with self._lock:
            if db_row is None:
                self._sessions.pop(session_id, None)
                return None
            session = self._sessions.get(session_id)
            if session is None:
                session = self._rehydrate_row(db_row)
                if session is None:
                    return None
                self._sessions[session_id] = session
            now = datetime.now(UTC)
            login = parse_iso_utc(session.login_time)
            last = parse_iso_utc(session.last_active_time)
            if login is None or last is None:
                self._evict(session, reason="invalid timestamp", event="SESSION_TIMEOUT")
                return None
            if (now - login).total_seconds() > ABSOLUTE_TIMEOUT_S:
                self._evict(session, reason="24h absolute lifetime", event="SESSION_TIMEOUT")
                return None
            if (now - last).total_seconds() > IDLE_TIMEOUT_S:
                self._evict(session, reason="2h idle", event="SESSION_TIMEOUT")
                return None

            invite = share_db.get_remote_invite(session.invite_id)
            if invite is None or invite.get("revoked"):
                self._evict(session, reason="invite revoked or removed", event="SESSION_BOOT")
                return None
            if invite.get("expires_at") and invite["expires_at"] < iso_z_now():
                self._evict(session, reason="invite expired", event="SESSION_TIMEOUT")
                return None

            # ADR-028: Re-sync mutable invite permissions via key-presence so explicit null revocations take effect on the next request
            refreshed_role = parse_invitable_role(invite.get("role"), pii_policy=invite.get("pii_policy"))
            session.role = refreshed_role.value
            session.pii_policy = compatibility_pii_policy(refreshed_role)
            session.query_window_hours = invite.get("query_window_hours")
            session.query_start_time = invite.get("query_start_time")
            session.query_end_time = invite.get("query_end_time")
            if "service_ids" in invite:
                fresh_service_ids = invite["service_ids"]
                session.service_ids = list(fresh_service_ids) if fresh_service_ids is not None else []
            # Auth-method display fields aren't persisted to remote_sessions, so
            # a session rehydrated after a restart defaults to 'passcode' — re-sync
            # from the invite here so the Sessions tab is accurate on next request.
            session.auth_method = invite.get("auth_method", "passcode")
            session.oauth_provider = invite.get("oauth_provider")

            tos = share_db.get_latest_tos()
            session.tos_pending = bool(
                tos and (invite.get("tos_accepted_at") is None or (invite.get("tos_version") or "") != tos["version"])
            )
            return session

    def boot_session(self, session_id: str, *, reason: str = "admin boot") -> bool:
        with self._lock:
            session = self._sessions.get(session_id)
            if session is not None:
                self._evict(session, reason=reason, event="SESSION_BOOT")
                return True
        try:
            row = share_db.get_session(session_id)
        except Exception:
            row = None
        if row is None:
            return False
        try:
            share_db.delete_session(session_id)
        except Exception:
            logger.exception("[tunnel] failed to delete cross-pod session %s", session_id[:8])
        try:
            share_db.log_share_audit_event(
                event_type="SESSION_BOOT",
                email=row.get("email"),
                ip_address=row.get("ip_address") or "0.0.0.0",
                details=reason,
            )
        except Exception:
            logger.exception("[tunnel] failed to audit cross-pod SESSION_BOOT")
        return True

    def rotate_session_id(self, session_id: str) -> str | None:
        """Mint a fresh ``session_id`` for an existing session and persist it.

        Used at the TOS-acceptance boundary so the cookie value an attacker
        could have observed pre-acceptance (during the TOS-pending window)
        can no longer be replayed once the session is fully scoped. Returns
        the new session_id, or None if the old id no longer maps to a live
        session (caller should treat that as "the session expired between
        validate and rotate, ask the user to log in again").

        The session row is the same logical session — same invite, same
        login_time, same fingerprint, same IP whitelist — only the opaque
        identifier changes.
        """
        with self._lock:
            session = self._sessions.pop(session_id, None)
            if session is None:
                return None
            try:
                share_db.delete_session(session_id)
            except Exception:
                logger.exception("[tunnel] failed to delete old session row on rotate")
            new_id = secrets.token_urlsafe(32)
            session.session_id = new_id
            self._sessions[new_id] = session
            try:
                share_db.upsert_session(session.to_dict())
            except Exception:
                logger.exception("[tunnel] failed to persist rotated session")
            try:
                share_db.log_share_audit_event(
                    event_type="SESSION_ROTATED",
                    email=session.email,
                    ip_address=session.ip_address,
                    details="TOS-acceptance rotation",
                )
            except Exception:
                logger.exception("[tunnel] failed to write audit log on rotate")
            return new_id

    def boot_sessions_for_invite(self, invite_id: str, *, reason: str = "invite revoked") -> int:
        count = 0
        with self._lock:
            ids = [s.session_id for s in self._sessions.values() if s.invite_id == invite_id]
            for sid in ids:
                if self.boot_session(sid, reason=reason):
                    count += 1
        try:
            count += share_db.delete_sessions_for_invite(invite_id)
        except Exception:
            logger.exception("[tunnel] failed to delete DB sessions for invite %s", invite_id)
        return count

    def _evict(self, session: AnalystSession, *, reason: str, event: str) -> None:
        # Called under self._lock.
        self._sessions.pop(session.session_id, None)
        try:
            share_db.delete_session(session.session_id)
        except Exception:
            logger.exception("[tunnel] failed to delete session row")
        try:
            share_db.log_share_audit_event(
                event_type=event,
                email=session.email,
                ip_address=session.ip_address,
                details=reason,
            )
        except Exception:
            logger.exception("[tunnel] failed to write audit log on evict")

    def check_rate_limit(self, ip: str, email: str | None = None) -> tuple[bool, int]:
        """Return ``(locked, retry_after_s)`` for the client IP and, when given, the submitted email."""
        locked, remaining = self._rate_limiter.is_locked(normalize_rate_limit_ip(ip))
        email_key = _login_email_key(email)
        if email_key is None:
            return locked, remaining
        email_locked, email_remaining = self._email_login_limiter.is_locked(email_key)
        if not email_locked:
            return locked, remaining
        return True, max(remaining, email_remaining)

    def check_claim_rate_limit(self, ip: str) -> tuple[bool, int]:
        """Return ``(limited, retry_after_s)`` where ``limited=True`` rejects."""
        allowed, retry_after = self._claim_limiter.try_acquire_with_retry(
            normalize_rate_limit_ip(ip), max_events=CLAIM_RATE_LIMIT
        )
        return (not allowed), retry_after

    def check_oauth_rate_limit(self, ip: str) -> tuple[bool, int]:
        """Return ``(limited, retry_after_s)`` where ``limited=True`` rejects."""
        allowed, retry_after = self._oauth_limiter.try_acquire_with_retry(
            normalize_rate_limit_ip(ip), max_events=OAUTH_RATE_LIMIT
        )
        return (not allowed), retry_after

    def record_login_failure(self, ip: str, email: str | None) -> bool:
        """Count a failed login against the IP and the submitted email; return True if either newly locked."""
        norm_ip = normalize_rate_limit_ip(ip)
        triggered = self._rate_limiter.record_failure(norm_ip)
        if triggered:
            self._audit_lockout(email, ip, f"too many failures within {LOGIN_FAILURE_WINDOW_S}s")
        email_key = _login_email_key(email)
        if email_key is not None and self._email_login_limiter.strike(
            email_key, threshold=EMAIL_LOGIN_FAILURE_THRESHOLD, lockout_s=EMAIL_LOGIN_LOCKOUT_S
        ):
            self._audit_lockout(email, ip, f"too many failures for this email within {EMAIL_LOGIN_FAILURE_WINDOW_S}s")
            triggered = True
        return triggered

    def _audit_lockout(self, email: str | None, ip: str, details: str) -> None:
        try:
            share_db.log_share_audit_event(event_type="LOCKOUT", email=email, ip_address=ip, details=details)
        except Exception:
            logger.exception("[tunnel] failed to write LOCKOUT audit log")

    def _sync_share_state_from_db(self, *, force: bool = False) -> bool | None:
        _ = force  # DB check is always authoritative (0ms stale window)
        try:
            db_enabled = share_db.get_sharing_enabled(bypass_cache=True)
            db_endpoint = share_db.get_sharing_public_endpoint(bypass_cache=True)
        except Exception:
            return None
        with self._lock:
            if db_endpoint:
                self._known_public_endpoint = db_endpoint
            if db_enabled is False:
                if self._state.public_endpoint is not None or self._sessions:
                    self._state.public_endpoint = None
                    self._state.started_at = None
                    self._sessions.clear()
                return False
            if db_enabled is True and self._state.public_endpoint is None and db_endpoint:
                self._state.public_endpoint = db_endpoint
                self._state.started_at = self._state.started_at or iso_z_now()
            return db_enabled

    @property
    def state(self) -> TunnelState:
        with self._lock:
            return self._state

    def is_sharing_active(self, *, sync_db: bool = True) -> bool:
        if sync_db and self._sync_share_state_from_db() is False:
            return False
        with self._lock:
            return bool(self._state.public_endpoint)

    def record_heartbeat_unauth(self) -> None:
        """Increment the heartbeat-rejection counter (called from /heartbeat 401)."""
        with self._lock:
            self._heartbeat_unauth_count += 1

    def get_rate_limit_snapshot(self) -> dict:
        return self._rate_limiter.snapshot()

    def get_telemetry(self) -> dict:
        """Snapshot of in-memory observability counters for the admin UI."""
        with self._lock:
            current_uptime_s: int | None = None
            if self._state.started_at:
                started = parse_iso_utc(self._state.started_at)
                current_uptime_s = (
                    max(0, int((datetime.now(UTC) - started).total_seconds())) if started is not None else None
                )
            return {
                "heartbeat_unauth_count": self._heartbeat_unauth_count,
                "current_uptime_s": current_uptime_s,
                "tunnel_uptime_history": list(self._tunnel_uptime_history[-20:]),
            }

    def public_url(self, *, sync_db: bool = True) -> str | None:
        if sync_db:
            self._sync_share_state_from_db()
        with self._lock:
            return self._state.public_endpoint

    def known_public_url(self, *, sync_db: bool = True) -> str | None:
        if sync_db:
            self._sync_share_state_from_db()
        with self._lock:
            return self._state.public_endpoint or self._known_public_endpoint

    def start_sharing(
        self,
        *,
        public_endpoint: str | None = None,
        forward_port: int = 3000,
    ) -> dict:
        """Start direct-mode sharing.

        Validates that ``public_endpoint`` is HTTPS (analyst cookies require
        ``secure=True``). Persists state so a backend restart re-arms the
        endpoint automatically.
        """
        if not public_endpoint:
            raise ValueError(
                "public_endpoint is required — provide either a hostname "
                "(https://logs.example.com) or an IP "
                "(https://203.0.113.42:8443)."
            )
        if not public_endpoint.lower().startswith("https://"):
            raise ValueError(
                "public_endpoint must use HTTPS — analyst cookies require secure=True. "
                "Front your hostname with TLS (Caddy, Cloudflare, Let's Encrypt) or, for "
                "IP-only mode, serve a self-signed cert."
            )

        with self._lock:
            self._state.public_endpoint = public_endpoint
            self._known_public_endpoint = public_endpoint
            self._state.forward_port = forward_port
            self._state.started_at = iso_z_now()
            persist_direct_state(self._state)

        try:
            share_db.set_sharing_enabled(True, public_endpoint=public_endpoint)
        except Exception:
            logger.exception("[tunnel] failed to persist sharing_enabled=True in share_db")
        try:
            share_db.log_share_audit_event(
                event_type="SHARE_START",
                email=None,
                ip_address="127.0.0.1",
                details=f"port={forward_port} endpoint={public_endpoint!r}",
            )
        except Exception:
            logger.exception("[tunnel] failed to write SHARE_START audit")
        return {"public_url": self.public_url(sync_db=False)}

    def stop_sharing(self) -> None:
        with self._lock:
            self._record_uptime_history(reason="stop")
            if self._state.public_endpoint:
                self._known_public_endpoint = self._state.public_endpoint
            self._state.public_endpoint = None
            self._state.started_at = None
            persist_stopped_state(self._state)
            ids = list(self._sessions.keys())
            for sid in ids:
                self.boot_session(sid, reason="sharing stopped")
        try:
            share_db.set_sharing_enabled(False)
            share_db.delete_all_sessions()
        except Exception:
            logger.exception("[tunnel] failed to persist sharing_enabled=False in share_db")
        try:
            share_db.log_share_audit_event(
                event_type="SHARE_STOP",
                email=None,
                ip_address="127.0.0.1",
                details=f"sessions booted: {len(ids)}",
            )
        except Exception:
            logger.exception("[tunnel] failed to write SHARE_STOP audit")

    def panic(self) -> dict:
        with self._lock:
            n = len(self._sessions)
            self._record_uptime_history(reason="panic")
            if self._state.public_endpoint:
                self._known_public_endpoint = self._state.public_endpoint
            for sid in list(self._sessions.keys()):
                self.boot_session(sid, reason="panic")
            self._state.public_endpoint = None
            self._state.started_at = None
            persist_stopped_state(self._state)
        try:
            share_db.set_sharing_enabled(False)
            db_booted = share_db.delete_all_sessions()
            n += db_booted
        except Exception:
            logger.exception("[tunnel] failed to persist panic state in share_db")
        try:
            share_db.log_share_audit_event(
                event_type="PANIC_TRIGGERED",
                email=None,
                ip_address="127.0.0.1",
                details=f"booted {n} sessions",
            )
        except Exception:
            logger.exception("[tunnel] failed to write PANIC audit")
        return {"sessions_booted": n}

    def _record_uptime_history(self, *, reason: str) -> None:
        """Append a completed-share duration to in-memory history. Caller holds lock."""
        if not self._state.started_at:
            return
        try:
            started = parse_iso_utc(self._state.started_at)
            if started is None:
                return
            ended = datetime.now(UTC)
            self._tunnel_uptime_history.append(
                {
                    "started_at": self._state.started_at,
                    "ended_at": iso_z_now(),
                    "duration_s": max(0, int((ended - started).total_seconds())),
                    "reason": reason,
                }
            )
            if len(self._tunnel_uptime_history) > 50:
                self._tunnel_uptime_history = self._tunnel_uptime_history[-50:]
        except Exception:
            logger.exception("[tunnel] could not record uptime history")


_singleton: TunnelManager | None = None
_singleton_lock = threading.Lock()


def get_tunnel_manager() -> TunnelManager:
    global _singleton
    if _singleton is None:
        with _singleton_lock:
            if _singleton is None:
                _singleton = TunnelManager()
    return _singleton


def build_share_live_payload() -> dict:
    """Compose the lean share-dashboard "live" payload — one source of truth
    shared by the ``/api/admin/share/live`` poll endpoint and the multiplexed
    admin event stream's ``share`` channel (``backend/routers/admin/events.py``).

    Lives here (not in the share router) so the admin-events router can import
    it without an import-linter ``routers.admin -> routers.share_admin`` edge.
    Pure in-memory tunnel-manager getters — no Postgres / ClickHouse / FOS — so it's
    cheap enough to sample per connection."""
    mgr = get_tunnel_manager()
    return {
        "sharing_active": mgr.is_sharing_active(sync_db=False),
        "public_url": mgr.public_url(sync_db=False),
        "active_session_count": mgr.active_session_count(),
        "rate_limits": mgr.get_rate_limit_snapshot(),
        "telemetry": mgr.get_telemetry(),
    }


def reset_for_tests() -> None:
    """Drop the singleton so each test starts fresh.

    Does NOT touch share_db persistence — ``restart`` tests need the
    persisted rows to still exist after the in-memory singleton is
    dropped (the autouse share-db fixture handles DB-level isolation by
    pointing at a fresh tmp_path each test).
    """
    global _singleton
    with _singleton_lock:
        _singleton = None


def _login_email_key(email: str | None) -> str | None:
    """Fixed-size limiter key for a submitted login email, matched case-insensitively like the invite lookup."""
    normalized = (email or "").strip().lower()
    if not normalized:
        return None
    return hashlib.sha256(normalized.encode()).hexdigest()


class _LoginRateLimiter(SlidingWindowLimiter):
    def __init__(self) -> None:
        super().__init__(window_s=LOGIN_FAILURE_WINDOW_S, max_keys=MAX_TRACKED_IPS)

    def snapshot(self) -> dict:  # type: ignore[override]
        counts, locks = super().snapshot()
        return {
            "failures": [{"ip": ip, "count": n, "window_s": LOGIN_FAILURE_WINDOW_S} for ip, n in counts.items()],
            "lockouts": [{"ip": ip, "remaining_s": rem} for ip, rem in locks.items()],
        }

    def record_failure(self, ip: str) -> bool:
        """Record a failure and return True if a NEW lockout was triggered."""
        return self.strike(ip, threshold=LOGIN_FAILURE_THRESHOLD, lockout_s=LOGIN_LOCKOUT_S)
