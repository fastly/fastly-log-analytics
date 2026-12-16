"""Global remote-share store: connection, schema, TOS, settings, sessions, audit, invites, passcode, and validation."""

from __future__ import annotations

import hashlib
import hmac
import ipaddress
import json
import logging
import os
import re
import secrets
import urllib.parse
import uuid
from datetime import UTC, datetime, timedelta
from typing import Annotated, Any, Literal

from argon2 import PasswordHasher
from argon2.exceptions import InvalidHash, VerifyMismatchError
from cryptography.hazmat.primitives.ciphers.aead import AESGCM
from pydantic import (
    AfterValidator,
    BaseModel,
    BeforeValidator,
    ConfigDict,
    Field,
    StrictStr,
    TypeAdapter,
    ValidationError,
)

from backend.core.metadata.base import close_all_pg_connections, get_pg_thread_connection
from backend.core.product_role import ProductRole, compatibility_pii_policy, parse_invitable_role
from backend.utils.bounded_cache import _MISSING, BoundedTTLCache, CacheRegistry
from backend.utils.date_utils import iso_z, iso_z_now

logger = logging.getLogger(__name__)

_TOS_CACHE: BoundedTTLCache[str, dict[str, Any] | None] = BoundedTTLCache(
    maxsize=4, ttl_seconds=30.0, name="share_db.tos"
)
_SETTINGS_CACHE: BoundedTTLCache[str, str | None] = BoundedTTLCache(
    maxsize=32, ttl_seconds=30.0, name="share_db.settings"
)
CacheRegistry.register("share_db.tos", _TOS_CACHE)
CacheRegistry.register("share_db.settings", _SETTINGS_CACHE)


def get_global_share_con() -> Any:
    return get_pg_thread_connection()


def close_all_connections() -> None:
    close_all_pg_connections()


def _transaction(con: Any) -> Any:
    # Pooled Postgres connections are autocommit, so their `with con:` is a no-op.
    return con.transaction() if hasattr(con, "transaction") else con


def _exec_rowcount(sql: str, params: tuple[Any, ...], *, con: Any = None) -> bool:
    c = con or get_global_share_con()
    cur = c.execute(sql, params)
    c.commit()
    return (cur.rowcount or 0) > 0


_SCHEMA = [
    """CREATE TABLE IF NOT EXISTS remote_invites (
        id TEXT PRIMARY KEY, name TEXT NOT NULL, email TEXT NOT NULL, passcode TEXT NOT NULL,
        expires_at TEXT, ip_whitelist TEXT, pii_policy TEXT NOT NULL DEFAULT '{"mask_ips": false}',
        role TEXT,
        query_window_hours INTEGER, query_start_time TEXT, query_end_time TEXT,
        created_at TEXT NOT NULL, revoked INTEGER NOT NULL DEFAULT 0,
        tos_accepted_at TEXT, tos_version TEXT, allow_concurrent_sessions INTEGER NOT NULL DEFAULT 0,
        auth_method TEXT NOT NULL DEFAULT 'passcode', oauth_provider TEXT, oauth_subject TEXT
    )""",
    "CREATE INDEX IF NOT EXISTS idx_remote_invites_email ON remote_invites(email)",
    """CREATE TABLE IF NOT EXISTS invite_services (
        invite_id TEXT NOT NULL, service_id TEXT NOT NULL,
        PRIMARY KEY (invite_id, service_id),
        FOREIGN KEY (invite_id) REFERENCES remote_invites(id) ON DELETE CASCADE
    )""",
    "CREATE INDEX IF NOT EXISTS idx_invite_services_invite_id ON invite_services(invite_id)",
    """CREATE TABLE IF NOT EXISTS remote_share_audit_logs (
        id INTEGER PRIMARY KEY AUTOINCREMENT, timestamp TEXT NOT NULL,
        event_type TEXT NOT NULL, email TEXT, ip_address TEXT NOT NULL, details TEXT NOT NULL
    )""",
    "CREATE INDEX IF NOT EXISTS idx_remote_share_audit_logs_timestamp ON remote_share_audit_logs(timestamp)",
    "CREATE INDEX IF NOT EXISTS idx_remote_share_audit_logs_event_email ON remote_share_audit_logs(event_type, email, timestamp)",
    "CREATE TABLE IF NOT EXISTS share_settings (key TEXT PRIMARY KEY, value TEXT NOT NULL)",
    """CREATE TABLE IF NOT EXISTS remote_sessions (
        session_id TEXT PRIMARY KEY, invite_id TEXT NOT NULL, name TEXT NOT NULL, email TEXT NOT NULL,
        ip_address TEXT NOT NULL, user_agent TEXT NOT NULL, fingerprint_signature TEXT NOT NULL,
        pii_policy TEXT NOT NULL, role TEXT, query_window_hours INTEGER, query_start_time TEXT, query_end_time TEXT,
        login_time TEXT NOT NULL, last_active_time TEXT NOT NULL, last_activity TEXT,
        FOREIGN KEY (invite_id) REFERENCES remote_invites(id) ON DELETE CASCADE
    )""",
    """CREATE TABLE IF NOT EXISTS remote_invite_claim_tokens (
        token TEXT PRIMARY KEY, invite_id TEXT NOT NULL, created_at TEXT NOT NULL,
        expires_at TEXT NOT NULL, claimed_at TEXT, claimed_from_ip TEXT,
        FOREIGN KEY (invite_id) REFERENCES remote_invites(id) ON DELETE CASCADE
    )""",
    "CREATE TABLE IF NOT EXISTS share_tos_versions (version TEXT PRIMARY KEY, text TEXT NOT NULL, published_at TEXT NOT NULL)",
]
LATEST_VERSION = 5


def get_latest_tos(*, con: Any = None) -> dict | None:
    use_cache = con is None and "PYTEST_CURRENT_TEST" not in os.environ
    if use_cache:
        cached = _TOS_CACHE.get("latest", _MISSING)
        if cached is not _MISSING:
            return dict(cached) if isinstance(cached, dict) else None
    con = con or get_global_share_con()
    row = con.execute(
        "SELECT version, text, published_at FROM share_tos_versions ORDER BY published_at DESC, version DESC LIMIT 1"
    ).fetchone()
    res = dict(row) if row else None
    if use_cache:
        _TOS_CACHE["latest"] = dict(res) if res is not None else None
    return res


def publish_tos_version(version: str, text: str, *, con: Any = None) -> None:
    con = con or get_global_share_con()
    if con.execute("SELECT 1 FROM share_tos_versions WHERE version=?", (version,)).fetchone() is not None:
        return
    con.execute(
        "INSERT INTO share_tos_versions(version, text, published_at) VALUES(?, ?, ?)", (version, text, iso_z_now())
    )
    con.commit()
    _TOS_CACHE.clear()


MAX_CONCURRENT_ANALYST_SESSIONS_KEY = "max_concurrent_analyst_sessions"
SHARE_AUDIT_RETENTION_DAYS_KEY = "share_audit_retention_days"
SHARING_ENABLED_KEY = "sharing_enabled"
SHARING_PUBLIC_ENDPOINT_KEY = "sharing_public_endpoint"


def get_setting(key: str, default: str | None = None, *, con: Any = None) -> str | None:
    use_cache = con is None and "PYTEST_CURRENT_TEST" not in os.environ
    if use_cache:
        cached = _SETTINGS_CACHE.get(key, _MISSING)
        if cached is not _MISSING:
            return cached if cached is not None else default
    con = con or get_global_share_con()
    row = con.execute("SELECT value FROM share_settings WHERE key=?", (key,)).fetchone()
    val = row["value"] if row else None
    if use_cache:
        _SETTINGS_CACHE[key] = val
    return val if val is not None else default


def set_setting(key: str, value: str, *, con: Any = None) -> None:
    con = con or get_global_share_con()
    con.execute(
        "INSERT INTO share_settings(key, value) VALUES(?, ?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
        (key, str(value)),
    )
    con.commit()
    _SETTINGS_CACHE.clear()


def get_max_concurrent_sessions(*, con: Any = None) -> int:
    raw = get_setting(MAX_CONCURRENT_ANALYST_SESSIONS_KEY, "10", con=con)
    try:
        return max(1, int(raw or "10"))
    except (TypeError, ValueError):
        return 10


def _read_setting_uncached(key: str, *, con: Any = None) -> str | None:
    c = con or get_global_share_con()
    row = c.execute("SELECT value FROM share_settings WHERE key=?", (key,)).fetchone()
    val = row["value"] if row else None
    if con is None:
        _SETTINGS_CACHE[key] = val
    return val


def get_sharing_enabled(*, bypass_cache: bool = False, con: Any = None) -> bool | None:
    raw = (
        _read_setting_uncached(SHARING_ENABLED_KEY, con=con)
        if bypass_cache
        else get_setting(SHARING_ENABLED_KEY, None, con=con)
    )
    if raw is None:
        return None
    return str(raw).strip().lower() in ("1", "true", "yes", "on")


def get_sharing_public_endpoint(*, bypass_cache: bool = False, con: Any = None) -> str | None:
    raw = (
        _read_setting_uncached(SHARING_PUBLIC_ENDPOINT_KEY, con=con)
        if bypass_cache
        else get_setting(SHARING_PUBLIC_ENDPOINT_KEY, None, con=con)
    )
    cleaned = (raw or "").strip()
    return cleaned or None


def set_sharing_enabled(enabled: bool, *, public_endpoint: str | None = None, con: Any = None) -> None:
    set_setting(SHARING_ENABLED_KEY, "1" if enabled else "0", con=con)
    if public_endpoint and public_endpoint.strip():
        set_setting(SHARING_PUBLIC_ENDPOINT_KEY, public_endpoint.strip(), con=con)


def upsert_session(session: dict, *, con: Any = None) -> None:
    con = con or get_global_share_con()
    con.execute(
        """INSERT INTO remote_sessions(
            session_id, invite_id, name, email, ip_address, user_agent,
            fingerprint_signature, pii_policy, role, query_window_hours,
            query_start_time, query_end_time, login_time, last_active_time, last_activity)
           VALUES (?,?,?,?,?,?,?,?,?,?,?,?,?,?,?)
           ON CONFLICT(session_id) DO UPDATE SET
            ip_address=excluded.ip_address, user_agent=excluded.user_agent,
            role=excluded.role, pii_policy=excluded.pii_policy,
            query_window_hours=excluded.query_window_hours,
            query_start_time=excluded.query_start_time, query_end_time=excluded.query_end_time,
            last_active_time=excluded.last_active_time, last_activity=excluded.last_activity""",
        (
            session["session_id"],
            session["invite_id"],
            session["name"],
            session["email"],
            session["ip_address"],
            session["user_agent"],
            session["fingerprint_signature"],
            json.dumps(session.get("pii_policy") or {}, separators=(",", ":")),
            session.get("role"),
            session.get("query_window_hours"),
            session.get("query_start_time"),
            session.get("query_end_time"),
            session["login_time"],
            session["last_active_time"],
            session.get("last_activity"),
        ),
    )
    con.commit()


def delete_session(session_id: str, *, con: Any = None) -> None:
    _exec_rowcount("DELETE FROM remote_sessions WHERE session_id=?", (session_id,), con=con)


def update_session_activity(
    session_id: str,
    *,
    ip_address: str,
    user_agent: str,
    last_active_time: str,
    last_activity: str | None,
    con: Any = None,
) -> bool:
    """Update mutable activity fields on an EXISTING session row without ever resurrecting deleted rows."""
    return _exec_rowcount(
        """UPDATE remote_sessions
              SET ip_address = ?,
                  user_agent = ?,
                  last_active_time = ?,
                  last_activity = ?
            WHERE session_id = ?""",
        (ip_address, user_agent, last_active_time, last_activity, session_id),
        con=con,
    )


def delete_sessions_for_invite(invite_id: str, *, con: Any = None) -> int:
    c = con or get_global_share_con()
    cur = c.execute("DELETE FROM remote_sessions WHERE invite_id=?", (invite_id,))
    c.commit()
    return int(cur.rowcount or 0)


def delete_all_sessions(*, con: Any = None) -> int:
    c = con or get_global_share_con()
    cur = c.execute("DELETE FROM remote_sessions")
    c.commit()
    return int(cur.rowcount or 0)


_JSON_DICT_ADAPTER: TypeAdapter[dict[str, Any]] = TypeAdapter(dict[str, Any])


def _parse_json_dict(v: Any, default: dict[str, Any]) -> dict[str, Any]:
    return (
        _JSON_DICT_ADAPTER.validate_json(v)
        if isinstance(v, (str, bytes)) and v
        else (v if isinstance(v, dict) else dict(default))
    )


class _SessionRowModel(BaseModel):
    model_config = ConfigDict(extra="allow")
    role: str | None = None
    pii_policy: Annotated[dict[str, Any], BeforeValidator(lambda v: _parse_json_dict(v, {}))] = Field(
        default_factory=dict
    )

    def model_post_init(self, __context: Any) -> None:
        role = parse_invitable_role(self.role, pii_policy=self.pii_policy)
        self.role = role.value
        self.pii_policy = compatibility_pii_policy(role)


def get_session(session_id: str, *, con: Any = None) -> dict | None:
    con = con or get_global_share_con()
    row = con.execute("SELECT * FROM remote_sessions WHERE session_id=?", (session_id,)).fetchone()
    return _SessionRowModel.model_validate(dict(row)).model_dump() if row is not None else None


def get_all_sessions(*, con: Any = None) -> list[dict]:
    con = con or get_global_share_con()
    return [
        _SessionRowModel.model_validate(dict(r)).model_dump()
        for r in con.execute("SELECT * FROM remote_sessions").fetchall()
    ]


def log_share_audit_event(
    *, event_type: str, email: str | None, ip_address: str, details: str, con: Any = None
) -> None:
    con = con or get_global_share_con()
    con.execute(
        "INSERT INTO remote_share_audit_logs(timestamp, event_type, email, ip_address, details) VALUES (?, ?, ?, ?, ?)",
        (iso_z_now(), event_type, email, ip_address or "0.0.0.0", details),
    )
    con.commit()


def get_share_audit_logs(
    limit: int = 200,
    *,
    event_type: str | None = None,
    email_substr: str | None = None,
    since: str | None = None,
    until: str | None = None,
    con: Any = None,
) -> list[dict]:
    con = con or get_global_share_con()
    clauses: list[str] = []
    params: list[Any] = []
    for col, op, val in (
        ("event_type", "=", event_type),
        ("email", "LIKE", f"%{email_substr}%" if email_substr else None),
        ("timestamp", ">=", since),
        ("timestamp", "<=", until),
    ):
        if val:
            clauses.append(f"{col} {op} ?")
            params.append(val)
    where = f" WHERE {' AND '.join(clauses)}" if clauses else ""
    params.append(int(limit))
    rows = con.execute(
        f"SELECT * FROM remote_share_audit_logs{where} ORDER BY id DESC LIMIT ?", tuple(params)
    ).fetchall()
    return [dict(r) for r in rows]


_LOGIN_SUCCESS_EVENTS = ("LOGIN_SUCCESS", "LOGIN_SUCCESS_OAUTH")


def get_last_login_by_email(*, con: Any = None) -> dict[str, str]:
    con = con or get_global_share_con()
    placeholders = ",".join("?" * len(_LOGIN_SUCCESS_EVENTS))
    rows = con.execute(
        f"SELECT lower(email) AS email_lc, MAX(timestamp) AS last_login_at FROM remote_share_audit_logs "
        f"WHERE event_type IN ({placeholders}) AND email IS NOT NULL GROUP BY lower(email)",
        _LOGIN_SUCCESS_EVENTS,
    ).fetchall()
    return {r["email_lc"]: r["last_login_at"] for r in rows if r["email_lc"]}


def purge_old_audit_logs(retention_days: int = 90, *, con: Any = None) -> int:
    con = con or get_global_share_con()
    cutoff = iso_z(datetime.now(UTC) - timedelta(days=int(retention_days)))
    cur = con.execute("DELETE FROM remote_share_audit_logs WHERE timestamp < ?", (cutoff,))
    con.commit()
    return cur.rowcount or 0


def purge_stale_share_records(max_idle_session_days: int = 30, *, con: Any = None) -> dict[str, int]:
    con = con or get_global_share_con()
    now_iso = iso_z_now()
    session_cutoff = iso_z(datetime.now(UTC) - timedelta(days=int(max_idle_session_days)))
    deleted_tokens = (
        con.execute("DELETE FROM remote_invite_claim_tokens WHERE expires_at < ?", (now_iso,)).rowcount or 0
    )
    deleted_invites = (
        con.execute("DELETE FROM remote_invites WHERE expires_at IS NOT NULL AND expires_at < ?", (now_iso,)).rowcount
        or 0
    )
    deleted_sessions = (
        con.execute("DELETE FROM remote_sessions WHERE last_active_time < ?", (session_cutoff,)).rowcount or 0
    )
    con.commit()
    return {
        "deleted_claim_tokens": deleted_tokens,
        "deleted_expired_invites": deleted_invites,
        "deleted_stale_sessions": deleted_sessions,
    }


def purge_all_share_records(
    audit_retention_days: int = 90, max_idle_session_days: int = 30, *, con: Any = None
) -> dict[str, int]:
    con = con or get_global_share_con()
    deleted_audit = purge_old_audit_logs(retention_days=audit_retention_days, con=con)
    stale_res = purge_stale_share_records(max_idle_session_days=max_idle_session_days, con=con)
    return {
        "deleted_audit_logs": deleted_audit,
        "deleted_expired_invites": stale_res["deleted_expired_invites"],
        "deleted_stale_sessions": stale_res["deleted_stale_sessions"],
        "deleted_claim_tokens": stale_res["deleted_claim_tokens"],
        "audit_retention_days": audit_retention_days,
        "max_idle_session_days": max_idle_session_days,
    }


_NAME_RE = re.compile(r"^[\w .,'\-]{1,80}$", re.UNICODE)
_EMAIL_RE = re.compile(r"^[A-Za-z0-9._%+\-]+@[A-Za-z0-9.\-]+\.[A-Za-z]{2,}$")
IP_FAMILY_KEYS = frozenset({"ip", "client_ip", "ip_address", "remote_addr"})
EXTRA_IP_PII_KEYS = frozenset(
    {
        "c_ip",
        "x-forwarded-for",
        "x_forwarded_for",
        "true-client-ip",
        "true_client_ip",
        "fastly-client-ip",
        "fastly_client_ip",
    }
)
SESSION_ID_KEYS = frozenset({"cookie_session", "cid", "client_id", "edge_sid", "sid", "session_id"})
CMCD_SESSION_ALIAS_KEYS = frozenset({"cmcd_session", "cmcd_sid", "cmcd_cid"})
from backend.core.catalog import get_catalog_pii_field_ids

PII_IP_KEYS = IP_FAMILY_KEYS | EXTRA_IP_PII_KEYS | get_catalog_pii_field_ids("ip") | frozenset({"oip"})
PII_SESSION_KEYS = SESSION_ID_KEYS | get_catalog_pii_field_ids("session")
SAVED_VIEW_PII_FILTER_KEYS = PII_IP_KEYS | PII_SESSION_KEYS
SHARED_PII_KEYS = SAVED_VIEW_PII_FILTER_KEYS
_NONWORD_RE = re.compile(r"[^\w]")
_NONWORD_UNDERSCORE_RE = re.compile(r"[^\w]+")
_PII_IP_NONWORD_KEYS = frozenset(_NONWORD_RE.sub("", k) for k in PII_IP_KEYS)
_PII_SESSION_NONWORD_KEYS = frozenset(_NONWORD_RE.sub("", k) for k in PII_SESSION_KEYS)
_CMCD_SESSION_ALIAS_NONWORD_KEYS = frozenset(_NONWORD_RE.sub("", k) for k in CMCD_SESSION_ALIAS_KEYS)
CONSOLE_EXTRA_SESSION_PII_KEYS: frozenset[str] = (
    PII_SESSION_KEYS
    | CMCD_SESSION_ALIAS_KEYS
    | frozenset(
        {
            "authorization",
            "proxy_authorization",
            "cookie",
            "set_cookie",
            "x_api_key",
            "api_key",
            "access_token",
            "x_access_token",
            "id_token",
            "refresh_token",
            "auth_token",
            "x_auth_token",
            "csrf_token",
            "xsrf_token",
            "x_csrf_token",
            "x_xsrf_token",
            "session",
            "session_token",
            "x_session_id",
            "x_session_token",
            "cmcd.sid",
            "cmcd.cid",
            "cmcd.session",
            "x_cookie",
            "x_authorization",
            "bearer_token",
            "session_cookie",
        }
    )
)
CONSOLE_EXTRA_IP_PII_KEYS: frozenset[str] = PII_IP_KEYS | frozenset(
    {
        "origin_ip",
        "cf_connecting_ip",
        "cf_connecting_ipv6",
        "connecting_ip",
        "connecting_ipv6",
        "x_real_ip",
        "x_client_ip",
        "x_cluster_client_ip",
        "x_original_forwarded_for",
        "x_forwarded_client_ip",
        "forwarded",
        "forwarded_for",
        "src_ip",
        "remote_ip",
        "peer_ip",
        "x_ip",
    }
)
CONSOLE_EXTRA_MAP_MASKED_KEYS: tuple[str, ...] = tuple(
    sorted(CONSOLE_EXTRA_SESSION_PII_KEYS | CONSOLE_EXTRA_IP_PII_KEYS)
)
_CONSOLE_EXTRA_SESSION_NONWORD = frozenset(re.sub(r"[^a-z0-9]+", "", k.lower()) for k in CONSOLE_EXTRA_SESSION_PII_KEYS)
_CONSOLE_EXTRA_IP_NONWORD = frozenset(re.sub(r"[^a-z0-9]+", "", k.lower()) for k in CONSOLE_EXTRA_IP_PII_KEYS)
_CONSOLE_PII_WS_PY_CHARS = "\x00-\x1f \x7f\x85\u00a0\u1680\u180e\u2000-\u200d\u2028\u2029\u202f\u205f\u2060\u3000\ufeff"
_CONSOLE_PII_WS_STRIP_CHARS = (
    "".join(chr(c) for c in range(0x20))
    + " \x7f\x85\u00a0\u1680\u180e"
    + "".join(chr(c) for c in range(0x2000, 0x200E))
    + "\u2028\u2029\u202f\u205f\u2060\u3000\ufeff"
)
_CONSOLE_PII_CAMEL_IPV_RE = re.compile(r"IP[vV]([46])")
_CONSOLE_PII_CAMEL_RE_1 = re.compile(r"([a-z0-9])([A-Z])")
_CONSOLE_PII_CAMEL_RE_2 = re.compile(r"([A-Z]+)([A-Z][a-z])")
_CONSOLE_PII_SPLIT_OUTER_RE = re.compile(f"[\\[\\]/:;|,&=?{_CONSOLE_PII_WS_PY_CHARS}]+")
_CONSOLE_PII_SPLIT_ALL_RE = re.compile(f"[.\\[\\]/:;|,&=?{_CONSOLE_PII_WS_PY_CHARS}]+")
_CONSOLE_PII_BRACKET_STRIP_RE = re.compile(r"\[[^\[\]]*\]")
_CONSOLE_PII_IPV_RE = re.compile(r"([a-z_])ipv[46](?:_|$)")
_CONSOLE_AFFIX_PREFIX_RE = re.compile(
    r"^(?:(?:x_?)?filter_|_?cf_|(?:req|resp|request|response|bereq|beresp|obj)_http_|http_|(?:req|resp|request|response)_|headers?_|(?:raw|orig|original)_)+"
)
_CONSOLE_SUFFIX_RE = re.compile(r"(?:_v[0-9]+|_hash|_addr|_?[0-9]+)+$")


def _normalize_console_pii_unicode(value: str) -> str:
    return value.replace("\u0130", "I").replace("\u0307", "").replace("\u212a", "K")


def _strip_console_pii_brackets(value: str) -> str:
    cur = value
    while True:
        nxt = _CONSOLE_PII_BRACKET_STRIP_RE.sub("", cur)
        if nxt == cur:
            return cur
        cur = nxt


def classify_console_pii_key(
    raw_key: Any,
    *,
    array_elem_re: re.Pattern[str] | None = None,
) -> Literal["session", "ip"] | None:
    """Classify an arbitrary column/map/expression key as ``'session'``, ``'ip'``, or ``None``."""
    if not isinstance(raw_key, str) or not raw_key.strip(_CONSOLE_PII_WS_STRIP_CHARS):
        return None
    seeds = [raw_key]
    if array_elem_re is not None:
        for m_ae in array_elem_re.finditer(raw_key):
            if m_ae.group(1).strip(_CONSOLE_PII_WS_STRIP_CHARS):
                seeds.append(m_ae.group(1))
    candidates: list[str] = []
    for seed in seeds:
        low_seed = _normalize_console_pii_unicode(seed).strip(_CONSOLE_PII_WS_STRIP_CHARS).lower()
        if low_seed:
            candidates.append(low_seed)
        decoded = _normalize_console_pii_unicode(
            urllib.parse.unquote_to_bytes(urllib.parse.unquote_to_bytes(seed)).decode("utf-8", errors="replace")
        )
        raw_lower = decoded.strip(_CONSOLE_PII_WS_STRIP_CHARS).lower()
        camel_src = _CONSOLE_PII_CAMEL_IPV_RE.sub(r"Ipv\1", decoded)
        camel = (
            _CONSOLE_PII_CAMEL_RE_2.sub(r"\1_\2", _CONSOLE_PII_CAMEL_RE_1.sub(r"\1_\2", camel_src))
            .strip(_CONSOLE_PII_WS_STRIP_CHARS)
            .lower()
        )
        raw_unbrack = _strip_console_pii_brackets(raw_lower).strip(_CONSOLE_PII_WS_STRIP_CHARS)
        camel_unbrack = _strip_console_pii_brackets(camel).strip(_CONSOLE_PII_WS_STRIP_CHARS)
        for base in (raw_lower, camel, raw_unbrack, camel_unbrack):
            if base:
                candidates.append(base)
                candidates.extend(_CONSOLE_PII_SPLIT_OUTER_RE.split(base))
                candidates.extend(_CONSOLE_PII_SPLIT_ALL_RE.split(base))
    matched_ip = False
    for seg in candidates:
        if not seg:
            continue
        if seg in CONSOLE_EXTRA_SESSION_PII_KEYS:
            return "session"
        if seg in CONSOLE_EXTRA_IP_PII_KEYS:
            matched_ip = True
        canon = re.sub(r"[^a-z0-9]+", "_", seg).strip("_")
        nw_under = re.sub(r"[^a-z0-9_]+", "", seg)
        if not canon and not nw_under:
            continue
        ipv_norm = _CONSOLE_PII_IPV_RE.sub(r"\1ip_", canon).strip("_") if canon else ""
        affix_stripped = _CONSOLE_AFFIX_PREFIX_RE.sub("", ipv_norm).strip("_") if ipv_norm else ""
        no_suffix = _CONSOLE_SUFFIX_RE.sub("", ipv_norm).strip("_") if ipv_norm else ""
        stripped = _CONSOLE_SUFFIX_RE.sub("", affix_stripped).strip("_") if affix_stripped else ""
        nw_ipv = _CONSOLE_PII_IPV_RE.sub(r"\1ip_", nw_under) if nw_under else ""
        nw_affix = _CONSOLE_AFFIX_PREFIX_RE.sub("", nw_ipv).strip("_") if nw_ipv else ""
        nw_stripped = _CONSOLE_SUFFIX_RE.sub("", nw_affix).strip("_") if nw_affix else ""
        for cand in (canon, ipv_norm, affix_stripped, no_suffix, stripped, nw_affix, nw_stripped):
            if not cand:
                continue
            nw = cand.replace("_", "")
            if cand in CONSOLE_EXTRA_SESSION_PII_KEYS or nw in _CONSOLE_EXTRA_SESSION_NONWORD:
                return "session"
            if cand in CONSOLE_EXTRA_IP_PII_KEYS or nw in _CONSOLE_EXTRA_IP_NONWORD:
                matched_ip = True
    if matched_ip:
        return "ip"
    if is_saved_view_pii_key(raw_key):
        return "session"
    return None


_MAYBE_IP_RE = re.compile(r"[0-9A-Fa-f:.]+")
_BRACKET_PII_KEY_RE = re.compile(r"\[['\"`]?([^'\"`\]]+)['\"`]?\]")
_IDENT_TOKEN_RE = re.compile(r"[A-Za-z_][A-Za-z0-9_\-]*")
_UA_PROD_VER_RE = re.compile(
    r"(?<![/\w.?#&=-])(?:Mozilla|Chrome|Chromium|CriOS|Firefox|FxiOS|Safari|Version|Edg|EdgA|EdgiOS|OPR|AppleWebKit|Gecko|Mobile)"
    r"/\d+(?:\.\d+){1,3}\b",
    re.IGNORECASE,
)
_PCT_DELIM_HEX = r"(?:0[9AaDd]|2[0-9A-Fa-f]|3[AaBbCcDdEeFf]|40|5[BbCcDdEeFf]|60|7[BbCcDdEe])"
_PCT_DELIM_LB = (
    rf"(?:(?<=%{_PCT_DELIM_HEX})|(?<=%25{_PCT_DELIM_HEX})"
    rf"|(?<=%2525{_PCT_DELIM_HEX})|(?<=%252525{_PCT_DELIM_HEX}))"
)
_PCT_SAFE_GUARD = rf"(?:(?<!%)(?<!%25)(?<!%2525)(?<!%252525)|(?!{_PCT_DELIM_HEX}))"
_EMBEDDED_IPV4_RE = re.compile(
    rf"(?:(?<!\d)|{_PCT_DELIM_LB}){_PCT_SAFE_GUARD}(?:\d{{1,3}}\.){{3}}\d{{1,3}}(?![\d]|\.\d)"
)
_PCT_COLON_RE = re.compile(r"%(?:25){0,3}3[Aa]")
_PCT_IPV6_TS_PREFIX_RE = re.compile(r"^((?:\d{2}%(?:25){0,3}3[Aa]){3})(.+)$")
_PCT_IPV6_TOKEN_RE = re.compile(
    rf"(?:(?<![A-Za-z0-9])|{_PCT_DELIM_LB}){_PCT_SAFE_GUARD}"
    r"(?:[0-9A-Fa-f]{1,4})?"
    r"(?:%(?:25){0,3}3[Aa](?:[0-9A-Fa-f]{0,4}|(?:\d{1,3}\.){3}\d{1,3})){2,10}"
    r"(?![A-Za-z0-9]|\.\d)"
)
_EMBEDDED_IPV6_RE = re.compile(
    rf"(?:(?<![A-Za-z0-9])|{_PCT_DELIM_LB}){_PCT_SAFE_GUARD}(?:"
    r"(?:"
    r"(?:[A-Fa-f0-9]{1,4}:){6}(?:\d{1,3}\.){3}\d{1,3}"
    r"|(?:[A-Fa-f0-9]{1,4}:){1,5}:(?:[A-Fa-f0-9]{1,4}:){0,4}(?:\d{1,3}\.){3}\d{1,3}"
    r"|::(?:[A-Fa-f0-9]{1,4}:){0,5}(?:\d{1,3}\.){3}\d{1,3}"
    r")(?![A-Za-z0-9]|\.\d)"
    r"|(?:"
    r"[A-Fa-f0-9]{1,4}(?::[A-Fa-f0-9]{1,4}){2,7}"
    r"|(?:[A-Fa-f0-9]{1,4}:){1,7}:(?:[A-Fa-f0-9]{1,4}(?::[A-Fa-f0-9]{1,4}){0,5})?"
    r"|::(?:[A-Fa-f0-9]{1,4}(?::[A-Fa-f0-9]{1,4}){0,6})"
    r")(?![A-Za-z0-9]|\.\d|:(?!(?:[1-9]\d{1,4})(?![A-Za-z0-9]|\.\d|:(?:[A-Fa-f0-9]{1,4}(?![A-Za-z0-9])|:)))(?:[A-Fa-f0-9]{1,4}(?![A-Za-z0-9])|:))"
    r")"
)
_SAVED_VIEW_STRUCTURAL_KEYS = frozenset(
    {
        "logic",
        "operator",
        "op",
        "value",
        "values",
        "filters",
        "clauses",
        "conditions",
        "where",
        "rules",
        "timerange",
        "time_range",
        "start",
        "end",
        "service_id",
        "serviceid",
        "sort",
        "order",
        "limit",
    }
)


def _canon_pii_key(val: str) -> str:
    return _NONWORD_UNDERSCORE_RE.sub("_", val.strip()).strip("_").lower()


def _strip_filter_affixes(val: str) -> str:
    col = val
    for prefix in ("xfilter_", "filter_"):
        if col.startswith(prefix):
            col = col[len(prefix) :]
            break
    if col.startswith("_cf_"):
        col = col[4:]
    return col


def _pii_candidate_forms(cand: str) -> tuple[str, ...]:
    c = cand.strip().lower()
    if not c:
        return ()
    canon = _canon_pii_key(c)
    stripped_c = _strip_filter_affixes(c)
    stripped_canon = _strip_filter_affixes(canon)
    nw_c = _NONWORD_RE.sub("", stripped_c)
    nw_canon = _NONWORD_RE.sub("", stripped_canon)
    nw_first = _strip_filter_affixes(_NONWORD_RE.sub("", c))
    return (c, canon, stripped_c, stripped_canon, nw_c, nw_canon, nw_first)


def _classify_saved_view_pii_key(key: str) -> str | None:
    if not isinstance(key, str) or not key.strip():
        return None
    raw = key.strip().lower()
    candidates = [raw]
    for match in _BRACKET_PII_KEY_RE.finditer(raw):
        inner = match.group(1).strip().lower()
        if inner:
            candidates.append(inner)
    unbracketed = _BRACKET_PII_KEY_RE.sub("", raw)
    if "." in unbracketed:
        candidates.extend(seg.strip() for seg in unbracketed.split(".") if seg.strip())
    matched_ip = False
    for cand in candidates:
        for form in _pii_candidate_forms(cand):
            if not form:
                continue
            if (
                form in PII_SESSION_KEYS
                or form in _PII_SESSION_NONWORD_KEYS
                or form in CMCD_SESSION_ALIAS_KEYS
                or form in _CMCD_SESSION_ALIAS_NONWORD_KEYS
            ):
                return "session"
            if form in PII_IP_KEYS or form in _PII_IP_NONWORD_KEYS:
                matched_ip = True
    return "ip" if matched_ip else None


_SAVED_VIEW_RECURSE_CONTAINERS = frozenset(
    {
        "filters",
        "clauses",
        "conditions",
        "where",
        "rules",
        "and",
        "or",
        "not",
        "query",
        "query_filters",
        "filters_json",
        "_view_extras",
        "extras",
    }
)
_CLAUSE_FIELD_ATTRS: tuple[str, ...] = ("field", "field_name", "column", "col", "key", "dimension")
_CLAUSE_OP_SIBLINGS = frozenset(
    {
        "op",
        "operator",
        "value",
        "values",
        "val",
        "vals",
        "pattern",
        "match",
        "eq",
        "equals",
        "ne",
        "neq",
        "not_equals",
        "in",
        "nin",
        "not_in",
        "contains",
        "not_contains",
        "starts_with",
        "startswith",
        "ends_with",
        "endswith",
        "like",
        "ilike",
        "regex",
        "wildcard",
        "glob",
        "search",
        "gt",
        "gte",
        "lt",
        "lte",
        "between",
        "is_null",
        "not_null",
        "exists",
        "not_exists",
        "rhs",
        "right",
        "case_sensitive",
        "negate",
        "mode",
        "include",
        "exclude",
    }
)
_SAVED_VIEW_INSPECT_ATTRS: tuple[str, ...] = (
    "filters_json",
    "filters",
    "query_filters",
    "query",
    "_view_extras",
    "extras",
)


def is_saved_view_pii_key(key: str) -> bool:
    return _classify_saved_view_pii_key(key) is not None


def _extract_saved_view_filter_keys(filters_raw: Any) -> tuple[set[str], bool]:
    keys: set[str] = set()
    malformed = False

    def _collect_string(raw_str: str, *, structural: bool) -> None:
        nonlocal malformed
        stripped = raw_str.strip()
        if not stripped:
            return
        if stripped[0] in ("{", "["):
            try:
                parsed = json.loads(stripped)
            except (ValueError, TypeError):
                if structural:
                    for match in _BRACKET_PII_KEY_RE.finditer(stripped):
                        keys.add(match.group(1))
                    for tok in _IDENT_TOKEN_RE.findall(stripped):
                        keys.add(tok)
                    malformed = True
                return
            _collect(parsed, structural=structural)
            return
        if structural:
            try:
                parsed = json.loads(stripped)
            except (ValueError, TypeError):
                for match in _BRACKET_PII_KEY_RE.finditer(stripped):
                    keys.add(match.group(1))
                for tok in _IDENT_TOKEN_RE.findall(stripped):
                    keys.add(tok)
                malformed = True
                return
            _collect(parsed, structural=True)

    def _collect(node: Any, *, structural: bool = False) -> None:
        nonlocal malformed
        if node is None or node == "" or node == [] or node == {}:
            return
        if isinstance(node, str):
            _collect_string(node, structural=structural)
            return
        if isinstance(node, list):
            for item in node:
                _collect(item, structural=structural)
            return
        if isinstance(node, dict):
            has_clause_field = False
            has_op_sibling = any(isinstance(nk, str) and nk.strip().lower() in _CLAUSE_OP_SIBLINGS for nk in node)
            for nk, nv in node.items():
                if not isinstance(nk, str):
                    continue
                nkl = nk.strip().lower()
                if nkl in _CLAUSE_FIELD_ATTRS and isinstance(nv, str) and nv.strip():
                    keys.add(nv.strip())
                    has_clause_field = True
                elif nkl == "name" and has_op_sibling and isinstance(nv, str) and nv.strip():
                    keys.add(nv.strip())
                    has_clause_field = True

            for k, v in node.items():
                if not isinstance(k, str):
                    continue
                kl = k.strip().lower()
                if kl in _SAVED_VIEW_RECURSE_CONTAINERS:
                    _collect(v, structural=True)
                    continue
                if kl in _SAVED_VIEW_STRUCTURAL_KEYS:
                    if isinstance(v, (dict, list)):
                        _collect(v, structural=False)
                    elif isinstance(v, str) and v.strip().startswith(("{", "[")):
                        _collect_string(v, structural=False)
                    continue
                if not (has_clause_field and kl in (*_CLAUSE_FIELD_ATTRS, "name", *_CLAUSE_OP_SIBLINGS)):
                    if v not in (None, "", [], {}):
                        keys.add(k)
                if isinstance(v, (dict, list)):
                    _collect(v, structural=False)
                elif isinstance(v, str) and v.strip().startswith(("{", "[")):
                    _collect_string(v, structural=False)
            return
        if structural and not isinstance(node, (int, float, bool)):
            malformed = True

    _collect(filters_raw, structural=True)
    return keys, malformed


def saved_view_contains_pii(view: Any) -> bool:
    sources: list[Any] = []
    if isinstance(view, dict):
        for attr in _SAVED_VIEW_INSPECT_ATTRS:
            if attr in view and view.get(attr) is not None:
                sources.append(view.get(attr))
    else:
        for attr in _SAVED_VIEW_INSPECT_ATTRS:
            raw_val = getattr(view, attr, None)
            if raw_val is not None:
                sources.append(raw_val)
        model_extra = getattr(view, "model_extra", None)
        if isinstance(model_extra, dict):
            for attr in _SAVED_VIEW_INSPECT_ATTRS:
                if attr in model_extra and model_extra.get(attr) is not None:
                    sources.append(model_extra.get(attr))
    for src in sources:
        ek, em = _extract_saved_view_filter_keys(src)
        if em or any(is_saved_view_pii_key(k) for k in ek):
            return True
    return False


def filter_saved_views_for_pii(
    views: list[Any] | None,
    pii_policy: dict[str, Any] | None = None,
    *,
    mask_ips: bool | None = None,
) -> list[Any]:
    if not views:
        return []
    should_mask = mask_ips if mask_ips is not None else bool(pii_policy and pii_policy.get("mask_ips"))
    if not should_mask:
        return list(views)
    return [view for view in views if not saved_view_contains_pii(view)]


class InvalidNameError(ValueError):
    pass


class InvalidEmailError(ValueError):
    pass


class InvalidPiiPolicyError(ValueError):
    pass


def _check_name(val: str) -> str:
    name = (val or "").strip()
    if not name:
        raise ValueError("name is required")
    if "<" in name or ">" in name or "&" in name or '"' in name:
        raise ValueError("name contains disallowed characters (HTML special characters not permitted)")
    if "\x00" in name or any(ord(c) < 32 for c in name):
        raise ValueError("name contains control characters")
    if not _NAME_RE.fullmatch(name):
        raise ValueError(
            "name must be 1-80 characters; letters, digits, spaces, periods, commas, apostrophes, hyphens only"
        )
    return name


def _check_email(val: str) -> str:
    email = (val or "").strip().lower()
    if not _EMAIL_RE.fullmatch(email):
        raise ValueError("email is not in a valid format")
    return email


_NAME_ADAPTER: TypeAdapter[str] = TypeAdapter(Annotated[str, AfterValidator(_check_name)])
_EMAIL_ADAPTER: TypeAdapter[str] = TypeAdapter(Annotated[str, AfterValidator(_check_email)])


def validate_name(name: str) -> str:
    try:
        return _NAME_ADAPTER.validate_python(name or "")
    except ValidationError as exc:
        raise InvalidNameError(exc.errors()[0].get("msg", "Invalid name").removeprefix("Value error, ")) from exc


def validate_email(email: str) -> str:
    try:
        return _EMAIL_ADAPTER.validate_python(email or "")
    except ValidationError as exc:
        raise InvalidEmailError(exc.errors()[0].get("msg", "Invalid email").removeprefix("Value error, ")) from exc


class _PiiPolicyModel(BaseModel):
    model_config = ConfigDict(extra="ignore")

    mask_ips: bool = False
    redact_fields: list[StrictStr] | None = None


def validate_pii_policy(policy: dict | None) -> dict:
    if policy is None:
        return {"mask_ips": False}
    if not isinstance(policy, dict):
        raise InvalidPiiPolicyError("pii_policy must be an object")
    for k in ("mask_user_agent", "mask_geo"):
        if policy.get(k):
            raise InvalidPiiPolicyError(f"pii_policy.{k} is not supported yet — it would not be enforced. Remove it.")
    try:
        m = _PiiPolicyModel.model_validate(policy)
    except ValidationError as exc:
        raise InvalidPiiPolicyError("redact_fields must be a list of strings") from exc
    if m.redact_fields:
        raise InvalidPiiPolicyError(
            "pii_policy.redact_fields is not supported yet — it would not be enforced. Remove it."
        )
    return {"mask_ips": m.mask_ips}


def parse_ip_whitelist(s: str | None) -> list[str]:
    if not s or not s.strip():
        return []
    out: list[str] = []
    for raw in s.split(","):
        item = raw.strip()
        if not item:
            continue
        try:
            out.append(str(ipaddress.ip_network(item, strict=False) if "/" in item else ipaddress.ip_address(item)))
        except ValueError as exc:
            raise ValueError(f"invalid IP/CIDR entry {item!r}: {exc}") from exc
    return out


def ip_in_whitelist(ip: str, whitelist_csv: str | None) -> bool:
    if not whitelist_csv:
        return True
    try:
        client = ipaddress.ip_address(ip)
    except ValueError:
        return False
    for raw in whitelist_csv.split(","):
        item = raw.strip()
        if not item:
            continue
        try:
            if "/" in item:
                if client in ipaddress.ip_network(item, strict=False):
                    return True
            elif client == ipaddress.ip_address(item):
                return True
        except ValueError:
            continue
    return False


def mask_ip(ip: str) -> str:
    if not ip:
        return ip
    if ip.endswith(".xxx"):
        try:
            ipaddress.IPv4Address(ip[:-4] + ".0")
        except ValueError:
            pass
        else:
            return ip
    try:
        addr = ipaddress.ip_address(ip)
    except (ValueError, TypeError):
        return "[redacted]"
    if isinstance(addr, ipaddress.IPv4Address):
        return ".".join(str(addr).split(".")[:3] + ["xxx"])
    packed = bytearray(addr.packed)
    for i in range(6, 16):
        packed[i] = 0
    return str(ipaddress.IPv6Address(bytes(packed)))


def mask_ip_or_chain(val: str) -> str:
    if not val:
        return val
    if "," in val:
        parts = [p.strip() for p in val.split(",")]
        if len(parts) > 1 and all(parts):
            if all(p != "[redacted]" and mask_ip(p) == p for p in parts):
                return ", ".join(parts)
            masked_parts: list[str] = []
            for p in parts:
                try:
                    ipaddress.ip_address(p)
                except ValueError:
                    return mask_ip(val)
                masked_parts.append(mask_ip(p))
            return ", ".join(masked_parts)
    return mask_ip(val)


def scrub_ip_text(val: str) -> str:
    """Mask IPv4/IPv6 literals embedded in URLs or free text while preserving UA version tokens."""
    if not isinstance(val, str) or not val:
        return val
    has_pct_colon = "%" in val and "3a" in val.lower()
    if "." not in val and ":" not in val and not has_pct_colon:
        return val
    ua_spans: list[tuple[int, int]] = []
    ua_idx = 0

    def _in_ua(start: int, end: int) -> bool:
        nonlocal ua_idx
        while ua_idx < len(ua_spans) and ua_spans[ua_idx][1] < start:
            ua_idx += 1
        return ua_idx < len(ua_spans) and ua_spans[ua_idx][0] <= start and end <= ua_spans[ua_idx][1]

    def _sub_v4(match: re.Match[str]) -> str:
        if _in_ua(match.start(), match.end()):
            return match.group(0)
        cand = match.group(0)
        start = match.start()
        if start > 0 and out[start - 1] == ".":
            j = start - 1
            while j > 0 and (out[j - 1].isalnum() or out[j - 1] in "_-"):
                j -= 1
            prev_label = out[j : start - 1]
            if prev_label and prev_label.isdigit():
                return cand
        try:
            ipaddress.IPv4Address(cand)
        except ValueError:
            return cand
        return mask_ip(cand)

    def _mask_pct_v6_tok(tok: str) -> str | None:
        decoded = _PCT_COLON_RE.sub(":", tok)
        try:
            ipaddress.IPv6Address(decoded)
            return mask_ip(decoded)
        except ValueError:
            m_ts = _PCT_IPV6_TS_PREFIX_RE.fullmatch(tok)
            if m_ts:
                decoded_tail = _PCT_COLON_RE.sub(":", m_ts.group(2))
                try:
                    ipaddress.IPv6Address(decoded_tail)
                except ValueError:
                    return None
                return m_ts.group(1) + mask_ip(decoded_tail)
            return None

    def _sub_pct_v6(match: re.Match[str]) -> str:
        raw = match.group(0)
        direct = _mask_pct_v6_tok(raw)
        if direct is not None:
            return direct
        decoded = _PCT_COLON_RE.sub(":", raw)
        if decoded.endswith(":") and not decoded.endswith("::"):
            m_trail = re.search(r"(%(?:25){0,3}3[Aa])$", raw)
            if m_trail:
                masked_prefix = _mask_pct_v6_tok(raw[: -len(m_trail.group(1))])
                if masked_prefix is not None:
                    return masked_prefix + m_trail.group(1)
        return raw

    def _sub_v6(match: re.Match[str]) -> str:
        cand = match.group(0)
        start = match.start()
        if start > 0 and out[start - 1] == ":":
            j = start - 1
            while j > 0 and (out[j - 1].isalnum() or out[j - 1] in "_-"):
                j -= 1
            prefix_tok = out[j : start - 1]
            if not prefix_tok:
                if start >= 2 and out[start - 2] == ":":
                    k = start - 2
                    while k > 0 and (out[k - 1].isalnum() or out[k - 1] in "_-"):
                        k -= 1
                    before_dcolon = out[k : start - 2]
                    if (not before_dcolon and "::" not in cand) or (
                        1 <= len(before_dcolon) <= 4
                        and not before_dcolon.isalpha()
                        and all(ch in "0123456789abcdefABCDEF" for ch in before_dcolon)
                    ):
                        return cand
            elif (
                1 <= len(prefix_tok) <= 4
                and not prefix_tok.isalpha()
                and not (len(prefix_tok) <= 2 and prefix_tok[0].isalpha())
                and not (j > 0 and out[j - 1] == ":" and len(prefix_tok) == 2 and prefix_tok.isdigit())
                and all(ch in "0123456789abcdefABCDEF" for ch in prefix_tok)
            ):
                return cand
        try:
            ipaddress.IPv6Address(cand)
        except ValueError:
            return cand
        return mask_ip(cand)

    out = val
    if has_pct_colon:
        out = _PCT_IPV6_TOKEN_RE.sub(_sub_pct_v6, out)
    if ":" in out:
        out = _EMBEDDED_IPV6_RE.sub(_sub_v6, out)
    if "." in out:
        ua_spans = [(m.start(), m.end()) for m in _UA_PROD_VER_RE.finditer(out)]
        out = _EMBEDDED_IPV4_RE.sub(_sub_v4, out)
    return out


_NON_PII_ENVELOPE_KEYS = frozenset(
    {
        "debug_calls",
        "debug_postgres",
        "debug_queries",
        "debug_sqlite",
        "freshness",
        "history",
        "metadata",
        "plan",
        "reader_coverage",
        "response_cache",
        "section_timings",
    }
)
_PII_LIST_VALUE_CONTAINERS = frozenset(
    {
        "buckets",
        "data",
        "entries",
        "items",
        "results",
        "rows",
        "top",
        "top_values",
        "values",
    }
)


def apply_pii_policy(obj: Any, policy: dict) -> Any:
    if not policy or not policy.get("mask_ips"):
        return obj

    def _pii_ctx_kind(raw_key: Any) -> str | None:
        if not isinstance(raw_key, str) or not raw_key.strip():
            return None
        classified = _classify_saved_view_pii_key(raw_key)
        if classified is not None:
            return classified
        canon = _canon_pii_key(raw_key)
        if canon == "origin_ip" or _strip_filter_affixes(canon) == "origin_ip":
            return "ip"
        for match in _BRACKET_PII_KEY_RE.finditer(raw_key):
            if _strip_filter_affixes(_canon_pii_key(match.group(1))) == "origin_ip":
                return "ip"
        unbracketed = _BRACKET_PII_KEY_RE.sub("", raw_key)
        if "." in unbracketed:
            for seg in unbracketed.split("."):
                if seg.strip() and _strip_filter_affixes(_canon_pii_key(seg)) == "origin_ip":
                    return "ip"
        return None

    def _resolve_declared_ctx(node: dict[str, Any], inherited_ctx: str | None) -> str | None:
        saw_declared = False
        saw_ip = False
        for dk, dv in node.items():
            if isinstance(dk, str) and dk.strip().lower() in ("field", "dimension"):
                if isinstance(dv, str) and dv.strip():
                    saw_declared = True
                    kind = _pii_ctx_kind(dv)
                    if kind == "session":
                        return "session"
                    if kind == "ip":
                        saw_ip = True
        if saw_ip:
            return "ip"
        if saw_declared:
            return None
        return inherited_ctx

    def _walk(node: Any, parent_key: Any = None, field_ctx: str | None = None) -> Any:
        if isinstance(node, dict):
            out: dict[str, Any] = {}
            eff_ctx = _resolve_declared_ctx(node, field_ctx)
            schema_col_kind = (
                _pii_ctx_kind(node.get("column")) or _pii_ctx_kind(node.get("name"))
                if ("min" in node or "max" in node)
                else None
            )
            for k, v in node.items():
                canon_k = _canon_pii_key(k) if isinstance(k, str) else k
                key_kind = _pii_ctx_kind(k)
                if canon_k == "top_ips" and isinstance(v, list):
                    out[k] = []
                elif isinstance(v, str) and key_kind == "session":
                    out[k] = "[redacted]" if v else v
                elif isinstance(v, str) and key_kind == "ip":
                    out[k] = mask_ip_or_chain(v)
                elif k in ("min", "max") and isinstance(v, str):
                    out[k] = ("[redacted]" if v else v) if schema_col_kind == "session" else _mask_ip_scalar(v)
                elif canon_k in ("value", "key") and isinstance(v, str) and eff_ctx == "ip":
                    out[k] = mask_ip_or_chain(v)
                elif canon_k in ("value", "key") and isinstance(v, str) and eff_ctx == "session":
                    out[k] = "[redacted]" if v else v
                else:
                    if key_kind in ("ip", "session"):
                        next_ctx: str | None = key_kind
                    elif isinstance(canon_k, str) and canon_k in _NON_PII_ENVELOPE_KEYS:
                        next_ctx = None
                    else:
                        next_ctx = eff_ctx
                    out[k] = _walk(v, parent_key=k, field_ctx=next_ctx)
            return out
        if isinstance(node, list):
            parent_kind = _pii_ctx_kind(parent_key)
            canon_parent = _canon_pii_key(parent_key) if isinstance(parent_key, str) else None
            list_elem_kind = (
                parent_kind
                if parent_kind is not None
                else field_ctx
                if canon_parent in _PII_LIST_VALUE_CONTAINERS
                else None
            )
            return [
                (
                    ("[redacted]" if x else x)
                    if isinstance(x, str) and list_elem_kind == "session"
                    else mask_ip_or_chain(x)
                    if isinstance(x, str) and list_elem_kind == "ip"
                    else _walk(x, parent_key=parent_key, field_ctx=field_ctx)
                )
                for x in node
            ]
        return node

    return _walk(obj)


def _mask_ip_scalar(value: str) -> str:
    bare = value.strip()
    if _MAYBE_IP_RE.fullmatch(bare):
        try:
            ipaddress.ip_address(bare)
        except ValueError:
            pass
        else:
            return mask_ip(bare)
    if "," in value:
        parts = [p.strip() for p in value.split(",")]
        if len(parts) > 1 and all(parts):
            masked: list[str] = []
            for p in parts:
                try:
                    ipaddress.ip_address(p)
                except ValueError:
                    return value
                masked.append(mask_ip(p))
            return ", ".join(masked)
    return value


def mask_ip_values(obj: Any) -> Any:
    if isinstance(obj, dict):
        return {k: mask_ip_values(v) for k, v in obj.items()}
    if isinstance(obj, list):
        return [mask_ip_values(x) for x in obj]
    if isinstance(obj, str):
        return _mask_ip_scalar(obj)
    return obj


_HASHER = PasswordHasher(memory_cost=65536, time_cost=3, parallelism=4, hash_len=32)
_ARGON2_HASHER = _HASHER
_BREACHED_TOP_LIST = set(
    "password passw0rd letmein welcome admin iloveyou qwerty qwerty123 abc123 monkey dragon master "
    "sunshine princess football 111111 123123 123456 12345678 1234567890 000000 trustno1 starwars "
    "1q2w3e4r passwordpassword secret shadow".split()
)
_BACKUP_SCRYPT_N = 2**14
_BACKUP_SCRYPT_R = 8
_BACKUP_SCRYPT_P = 1
_BACKUP_SCRYPT_DKLEN = 32
_dummy_hash: str | None = None


class WeakPasscodeError(ValueError):
    """Raised by ``validate_passcode_strength`` for obvious weak inputs."""


def hash_passcode(passcode: str) -> str:
    return _HASHER.hash(passcode)


def verify_passcode(passcode: str, stored: str) -> bool:
    if not stored or not stored.startswith("$argon2"):
        return False
    try:
        _HASHER.verify(stored, passcode)
        return True
    except (VerifyMismatchError, InvalidHash):
        return False
    except Exception:
        return False


def needs_rehash(stored: str) -> bool:
    if not stored or not stored.startswith("$argon2"):
        return False
    try:
        return _HASHER.check_needs_rehash(stored)
    except InvalidHash:
        return False


def validate_passcode_strength(passcode: str) -> None:
    if not passcode or len(passcode) < 10:
        raise WeakPasscodeError("passcode too weak — use the wordphrase generator instead (≥10 characters required)")
    if passcode.isdigit():
        raise WeakPasscodeError(
            "passcode too weak — use the wordphrase generator instead (all-digit PINs are rejected)"
        )
    if passcode.lower() in _BREACHED_TOP_LIST:
        raise WeakPasscodeError(
            "passcode too weak — use the wordphrase generator instead (matches a common breached passcode)"
        )


def generate_wordphrase() -> str:
    return f"{secrets.token_hex(4)}-{secrets.token_hex(4)}-{secrets.token_hex(4)}-{secrets.token_hex(4)}"


def _equalize_passcode_timing(passcode: str) -> None:
    global _dummy_hash
    if _dummy_hash is None:
        _dummy_hash = hash_passcode("__dummy_for_timing_equalization__")
    verify_passcode(passcode, _dummy_hash)


class _InviteRowModel(BaseModel):
    model_config = ConfigDict(extra="allow")
    role: str | None = None
    pii_policy: Annotated[dict[str, Any], BeforeValidator(lambda v: _parse_json_dict(v, {"mask_ips": False}))] = Field(
        default_factory=lambda: {"mask_ips": False}
    )
    allow_concurrent_sessions: bool = False
    service_ids: list[str] = Field(default_factory=list)

    def model_post_init(self, __context: Any) -> None:
        role = parse_invitable_role(self.role, pii_policy=self.pii_policy)
        self.role = role.value
        self.pii_policy = compatibility_pii_policy(role)


def _row_to_invite_dict(row: Any, service_ids: list[str]) -> dict:
    return _InviteRowModel.model_validate({**dict(row), "service_ids": service_ids}).model_dump()


def create_remote_invite(
    *,
    name: str,
    email: str,
    passcode: str | None = None,
    expires_at_utc: str | None,
    ip_whitelist: str | None,
    service_ids: list[str],
    role: str | ProductRole | None = None,
    pii_policy: dict | None = None,
    query_window_hours: int | None = None,
    query_start_time: str | None = None,
    query_end_time: str | None = None,
    allow_concurrent_sessions: bool = False,
    auth_method: str = "passcode",
    oauth_provider: str | None = None,
    con: Any = None,
) -> dict:
    auth_method = (auth_method or "passcode").strip().lower()
    if auth_method not in ("passcode", "oauth"):
        raise ValueError(f"unknown auth_method: {auth_method!r}")
    name = validate_name(name)
    email = validate_email(email)
    if auth_method == "oauth":
        if not oauth_provider or not oauth_provider.strip():
            raise ValueError("oauth_provider is required for auth_method='oauth'")
        oauth_provider = oauth_provider.strip()
        passcode_to_hash = secrets.token_urlsafe(32)
    else:
        if not passcode:
            raise ValueError("passcode is required for auth_method='passcode'")
        validate_passcode_strength(passcode)
        passcode_to_hash = passcode
        oauth_provider = None
    parsed_role = parse_invitable_role(role, pii_policy=pii_policy)
    policy = validate_pii_policy(compatibility_pii_policy(parsed_role))
    parse_ip_whitelist(ip_whitelist)
    invite_id = str(uuid.uuid4())
    con = con or get_global_share_con()
    with _transaction(con):
        con.execute(
            """INSERT INTO remote_invites
                (id, name, email, passcode, expires_at, ip_whitelist, pii_policy, role,
                 query_window_hours, query_start_time, query_end_time, created_at,
                 revoked, allow_concurrent_sessions, auth_method, oauth_provider)
               VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, 0, ?, ?, ?)""",
            (
                invite_id,
                name,
                email,
                hash_passcode(passcode_to_hash),
                expires_at_utc,
                ip_whitelist or None,
                json.dumps(policy, separators=(",", ":")),
                parsed_role.value,
                query_window_hours,
                query_start_time,
                query_end_time,
                iso_z_now(),
                int(bool(allow_concurrent_sessions)),
                auth_method,
                oauth_provider,
            ),
        )
        for sid in service_ids or []:
            con.execute("INSERT OR IGNORE INTO invite_services(invite_id, service_id) VALUES(?, ?)", (invite_id, sid))
    created = get_remote_invite(invite_id, con=con)
    if created is None:
        raise RuntimeError("invite vanished immediately after insert")
    return created


def get_remote_invite(invite_id: str, *, con: Any = None) -> dict | None:
    con = con or get_global_share_con()
    row = con.execute("SELECT * FROM remote_invites WHERE id=?", (invite_id,)).fetchone()
    return _row_to_invite_dict(row, get_remote_invite_services(invite_id, con=con)) if row else None


def get_remote_invite_services(invite_id: str, *, con: Any = None) -> list[str]:
    con = con or get_global_share_con()
    rows = con.execute(
        "SELECT service_id FROM invite_services WHERE invite_id=? ORDER BY service_id", (invite_id,)
    ).fetchall()
    return [r["service_id"] for r in rows]


def get_remote_invites(*, con: Any = None) -> list[dict]:
    con = con or get_global_share_con()
    rows = con.execute("SELECT * FROM remote_invites ORDER BY created_at DESC").fetchall()
    services_by_invite: dict[str, list[str]] = {}
    if rows:
        invite_ids = [r["id"] for r in rows]
        placeholders = ",".join("?" * len(invite_ids))
        for r in con.execute(
            f"SELECT invite_id, service_id FROM invite_services WHERE invite_id IN ({placeholders}) ORDER BY service_id",
            invite_ids,
        ).fetchall():
            services_by_invite.setdefault(r["invite_id"], []).append(r["service_id"])
    return [_row_to_invite_dict(row, services_by_invite.get(row["id"], [])) for row in rows]


def get_remote_invite_by_email_passcode(email: str, passcode: str, *, con: Any = None) -> dict | None:
    con = con or get_global_share_con()
    norm_email = (email or "").strip().lower()
    rows = con.execute(
        "SELECT * FROM remote_invites WHERE lower(email)=? AND revoked=0 AND auth_method='passcode'", (norm_email,)
    ).fetchall()
    now = iso_z_now()
    match: dict | None = None
    matched_row_id: str | None = None
    matched_stored_hash: str | None = None
    expensive_verify_run = False
    for row in rows:
        if row["passcode"] and row["passcode"].startswith("$argon2"):
            expensive_verify_run = True
        if verify_passcode(passcode, row["passcode"]):
            if row["expires_at"] and row["expires_at"] < now:
                continue
            if match is None:
                match = dict(row)
                matched_row_id = row["id"]
                matched_stored_hash = row["passcode"]
    if match is None:
        if not expensive_verify_run:
            _equalize_passcode_timing(passcode)
        return None
    if matched_stored_hash is not None and matched_row_id is not None and needs_rehash(matched_stored_hash):
        try:
            new_hash = hash_passcode(passcode)
            con.execute("UPDATE remote_invites SET passcode=? WHERE id=?", (new_hash, matched_row_id))
            con.commit()
            match["passcode"] = new_hash
        except Exception:
            logger.exception("[share_db] rehash-on-login failed for invite_id=%s", matched_row_id)
    return _row_to_invite_dict(match, get_remote_invite_services(match["id"], con=con))


def get_remote_invite_oauth(email: str, provider: str, *, con: Any = None) -> dict | None:
    con = con or get_global_share_con()
    norm_email = (email or "").strip().lower()
    norm_provider = (provider or "").strip()
    if not norm_email or not norm_provider:
        return None
    rows = con.execute(
        "SELECT * FROM remote_invites WHERE lower(email)=? AND revoked=0 AND auth_method='oauth' AND oauth_provider=?",
        (norm_email, norm_provider),
    ).fetchall()
    now = iso_z_now()
    for row in rows:
        if row["expires_at"] and row["expires_at"] < now:
            continue
        return _row_to_invite_dict(row, get_remote_invite_services(row["id"], con=con))
    return None


def bind_invite_oauth_subject(invite_id: str, subject: str, *, con: Any = None) -> bool:
    con = con or get_global_share_con()
    if not subject:
        return False
    with _transaction(con):
        con.execute(
            "UPDATE remote_invites SET oauth_subject=? WHERE id=? AND oauth_subject IS NULL", (subject, invite_id)
        )
        row = con.execute("SELECT oauth_subject FROM remote_invites WHERE id=?", (invite_id,)).fetchone()
    if row is None or not row["oauth_subject"]:
        return False
    return hmac.compare_digest(str(row["oauth_subject"]), str(subject))


def update_remote_invite_services(invite_id: str, service_ids: list[str], *, con: Any = None) -> None:
    con = con or get_global_share_con()
    with _transaction(con):
        con.execute("DELETE FROM invite_services WHERE invite_id=?", (invite_id,))
        for sid in service_ids:
            con.execute("INSERT OR IGNORE INTO invite_services(invite_id, service_id) VALUES(?, ?)", (invite_id, sid))


def update_remote_invite_passcode(invite_id: str, passcode: str, *, con: Any = None) -> bool:
    validate_passcode_strength(passcode)
    return _exec_rowcount(
        "UPDATE remote_invites SET passcode=? WHERE id=?", (hash_passcode(passcode), invite_id), con=con
    )


def update_remote_invite_pii(invite_id: str, pii_policy: dict | None, *, con: Any = None) -> bool:
    policy = validate_pii_policy(pii_policy)
    role = parse_invitable_role(None, pii_policy=policy)
    return _exec_rowcount(
        "UPDATE remote_invites SET pii_policy=?, role=? WHERE id=?",
        (json.dumps(compatibility_pii_policy(role), separators=(",", ":")), role.value, invite_id),
        con=con,
    )


def set_invite_concurrent_sessions(invite_id: str, allow: bool, *, con: Any = None) -> bool:
    return _exec_rowcount(
        "UPDATE remote_invites SET allow_concurrent_sessions=? WHERE id=?", (int(bool(allow)), invite_id), con=con
    )


def revoke_remote_invite(invite_id: str, *, con: Any = None) -> bool:
    return _exec_rowcount("UPDATE remote_invites SET revoked=1 WHERE id=?", (invite_id,), con=con)


def delete_remote_invite(invite_id: str, *, con: Any = None) -> bool:
    return _exec_rowcount("DELETE FROM remote_invites WHERE id=?", (invite_id,), con=con)


def mark_tos_accepted(invite_id: str, version: str, *, con: Any = None) -> None:
    con = con or get_global_share_con()
    with _transaction(con):
        con.execute(
            "UPDATE remote_invites SET tos_accepted_at=?, tos_version=? WHERE id=?", (iso_z_now(), version, invite_id)
        )


def create_claim_token(invite_id: str, *, ttl_hours: int = 24, con: Any = None) -> str:
    con = con or get_global_share_con()
    token = secrets.token_urlsafe(24)
    expires_at = iso_z(datetime.now(UTC) + timedelta(hours=int(ttl_hours)))
    con.execute(
        "INSERT INTO remote_invite_claim_tokens(token, invite_id, created_at, expires_at) VALUES(?,?,?,?)",
        (token, invite_id, iso_z_now(), expires_at),
    )
    con.commit()
    return token


class ClaimTokenIpNotWhitelistedError(PermissionError):
    """Raised when a claim token's invite has an IP whitelist that rejects the caller IP."""

    def __init__(self, invite: dict[str, Any]) -> None:
        super().__init__("IP not in invite whitelist")
        self.invite = invite


def claim_token(
    token: str,
    ip: str,
    *,
    check_ip_whitelist: bool = False,
    con: Any = None,
) -> dict | None:
    con = con or get_global_share_con()
    now = iso_z_now()
    with _transaction(con):
        if check_ip_whitelist:
            pending = con.execute(
                """SELECT t.invite_id, i.email, i.ip_whitelist, i.revoked
                     FROM remote_invite_claim_tokens t
                     LEFT JOIN remote_invites i ON i.id = t.invite_id
                    WHERE t.token = ? AND t.claimed_at IS NULL AND t.expires_at >= ?""",
                (token, now),
            ).fetchone()
            if pending is None:
                return None
            if (
                pending["email"] is not None
                and not pending["revoked"]
                and not ip_in_whitelist(ip, pending["ip_whitelist"])
            ):
                raise ClaimTokenIpNotWhitelistedError(dict(pending))
        cur = con.execute(
            """UPDATE remote_invite_claim_tokens
               SET claimed_at = ?, claimed_from_ip = ?
             WHERE token = ? AND claimed_at IS NULL AND expires_at >= ?""",
            (now, ip, token, now),
        )
        if cur.rowcount != 1:
            return None
        row = con.execute("SELECT * FROM remote_invite_claim_tokens WHERE token=?", (token,)).fetchone()
        return dict(row) if row else None


def _derive_backup_key(passphrase: str, salt: bytes) -> bytes:
    return hashlib.scrypt(
        passphrase.encode("utf-8"),
        salt=salt,
        n=_BACKUP_SCRYPT_N,
        r=_BACKUP_SCRYPT_R,
        p=_BACKUP_SCRYPT_P,
        dklen=_BACKUP_SCRYPT_DKLEN,
    )


def export_backup(passphrase: str, *, con: Any = None) -> bytes:
    if not passphrase or len(passphrase) < 8:
        raise ValueError("passphrase must be at least 8 characters")
    con = con or get_global_share_con()
    payload = {
        "schema_version": LATEST_VERSION,
        "exported_at": iso_z_now(),
        "invites": [dict(r) for r in con.execute("SELECT * FROM remote_invites").fetchall()],
        "invite_services": [dict(r) for r in con.execute("SELECT * FROM invite_services").fetchall()],
        "share_settings": [dict(r) for r in con.execute("SELECT * FROM share_settings").fetchall()],
    }
    salt = secrets.token_bytes(16)
    nonce = secrets.token_bytes(12)
    ct = AESGCM(_derive_backup_key(passphrase, salt)).encrypt(nonce, json.dumps(payload).encode("utf-8"), None)
    return b"FOSBACKUP\x01" + salt + nonce + ct


class _BackupInviteModel(BaseModel):
    model_config = ConfigDict(extra="ignore")
    id: str = ""
    name: str = ""
    email: str = ""
    passcode: str | None = None
    expires_at: str | None = None
    ip_whitelist: str | None = None
    role: str | None = None
    pii_policy: Annotated[str, BeforeValidator(lambda v: v or '{"mask_ips": false}')] = '{"mask_ips": false}'
    query_window_hours: int | None = None
    query_start_time: str | None = None
    query_end_time: str | None = None
    created_at: Annotated[str, BeforeValidator(lambda v: v or iso_z_now())] = Field(default_factory=iso_z_now)
    revoked: Annotated[int, BeforeValidator(lambda v: int(v or 0))] = 0
    tos_accepted_at: str | None = None
    tos_version: Annotated[
        str | None,
        BeforeValidator(lambda v: str(v) if isinstance(v, int) and not isinstance(v, bool) else v),
    ] = None
    allow_concurrent_sessions: Annotated[int, BeforeValidator(lambda v: int(v or 0))] = 0
    auth_method: Annotated[str, BeforeValidator(lambda v: v or "passcode")] = "passcode"
    oauth_provider: str | None = None
    oauth_subject: str | None = None


class _BackupPayloadModel(BaseModel):
    model_config = ConfigDict(extra="ignore")
    schema_version: int = 0
    exported_at: str | None = None
    invites: list[_BackupInviteModel] = Field(default_factory=list)
    invite_services: list[dict[str, Any]] = Field(default_factory=list)
    share_settings: list[dict[str, Any]] = Field(default_factory=list)


_IMPORTABLE_SHARE_SETTINGS_KEYS = frozenset(
    {
        MAX_CONCURRENT_ANALYST_SESSIONS_KEY,
        SHARE_AUDIT_RETENTION_DAYS_KEY,
        SHARING_ENABLED_KEY,
        SHARING_PUBLIC_ENDPOINT_KEY,
        "idle_timeout_minutes",
        "max_session_hours",
        "query_debug_visibility",
        "api_call_debug_visibility",
    }
)


def import_backup(blob: bytes, passphrase: str, *, mode: str = "skip-collisions", con: Any = None) -> dict:
    if not blob.startswith(b"FOSBACKUP\x01"):
        raise ValueError("not a recognised backup envelope")
    body = blob[len(b"FOSBACKUP\x01") :]
    if len(body) < 16 + 12 + 16:
        raise ValueError("envelope is truncated")
    salt, nonce, ct = body[:16], body[16:28], body[28:]
    try:
        plain = AESGCM(_derive_backup_key(passphrase, salt)).decrypt(nonce, ct, None)
    except Exception as exc:
        raise ValueError(f"failed to decrypt backup (wrong passphrase?): {exc}") from exc
    payload = _BackupPayloadModel.model_validate_json(plain)
    if payload.schema_version > LATEST_VERSION:
        raise ValueError(f"backup schema_version {payload.schema_version} is newer than this build's {LATEST_VERSION}")
    con = con or get_global_share_con()
    all_existing = con.execute("SELECT id, email, revoked FROM remote_invites").fetchall()
    existing_ids = {r["id"]: r["email"] for r in all_existing}
    existing_by_email = {r["email"].lower(): r["id"] for r in all_existing if not r["revoked"]}
    inserted = skipped = merged = 0
    with _transaction(con):
        for inv in payload.invites:
            if not inv.id or not inv.id.strip():
                raise ValueError("invite id is required in backup payload")
            email_lc = inv.email.lower()
            collision_id = existing_by_email.get(email_lc) or (inv.id if inv.id in existing_ids else None)
            if collision_id is not None:
                if mode == "abort":
                    raise ValueError(f"email collision on import: {email_lc or inv.id}")
                if mode == "merge-services-on-collision":
                    for r in payload.invite_services:
                        if r["invite_id"] == inv.id:
                            con.execute(
                                "INSERT OR IGNORE INTO invite_services(invite_id, service_id) VALUES(?, ?)",
                                (collision_id, r["service_id"]),
                            )
                    merged += 1
                else:
                    skipped += 1
                continue
            try:
                validate_name(inv.name)
                validate_email(inv.email)
            except (InvalidNameError, InvalidEmailError):
                skipped += 1
                continue
            parse_ip_whitelist(inv.ip_whitelist)
            try:
                raw_policy = json.loads(inv.pii_policy)
            except (ValueError, TypeError) as exc:
                raise ValueError("invalid pii_policy JSON in backup") from exc
            if not isinstance(raw_policy, dict) or not isinstance(raw_policy.get("mask_ips", False), bool):
                raise ValueError("pii_policy.mask_ips must be a boolean")
            canon_policy = validate_pii_policy(raw_policy)
            canon_role = parse_invitable_role(inv.role, pii_policy=canon_policy)
            row_dict = inv.model_dump()
            row_dict["role"] = canon_role.value
            row_dict["pii_policy"] = json.dumps(compatibility_pii_policy(canon_role), separators=(",", ":"))
            con.execute(
                """INSERT INTO remote_invites
                    (id, name, email, passcode, expires_at, ip_whitelist, role, pii_policy,
                     query_window_hours, query_start_time, query_end_time, created_at,
                     revoked, tos_accepted_at, tos_version, allow_concurrent_sessions,
                     auth_method, oauth_provider, oauth_subject)
                   VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)""",
                tuple(row_dict.values()),
            )
            existing_ids[inv.id] = inv.email
            if not inv.revoked:
                existing_by_email[email_lc] = inv.id
            for r in payload.invite_services:
                if r["invite_id"] == inv.id:
                    con.execute(
                        "INSERT OR IGNORE INTO invite_services(invite_id, service_id) VALUES(?, ?)",
                        (inv.id, r["service_id"]),
                    )
            inserted += 1
        for s in payload.share_settings:
            s_key = s.get("key") if isinstance(s, dict) else None
            s_val = s.get("value") if isinstance(s, dict) else None
            if isinstance(s_key, str) and s_key in _IMPORTABLE_SHARE_SETTINGS_KEYS and isinstance(s_val, str):
                con.execute(
                    "INSERT INTO share_settings(key, value) VALUES(?, ?) ON CONFLICT(key) DO UPDATE SET value=excluded.value",
                    (s_key, s_val),
                )
    _SETTINGS_CACHE.clear()
    return {"inserted": inserted, "skipped": skipped, "merged": merged}


def gdpr_erase(email: str, reason: str, *, admin_actor: str = "admin", con: Any = None) -> dict:
    con = con or get_global_share_con()
    email_lc = (email or "").strip().lower()
    if not email_lc:
        raise ValueError("email is required")
    recent_cutoff = iso_z(datetime.now(UTC) - timedelta(hours=24))
    with _transaction(con):
        deleted = con.execute("DELETE FROM remote_invites WHERE lower(email)=?", (email_lc,)).rowcount or 0
        redacted = (
            con.execute(
                "UPDATE remote_share_audit_logs SET email='[GDPR-ERASED]', ip_address='[GDPR-ERASED]' "
                "WHERE lower(coalesce(email,''))=? AND timestamp < ?",
                (email_lc, recent_cutoff),
            ).rowcount
            or 0
        )
        retained = con.execute(
            "SELECT COUNT(*) FROM remote_share_audit_logs WHERE lower(coalesce(email,''))=? AND timestamp >= ?",
            (email_lc, recent_cutoff),
        ).fetchone()[0]
        details = json.dumps(
            {
                "admin_actor": admin_actor,
                "erased_email_hash": hashlib.sha256(email_lc.encode("utf-8")).hexdigest()[:16],
                "reason": reason,
                "deleted_invites": deleted,
                "redacted_log_rows": redacted,
                "retained_recent_rows": retained,
            },
            separators=(",", ":"),
        )
        con.execute(
            "INSERT INTO remote_share_audit_logs(timestamp, event_type, email, ip_address, details) VALUES (?, ?, ?, ?, ?)",
            (iso_z_now(), "GDPR_ERASURE", None, "127.0.0.1", details),
        )
    return {"deleted_invites": deleted, "redacted_log_rows": redacted, "retained_recent_rows": retained}
