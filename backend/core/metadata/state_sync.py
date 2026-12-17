"""FOS Admin State & Scoring Matrix Sync (carved from metadata.base)."""

from __future__ import annotations

import contextlib
import datetime as _dt
import hashlib
import json
import logging
import re
import threading
import time
import urllib.error
import urllib.parse
import urllib.request
import uuid
from datetime import date, datetime
from typing import Any

from backend import config as svcconfig
from backend.core.metadata.admin_state import (
    _AdminStatePayload,
    _get_fos_client,
    _ScoringMatrixVersionEntry,
    get_source_for_service,
)
from backend.utils.pii_masking import redact_error_text

logger = logging.getLogger(__name__)
_DR_STATE_LOCK = threading.Lock()
_LAST_DR_STATE_SIG: dict[tuple[str, str, str], tuple[str, float]] = {}
_DR_STATE_HEARTBEAT_S = 86400.0


def _meta_prefix(source: dict) -> str:
    """Return the ``meta/`` (or ``<prefix>/meta/``) prefix
    under which admin_state, scoring matrix, and scoring matrix history
    live. Shared so the four key-builder helpers don't drift from each
    other on the prefix-resolution rule."""
    base_prefix = source.get("prefix", "").strip("/")
    return f"{base_prefix}/meta/" if base_prefix else "meta/"


def get_admin_state_key(source: dict) -> str:
    return f"{_meta_prefix(source)}admin_state.json"


def get_scoring_matrix_key(source: dict) -> str:
    """FOS key for the trained scoring matrix JSON."""
    return f"{_meta_prefix(source)}scoring_matrix.json"


def get_scoring_matrix_history_key(source: dict, version: str) -> str:
    """FOS key for a historical (pre-overwrite) scoring matrix."""
    return f"{_meta_prefix(source)}scoring_matrix_history/{version}.json"


def list_scoring_matrix_versions(service_id: str) -> list[dict]:
    """List archived matrix versions under meta/scoring_matrix_history/."""
    source = get_source_for_service(service_id)
    if not source:
        return []
    prefix = f"{_meta_prefix(source)}scoring_matrix_history/"
    try:
        s3 = _get_fos_client(source)
        out: list[dict] = []
        paginator = s3.get_paginator("list_objects_v2")
        for page in paginator.paginate(Bucket=source["bucket"], Prefix=prefix):
            for obj in page.get("Contents", []) or []:
                key = obj.get("Key", "")
                version = key[len(prefix) :].removesuffix(".json")
                last_mod = obj.get("LastModified")
                entry = _ScoringMatrixVersionEntry(
                    version=version,
                    key=key,
                    size_bytes=int(obj.get("Size", 0)),
                    last_modified=last_mod.isoformat() if last_mod else None,
                )
                out.append(entry.model_dump())
        out.sort(key=lambda r: r.get("last_modified") or "", reverse=True)
        return out
    except Exception as e:
        logger.debug(f"[state_sync] list_scoring_matrix_versions failed: {e}")
        return []


def restore_scoring_matrix_version(service_id: str, version: str) -> dict | None:
    """Copy a historical scoring_matrix_history/{version}.json back to
    the current scoring_matrix.json key.
    """
    source = get_source_for_service(service_id)
    if not source:
        return None
    history_key = get_scoring_matrix_history_key(source, version)
    current_key = get_scoring_matrix_key(source)
    try:
        s3 = _get_fos_client(source)
        try:
            s3.head_object(Bucket=source["bucket"], Key=history_key)
        except Exception:
            return None

        epoch_ms = int(time.time() * 1000)
        snapshot_key = get_scoring_matrix_history_key(source, f"pre-restore-{epoch_ms}")
        try:
            s3.copy_object(
                Bucket=source["bucket"],
                Key=snapshot_key,
                CopySource={"Bucket": source["bucket"], "Key": current_key},
                ContentType="application/json",
            )
            logger.info(f"[state_sync] Snapshotted pre-restore matrix to {snapshot_key}")
        except Exception as e:
            logger.debug(f"[state_sync] Could not snapshot pre-restore matrix: {e}")

        s3.copy_object(
            Bucket=source["bucket"],
            Key=current_key,
            CopySource={"Bucket": source["bucket"], "Key": history_key},
            ContentType="application/json",
        )
        restored_at = _dt.datetime.now(_dt.UTC).isoformat(timespec="seconds")
        logger.info(f"[state_sync] Restored scoring matrix {version!r} to {current_key}")
        return {"version": version, "restored_at": restored_at}
    except Exception as e:
        logger.warning(f"[state_sync] restore_scoring_matrix_version failed: {e}")
        return None


def publish_matrix_to_fos(service_id: str, matrix: dict) -> None:
    """Upload the trained scoring matrix JSON to FOS so analyst replicas
    and backend replicas can fetch the same matrix the admin host has on disk.
    """
    source = get_source_for_service(service_id)
    if not source:
        return
    try:
        s3 = _get_fos_client(source)
        bucket = source["bucket"]
        key = get_scoring_matrix_key(source)

        try:
            prior = s3.get_object(Bucket=bucket, Key=key)
            with contextlib.closing(prior["Body"]) as body_stream:
                prior_bytes = body_stream.read()
            prior_matrix = json.loads(prior_bytes.decode("utf-8"))
            prior_version = prior_matrix.get("version") or "unknown"
            history_key = get_scoring_matrix_history_key(source, prior_version)
            s3.put_object(
                Bucket=bucket,
                Key=history_key,
                Body=prior_bytes,
                ContentType="application/json",
            )
            logger.info(f"[state_sync] Snapshotted prior matrix to {history_key}")
        except Exception as e:
            logger.debug(f"[state_sync] Could not snapshot prior matrix: {e}")

        s3.put_object(
            Bucket=bucket,
            Key=key,
            Body=json.dumps(matrix).encode("utf-8"),
            ContentType="application/json",
        )
        logger.info(f"[state_sync] Published scoring matrix to {key} (matrix_version={matrix.get('version', '?')})")
    except Exception as e:
        logger.warning(f"[state_sync] Failed to publish scoring matrix: {redact_error_text(str(e))}")


def _cdn_get(source: dict, key: str) -> bytes:
    """Fetch *key* via CDN, recording telemetry. Raises on any HTTP error."""
    from backend.core.fos_client import validate_cdn_url
    from backend.utils.telemetry import record_cdn_call
    from backend.utils.webhook_url import build_public_https_opener

    try:
        cdn_url = validate_cdn_url(source.get("cdn_url") or "")
    except ValueError as exc:
        raise urllib.error.URLError(str(exc)) from None
    cdn_secret = source.get("cdn_secret") or ""
    url = f"{cdn_url}/{urllib.parse.quote(key, safe='/')}"
    req_headers: dict[str, str] = {}
    if cdn_secret:
        req_headers["x-fastly-key"] = cdn_secret

    class SafeRedirectHandler(urllib.request.HTTPRedirectHandler):
        def redirect_request(self, req, fp, code, msg, headers, newurl):
            orig_url = req.full_url if isinstance(getattr(req, "full_url", None), str) else ""
            resolved_url = urllib.parse.urljoin(orig_url, newurl)
            orig_parts = urllib.parse.urlsplit(orig_url)
            new_parts = urllib.parse.urlsplit(resolved_url)
            if new_parts.scheme.lower() != "https" or new_parts.netloc.lower() != orig_parts.netloc.lower():
                raise urllib.error.URLError("Cross-host or non-HTTPS CDN redirect blocked")
            return super().redirect_request(req, fp, code, msg, headers, resolved_url)

    req = urllib.request.Request(url, headers=req_headers)
    t0 = time.time()
    opener = build_public_https_opener(SafeRedirectHandler)
    with opener.open(req, timeout=15) as resp:
        body = resp.read()
        headers = resp.headers
    elapsed = round((time.time() - t0) * 1000, 2)
    record_cdn_call("GET", key, elapsed, headers=headers, bytes_count=len(body), caller="state_sync._cdn_get")
    return body


def _read_fos_json(source: dict, key: str, *, swallow_cdn_404: bool = False) -> Any:
    if (source.get("cdn_url") or "").rstrip("/"):
        try:
            body = _cdn_get(source, key)
        except urllib.error.HTTPError as e:
            if swallow_cdn_404 and e.code == 404:
                return None
            raise
        return json.loads(body.decode("utf-8"))
    s3 = _get_fos_client(source)
    try:
        resp = s3.get_object(Bucket=source["bucket"], Key=key)
    except s3.exceptions.NoSuchKey:
        return None
    with contextlib.closing(resp["Body"]) as body_stream:
        return json.loads(body_stream.read().decode("utf-8"))


def fetch_matrix_from_fos(service_id: str) -> dict | None:
    """Pull the trained matrix JSON from FOS. Returns None if missing or unreadable."""
    source = get_source_for_service(service_id)
    if not source:
        return None
    key = get_scoring_matrix_key(source)
    try:
        m = _read_fos_json(source, key)
        if isinstance(m, dict) and m:
            return m
    except Exception as e:
        logger.debug(f"[state_sync] Could not fetch scoring matrix from FOS: {e}")
    return None


def export_admin_state(service_id: str):
    source = get_source_for_service(service_id)
    if not source:
        return

    try:
        from backend.core import metadata as metadata_db

        cfg = svcconfig.load_config(service_id)
        custom_fields: list[dict[str, Any]] | None = None
        if cfg:
            from backend.core import log_fields as _lf

            lf = _lf.get_lf_config(cfg)
            custom_fields = lf.get("custom_fields", [])

        payload = _AdminStatePayload.model_validate(
            {
                "audit_logs": metadata_db.export_audit(service_id, limit=200),
                "views": metadata_db.list_views(service_id),
                "custom_fields": custom_fields,
            }
        )
        state = payload.model_dump(by_alias=True, exclude_none=True)

        s3 = _get_fos_client(source)
        bucket = source["bucket"]
        key = get_admin_state_key(source)

        s3.put_object(Bucket=bucket, Key=key, Body=json.dumps(state).encode("utf-8"), ContentType="application/json")
        logger.debug(f"[state_sync] Exported admin state to {key}")
    except Exception as e:
        logger.warning(f"[state_sync] Failed to export admin state: {redact_error_text(str(e))}")


DR_STATE_SCHEMA_VERSION = 1

_SECRET_EXACT_KEYS: frozenset[str] = frozenset(
    {
        "fos_access_key",
        "fos_access_key_id",
        "fos_secret_access_key",
        "fos_secret_key",
        "fastly_api_key",
        "cdn_secret",
        "admin_token",
        "request_secret",
        "scoring_request_secret",
        "aes_key_hex",
        "temp_admin_access_key",
        "temp_admin_secret_key",
        "access_key",
        "secret_key",
        "access_key_id",
        "secret_access_key",
        "hmac_key",
        "signing_key",
        "authorization",
        "cookie",
        "bearer",
    }
)

_CAMEL_ACRONYM_RE = re.compile(r"([A-Z]+)([A-Z][a-z])")
_CAMEL_BOUNDARY_RE = re.compile(r"([a-z0-9])([A-Z])")
_KEY_SEP_RE = re.compile(r"[-\s]+")

_SECRET_KEY_RE = re.compile(
    r"(secret|token|password|passwd|passcode|api[_-]?key|access[_-]?key|private[_-]?key|"
    r"fastly[_-]?key|hmac[_-]?key|signing[_-]?key|credential|authorization|cookie|bearer)",
    re.IGNORECASE,
)


def _normalize_secret_key(key: str) -> str:
    s = _CAMEL_ACRONYM_RE.sub(r"\1_\2", key)
    s = _CAMEL_BOUNDARY_RE.sub(r"\1_\2", s)
    s = _KEY_SEP_RE.sub("_", s)
    return s.lower()


def _is_secret_key(key: Any) -> bool:
    if not isinstance(key, str):
        return False
    norm = _normalize_secret_key(key)
    return norm in _SECRET_EXACT_KEYS or bool(_SECRET_KEY_RE.search(norm))


def strip_secrets(obj: Any) -> Any:
    """Recursively return a copy of *obj* with all secret-bearing dict keys removed."""
    if isinstance(obj, dict):
        return {k: strip_secrets(v) for k, v in obj.items() if not _is_secret_key(k)}
    if isinstance(obj, list):
        return [strip_secrets(item) for item in obj]
    if isinstance(obj, tuple):
        return [strip_secrets(item) for item in obj]
    return obj


def _json_default(value: Any) -> Any:
    if isinstance(value, (datetime, date)):
        return value.isoformat()
    if isinstance(value, uuid.UUID):
        return str(value)
    return str(value)


def get_dr_state_key(source: dict) -> str:
    """FOS key for the Postgres + config disaster-recovery snapshot JSON."""
    return f"{_meta_prefix(source)}dr_state.json"


def export_dr_state(
    service_id: str,
    *,
    audit_limit: int = 1000,
    labels_limit: int = 5000,
) -> dict[str, Any] | None:
    """Export non-secret service config, views, alerts, scoring_labels, and audit_logs
    to ``{meta_prefix}dr_state.json`` in FOS. Best-effort: logs and returns None on error.
    """
    source = get_source_for_service(service_id)
    if not source:
        return None

    try:
        from backend.core import metadata as metadata_db
        from backend.scoring import list_labels

        raw_cfg = svcconfig.load_config(service_id) or {}
        views = metadata_db.list_views(service_id)
        alerts = metadata_db.list_alerts(service_id, filter_service_id=service_id)
        scoring_labels = list_labels(service_id, limit=labels_limit)
        audit_logs = metadata_db.export_audit(service_id, limit=audit_limit)

        payload: dict[str, Any] = strip_secrets(
            {
                "schema_version": DR_STATE_SCHEMA_VERSION,
                "exported_at": _dt.datetime.now(_dt.UTC).isoformat(timespec="seconds"),
                "service_id": service_id,
                "service_config": raw_cfg,
                "views": views,
                "alerts": alerts,
                "scoring_labels": scoring_labels,
                "audit_logs": audit_logs,
            }
        )

        s3 = _get_fos_client(source)
        bucket = source["bucket"]
        key = get_dr_state_key(source)
        comparable = {k: v for k, v in payload.items() if k != "exported_at"}
        digest = hashlib.sha256(
            json.dumps(comparable, sort_keys=True, default=_json_default).encode("utf-8")
        ).hexdigest()
        cache_key = (service_id, bucket, key)
        with _DR_STATE_LOCK:
            prev = _LAST_DR_STATE_SIG.get(cache_key)
            if prev is not None and prev[0] == digest and (time.monotonic() - prev[1]) < _DR_STATE_HEARTBEAT_S:
                return payload
        body = json.dumps(payload, default=_json_default).encode("utf-8")
        s3.put_object(Bucket=bucket, Key=key, Body=body, ContentType="application/json")
        with _DR_STATE_LOCK:
            _LAST_DR_STATE_SIG[cache_key] = (digest, time.monotonic())
        logger.debug(f"[state_sync] Exported DR state to {key}")
        return payload
    except Exception as e:
        logger.warning(f"[state_sync] Failed to export DR state for {service_id}: {redact_error_text(str(e))}")
        return None


def read_dr_state(
    source: dict[str, Any],
    *,
    s3_client: Any | None = None,
    prefer_direct_s3: bool = True,
) -> dict[str, Any] | None:
    """Read and decode ``{meta_prefix}dr_state.json`` from FOS.

    Accepts an explicit *s3_client* for cold-start restore (when no local
    service config exists). Returns ``None`` if the object does not exist.
    """
    key = get_dr_state_key(source)
    if s3_client is None and not prefer_direct_s3 and (source.get("cdn_url") or "").rstrip("/"):
        data = _read_fos_json(source, key, swallow_cdn_404=True)
        return data if isinstance(data, dict) else None

    s3 = s3_client if s3_client is not None else _get_fos_client(source)
    try:
        resp = s3.get_object(Bucket=source["bucket"], Key=key)
    except Exception as exc:
        code = str((getattr(exc, "response", None) or {}).get("Error", {}).get("Code", ""))
        no_such_key_cls = getattr(getattr(s3, "exceptions", None), "NoSuchKey", None)
        if (isinstance(no_such_key_cls, type) and isinstance(exc, no_such_key_cls)) or code in {
            "NoSuchKey",
            "404",
            "NotFound",
        }:
            return None
        raise
    with contextlib.closing(resp["Body"]) as body_stream:
        raw = body_stream.read()
    data = json.loads(raw.decode("utf-8") if isinstance(raw, (bytes, bytearray)) else str(raw))
    return data if isinstance(data, dict) else None
