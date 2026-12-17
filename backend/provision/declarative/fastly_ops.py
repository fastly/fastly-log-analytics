# ruff: noqa: T201
"""Fastly API operations, file locking, and draft version mutation helpers."""

from __future__ import annotations

import hashlib
import json
import logging
import os
import sys
import threading
import time
import urllib.parse
from collections.abc import Callable, Iterator
from contextlib import contextmanager
from pathlib import Path
from typing import Any

from backend.core.fastly.client import fastly
from backend.provision.declarative.models import (
    _AUTO_INJECTED_NAMES,
    MANAGED_BACKEND_NAMES,
    MANAGED_DICTIONARY_NAMES,
    Backend,
    DiffResult,
    FeatureState,
    LockAcquisitionTimeout,
    LoggingEndpoint,
    ServiceDictionary,
    VCLSnippet,
)
from backend.provision.declarative.vcl_builder import (
    _is_managed_endpoint,
    _is_managed_snippet,
    build_rum_log_condition,
    desired_backends,
)
from backend.utils.telemetry.logging_config import redact_error_text

fastly_integration: Any = sys.modules[__name__]
logger = logging.getLogger(__name__)


def upload_rum_tracker_js(*args: Any, **kwargs: Any) -> dict[str, Any]:
    from backend.provision import orchestrator as _orch_mod

    return _orch_mod.upload_rum_tracker_js(*args, **kwargs)


_vcl_lock_state = threading.local()
_active_ver_cache_state = threading.local()


@contextmanager
def _active_version_cache() -> Iterator[None]:
    """Reuse resolved active Fastly versions across reads within one reconcile pass."""
    depth = getattr(_active_ver_cache_state, "depth", 0)
    if depth == 0:
        _active_ver_cache_state.values = {}
    _active_ver_cache_state.depth = depth + 1
    try:
        yield
    finally:
        remaining = getattr(_active_ver_cache_state, "depth", 1) - 1
        _active_ver_cache_state.depth = max(0, remaining)
        if remaining <= 0:
            _active_ver_cache_state.values = None


def _get_cached_active_version(service_id: str, token: str) -> int | None:
    values: dict[tuple[str, str], int | None] | None = getattr(_active_ver_cache_state, "values", None)
    key = (service_id, token)
    if values is not None and key in values:
        return values[key]
    active_ver = fastly_integration.fetch_active_version(service_id, token)
    if values is not None:
        values[key] = active_ver
    return active_ver


def _invalidate_active_version_cache(service_id: str) -> None:
    values: dict[tuple[str, str], int | None] | None = getattr(_active_ver_cache_state, "values", None)
    if values is None:
        return
    for key in [k for k in values if k[0] == service_id]:
        del values[key]


class _VclLockBusy(Exception):
    """Internal retry signal when another worker holds the VCL lock."""


class _ReentrantVclLock:
    """No-op inner lock handle for re-entrant acquisitions on the same thread."""

    def __init__(self, service_id: str) -> None:
        self._service_id = service_id

    def __enter__(self) -> _ReentrantVclLock:
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        held: dict[str, int] = getattr(_vcl_lock_state, "held", {})
        depth = held.get(self._service_id, 1)
        if depth <= 1:
            held.pop(self._service_id, None)
        else:
            held[self._service_id] = depth - 1


class PgAdvisoryLock:
    """PostgreSQL session advisory lock for cross-pod VCL reconciliation."""

    def __init__(self, service_id: str, conn: Any) -> None:
        self._service_id = service_id
        self._conn = conn

    def __enter__(self) -> PgAdvisoryLock:
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        from contextlib import suppress

        held: dict[str, int] = getattr(_vcl_lock_state, "held", {})
        depth = held.get(self._service_id, 1)
        if depth <= 1:
            held.pop(self._service_id, None)
        else:
            held[self._service_id] = depth - 1
            return
        with suppress(Exception):
            self._conn.execute(
                "SELECT pg_advisory_unlock(hashtextextended('vcl_lock:' || ?, 0))",
                (self._service_id,),
            )
        with suppress(Exception):
            self._conn.close()


class FileLock:
    """File-based lock for concurrency control backed by ``filelock.SoftFileLock``."""

    def __init__(
        self,
        lock_path: Path,
        _lock: Any | None = None,
        *,
        heartbeat_interval: float | None = None,
        owner: str | None = None,
        service_id: str | None = None,
    ) -> None:
        self.lock_path = lock_path
        self._lock = _lock
        self._heartbeat_stop = threading.Event()
        self._heartbeat: threading.Thread | None = None
        self._heartbeat_interval = heartbeat_interval
        self._owner = owner
        self._service_id = service_id

    def start_heartbeat(self) -> None:
        if self._heartbeat_interval is None or self._owner is None:
            return

        def _beat() -> None:
            while not self._heartbeat_stop.wait(self._heartbeat_interval):
                try:
                    if self.lock_path.read_text() == self._owner:
                        self.lock_path.touch()
                except OSError:
                    return

        self._heartbeat = threading.Thread(target=_beat, name="fla-vcl-lock-heartbeat", daemon=True)
        self._heartbeat.start()

    def __enter__(self) -> FileLock:
        return self

    def __exit__(self, exc_type: Any, exc_val: Any, exc_tb: Any) -> None:
        from contextlib import suppress

        if self._service_id:
            held: dict[str, int] = getattr(_vcl_lock_state, "held", {})
            depth = held.get(self._service_id, 1)
            if depth <= 1:
                held.pop(self._service_id, None)
            else:
                held[self._service_id] = depth - 1
                return
        self._heartbeat_stop.set()
        if self._heartbeat is not None:
            self._heartbeat.join(timeout=1)
        if self._lock is not None:
            with suppress(OSError):
                self._lock.release()


def acquire_vcl_lock(service_id: str, timeout_sec: int = 300) -> FileLock | PgAdvisoryLock | _ReentrantVclLock:
    """Acquire a distributed (PostgreSQL advisory) or local file lock for reconciliation."""
    from contextlib import suppress

    from filelock import SoftFileLock
    from filelock import Timeout as _FileLockTimeout
    from tenacity import Retrying, retry_if_exception_type, wait_exponential

    from backend.core.metadata import pg_pool

    held: dict[str, int] = _vcl_lock_state.__dict__.setdefault("held", {})
    if held.get(service_id, 0) > 0:
        held[service_id] += 1
        return _ReentrantVclLock(service_id)

    start = time.time()
    if pg_pool.is_postgres():
        conn = pg_pool.get_pg_readonly_connection()
        if isinstance(conn, pg_pool.PgConnectionWrapper):
            try:
                for attempt in Retrying(
                    wait=wait_exponential(multiplier=0.1, exp_base=1.5, min=0.1, max=1.0),
                    retry=retry_if_exception_type(_VclLockBusy),
                    sleep=lambda s: time.sleep(s),
                    reraise=True,
                ):
                    with attempt:
                        row = conn.execute(
                            "SELECT pg_try_advisory_lock(hashtextextended('vcl_lock:' || ?, 0))",
                            (service_id,),
                        ).fetchone()
                        if row and bool(row[0]):
                            held[service_id] = 1
                            return PgAdvisoryLock(service_id, conn)
                        if (elapsed := time.time() - start) > timeout_sec:
                            raise LockAcquisitionTimeout(service_id, elapsed)
                        raise _VclLockBusy()
            except BaseException:
                with suppress(Exception):
                    conn.close()
                raise
        else:
            with suppress(Exception):
                conn.close()

    lock_path = Path(f"data/services/{service_id}.vcl.lock")
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    stale_seconds = float(os.getenv("FASTLY_VCL_LOCK_STALE_SECONDS", "300"))
    flock = SoftFileLock(str(lock_path), thread_local=False)
    for attempt in Retrying(
        wait=wait_exponential(multiplier=0.1, exp_base=1.5, min=0.1, max=1.0),
        retry=retry_if_exception_type(_FileLockTimeout),
        sleep=lambda s: time.sleep(s),
        reraise=True,
    ):
        with attempt:
            with suppress(FileNotFoundError, OSError):
                if time.time() - lock_path.stat().st_mtime > stale_seconds:
                    lock_path.unlink(missing_ok=True)
            try:
                flock.acquire(timeout=0)
                owner = f"{os.getpid()} {time.time_ns()}"
                with suppress(OSError):
                    lock_path.write_text(owner)
                held[service_id] = 1
                held_lock = FileLock(
                    lock_path,
                    _lock=flock,
                    heartbeat_interval=max(0.01, min(30.0, stale_seconds / 3)),
                    owner=owner,
                    service_id=service_id,
                )
                held_lock.start_heartbeat()
                return held_lock
            except _FileLockTimeout:
                if (elapsed := time.time() - start) > timeout_sec:
                    raise LockAcquisitionTimeout(service_id, elapsed) from None
                raise
    raise LockAcquisitionTimeout(service_id, time.time() - start)


def _upload_rum_tracker_best_effort(service_id: str, token: str, status_cb: Callable[[str], None] | None) -> None:
    if status_cb:
        status_cb("⏳ Ensuring RUM tracker JS is uploaded to FOS...")
    try:
        upload_rum_tracker_js(service_id, token, status_cb=status_cb)
    except Exception as e:
        logger.warning(f"Failed to upload RUM tracker JS: {e}")
        if status_cb:
            status_cb(f"⚠️  RUM JS upload warning: {redact_error_text(e)}")


def _update_local_config(service_id: str, mutate: Callable[[dict[str, Any]], None]) -> None:
    from backend.config import mutate_config

    if mutate_config(service_id, mutate) is None:
        raise RuntimeError(f"No config found for service {service_id}")


def fetch_active_version(service_id: str, token: str) -> int | None:
    """Fetch the currently active version number."""
    try:
        active = fastly("GET", f"/service/{service_id}/version/active", token=token)
        if isinstance(active, dict) and active.get("active"):
            return int(active["number"])
    except RuntimeError:
        pass
    try:
        resp = fastly("GET", f"/service/{service_id}/version", token=token)
        for item in _unwrap_fastly_list(resp):
            if isinstance(item, dict) and item.get("active"):
                return int(item["number"])
        return None
    except Exception:
        return None


def _unwrap_fastly_list(resp: object) -> list[dict]:
    if isinstance(resp, dict) and "items" in resp:
        return list(resp["items"])
    return resp if isinstance(resp, list) else []


def _delete_version_resource(service_id: str, version: int, resource_path: str, name: str, token: str) -> None:
    encoded_name = urllib.parse.quote(name, safe="")
    fastly(
        "DELETE",
        f"/service/{service_id}/version/{version}/{resource_path}/{encoded_name}",
        token=token,
        expect_empty=True,
    )


def _upsert_version_resource(
    service_id: str, version: int, resource_path: str, name: str, body: dict, token: str
) -> dict:
    encoded_name = urllib.parse.quote(name, safe="")
    item_url = f"/service/{service_id}/version/{version}/{resource_path}/{encoded_name}"
    collection_url = f"/service/{service_id}/version/{version}/{resource_path}"
    try:
        existing = fastly("GET", item_url, token=token)
    except RuntimeError:
        return fastly("POST", collection_url, body, token=token)
    if (
        resource_path == "logging/fos"
        and body.get("compression_codec")
        and isinstance(existing, dict)
        and int(existing.get("gzip_level") or 0) > 0
    ):
        fastly("PUT", item_url, {"gzip_level": 0}, token=token)
    return fastly("PUT", item_url, body, token=token)


def fetch_snippets(service_id: str, version: int, token: str) -> list[VCLSnippet]:
    """Fetch all VCL snippets for a service version."""
    try:
        resp = fastly("GET", f"/service/{service_id}/version/{version}/snippet", token=token)
        return [
            VCLSnippet(
                name=item.get("name", ""),
                priority=int(item.get("priority", 100)),
                body=item.get("snippet", ""),
                subroutine=item.get("type", "vcl_recv"),
            )
            for item in _unwrap_fastly_list(resp)
        ]
    except Exception:
        return []


def fetch_domains(service_id: str, version: int, token: str) -> list[str]:
    """Fetch the hostnames attached to a service version. Raises on an API failure."""
    resp = fastly("GET", f"/service/{service_id}/version/{version}/domain", token=token)
    return [str(item["name"]) for item in _unwrap_fastly_list(resp) if item.get("name")]


def fetch_logging_endpoints(service_id: str, version: int, token: str) -> list[LoggingEndpoint]:
    """Fetch the native FOS logging endpoints for a service version."""
    try:
        resp = fastly("GET", f"/service/{service_id}/version/{version}/logging/fos", token=token)
        endpoints: list[LoggingEndpoint] = []
        for item in _unwrap_fastly_list(resp):
            raw_codec = item.get("compression_codec")
            if raw_codec:
                codec = str(raw_codec)
            elif int(item.get("gzip_level") or 0) > 0:
                codec = "gzip"
            else:
                codec = "zstd"
            endpoints.append(
                LoggingEndpoint(
                    name=item.get("name", ""),
                    endpoint_type="fos",
                    path=item.get("path", ""),
                    period=int(item.get("period", 3600)),
                    response_condition=item.get("response_condition", "true"),
                    format_string=item.get("format", ""),
                    placement=item.get("placement", "none"),
                    response_object_name=item.get("response_object_name", ""),
                    compression_codec=codec,
                )
            )
        return endpoints
    except Exception:
        return []


def fetch_backends(service_id: str, version: int, token: str) -> list[Backend]:
    """Fetch all backends for a service version."""
    try:
        resp = fastly("GET", f"/service/{service_id}/version/{version}/backend", token=token)
        backends: list[Backend] = []
        for item in _unwrap_fastly_list(resp):
            cert_host = item.get("ssl_cert_hostname") or item.get("ssl_hostname") or ""
            sni_host = item.get("ssl_sni_hostname") or item.get("ssl_hostname") or ""
            backends.append(
                Backend(
                    name=item.get("name", ""),
                    address=item.get("address", ""),
                    port=int(item.get("port", 443)),
                    ssl_check_cert=item.get("ssl_check_cert", True),
                    ssl_hostname=cert_host or sni_host,
                    connect_timeout=int(item.get("connect_timeout", 1000)),
                    first_byte_timeout=int(item.get("first_byte_timeout", 15000)),
                    between_bytes_timeout=int(item.get("between_bytes_timeout", 10000)),
                    auto_loadbalance=item.get("auto_loadbalance", True),
                    use_ssl=item.get("use_ssl", True),
                    override_host=item.get("override_host") or "",
                    shield=item.get("shield") or "",
                    request_condition=item.get("request_condition") or "",
                    ssl_cert_hostname=cert_host,
                    ssl_sni_hostname=sni_host,
                )
            )
        return backends
    except Exception:
        return []


def fetch_dictionaries(service_id: str, version: int, token: str) -> list[ServiceDictionary]:
    """Fetch all service dictionaries (ConfigStore) for a service version."""
    dicts: list[ServiceDictionary] = []
    try:
        resp = fastly("GET", f"/service/{service_id}/version/{version}/dictionary", token=token)
        for item in _unwrap_fastly_list(resp):
            dict_id, entries_dict = item.get("id", ""), {}
            is_write_only = bool(item.get("write_only", False))
            if dict_id and not is_write_only:
                try:
                    items_resp = fastly("GET", f"/service/{service_id}/dictionary/{dict_id}/items", token=token)
                    items_entries = (
                        [items_resp]
                        if isinstance(items_resp, dict) and "items" not in items_resp
                        else _unwrap_fastly_list(items_resp)
                    )
                    for entry in items_entries:
                        if isinstance(entry, dict) and (key := entry.get("item_key", "") or entry.get("key", "")):
                            entries_dict[key] = entry.get("item_value", "") or entry.get("value", "")
                except Exception:
                    pass
            dicts.append(
                ServiceDictionary(
                    name=item.get("name", ""),
                    write_only=is_write_only,
                    items=entries_dict,
                    dictionary_id=dict_id,
                )
            )
    except Exception:
        pass
    return dicts


def clone_version(service_id: str, version: int, token: str, comment: str = "") -> int:
    """Clone an existing version to create a new draft."""
    new_version = int(fastly("PUT", f"/service/{service_id}/version/{version}/clone", token=token)["number"])
    if comment:
        fastly("PUT", f"/service/{service_id}/version/{new_version}", {"comment": comment}, token=token)
    return new_version


def delete_snippet(service_id: str, version: int, snippet_name: str, token: str) -> None:
    _delete_version_resource(service_id, version, "snippet", snippet_name, token)


def create_or_update_snippet(service_id: str, version: int, snippet: VCLSnippet, token: str) -> None:
    snippet_type = (
        snippet.subroutine.replace("vcl_", "") if snippet.subroutine.startswith("vcl_") else snippet.subroutine
    )
    body = {
        "name": snippet.name,
        "type": snippet_type,
        "priority": snippet.priority,
        "content": snippet.body,
        "dynamic": 0,
    }
    _upsert_version_resource(service_id, version, "snippet", snippet.name, body, token)


def delete_logging_endpoint(service_id: str, version: int, endpoint_name: str, token: str) -> None:
    _delete_version_resource(service_id, version, "logging/fos", endpoint_name, token)


def create_or_update_logging_endpoint(
    service_id: str,
    version: int,
    endpoint: LoggingEndpoint,
    token: str,
    bucket_name: str | None = None,
    region: str | None = None,
) -> None:
    """Create or update a native FOS logging endpoint."""
    body: dict[str, Any] = {
        "name": endpoint.name,
        "path": endpoint.path,
        "period": endpoint.period,
        "format": endpoint.format_string,
        "placement": endpoint.placement,
        "format_version": 2,
        "compression_codec": endpoint.compression_codec,
    }
    for k, v in (
        ("response_condition", endpoint.response_condition),
        ("bucket_name", bucket_name),
        ("region", region),
    ):
        if v:
            body[k] = v
    _upsert_version_resource(service_id, version, "logging/fos", endpoint.name, body, token)


def delete_backend(service_id: str, version: int, backend_name: str, token: str) -> None:
    _delete_version_resource(service_id, version, "backend", backend_name, token)


def create_or_update_backend(service_id: str, version: int, backend: Backend, token: str) -> None:
    """Create or update a backend."""
    cert_host = backend.ssl_cert_hostname or backend.ssl_hostname
    sni_host = backend.ssl_sni_hostname or backend.ssl_hostname
    body: dict[str, Any] = {
        "name": backend.name,
        "address": backend.address,
        "port": backend.port,
        "ssl_check_cert": backend.ssl_check_cert,
        "ssl_cert_hostname": cert_host or None,
        "ssl_sni_hostname": sni_host or None,
        "connect_timeout": backend.connect_timeout,
        "first_byte_timeout": backend.first_byte_timeout,
        "between_bytes_timeout": backend.between_bytes_timeout,
        "auto_loadbalance": backend.auto_loadbalance,
        "use_ssl": backend.use_ssl,
        "request_condition": backend.request_condition or None,
        "shield": backend.shield if backend.shield else None,
    }
    if backend.override_host:
        body["override_host"] = backend.override_host
    _upsert_version_resource(service_id, version, "backend", backend.name, body, token)


def delete_dictionary(service_id: str, version: int, dict_name: str, token: str) -> None:
    _delete_version_resource(service_id, version, "dictionary", dict_name, token)


def create_or_update_dictionary(service_id: str, version: int, dictionary: ServiceDictionary, token: str) -> None:
    """Create or update a service dictionary and its items without mutating immutable write_only."""
    encoded_name = urllib.parse.quote(dictionary.name, safe="")
    item_url = f"/service/{service_id}/version/{version}/dictionary/{encoded_name}"
    collection_url = f"/service/{service_id}/version/{version}/dictionary"
    try:
        existing = fastly("GET", item_url, token=token)
    except RuntimeError as exc:
        err_text = str(exc)
        if "404" not in err_text and "not found" not in err_text.lower():
            raise
        resp = fastly(
            "POST",
            collection_url,
            {"name": dictionary.name, "write_only": dictionary.write_only},
            token=token,
        )
    else:
        if isinstance(existing, dict) and existing.get("id"):
            resp = existing
        else:
            resp = fastly("PUT", item_url, {"name": dictionary.name}, token=token)
    if not (dict_id := resp.get("id", "")):
        raise RuntimeError(f"Failed to get dictionary ID for {dictionary.name}")
    if dictionary.items:
        _upsert_dictionary_items(service_id, dict_id, dictionary.items, token)


def _dictionary_items_digest(items: dict[str, str]) -> str:
    canonical = json.dumps(items, sort_keys=True, separators=(",", ":"))
    return hashlib.sha256(canonical.encode()).hexdigest()


def _sync_write_only_dictionary_items(
    service_id: str,
    current_dicts: list[ServiceDictionary],
    desired_dicts: list[ServiceDictionary],
    token: str,
    *,
    config_service_id: str | None = None,
) -> bool:
    """Versionlessly upsert changed write_only dictionary items without cloning VCL."""
    cur_by_name = {d.name: d for d in current_dicts}
    candidates = [
        (cur.dictionary_id, des)
        for des in desired_dicts
        if (cur := cur_by_name.get(des.name)) and cur.write_only and cur.dictionary_id and des.items
    ]
    if not candidates:
        return False
    cfg_id = config_service_id or service_id
    try:
        from backend import config as svcconfig

        cfg = svcconfig.load_config(cfg_id) or {}
    except Exception:
        cfg = {}
    raw_hashes = cfg.get("_write_only_dict_hashes")
    known_hashes = dict(raw_hashes) if isinstance(raw_hashes, dict) else {}
    updated_hashes: dict[str, str] = {}
    for dict_id, des in candidates:
        cache_key = f"{service_id}:{des.name}"
        digest = _dictionary_items_digest(des.items)
        if known_hashes.get(cache_key) == digest:
            continue
        _upsert_dictionary_items(service_id, dict_id, des.items, token)
        updated_hashes[cache_key] = digest
    if not updated_hashes:
        return False
    try:

        def _persist_hashes(target: dict[str, Any]) -> None:
            hashes = target.setdefault("_write_only_dict_hashes", {})
            if isinstance(hashes, dict):
                hashes.update(updated_hashes)

        _update_local_config(cfg_id, _persist_hashes)
    except Exception:
        logger.debug("Skipping _write_only_dict_hashes persist for %s", cfg_id, exc_info=True)
    return True


def _upsert_dictionary_items(service_id: str, dict_id: str, items: dict[str, str], token: str) -> None:
    for key, value in items.items():
        encoded_key = urllib.parse.quote(key, safe="")
        try:
            fastly(
                "PUT",
                f"/service/{service_id}/dictionary/{dict_id}/item/{encoded_key}",
                {"item_value": value},
                token=token,
            )
        except RuntimeError:
            fastly(
                "POST",
                f"/service/{service_id}/dictionary/{dict_id}/item",
                {"item_key": key, "item_value": value},
                token=token,
            )


def validate_version(service_id: str, version: int, token: str) -> bool:
    """Validate a service version."""
    try:
        return fastly("GET", f"/service/{service_id}/version/{version}/validate", token=token).get("status") == "ok"
    except RuntimeError as e:
        raise RuntimeError(f"VCL validation failed: {e}")


def activate_version(service_id: str, version: int, token: str) -> None:
    fastly("PUT", f"/service/{service_id}/version/{version}/activate", token=token)


def _fetch_highest_version(service_id: str, token: str, *, raise_on_error: bool = False) -> int | None:
    try:
        resp = fastly("GET", f"/service/{service_id}/version", token=token)
    except Exception as e:
        if raise_on_error:
            raise RuntimeError(f"Cannot determine version to clone for {service_id}: {e}")
        return None
    if isinstance(resp, list):
        items = resp
    elif isinstance(resp, dict):
        items = resp.get("items", [])
    else:
        items = []
    versions = sorted([int(v.get("number", 0)) for v in items if isinstance(v, dict)])
    return versions[-1] if versions else None


def _fetch_from_active(service_id: str, token: str, fetcher: Callable[[str, int, str], list[Any]]) -> list[Any]:
    active_ver = _get_cached_active_version(service_id, token)
    return fetcher(service_id, active_ver, token) if active_ver is not None else []


def _fetch_snippets(service_id: str, token: str) -> list[VCLSnippet]:
    return _fetch_from_active(service_id, token, fastly_integration.fetch_snippets)


def _fetch_domains(service_id: str, token: str) -> list[str]:
    return _fetch_from_active(service_id, token, fastly_integration.fetch_domains)


def _fetch_logging_endpoints(service_id: str, token: str) -> list[LoggingEndpoint]:
    return _fetch_from_active(service_id, token, fastly_integration.fetch_logging_endpoints)


def _fetch_backends(service_id: str, token: str) -> list[Backend]:
    return _fetch_from_active(service_id, token, fastly_integration.fetch_backends)


def _fetch_dictionaries(service_id: str, token: str) -> list[ServiceDictionary]:
    return _fetch_from_active(service_id, token, fastly_integration.fetch_dictionaries)


def _ensure_cdn_domain(
    service_id: str, domain: str, token: str, status_cb: Callable[[str], None] | None = None
) -> None:
    """Add ``domain`` to a REUSED CDN service if it isn't already attached."""
    active_ver = fastly_integration.fetch_active_version(service_id, token)
    if active_ver is None:
        return
    existing_domains = fastly("GET", f"/service/{service_id}/version/{active_ver}/domain", token=token)
    names = {d.get("name", "").lower() for d in existing_domains} if isinstance(existing_domains, list) else set()
    if domain.lower() in names:
        return
    if status_cb:
        status_cb(f"⏳ Domain '{domain}' missing from existing CDN service; adding...")
    draft_version = fastly_integration.clone_version(service_id, active_ver, token, f"Add missing domain {domain}")
    fastly("POST", f"/service/{service_id}/version/{draft_version}/domain", {"name": domain}, token=token)
    if error := _validate_draft(service_id, token, draft_version):
        raise RuntimeError(f"Failed to validate CDN domain addition for {service_id}: {error}")
    _activate_draft(service_id, token, draft_version)
    if status_cb:
        status_cb(f"✓ Domain '{domain}' added to existing CDN service")


def _fetch_active_version(service_id: str, token: str) -> int:
    ver = _get_cached_active_version(service_id, token)
    if ver is None:
        raise RuntimeError(f"No active version found for {service_id}")
    return ver


def _clone_active_version(service_id: str, token: str, desired_state: FeatureState | None = None) -> int:
    import datetime as dt

    ts = dt.datetime.now(dt.UTC).strftime("%Y-%m-%dT%H:%M:%SZ")
    comment = f"Fastly Log Analytics Reconciliation at {ts}"
    if desired_state is not None:
        enabled_features = [
            label
            for flag, label in (
                (desired_state.logging_enabled, "Request Logs"),
                (desired_state.rum_enabled, "RUM"),
                (bool(desired_state.scoring and desired_state.scoring.enabled), "Session Scoring"),
                (bool(desired_state.cmcd and desired_state.cmcd.enabled), "CMCD"),
            )
            if flag
        ]
        user_custom_fields = (
            [cf for cf in desired_state.log_fields.custom_fields if cf.get("name") not in _AUTO_INJECTED_NAMES]
            if desired_state.log_fields
            else []
        )
        if num_cf := len(user_custom_fields):
            enabled_features.append(f"{num_cf} Custom Field{'s' if num_cf > 1 else ''}")
        comment += (
            f" (Enabled: {', '.join(enabled_features)})" if enabled_features else " (All Features Disabled / Teardown)"
        )
    ver = _get_cached_active_version(service_id, token) or _fetch_highest_version(
        service_id, token, raise_on_error=True
    )
    if ver is not None:
        return fastly_integration.clone_version(service_id, ver, token, comment)
    raise RuntimeError(f"Cannot determine version to clone for {service_id}")


def _apply_diff(
    service_id: str,
    token: str,
    draft_version: int,
    diff: DiffResult,
    desired_endpoints: list[LoggingEndpoint] | None = None,
    desired_state: FeatureState | None = None,
    status_cb: Callable[[str], None] | None = None,
    current_snippets: list[VCLSnippet] | None = None,
    current_endpoints: list[LoggingEndpoint] | None = None,
) -> None:
    from backend import config as svcconfig
    from backend.core.fastly.client import ensure_condition

    desired_endpoints = desired_endpoints or []
    unmanaged_snippets = [s for s in (current_snippets or []) if not _is_managed_snippet(s.name)]
    vars_to_deconflict = (
        "fosAccessKey",
        "fosSecretKey",
        "fosBucket",
        "fosRegion",
        "fosHost",
        "canonicalHeaders",
        "signedHeaders",
        "canonicalRequest",
        "canonicalQuery",
        "stringToSign",
        "dateStamp",
        "signature",
        "scope",
    )
    for snippet in diff.snippets_to_add + diff.snippets_to_update:
        body, subroutine = snippet.body, snippet.subroutine
        for var_name in vars_to_deconflict:
            if any(
                subroutine == s.subroutine and f"declare local var.{var_name}" in s.body for s in unmanaged_snippets
            ):
                if status_cb:
                    status_cb(
                        f"ℹ️  unmanaged snippet already declares 'var.{var_name}' in '{subroutine}'. Skipping duplicate declaration."
                    )
                body = body.replace(
                    f"declare local var.{var_name} STRING;",
                    f"# declare local var.{var_name} STRING; (omitted to prevent collision with unmanaged snippet)",
                )
        snippet.body = body
    bucket_name = region = None
    try:
        cfg = svcconfig.load_config(service_id)
    except Exception:
        cfg = None
    if cfg:
        bucket_name = cfg.get("fos_bucket") or cfg.get("fos_bucket_name")
        region = cfg.get("fos_region") or "us-east-1"

    def _purge_outdated(
        names: list[str],
        label: str,
        deleter: Callable[[str, int, str, str], None],
        *,
        whitelist: set[str] | None = None,
        err_label: str = "",
        skip_fn: Callable[[str], bool] | None = None,
    ) -> None:
        for name in names:
            if skip_fn and skip_fn(name):
                continue
            if whitelist is not None and name not in whitelist:
                raise RuntimeError(
                    f"CRITICAL: Attempted to delete non-whitelisted {err_label} '{name}'. Whitelisted: {whitelist}"
                )
            if status_cb:
                status_cb(f"🧹 Removing outdated {label} '{name}'...")
            try:
                deleter(service_id, draft_version, name, token)
            except RuntimeError as exc:
                err_text = str(exc)
                if "404" not in err_text and "not found" not in err_text.lower():
                    raise

    _purge_outdated(
        diff.snippets_to_remove,
        "VCL snippet",
        fastly_integration.delete_snippet,
        skip_fn=lambda n: not _is_managed_snippet(n),
    )
    _purge_outdated(
        diff.endpoints_to_remove,
        "logging endpoint",
        fastly_integration.delete_logging_endpoint,
        skip_fn=lambda n: not _is_managed_endpoint(n, desired_state),
    )
    _purge_outdated(
        diff.backends_to_remove,
        "backend",
        fastly_integration.delete_backend,
        whitelist=MANAGED_BACKEND_NAMES,
        err_label="backend",
    )
    _purge_outdated(
        diff.dictionaries_to_remove,
        "edge dictionary",
        fastly_integration.delete_dictionary,
        whitelist=MANAGED_DICTIONARY_NAMES,
        err_label="dictionary",
    )

    def _ensure_cond_safe(name: str, statement: str, cond_type: str = "RESPONSE") -> None:
        try:
            ensure_condition(
                name=name,
                statement=statement,
                type=cond_type,
                service_id=service_id,
                version=draft_version,
                token=token,
            )
        except Exception as e:
            logging.error(f"Failed to ensure required condition {name}: {e}")
            raise

    if any(ep.response_condition == "log_analytics_condition" for ep in desired_endpoints):
        if status_cb:
            status_cb("➕ Configuring log analytics condition 'log_analytics_condition'...")
        cond_parts = ["!segmented_caching.is_inner_req"]
        if desired_state and desired_state.rum_enabled:
            cond_parts.append('req.url.path != "/rum-beacon"')
        if desired_state:
            if desired_state.edge_only:
                from backend.provision.fastly_api import _log_sampling_edge_clause

                cond_parts.append(_log_sampling_edge_clause(desired_state.scoring.enabled))
            if desired_state.sample_rate < 100:
                if getattr(desired_state, "ipw_sampling", False):
                    bps = desired_state.sample_rate * 100
                    cond_parts.append(
                        f'(resp.status >= 400 || (req.http.X-SigSci-Tags && req.http.X-SigSci-Tags != "") || time.elapsed.msec >= 1000 || randombool_seeded({bps}, 10000, std.strtol(substr(digest.hash_xxh64(client.ip), 0, 8), 16)))'
                    )
                else:
                    cond_parts.append(f"randombool({desired_state.sample_rate}, 100)")
            if desired_state.custom_condition and desired_state.custom_condition.strip():
                cond_parts.append(f"({desired_state.custom_condition.strip()})")
        _ensure_cond_safe("log_analytics_condition", " && ".join(cond_parts))
    if any(ep.response_condition == "rum_log_condition" for ep in desired_endpoints):
        if status_cb:
            status_cb("➕ Configuring RUM routing condition 'rum_log_condition'...")
        _ensure_cond_safe("rum_log_condition", build_rum_log_condition(desired_state))
    desired_backends_list = desired_backends(desired_state) if desired_state else []
    if any(ep.response_condition == "fastly_log_analytics_false" for ep in desired_endpoints) or any(
        b.request_condition == "fastly_log_analytics_false" for b in desired_backends_list
    ):
        if status_cb:
            status_cb("➕ Configuring request condition 'fastly_log_analytics_false'...")
        _ensure_cond_safe("fastly_log_analytics_false", "false", cond_type="REQUEST")
    for backend in diff.backends_to_add + diff.backends_to_update:
        if status_cb:
            status_cb(f"➕ Installing backend '{backend.name}'...")
        try:
            fastly_integration.create_or_update_backend(service_id, draft_version, backend, token)
        except Exception as e:
            logging.warning(f"WARNING: Backend creation failed for {backend.name}: {e}")
            raise
    for dictionary in diff.dictionaries_to_add + diff.dictionaries_to_update:
        if status_cb:
            status_cb(f"➕ Installing edge dictionary '{dictionary.name}'...")
        try:
            fastly_integration.create_or_update_dictionary(service_id, draft_version, dictionary, token)
        except Exception as e:
            logger.warning("Failed to install/update edge dictionary '%s': %s", dictionary.name, e)
            raise
    for snippet in diff.snippets_to_add + diff.snippets_to_update:
        if status_cb:
            status_cb(f"➕ Installing VCL snippet '{snippet.name}'...")
        try:
            fastly_integration.create_or_update_snippet(service_id, draft_version, snippet, token)
        except Exception as e:
            logger.warning("Failed to install/update VCL snippet '%s': %s", snippet.name, e)
            raise
    for endpoint in diff.endpoints_to_add + diff.endpoints_to_update:
        if status_cb:
            status_cb(f"➕ Installing logging endpoint '{endpoint.name}'...")
        try:
            fastly_integration.create_or_update_logging_endpoint(
                service_id, draft_version, endpoint, token, bucket_name=bucket_name, region=region
            )
        except Exception as e:
            logger.exception(f"Failed to install/update logging endpoint '{endpoint.name}': {e}")
            if status_cb:
                status_cb(f"❌ Failed to install logging endpoint '{endpoint.name}': {redact_error_text(e)}")
            raise


def _validate_draft(service_id: str, token: str, draft_version: int) -> str:
    try:
        if not fastly_integration.validate_version(service_id, draft_version, token):
            return f"VCL validation failed: version {draft_version} did not validate (status not ok)"
        return ""
    except RuntimeError as e:
        return str(e)


def _activate_draft(service_id: str, token: str, draft_version: int) -> None:
    fastly_integration.activate_version(service_id, draft_version, token)
    _invalidate_active_version_cache(service_id)


RUM_SURROGATE_KEY = "rum-js"


def _purge_rum_surrogate_key(service_id: str, token: str) -> None:
    from backend.core.fastly.client import fastly as fastly_client

    sched_logger = logging.getLogger("backend.scheduler")
    try:
        sched_logger.info(f"Purging RUM surrogate key {RUM_SURROGATE_KEY} on service {service_id}")
        fastly_client("POST", f"/service/{service_id}/purge/{RUM_SURROGATE_KEY}", token=token, expect_empty=True)
    except Exception as e:
        sched_logger.warning(f"Failed to purge surrogate key {RUM_SURROGATE_KEY} for service {service_id}: {e}")
