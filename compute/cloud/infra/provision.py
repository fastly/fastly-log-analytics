#!/usr/bin/env python3
"""CLI provisioning, front-VCL rendering, and Mode A/B disaster recovery for Cloud installs."""

from __future__ import annotations

import argparse
import base64
import contextlib
import datetime
import fcntl
import getpass
import hashlib
import hmac
import io
import ipaddress
import json
import logging
import os
import re
import secrets
import stat
import subprocess
import sys
import tarfile
import threading
import time
import urllib.parse
import uuid
import xml.etree.ElementTree as ET
from collections.abc import Callable, Iterator, Mapping
from concurrent.futures import ThreadPoolExecutor, as_completed
from pathlib import Path
from typing import Any

import httpx

_FILE_RESOLVED = Path(__file__).resolve()
REPO_ROOT = (
    _FILE_RESOLVED.parents[3]
    if len(_FILE_RESOLVED.parents) >= 4 and _FILE_RESOLVED.parents[2].name == "compute"
    else _FILE_RESOLVED.parents[2]
)
if str(REPO_ROOT) not in sys.path:
    sys.path.insert(0, str(REPO_ROOT))

from backend.core.fastly.client import API_BASE, SHIELD_MAP, region_endpoint, vcl_has_rate_limiting  # noqa: E402
from backend.core.retry import retry_call  # noqa: E402
from backend.provision import cli as _cli  # noqa: E402
from backend.provision import stores as _stores  # noqa: E402
from backend.provision import wasm_deploy as _wasm_deploy  # noqa: E402


def _normalize_version(version: str) -> str:
    value = version.strip().lower().lstrip("v")
    for pat, repl in ((r"(alpha|a)", "a"), (r"(beta|b)", "b"), (r"(rc|c)", "rc")):
        value = re.sub(rf"[-_.]?{pat}[-_.]?(?=\d)", repl, value)
    return value


def _load_dotenv(path: Path | None = None) -> None:
    if path is None and ("PYTEST_CURRENT_TEST" in os.environ or "pytest" in sys.modules):
        return
    env_path = path if path is not None else REPO_ROOT / ".env"
    if not env_path.is_file():
        return
    for raw in env_path.read_text(encoding="utf-8").splitlines():
        line = raw.strip()
        if not line or line.startswith("#"):
            continue
        if line.startswith("export "):
            line = line[len("export ") :].strip()
        if "=" not in line:
            continue
        key, _, val = line.partition("=")
        key = key.strip()
        val = val.strip().strip('"').strip("'")
        if key:
            os.environ.setdefault(key, val)


FOS_REGIONS = tuple(SHIELD_MAP.keys())

VCL = _FILE_RESOLVED.parents[1] / "vcl" / "front"
LOG = logging.getLogger("fla.bootstrap")
LINKS = {"secret": "fla_secrets", "config": "fla_config", "kv": "fla_state"}
DICTIONARIES = {
    "front_auth": ("fla_front_auth", True),
    "buckets": ("fla_fos_buckets", False),
    "credentials": ("fla_fos_credentials", True),
}
STATIC_FOS_DICTIONARY = ("fla_static_fos", True)
STATIC_FOS_KEY_DESC_PREFIX = "fla-static-ro-"
STATIC_FOS_UPLOAD_DESC_PREFIX = "fla-static-upload-"
STATIC_FOS_PRUNE_DESC_PREFIX = "fla-static-prune-"
STATIC_FOS_ADMIN_DESC_PREFIX = "fla-static-admin-"
STATIC_FOS_STATE_FILE = "static-fos-state.json"
STATIC_FOS_USAGE_CONFIG_KEY = "static_fos_usage"
STATIC_FOS_MIN_BILLED_DAYS = 30
STATIC_FOS_DEFAULT_KEEP_BUILDS = 2
CONFIG_STORE_MAX_ITEM_BYTES = 8000
STATIC_FOS_UPLOAD_ATTEMPTS = 3
STATIC_FOS_UPLOAD_WORKERS = 8
STATIC_FOS_LARGE_PUT_BYTES = 512 * 1024
STATIC_FOS_LARGE_PUT_WORKERS = 1
STATIC_FOS_UPLOAD_TIMEOUT = httpx.Timeout(connect=30.0, read=120.0, write=300.0, pool=120.0)
STATIC_FOS_BUCKET_ATTEMPTS = 5
STATIC_COMPRESSIBLE_EXTS = frozenset({".wasm", ".js", ".mjs", ".css", ".json", ".geojson", ".topojson", ".tsv", ".svg"})
MAX_ASSET_BYTES = 64 * 1024 * 1024
STATIC_CONTENT_TYPES: dict[str, str] = {
    ".js": "application/javascript",
    ".mjs": "application/javascript",
    ".css": "text/css",
    ".json": "application/json",
    ".map": "application/json",
    ".geojson": "application/json",
    ".topojson": "application/json",
    ".svg": "image/svg+xml",
    ".png": "image/png",
    ".ico": "image/x-icon",
    ".woff2": "font/woff2",
    ".woff": "font/woff",
    ".tsv": "text/tab-separated-values; charset=utf-8",
    ".wasm": "application/wasm",
}
_STATIC_ALLOWED_CONTENT_TYPES = frozenset(STATIC_CONTENT_TYPES.values())
_STATIC_BUCKET_RE = re.compile(r"[a-z0-9][a-z0-9-]{1,61}[a-z0-9]")
_STATIC_HASH_RE = re.compile(r"[a-f0-9]{16}")
_VERSIONED_DUCKDB_CORE = re.compile(r"duckdb/[^/]+/(?:duckdb-[^/]+|extensions/[^/]+/.+)")
_STATIC_KEY_SAFE_RE = re.compile(
    r"^static/(?:immutable|hash/[a-f0-9]{16})/(?:_next/static/[A-Za-z0-9._/@+\-\[\]]+|duckdb/[A-Za-z0-9._/@+\-]+|geo/[A-Za-z0-9._/@+\-]+|maplibre-gl-[A-Za-z0-9._\-]+|favicon\.ico|fastly\.svg)(?:\.(?:br|gz))?$"
)
_STATIC_VARIANT_PATH_RE = re.compile(
    r"^/(?:_next/static/[A-Za-z0-9._/@+\-\[\]]+|duckdb/[A-Za-z0-9._/@+\-]+|geo/[A-Za-z0-9._/@+\-]+|maplibre-gl-[A-Za-z0-9._\-]+|favicon\.ico|fastly\.svg)$"
)
_STATIC_VARIANT_ENCODINGS: dict[str, str | None] = {"identity": None, "gzip": "gzip", "br": "br"}
_DEPLOY_LOCK_PATH = Path("/tmp/fla-deploy.lock")
# The runtime caches these Config Store items as one `fla_config_bundle` item (src/setup.rs
# CONFIG_KEYS) and only rebuilds it when absent, so every item write must rewrite it.
CONFIG_BUNDLE_KEY = "fla_config_bundle"
BUNDLED_CONFIG_KEYS = (
    "public_base_url",
    "fla_service_id",
    "worker_service_id",
    "front_service_id",
    "worker_host",
    "compute_host",
    "install_name",
    "secret_store_id",
    "config_store_id",
    "kv_store_id",
    "front_auth_dictionary_id",
    "buckets_dictionary_id",
    "credentials_dictionary_id",
    "raw_prefix",
    "out_prefix",
    "window_s",
    "grace_s",
    "clock_interval_s",
    "run_interval_s",
)
# Backends on each service that point at another install service, by the peer role they target.
PEER_BACKENDS = {
    "compute": {"fla_worker": "worker", "fla_front": "front"},
    "worker": {"fla_compute": "compute", "fla_front": "front"},
    "front": {"fla": "compute", "fla_tick": "compute"},
}


def _by_name(items: Any) -> dict[str, dict[str, Any]]:
    return {
        str(item["name"]): item
        for item in (items if isinstance(items, list) else [])
        if isinstance(item, dict) and "name" in item
    }


HTTP_TRANSPORT: httpx.BaseTransport | None = None
# The ~25 MB package upload has taken over 90 s; Fastly ingests it slowly.
PACKAGE_UPLOAD_TIMEOUT_S = 300.0
PACKAGE_UPLOAD_ATTEMPTS = 3
API_READ_ATTEMPTS = 3
API_RETRY_BASE_DELAY_S = 1.0


def _http_client(
    *,
    timeout: float | httpx.Timeout,
    transport: httpx.BaseTransport | None = None,
    limits: httpx.Limits | None = None,
) -> httpx.Client:
    logging.getLogger("httpx").setLevel(logging.WARNING)
    logging.getLogger("httpcore").setLevel(logging.WARNING)
    active_transport = transport if transport is not None else HTTP_TRANSPORT
    kwargs: dict[str, Any] = {
        "timeout": timeout,
        "transport": active_transport,
        "follow_redirects": False,
        "trust_env": False,
    }
    if limits is not None:
        kwargs["limits"] = limits
    return httpx.Client(**kwargs)


class APIError(RuntimeError):
    """An API failure with no server body or credential material."""

    def __init__(self, message: str, *, status: int | None = None) -> None:
        super().__init__(message)
        self.status = status


class FastlyAPI:
    def __init__(
        self,
        token: str,
        *,
        transport: httpx.BaseTransport | None = None,
        attempts: int = 1,
    ) -> None:
        if not token:
            raise ValueError("A Fastly API token is required")
        self._token = token
        self._transport = transport
        self._attempts = max(1, attempts)
        self._run_id = uuid.uuid4().hex[:12]
        self._client: httpx.Client | None = None
        self._client_transport: httpx.BaseTransport | None = None

    def _get_client(self) -> httpx.Client:
        active_transport = self._transport if self._transport is not None else HTTP_TRANSPORT
        if self._client is None or self._client.is_closed or self._client_transport is not active_transport:
            if self._client is not None and not self._client.is_closed:
                self._client.close()
            self._client = _http_client(timeout=90.0, transport=active_transport)
            self._client_transport = active_transport
        return self._client

    def close(self) -> None:
        if self._client is not None and not self._client.is_closed:
            self._client.close()
        self._client = None
        self._client_transport = None

    def __enter__(self) -> FastlyAPI:
        return self

    def __exit__(self, *_args: object) -> None:
        self.close()

    def __del__(self) -> None:
        try:
            self.close()
        except Exception:
            pass

    def request(self, method: str, path: str, payload: Any = None, *, form: bool = False) -> Any:
        if not path.startswith("/") or "://" in path or "\n" in path:
            raise ValueError("API path must be relative to api.fastly.com")
        data = None
        headers = {"Fastly-Key": self._token, "Accept": "application/json"}
        if payload is not None:
            data = str(httpx.QueryParams(payload)).encode() if form else json.dumps(payload).encode()
            headers["Content-Type"] = "application/x-www-form-urlencoded" if form else "application/json"
        is_idempotent_read = method.upper() in {"GET", "HEAD"}
        return self._send(
            method,
            path,
            data,
            headers,
            attempts=API_READ_ATTEMPTS if is_idempotent_read else None,
            retry_base_delay=API_RETRY_BASE_DELAY_S if is_idempotent_read else 0.0,
        )

    def upload_package(self, service_id: str, version: int, package: Path) -> Any:
        boundary = "fla-" + uuid.uuid4().hex
        data = (
            (
                f"--{boundary}\r\n"
                'Content-Disposition: form-data; name="package"; filename="fla.tar.gz"\r\n'
                "Content-Type: application/gzip\r\n\r\n"
            ).encode()
            + package.read_bytes()
            + f"\r\n--{boundary}--\r\n".encode()
        )
        return self._send(
            "PUT",
            f"/service/{service_id}/version/{version}/package",
            data,
            {
                "Fastly-Key": self._token,
                "Accept": "application/json",
                "Content-Type": f"multipart/form-data; boundary={boundary}",
                "Expect": "100-continue",
            },
            timeout=PACKAGE_UPLOAD_TIMEOUT_S,
            attempts=PACKAGE_UPLOAD_ATTEMPTS,
            retry_base_delay=API_RETRY_BASE_DELAY_S,
        )

    def _send(
        self,
        method: str,
        path: str,
        data: bytes | None,
        headers: dict[str, str],
        *,
        timeout: float = 90.0,
        attempts: int | None = None,
        retry_base_delay: float = 0.0,
    ) -> Any:
        started = time.monotonic()
        status: int | None = None
        received = 0
        error_type: str | None = None
        url = API_BASE + path
        retry_validate_5xx = method.upper() == "GET" and path.split("?")[0].endswith("/validate")

        def _do_request() -> httpx.Response:
            resp = self._get_client().request(method, url, content=data, headers=headers, timeout=timeout)
            if retry_validate_5xx and 500 <= resp.status_code < 600:
                raise APIError(
                    f"Fastly {method} {path.split('?')[0]} returned {resp.status_code}",
                    status=resp.status_code,
                )
            return resp

        retry_attempts = self._attempts if attempts is None else max(1, attempts)
        retry_count = 0

        def _before_retry(exc: BaseException) -> None:
            nonlocal retry_count
            retry_count += 1
            LOG.warning(
                json.dumps(
                    {
                        "timestamp": datetime.datetime.now(datetime.UTC).isoformat(),
                        "event": "fastly.api_retry",
                        "run_id": self._run_id,
                        "method": method,
                        "path": path.split("?")[0],
                        "attempt": retry_count + 1,
                        "max_attempts": retry_attempts,
                        "error_type": type(exc).__name__,
                    }
                )
            )

        def _should_retry(exc: BaseException) -> bool:
            if isinstance(exc, (httpx.TransportError, TimeoutError)):
                return True
            return (
                retry_validate_5xx and isinstance(exc, APIError) and exc.status is not None and 500 <= exc.status < 600
            )

        try:
            response = retry_call(
                _do_request,
                retry_on=_should_retry,
                attempts=retry_attempts,
                base_delay=retry_base_delay,
                sleep=time.sleep,
                before_retry=_before_retry,
            )
            status = response.status_code
            body = response.content
            received = len(body)
            if status >= 400:
                raise APIError(f"Fastly {method} {path.split('?')[0]} returned {status}", status=status)
            return json.loads(body) if body else None
        except APIError as exc:
            error_type = type(exc).__name__
            if status is None and exc.status is not None:
                status = exc.status
            raise
        except (httpx.HTTPError, TimeoutError, OSError, json.JSONDecodeError) as exc:
            error_type = type(exc).__name__
            raise APIError(f"Fastly {method} {path.split('?')[0]} failed") from None
        finally:
            LOG.log(
                (logging.INFO if error_type is None and status is not None and status < 400 else logging.ERROR),
                json.dumps(
                    {
                        "timestamp": datetime.datetime.now(datetime.UTC).isoformat(),
                        "event": "fastly.api",
                        "run_id": self._run_id,
                        "method": method,
                        "path": path.split("?")[0],
                        "status": status,
                        "duration_ms": round((time.monotonic() - started) * 1000, 1),
                        "received_bytes": received,
                        "error_type": error_type,
                    }
                ),
            )


def domain(host: str) -> str:
    try:
        ipaddress.ip_address(host)
    except ValueError:
        pass
    else:
        raise ValueError("Backend must use a domain, not an IP address")
    if (
        len(host) > 253
        or "." not in host
        or not re.fullmatch(r"[a-z0-9](?:[a-z0-9.-]*[a-z0-9])?", host)
        or any(
            not label or len(label) > 63 or label.startswith("-") or label.endswith("-") for label in host.split(".")
        )
    ):
        raise ValueError("Expected a lowercase domain name without a scheme or path")
    return host


FOS_FIRST_BYTE_TIMEOUT_MS = "12000"


def backend(
    name: str,
    host: str,
    *,
    shield: bool = False,
    first_byte_timeout: str = "60000",
) -> dict[str, str]:
    domain(host)
    fields = {
        "name": name,
        "address": host,
        "override_host": host,
        "ssl_sni_hostname": host,
        "ssl_cert_hostname": host,
        "use_ssl": "1",
        "ssl_check_cert": "1",
        "port": "443",
        "prefer_ipv6": "0",
        "connect_timeout": "5000",
        "first_byte_timeout": first_byte_timeout,
        "between_bytes_timeout": "60000",
    }
    if shield:
        fields["shield"] = SHIELD_MAP["us-east-1"]
    return fields


# The front service's health checks are the clocks: `/_tick` drives ingest and maintenance,
# `/_flush` the operational-log flush in its own Compute execution. The VCL caches each at the
# IAD shield for 1 s (up to 5 s while a lease is held), or for the sleep TTL fla returns in
# `x-fla-tick-ttl` (up to 60 s), so at most one probe a second reaches fla while due, whose
# dispatcher decides whether anything runs. Every POP sends both probes and each is a billed front
# request. After the initial 1 s interval, `clock_interval_ms` in src/admin/reconcile.rs
# sets the cadence from the request and RUM periods. `fla_flush` uses `FLUSH_CLOCK_INTERVAL_MS`.
APP_CONDITION = (
    'req.url.path != "/_tick" && req.url.path != "/_flush" && req.url.path !~ "^/fos(/|$)" '
    '&& !req.http.x-fla-static-fos && req.url.path !~ "^/(_next/static/|duckdb/|geo/|maplibre-gl-|(favicon\\.ico|fastly\\.svg)$)"'
)
TICK_CONDITION = 'req.url.path == "/_tick" || req.url.path == "/_flush"'


def clock_healthcheck(name: str, host: str, path: str) -> dict[str, str]:
    return {
        "name": name,
        "host": domain(host),
        "path": path,
        "method": "GET",
        "check_interval": "1000",
        "timeout": "5000",
        "threshold": "1",
        "window": "2",
        "initial": "1",
        "expected_response": "200",
        "http_version": "1.1",
    }


def flush_clock_backend(host: str) -> dict[str, str]:
    return {
        **backend("fla_flush_clock", host),
        "request_condition": "fla_clock_never",
        "healthcheck": "fla_flush",
    }


def ensure_flush_clock(api: Any, base: str) -> None:
    """Adds the `/_flush` health check and its backend to a front draft that predates them."""
    checks = {item["name"]: item for item in api.request("GET", base + "/healthcheck")}
    clock = checks.get("fla_clock")
    if clock is None:
        raise ValueError("Front draft has no fla_clock health check; recover the front service first")
    host = public_host_for_domain(clock["host"])
    if "fla_flush" not in checks:
        api.request(
            "POST",
            base + "/healthcheck",
            clock_healthcheck("fla_flush", host, "/_flush"),
            form=True,
        )
    backends = {item["name"] for item in api.request("GET", base + "/backend")}
    if "fla_flush_clock" not in backends:
        api.request("POST", base + "/backend", flush_clock_backend(host), form=True)


MAX_DOMAIN_COLLISION_ATTEMPTS = 5


def opaque_subdomain(suffix: str) -> str:
    """Generate a CSPRNG opaque subdomain with >= 96 bits entropy and zero install-name correlation."""
    return domain(f"fla-{secrets.token_hex(12)}.{suffix}")


def _domain_suffix_for_role(role: str) -> str:
    return "global.ssl.fastly.net" if role == "front" else "edgecompute.app"


def public_host_for_domain(host: str) -> str:
    """Map Fastly's shared HTTP/1.1 service domain to its paired HTTP/2 freetls host."""
    suffix = ".global.ssl.fastly.net"
    if host.lower().endswith(suffix):
        return host[: -len(suffix)] + ".freetls.fastly.net"
    return host


def _service_domain_for_front(host: str) -> str:
    """Map a freetls.fastly.net public host back to the global.ssl.fastly.net domain Fastly registers."""
    suffix = ".freetls.fastly.net"
    if host.lower().endswith(suffix):
        return host[: -len(suffix)] + ".global.ssl.fastly.net"
    return host


def _is_domain_conflict(err: APIError) -> bool:
    return err.status == 409 or "returned 409" in str(err)


def load_inventory_domains(inventory_path: Path | None) -> dict[str, str]:
    """Read persisted service domains from a local inventory file when present."""
    if inventory_path is None or not inventory_path.exists():
        return {}
    try:
        data = json.loads(inventory_path.read_text())
    except (OSError, json.JSONDecodeError):
        return {}
    services = data.get("services")
    if not isinstance(services, dict):
        return {}
    out: dict[str, str] = {}
    for role in ("front", "compute", "worker"):
        entry = services.get(role)
        if isinstance(entry, dict) and isinstance(entry.get("domain"), str) and entry["domain"].strip():
            out[role] = domain(entry["domain"].strip())
    return out


def _rebuild_plan_with_domains(
    plan: dict[str, Any],
    hosts: Mapping[str, str],
    generated_domains: Mapping[str, bool] | None = None,
) -> dict[str, Any]:
    gen = (
        {role: bool(generated_domains.get(role, False)) for role in ("front", "compute", "worker")}
        if generated_domains is not None
        else {role: False for role in ("front", "compute", "worker")}
    )
    front_public_host = public_host_for_domain(hosts["front"]) if gen["front"] else hosts["front"]
    rebuilt = resource_plan(
        plan["install_name"],
        public_host=front_public_host,
        compute_host=hosts["compute"],
        worker_host=hosts["worker"],
    )
    if generated_domains is not None:
        rebuilt["generated_domains"] = gen
    return rebuilt


def _attach_domain_with_retry(
    api: Any,
    *,
    role: str,
    service_id: str,
    version: int,
    plan: dict[str, Any],
    inventory: dict[str, Any],
    inventory_path: Path,
) -> dict[str, Any]:
    """Persist domain in inventory before Fastly POST, retrying CSPRNG domains on 409 collision."""
    is_generated = bool(plan.get("generated_domains", {}).get(role, False))
    current_domain = plan["domains"][role]
    attempts = MAX_DOMAIN_COLLISION_ATTEMPTS if is_generated else 1
    for attempt in range(attempts):
        inventory["services"][role]["domain"] = current_domain
        _save(inventory_path, inventory)
        try:
            api.request(
                "POST",
                f"/service/{service_id}/version/{version}/domain",
                {"name": current_domain},
                form=True,
            )
            if current_domain != plan["domains"][role]:
                updated_hosts = {**plan["domains"], role: current_domain}
                plan = _rebuild_plan_with_domains(plan, updated_hosts, plan.get("generated_domains"))
            return plan
        except APIError as err:
            if not is_generated or not _is_domain_conflict(err) or attempt + 1 >= attempts:
                raise
            current_domain = opaque_subdomain(_domain_suffix_for_role(role))
    raise APIError(f"Domain collision exhausted for {role}", status=409)


def resource_plan(
    name: str = "fla",
    *,
    public_host: str | None = None,
    compute_host: str | None = None,
    worker_host: str | None = None,
    existing_domains: Mapping[str, str] | None = None,
) -> dict[str, Any]:
    if not re.fullmatch(r"[a-z][a-z0-9-]{0,39}", name) or name.endswith("-"):
        raise ValueError("Install name must be 1–40 lowercase letters, digits or hyphens")
    persisted = existing_domains or {}
    explicit = {
        "front": public_host,
        "compute": compute_host,
        "worker": worker_host,
    }
    hosts: dict[str, str] = {}
    generated_domains: dict[str, bool] = {}
    for role in ("front", "compute", "worker"):
        if explicit[role]:
            raw_host = domain(explicit[role])  # type: ignore[arg-type]
            hosts[role] = _service_domain_for_front(raw_host) if role == "front" else raw_host
            generated_domains[role] = False
        elif persisted.get(role):
            raw_host = domain(persisted[role])
            hosts[role] = _service_domain_for_front(raw_host) if role == "front" else raw_host
            generated_domains[role] = False
        else:
            hosts[role] = opaque_subdomain(_domain_suffix_for_role(role))
            generated_domains[role] = True
    public_host_final = public_host_for_domain(hosts["front"])
    raw_prefix = _cli.ANALYTICS_LOG_LAYOUT.split("year=")[0]
    return {
        "install_name": name,
        "services": {
            "compute": name,
            "worker": f"{name}-worker",
            "front": f"{name}-front",
        },
        "stores": {
            "secret": f"{name}_secrets",
            "config": f"{name}_config",
            "kv": f"{name}_state",
        },
        "links": LINKS.copy(),
        "domains": hosts,
        "generated_domains": generated_domains,
        "public_base_url": "https://" + public_host_final,
        "managed_prefix": f"{name}-",
        "backends": {
            "compute": [
                backend("api_fastly", "api.fastly.com"),
                backend("rt_fastly", "rt.fastly.com"),
                backend("fla_worker", hosts["worker"]),
                backend("fla_front", public_host_final),
                *[
                    backend(
                        "fos_" + region.replace("-", "_"),
                        region_endpoint(region),
                        first_byte_timeout=FOS_FIRST_BYTE_TIMEOUT_MS,
                    )
                    for region in FOS_REGIONS
                ],
            ],
            "worker": [
                backend("api_fastly", "api.fastly.com"),
                backend("rt_fastly", "rt.fastly.com"),
                backend("fla_compute", hosts["compute"]),
                backend("fla_front", public_host_final),
                *[
                    backend(
                        "fos_" + region.replace("-", "_"),
                        region_endpoint(region),
                        first_byte_timeout=FOS_FIRST_BYTE_TIMEOUT_MS,
                    )
                    for region in FOS_REGIONS
                ],
            ],
            "front": [
                {
                    **backend("fla", hosts["compute"], shield=True),
                    "request_condition": "fla_app",
                },
                {
                    **backend("fla_tick", hosts["compute"], shield=True),
                    "request_condition": "fla_tick",
                },
                {
                    **backend("fla_clock", public_host_final),
                    "request_condition": "fla_clock_never",
                    "healthcheck": "fla_clock",
                },
                flush_clock_backend(public_host_final),
            ],
        },
        "healthcheck": clock_healthcheck("fla_clock", public_host_final, "/_tick"),
        "flush_healthcheck": clock_healthcheck("fla_flush", public_host_final, "/_flush"),
        "dictionaries": {key: {"name": value[0], "write_only": value[1]} for key, value in DICTIONARIES.items()},
        "config_defaults": {
            "raw_prefix": raw_prefix,
            "out_prefix": "parquet/request/",
            "window_s": "120",
            "grace_s": "180",
            "clock_interval_s": "1",
            "run_interval_s": "120",
        },
        "secret_keys": [
            "session_key",
            "front_key",
            "cdn_key",
            "worker_secret",
            "admin_setup_hash",
            "fastly_token",
        ],
        "activation": "not performed; deploy frozen Compute packages separately",
        "fos": "one logged service; bucket, keys and front region routing provisioned in-app",
    }


def prepare_storage_backends(api: Any, base: str, front_host: str) -> None:
    desired = [
        backend("rt_fastly", "rt.fastly.com"),
        backend("fla_front", public_host_for_domain(front_host)),
        *[
            backend(
                "fos_" + region.replace("-", "_"),
                region_endpoint(region),
                first_byte_timeout=FOS_FIRST_BYTE_TIMEOUT_MS,
            )
            for region in FOS_REGIONS
        ],
    ]
    existing = {item["name"]: item for item in api.request("GET", base + "/backend")}
    for fields in desired:
        current = existing.get(fields["name"])
        if current is None:
            api.request("POST", base + "/backend", fields, form=True)
        elif any(
            str(current.get(key)) != value
            for key, value in fields.items()
            if key
            in (
                "address",
                "override_host",
                "ssl_sni_hostname",
                "ssl_cert_hostname",
            )
        ):
            raise ValueError("Existing storage backend identity differs; refusing replacement")
        elif any(
            str(current.get(key)).lower() not in (value, "true" if value == "1" else "false")
            for key, value in fields.items()
            if key in ("use_ssl", "ssl_check_cert", "prefer_ipv6")
        ) or (
            fields["name"].startswith("fos_") and str(current.get("first_byte_timeout")) != fields["first_byte_timeout"]
        ):
            api.request("PUT", base + "/backend/" + fields["name"], fields, form=True)


def setup_code() -> tuple[str, str]:
    code = secrets.token_urlsafe(24)
    return code, json.dumps(
        {
            "sha256": hashlib.sha256(code.encode()).hexdigest(),
            "expires_at": int(time.time()) + 900,
        }
    )


def initial_secrets(api_token: str) -> dict[str, str]:
    if not api_token:
        raise ValueError("A Fastly API token is required")
    # Expired placeholder: the first deploy issues the only initial setup code.
    placeholder = json.dumps(
        {
            "sha256": hashlib.sha256(secrets.token_bytes(32)).hexdigest(),
            "expires_at": 0,
        }
    )
    return {
        **{key: secrets.token_urlsafe(48) for key in ("session_key", "front_key", "cdn_key", "worker_secret")},
        "admin_setup_hash": placeholder,
        "fastly_token": api_token,
    }


EARLY_HINTS_MAX_BYTES = 4096
_EARLY_HINTS_BLOCK = re.compile(r"(?ms)^#EARLYHINTS_BEGIN\n.*?^#EARLYHINTS_END\n")
_BUILD_KEY_BLOCK = re.compile(r"(?ms)^#BUILDKEY_BEGIN\n.*?^#BUILDKEY_END\n")
_STATIC_FOS_BLOCK = re.compile(r"(?ms)^#STATIC_FOS_BEGIN\n.*?^#STATIC_FOS_END\n")
_EARLY_HINT_ROUTE = re.compile(r"/(?:[A-Za-z0-9_-]+(?:/[A-Za-z0-9_-]+)*)?")
_EARLY_HINT_LINK = re.compile(r"</(?!/)[A-Za-z0-9._~/%-]+>(?:; [a-z]+(?:=[A-Za-z0-9/._+-]+)?)+")
_EARLY_HINT_RESERVED = {"api", "auth", "fos", "_tick", "_flush", "_next", "duckdb", "geo"}


def early_hints_size(links: list[str]) -> int:
    """Bytes of the 103 header block: one `Link:` line (with CRLF) per hinted resource."""
    return sum(len("Link: ") + len(link) + 2 for link in links)


def _hint_dispatch(routes: list[tuple[str, str]]) -> list[str]:
    """Route chain on the normalized path: /x, /x/ and /x.html share /x; "" means /."""
    lines = [
        "  declare local var.fla_hint_route STRING;",
        '  set var.fla_hint_route = regsub(req.url.path, "(\\.html|/)$", "");',
        '  if (var.fla_hint_route == "") {',
        '    set var.fla_hint_route = "/";',
        "  }",
    ]
    for index, (route, body) in enumerate(routes):
        keyword = "if" if index == 0 else "} else if"
        lines.append(f'  {keyword} (var.fla_hint_route == "{route}") {{')
        lines.append(body)
    if routes:
        lines.append("  }")
    return lines


def early_hints_vcl(hints: dict[str, Any]) -> str:
    """Render the hint subs; every value is allowlisted so nothing can escape its VCL string.

    fla_early_hints (vcl_recv) passes each preload as its own early_hints() argument, one Link
    line each as in Fastly's example; falco's linter rejects a single-argument call, so routes
    need at least two preloads. fla_hint_links (vcl_deliver) repeats them as one Link header on
    the final HTML for clients that ignore 103 preloads (Safari, HTTP/1.1), followed by the
    route's rel=prefetch links, which Chrome ignores in a 103.
    """
    if not isinstance(hints, dict) or hints.get("version") != 1 or not isinstance(hints.get("routes"), dict):
        raise ValueError("Early hints must be a version 1 route map")
    early, final = [], []
    for route, links in sorted(hints["routes"].items()):
        if (
            not isinstance(route, str)
            or not _EARLY_HINT_ROUTE.fullmatch(route)
            or route.split("/")[1] in _EARLY_HINT_RESERVED
        ):
            raise ValueError(f"Unsafe early hints route: {route!r}")
        if not isinstance(links, list) or len(links) < 2:
            raise ValueError(f"Early hints for {route} need at least two links")
        if not all(isinstance(link, str) and _EARLY_HINT_LINK.fullmatch(link) for link in links):
            raise ValueError(f"Unsafe early hints link for {route}")
        if early_hints_size(links) > EARLY_HINTS_MAX_BYTES:
            raise ValueError(f"Early hints for {route} exceed {EARLY_HINTS_MAX_BYTES} bytes")
        preloads = [link for link in links if "rel=prefetch" not in link.split("; ")]
        if len(preloads) < 2:
            raise ValueError(f"Early hints for {route} need at least two preloads")
        # early_hints() sends the name verbatim and HTTP/2 rejects uppercase field names.
        args = ",\n      ".join(f'{{"link: {link}"}}' for link in preloads)
        early.append((route, f"    early_hints(\n      {args}\n    );"))
        final.append((route, f'    set resp.http.Link = {{"{", ".join(links)}"}};'))
    return "\n".join(
        [
            "#EARLYHINTS_BEGIN",
            "sub fla_early_hints {",
            *_hint_dispatch(early),
            "}",
            "",
            "sub fla_hint_links {",
            *_hint_dispatch(final),
            "}",
            "#EARLYHINTS_END",
            "",
        ]
    )


def build_key_vcl(build_sha: str) -> str:
    if not re.fullmatch(r"[a-f0-9]{40}", build_sha):
        raise ValueError("Front build key needs a 40-character lowercase build SHA")
    return "\n".join(
        [
            "#BUILDKEY_BEGIN",
            "sub fla_build_hash {",
            f'  set req.hash += "build:{build_sha}";',
            "}",
            "#BUILDKEY_END",
            "",
        ]
    )


def _validate_static_asset_path(path: str) -> None:
    if (
        not isinstance(path, str)
        or not path.startswith("/")
        or not _STATIC_VARIANT_PATH_RE.fullmatch(path)
        or "%" in path
        or "\\" in path
        or ".." in path
        or "//" in path
        or any(part in {"", ".", ".."} for part in path[1:].split("/"))
    ):
        raise ValueError(f"Unsafe static manifest path: {path!r}")


def static_fos_variants_from_manifest(manifest: Mapping[str, Any] | None) -> dict[str, str]:
    """Return only compressible static paths whose available encodings differ from `br,gz`."""
    if not manifest:
        return {}
    assets = manifest.get("assets")
    if not isinstance(assets, list):
        raise ValueError("Static manifest assets must be a list")
    overrides: dict[str, str] = {}
    for asset in assets:
        if not isinstance(asset, dict):
            raise ValueError("Invalid static manifest entry")
        path = asset.get("path")
        variants = asset.get("variants")
        if not isinstance(path, str) or not isinstance(variants, dict):
            raise ValueError("Invalid static manifest entry")
        ext = Path(path).suffix.lower()
        if ext not in STATIC_COMPRESSIBLE_EXTS:
            continue
        _validate_static_asset_path(path)
        codes = [code for name, code in (("br", "br"), ("gzip", "gz")) if name in variants]
        encoded = ",".join(codes)
        if encoded != "br,gz":
            overrides[path] = encoded
    return overrides


def _is_immutable_static_rel(rel: str) -> bool:
    return (rel.startswith("_next/static/") and not rel.startswith("_next/static/fla-static-build/")) or bool(
        _VERSIONED_DUCKDB_CORE.fullmatch(rel)
    )


def static_fos_hashes_from_manifest(manifest: Mapping[str, Any] | None) -> dict[str, str]:
    """Return `public_path -> sha256[:16]` rewrites for every mutable static asset."""
    if not manifest:
        return {}
    assets = manifest.get("assets")
    if not isinstance(assets, list):
        raise ValueError("Static manifest assets must be a list")
    hashes: dict[str, str] = {}
    for asset in assets:
        if not isinstance(asset, dict):
            raise ValueError("Invalid static manifest entry")
        path = asset.get("path")
        variants = asset.get("variants")
        if not isinstance(path, str) or not isinstance(variants, dict):
            raise ValueError("Invalid static manifest entry")
        _validate_static_asset_path(path)
        rel = path[1:]
        if _is_immutable_static_rel(rel):
            continue
        identity = variants.get("identity")
        identity_sha = identity.get("sha256") if isinstance(identity, dict) else None
        if not isinstance(identity_sha, str) or not re.fullmatch(r"[a-f0-9]{64}", identity_sha):
            raise ValueError(f"Mutable static asset {path!r} is missing a valid identity sha256")
        digest = identity_sha[:16]
        expected_key = f"static/hash/{digest}/{rel}"
        if "key" in asset and asset.get("key") != expected_key:
            raise ValueError(f"Static manifest key does not match content hash: {asset.get('key')!r}")
        if isinstance(identity, dict) and "key" in identity and identity.get("key") != expected_key:
            raise ValueError(f"Static manifest identity key does not match content hash: {identity.get('key')!r}")
        hashes[path] = digest
    return hashes


def static_fos_vcl(
    *,
    region: str | None = None,
    variants: Mapping[str, str] | None = None,
    hashes: Mapping[str, str] | None = None,
) -> str:
    """Render the static FOS rewrite lookup, backend selector, and encoding-exception table."""
    backend_lines: list[str] = []
    if region is not None:
        if region not in FOS_REGIONS:
            raise ValueError(f"Unsupported static FOS region: {region}")
        backend_lines.append(f"  set req.backend = F_fos_{region.replace('-', '_')};")
        backend_lines.append('  set req.http.x-fla-static-backend = "1";')
    variant_lines: list[str] = []
    for path, value in sorted((variants or {}).items()):
        _validate_static_asset_path(path)
        if value not in {"", "br", "gz", "br,gz"}:
            raise ValueError(f"Invalid static variant encoding: {value!r}")
        variant_lines.append(f'  "{path}": "{value}",')
    hash_lines: list[str] = []
    for path, digest in sorted((hashes or {}).items()):
        _validate_static_asset_path(path)
        if not isinstance(digest, str) or not _STATIC_HASH_RE.fullmatch(digest):
            raise ValueError(f"Invalid static content hash for {path!r}: {digest!r}")
        hash_lines.append(f'  "{path}": "{digest}",')
    return "\n".join(
        [
            "#STATIC_FOS_BEGIN",
            "sub fla_static_fos_rewrite {",
            '  set req.http.x-fla-static-hash = table.lookup(fla_static_hashes, req.http.x-fla-static-orig-path, "");',
            "}",
            "",
            "sub fla_static_backend {",
            *backend_lines,
            "}",
            "",
            "table fla_static_variants {",
            *variant_lines,
            "}",
            "",
            "table fla_static_hashes {",
            *hash_lines,
            "}",
            "#STATIC_FOS_END",
            "",
        ]
    )


def load_vcl(
    rate_limiting: bool = True,
    *,
    source: str | None = None,
    early_hints: dict[str, Any] | None = None,
    build_sha: str | None = None,
    static_fos_region: str | None = None,
    static_manifest: Mapping[str, Any] | None = None,
) -> str:
    content = (VCL / "main.vcl").read_text() if source is None else source
    if build_sha:
        # Builds from before edge-cached app shells have no block and never cache them.
        rendered_key = build_key_vcl(build_sha)
        content = _BUILD_KEY_BLOCK.sub(lambda _: rendered_key, content, count=1)
    if (static_fos_region or static_manifest is not None) and _STATIC_FOS_BLOCK.search(content):
        rendered_static = static_fos_vcl(
            region=static_fos_region,
            variants=static_fos_variants_from_manifest(static_manifest),
            hashes=static_fos_hashes_from_manifest(static_manifest),
        )
        content = _STATIC_FOS_BLOCK.sub(lambda _: rendered_static, content, count=1)
    if early_hints is not None:
        rendered = early_hints_vcl(early_hints)
        content, count = _EARLY_HINTS_BLOCK.subn(lambda _: rendered, content)
        if count != 1:
            raise ValueError("Front VCL has no early hints block to fill")
    if not rate_limiting:
        content = re.sub(
            r"(?m)^[ \t]*#[ \t]*RATELIMIT_BEGIN\n.*?^[ \t]*#[ \t]*RATELIMIT_END\n",
            "",
            content,
            flags=re.DOTALL,
        )
        flag_on = 'set req.http.x-fla-front-rl = "1";'
        if flag_on not in content:
            raise ValueError("Front VCL has no rate-limit flag to disable")
        content = content.replace(flag_on, 'set req.http.x-fla-front-rl = "0";')
    return content


def lint_front(
    rate_limiting: bool,
    *,
    source: str | None = None,
    early_hints: dict[str, Any] | None = None,
    build_sha: str | None = None,
    static_fos_region: str | None = None,
    static_manifest: Mapping[str, Any] | None = None,
) -> None:
    path = VCL / "tests" / f".lint-{uuid.uuid4()}.vcl"
    prelude = [
        'table fla_front_auth {\n  "front_key": "test-not-live",\n}',
        "table fla_fos_buckets {}",
        "table fla_fos_credentials {}",
        "table fla_static_fos {}",
    ]
    if static_fos_region is not None:
        fos_backend_name = f"F_fos_{static_fos_region.replace('-', '_')}"
        prelude.append(
            f'backend {fos_backend_name} {{\n  .host = "{region_endpoint(static_fos_region)}";\n  .port = "443";\n}}'
        )
    try:
        path.write_text(
            _cli.VclBuilder.join_lines(
                (
                    *prelude,
                    load_vcl(
                        rate_limiting,
                        source=source,
                        early_hints=early_hints,
                        build_sha=build_sha,
                        static_fos_region=static_fos_region,
                        static_manifest=static_manifest,
                    ),
                )
            )
        )
        subprocess.run(["falco", "lint", str(path)], check=True, capture_output=True)
    finally:
        path.unlink(missing_ok=True)


def account_has_rate_limiting(api: Any, *service_ids: str) -> bool | None:
    """Port of pinned v3 detection; an inaccessible service is not proof of no ERL."""
    for service_id in service_ids:
        if not service_id:
            continue
        try:
            versions = api.request("GET", f"/service/{service_id}/version")
            active = next(
                (version for version in versions if version.get("active") in (True, 1, "1", "true")),
                None,
            )
            if active is None:
                continue
            result = api.request(
                "GET",
                f"/service/{service_id}/version/{active['number']}/generated_vcl",
            )
            content = result.get("content", "")
            if content:
                return vcl_has_rate_limiting(content)
        except APIError:
            continue
    return None


def put_secret(api: Any, store_id: str, name: str, value: str) -> None:
    secret_endpoint = _stores.STORE_ENDPOINTS["secret"]
    api.request(
        "PUT",
        f"{secret_endpoint}/{store_id}/secrets",
        {"name": name, "secret": base64.b64encode(value.encode()).decode()},
    )


def admin_reset(api: Any, store_id: str) -> str:
    code, setup = setup_code()
    put_secret(api, store_id, "admin_setup_hash", setup)
    return code


def _sigv4_headers(
    method: str,
    host: str,
    path: str,
    region: str,
    access_key: str,
    secret_key: str,
    *,
    body: bytes = b"",
    query_params: Mapping[str, str] | None = None,
    extra_headers: Mapping[str, str] | None = None,
    now: datetime.datetime | None = None,
) -> dict[str, str]:
    """Build AWS SigV4 request headers for Fastly Object Storage using stdlib HMAC-SHA256."""
    timestamp = now or datetime.datetime.now(datetime.UTC)
    amz_date = timestamp.strftime("%Y%m%dT%H%M%SZ")
    date_stamp = timestamp.strftime("%Y%m%d")
    payload_hash = hashlib.sha256(body).hexdigest()
    canonical_uri = urllib.parse.quote(path, safe="/-_.~")
    canonical_query = "&".join(
        f"{ek}={ev}"
        for ek, ev in sorted(
            (urllib.parse.quote(k, safe="-_.~"), urllib.parse.quote(v, safe="-_.~"))
            for k, v in (query_params or {}).items()
        )
    )
    headers_to_sign: dict[str, str] = {
        "host": host,
        "x-amz-content-sha256": payload_hash,
        "x-amz-date": amz_date,
    }
    for key, value in (extra_headers or {}).items():
        if any(ch in key for ch in ("\r", "\n")) or any(ch in value for ch in ("\r", "\n")):
            raise ValueError("Header name or value contains newline characters")
        headers_to_sign[key.lower()] = value.strip()
    sorted_keys = sorted(headers_to_sign)
    canonical_headers = "".join(f"{key}:{headers_to_sign[key]}\n" for key in sorted_keys)
    signed_headers = ";".join(sorted_keys)
    canonical_request = "\n".join(
        [method.upper(), canonical_uri, canonical_query, canonical_headers, signed_headers, payload_hash]
    )
    scope = f"{date_stamp}/{region}/s3/aws4_request"
    string_to_sign = "\n".join(
        [
            "AWS4-HMAC-SHA256",
            amz_date,
            scope,
            hashlib.sha256(canonical_request.encode()).hexdigest(),
        ]
    )
    k_date = hmac.new(f"AWS4{secret_key}".encode(), date_stamp.encode(), hashlib.sha256).digest()
    k_region = hmac.new(k_date, region.encode(), hashlib.sha256).digest()
    k_service = hmac.new(k_region, b"s3", hashlib.sha256).digest()
    k_signing = hmac.new(k_service, b"aws4_request", hashlib.sha256).digest()
    signature = hmac.new(k_signing, string_to_sign.encode(), hashlib.sha256).hexdigest()
    return {
        "x-amz-content-sha256": payload_hash,
        "x-amz-date": amz_date,
        "Authorization": (
            f"AWS4-HMAC-SHA256 Credential={access_key}/{scope}, SignedHeaders={signed_headers}, Signature={signature}"
        ),
        **{key: value for key, value in (extra_headers or {}).items()},
    }


def _s3_request(
    method: str,
    region: str,
    bucket: str,
    key: str,
    *,
    access_key: str,
    secret_key: str,
    body: bytes = b"",
    query_params: Mapping[str, str] | None = None,
    content_type: str | None = None,
    content_encoding: str | None = None,
    extra_headers: Mapping[str, str] | None = None,
    transport: httpx.BaseTransport | None = None,
    client: httpx.Client | None = None,
    timeout: float = 120.0,
    attempts: int = 1,
) -> httpx.Response:
    if region not in FOS_REGIONS:
        raise ValueError(f"Unsupported FOS region: {region}")
    if not isinstance(bucket, str) or not _STATIC_BUCKET_RE.fullmatch(bucket):
        raise ValueError(f"Invalid FOS bucket name: {bucket!r}")
    host = region_endpoint(region)
    clean_key = key.lstrip("/")
    path = f"/{bucket}" if not clean_key else f"/{bucket}/{clean_key}"
    extra: dict[str, str] = {}
    if content_type is not None:
        if any(ch in content_type for ch in ("\r", "\n")):
            raise ValueError("Invalid Content-Type header")
        extra["Content-Type"] = content_type
    if content_encoding is not None:
        if content_encoding not in {"br", "gzip"} or any(ch in content_encoding for ch in ("\r", "\n")):
            raise ValueError(f"Invalid Content-Encoding header: {content_encoding!r}")
        extra["Content-Encoding"] = content_encoding
    for header_key, header_val in (extra_headers or {}).items():
        if any(ch in header_key for ch in ("\r", "\n")) or any(ch in header_val for ch in ("\r", "\n")):
            raise ValueError("Invalid S3 header")
        extra[header_key] = header_val
    canonical_query = "&".join(
        f"{ek}={ev}"
        for ek, ev in sorted(
            (urllib.parse.quote(k, safe="-_.~"), urllib.parse.quote(v, safe="-_.~"))
            for k, v in (query_params or {}).items()
        )
    )
    url = f"https://{host}{urllib.parse.quote(path, safe='/-_.~')}"
    if canonical_query:
        url = f"{url}?{canonical_query}"

    def _send() -> httpx.Response:
        headers = _sigv4_headers(
            method,
            host,
            path,
            region,
            access_key,
            secret_key,
            body=body,
            query_params=query_params,
            extra_headers=extra,
        )
        if client is not None:
            resp = client.request(method.upper(), url, content=body if body else None, headers=headers)
        else:
            with _http_client(timeout=timeout, transport=transport) as ephemeral:
                resp = ephemeral.request(method.upper(), url, content=body if body else None, headers=headers)
        if resp.status_code in {408, 429} or 500 <= resp.status_code < 600:
            raise APIError(f"FOS {method.upper()} returned {resp.status_code}", status=resp.status_code)
        return resp

    def _retryable(exc: BaseException) -> bool:
        if isinstance(exc, (httpx.TransportError, TimeoutError)):
            return True
        return (
            isinstance(exc, APIError)
            and exc.status is not None
            and (exc.status in {408, 429} or 500 <= exc.status < 600)
        )

    return retry_call(
        _send,
        retry_on=_retryable,
        attempts=max(1, attempts),
        base_delay=API_RETRY_BASE_DELAY_S,
        sleep=time.sleep,
    )


def _list_fos_keys(api: Any) -> list[dict[str, Any]]:
    response = api.request("GET", "/resources/object-storage/access-keys")
    items = response.get("data", []) if isinstance(response, dict) else response
    return [item for item in items if isinstance(item, dict)] if isinstance(items, list) else []


def _delete_fos_key(api: Any, access_key: str) -> None:
    try:
        api.request("DELETE", f"/resources/object-storage/access-keys/{urllib.parse.quote(access_key, safe='')}")
    except APIError as exc:
        if exc.status != 404:
            raise


def _create_temp_fos_key(
    api: Any,
    *,
    description: str,
    permission: str,
    buckets: list[str] | None = None,
) -> dict[str, str]:
    for existing in _list_fos_keys(api):
        if existing.get("description") == description and existing.get("access_key"):
            _delete_fos_key(api, str(existing["access_key"]))
    payload: dict[str, Any] = {"permission": permission, "description": description}
    if buckets is not None:
        payload["buckets"] = buckets
    created = api.request("POST", "/resources/object-storage/access-keys", payload)
    ak = created.get("access_key") if isinstance(created, dict) else None
    sk = created.get("secret_key") if isinstance(created, dict) else None
    if not isinstance(ak, str) or not ak or not isinstance(sk, str) or not sk:
        if isinstance(ak, str) and ak:
            _delete_fos_key(api, ak)
        raise APIError("FOS access key creation returned incomplete credentials")
    return {"access_key": ak, "secret_key": sk}


def _choose_static_region(api: Any, inventory: Mapping[str, Any]) -> str:
    existing = inventory.get("static_fos")
    if isinstance(existing, dict) and existing.get("region") in FOS_REGIONS:
        return str(existing["region"])
    front_id = inventory.get("services", {}).get("front", {}).get("id")
    buckets_id = inventory.get("dictionaries", {}).get("buckets", {}).get("id")
    if isinstance(front_id, str) and front_id and isinstance(buckets_id, str) and buckets_id:
        try:
            items = api.request("GET", f"/service/{front_id}/dictionary/{buckets_id}/items")
        except APIError:
            items = []
        if isinstance(items, list):
            for item in items:
                value = item.get("item_value") if isinstance(item, dict) else None
                if isinstance(value, str) and "|" in value:
                    _, _, region = value.partition("|")
                    if region in FOS_REGIONS:
                        return region
    return "us-east-1"


def _create_static_fos_bucket(
    api: Any,
    name: str,
    region: str,
    *,
    transport: httpx.BaseTransport | None = None,
) -> str:
    admin_desc = f"{STATIC_FOS_ADMIN_DESC_PREFIX}{name}"
    temp_key = _create_temp_fos_key(api, description=admin_desc, permission="read-write-admin")
    try:
        for attempt in range(STATIC_FOS_BUCKET_ATTEMPTS):
            candidate = f"{name[:40]}-static-{secrets.token_hex(6)}"
            body = (
                b""
                if region == "us-east-1"
                else (
                    '<CreateBucketConfiguration xmlns="http://s3.amazonaws.com/doc/2003-03-15/">'
                    f"<LocationConstraint>{region}</LocationConstraint>"
                    "</CreateBucketConfiguration>"
                ).encode()
            )
            resp = _s3_request(
                "PUT",
                region,
                candidate,
                "",
                access_key=temp_key["access_key"],
                secret_key=temp_key["secret_key"],
                body=body,
                content_type="application/xml" if body else None,
                transport=transport,
                attempts=STATIC_FOS_UPLOAD_ATTEMPTS,
            )
            if 200 <= resp.status_code < 300:
                return candidate
            if resp.status_code in {403, 409} and attempt + 1 < STATIC_FOS_BUCKET_ATTEMPTS:
                continue
            raise APIError(f"Static FOS bucket creation failed with status {resp.status_code}", status=resp.status_code)
    finally:
        _delete_fos_key(api, temp_key["access_key"])
    raise APIError("Static FOS bucket name collision exhausted")


def ensure_static_fos_backend(api: Any, base: str, region: str) -> None:
    """Ensure the front draft has the matching regional `fos_<region>` backend and condition."""
    if region not in FOS_REGIONS:
        raise ValueError(f"Unsupported static FOS region: {region}")
    name = f"fos_{region.replace('-', '_')}"
    condition = f"fla_{name}"
    host = region_endpoint(region)
    desired_statement = f'req.http.x-fla-fos-region == "{region}"'
    desired_condition = {
        "name": condition,
        "type": "REQUEST",
        "statement": desired_statement,
        "priority": "5",
    }
    conditions = _by_name(api.request("GET", base + "/condition"))
    current_condition = conditions.get(condition)
    if current_condition is None:
        api.request("POST", base + "/condition", desired_condition, form=True)
    elif str(current_condition.get("type", "")).upper() != "REQUEST":
        raise ValueError("Existing static FOS condition type differs; refusing replacement")
    elif current_condition.get("statement") != desired_statement:
        api.request("PUT", f"{base}/condition/{condition}", desired_condition, form=True)
    desired = {
        **backend(name, host, shield=True, first_byte_timeout=FOS_FIRST_BYTE_TIMEOUT_MS),
        "request_condition": condition,
    }
    backends = _by_name(api.request("GET", base + "/backend"))
    current = backends.get(name)
    if current is None:
        api.request("POST", base + "/backend", desired, form=True)
    elif any(
        str(current.get(key)) != value
        for key, value in desired.items()
        if key in ("address", "override_host", "ssl_sni_hostname", "ssl_cert_hostname")
    ):
        raise ValueError("Existing static FOS backend identity differs; refusing replacement")
    elif any(
        str(current.get(key)).lower() not in (desired[key], "true" if desired[key] == "1" else "false")
        for key in ("use_ssl", "ssl_check_cert", "prefer_ipv6")
    ) or any(
        str(current.get(key)) != desired[key] for key in ("port", "shield", "request_condition", "first_byte_timeout")
    ):
        api.request("PUT", f"{base}/backend/{name}", desired, form=True)


def ensure_static_fos(
    api: Any,
    inventory_path: Path,
    name: str,
    *,
    front_version: int,
    transport: httpx.BaseTransport | None = None,
) -> dict[str, Any]:
    """Idempotently provision the install-level private static bucket, read-only key, dict, and backend."""
    inventory = json.loads(inventory_path.read_text())
    front_id = inventory["services"]["front"]["id"]
    base = f"/service/{front_id}/version/{front_version}"
    static_meta = inventory.get("static_fos") if isinstance(inventory.get("static_fos"), dict) else {}
    region = _choose_static_region(api, inventory)
    bucket = static_meta.get("bucket")
    if not isinstance(bucket, str) or not _STATIC_BUCKET_RE.fullmatch(bucket):
        bucket = _create_static_fos_bucket(api, name, region, transport=transport)
        inventory["static_fos"] = {"bucket": bucket, "region": region}
        _save(inventory_path, inventory)
    elif static_meta.get("region") != region:
        inventory["static_fos"] = {"bucket": bucket, "region": region}
        _save(inventory_path, inventory)

    dict_name, write_only = STATIC_FOS_DICTIONARY
    dicts = _by_name(api.request("GET", base + "/dictionary"))
    created_dict = False
    if dict_name in dicts:
        existing_dict = dicts[dict_name]
        if write_only and existing_dict.get("write_only") is not True:
            raise ValueError(f"Existing dictionary {dict_name} must be write_only; refusing credential write")
        dict_id = str(existing_dict["id"])
    else:
        created = api.request(
            "POST",
            base + "/dictionary",
            {"name": dict_name, "write_only": "true" if write_only else "false"},
            form=True,
        )
        dict_id = str(created["id"])
        created_dict = True
    inventory.setdefault("dictionaries", {})["static_fos"] = {"id": dict_id, "name": dict_name}
    _save(inventory_path, inventory)

    ro_desc = f"{STATIC_FOS_KEY_DESC_PREFIX}{name}"
    matching = [key for key in _list_fos_keys(api) if key.get("description") == ro_desc]
    scope_ok = (
        len(matching) == 1
        and matching[0].get("permission") == "read-only-objects"
        and matching[0].get("buckets") == [bucket]
    )
    item_count = 0
    if not created_dict and scope_ok:
        try:
            info = api.request("GET", f"{base}/dictionary/{dict_id}/info")
            if isinstance(info, dict) and isinstance(info.get("item_count"), int):
                item_count = info["item_count"]
        except APIError:
            item_count = 0
    if created_dict or not scope_ok or item_count < 4:
        for old_key in matching:
            if old_key.get("access_key"):
                _delete_fos_key(api, str(old_key["access_key"]))
        ro_key = _create_temp_fos_key(
            api,
            description=ro_desc,
            permission="read-only-objects",
            buckets=[bucket],
        )
        for item_key, item_value in (
            ("bucket", bucket),
            ("region", region),
            ("ak", ro_key["access_key"]),
            ("sk", ro_key["secret_key"]),
        ):
            api.request(
                "PUT",
                f"/service/{front_id}/dictionary/{dict_id}/item/{item_key}",
                {"item_value": item_value},
                form=True,
            )

    ensure_static_fos_backend(api, base, region)
    return inventory


def _update_static_fos_build_keys(
    api: Any,
    inventory: Mapping[str, Any],
    new_build_sha: str,
    previous_build_sha: str | None,
) -> None:
    if not re.fullmatch(r"[a-f0-9]{40}", new_build_sha):
        raise ValueError("Static FOS build SHA must be 40 lowercase hex characters")
    front_id = inventory["services"]["front"]["id"]
    dict_id = inventory["dictionaries"]["static_fos"]["id"]
    if previous_build_sha and re.fullmatch(r"[a-f0-9]{40}", previous_build_sha) and previous_build_sha != new_build_sha:
        api.request(
            "PUT",
            f"/service/{front_id}/dictionary/{dict_id}/item/prev_build_sha",
            {"item_value": previous_build_sha},
            form=True,
        )
    api.request(
        "PUT",
        f"/service/{front_id}/dictionary/{dict_id}/item/build_sha",
        {"item_value": new_build_sha},
        form=True,
    )


def _validate_static_object_key(key: str) -> None:
    if (
        not _STATIC_KEY_SAFE_RE.fullmatch(key)
        or "%" in key
        or "\\" in key
        or ".." in key
        or "//" in key
        or any(part in {"", ".", ".."} for part in key.split("/"))
    ):
        raise ValueError(f"Unsafe static object key: {key!r}")


def _expected_static_base_key(asset_path: str, identity_sha256: str | None) -> str:
    _validate_static_asset_path(asset_path)
    rel = asset_path[1:]
    if _is_immutable_static_rel(rel):
        return f"static/immutable/{rel}"
    if not isinstance(identity_sha256, str) or not re.fullmatch(r"[a-f0-9]{64}", identity_sha256):
        raise ValueError(f"Mutable static asset {asset_path!r} needs a valid identity sha256")
    return f"static/hash/{identity_sha256[:16]}/{rel}"


def static_fos_state_path(inventory_path: Path) -> Path:
    return inventory_path.parent / STATIC_FOS_STATE_FILE


def _format_utc_z(dt: datetime.datetime | None = None) -> str:
    value = (dt or datetime.datetime.now(datetime.UTC)).astimezone(datetime.UTC)
    return value.strftime("%Y-%m-%dT%H:%M:%SZ")


def _parse_utc_z(raw: str) -> datetime.datetime:
    parsed = datetime.datetime.fromisoformat(raw.replace("Z", "+00:00"))
    if parsed.tzinfo is None:
        parsed = parsed.replace(tzinfo=datetime.UTC)
    return parsed.astimezone(datetime.UTC)


def _prune_retired_ledger(
    ledger: list[dict[str, Any]],
    *,
    now: datetime.datetime,
    days: int = STATIC_FOS_MIN_BILLED_DAYS,
) -> list[dict[str, Any]]:
    cutoff = now.astimezone(datetime.UTC) - datetime.timedelta(days=days)
    kept: list[dict[str, Any]] = []
    for entry in ledger:
        if not isinstance(entry, dict):
            continue
        key = entry.get("key")
        size = entry.get("size")
        deleted_at = entry.get("deleted_at")
        if not isinstance(key, str) or type(size) is not int or size < 0 or not isinstance(deleted_at, str):
            continue
        try:
            ts = _parse_utc_z(deleted_at)
        except ValueError:
            continue
        if ts >= cutoff:
            kept.append({"key": key, "size": size, "deleted_at": _format_utc_z(ts)})
    return kept


def _load_static_fos_state(state_path: Path) -> dict[str, Any]:
    if not state_path.exists():
        return {"retained_builds": [], "retired_ledger": [], "cumulative_class_a_ops": 0}
    raw = json.loads(state_path.read_text(encoding="utf-8"))
    if not isinstance(raw, dict):
        raise ValueError(f"Invalid static FOS state file: {state_path}")
    retained = raw.get("retained_builds", [])
    ledger = raw.get("retired_ledger", [])
    cumulative = raw.get("cumulative_class_a_ops", 0)
    if not isinstance(retained, list) or not isinstance(ledger, list) or type(cumulative) is not int or cumulative < 0:
        raise ValueError(f"Invalid static FOS state contents: {state_path}")
    validated_retained: list[dict[str, Any]] = []
    for entry in retained:
        if (
            not isinstance(entry, dict)
            or not isinstance(entry.get("build_sha"), str)
            or not re.fullmatch(r"[a-f0-9]{40}", entry["build_sha"])
            or not isinstance(entry.get("objects"), dict)
        ):
            raise ValueError(f"Invalid retained_builds entry in {state_path}")
        objs: dict[str, int] = {}
        for k, v in entry["objects"].items():
            if not isinstance(k, str) or type(v) is not int or v < 0:
                raise ValueError(f"Invalid retained object entry in {state_path}")
            _validate_static_object_key(k)
            objs[k] = v
        validated_retained.append({"build_sha": entry["build_sha"], "objects": objs})
    return {
        "retained_builds": validated_retained,
        "retired_ledger": list(ledger),
        "cumulative_class_a_ops": cumulative,
    }


def _manifest_objects_and_bytes(manifest: Mapping[str, Any]) -> tuple[dict[str, int], int, int]:
    assets = manifest.get("assets")
    if not isinstance(assets, list):
        raise ValueError("Static manifest assets must be a list")
    objects: dict[str, int] = {}
    immutable_bytes = 0
    hashed_bytes = 0
    for asset in assets:
        if not isinstance(asset, dict):
            raise ValueError("Invalid static manifest entry")
        variants = asset.get("variants")
        if not isinstance(variants, dict):
            raise ValueError("Invalid static manifest entry")
        for variant in variants.values():
            if not isinstance(variant, dict):
                raise ValueError("Invalid static variant entry")
            key = variant.get("key")
            size = variant.get("size")
            if not isinstance(key, str) or type(size) is not int or size < 0:
                raise ValueError("Invalid static variant entry")
            _validate_static_object_key(key)
            if key in objects:
                continue
            objects[key] = size
            if key.startswith("static/immutable/"):
                immutable_bytes += size
            elif key.startswith("static/hash/"):
                hashed_bytes += size
    return objects, immutable_bytes, hashed_bytes


def _parse_list_objects_v2(xml_bytes: bytes) -> tuple[list[tuple[str, int]], bool, str | None]:
    text = xml_bytes.decode("utf-8")
    upper = text.upper()
    if "<!DOCTYPE" in upper or "<!ENTITY" in upper:
        raise APIError("FOS ListObjectsV2 returned disallowed XML declaration")
    try:
        root = ET.fromstring(text)
    except ET.ParseError as exc:
        raise APIError("FOS ListObjectsV2 returned invalid XML") from exc

    def _local(tag: str) -> str:
        return tag.rsplit("}", 1)[-1]

    items: list[tuple[str, int]] = []
    is_truncated = False
    next_token: str | None = None
    for child in root:
        name = _local(child.tag)
        if name == "Contents":
            key: str | None = None
            size: int | None = None
            for field in child:
                fname = _local(field.tag)
                if fname == "Key" and field.text is not None:
                    key = field.text
                elif fname == "Size" and field.text is not None and field.text.isdigit():
                    size = int(field.text)
            if key is not None and size is not None:
                items.append((key, size))
        elif name == "IsTruncated" and child.text is not None:
            is_truncated = child.text.strip().lower() == "true"
        elif name == "NextContinuationToken" and child.text:
            next_token = child.text.strip()
    return items, is_truncated, next_token


def _build_static_fos_usage(
    *,
    updated_at: str,
    immutable_bytes: int,
    hashed_bytes: int,
    object_count: int,
    retired_30d_bytes: int,
    put_ops: int,
    head_ops: int,
    list_ops: int,
    delete_ops: int,
    cumulative_class_a_ops: int,
) -> dict[str, Any]:
    active_bytes = immutable_bytes + hashed_bytes
    # FOS bills PUT, LIST, and DELETE as Class A; HEAD is Class B (see shared/pricing_manifest.json).
    last_deploy_class_a_ops = put_ops + list_ops + delete_ops
    return {
        "schema_version": 1,
        "updated_at": updated_at,
        "active_bytes": active_bytes,
        "immutable_bytes": immutable_bytes,
        "hashed_bytes": hashed_bytes,
        "object_count": object_count,
        "retired_30d_bytes": retired_30d_bytes,
        "billed_floor_bytes": active_bytes + retired_30d_bytes,
        "last_deploy_class_a_ops": last_deploy_class_a_ops,
        "cumulative_class_a_ops": cumulative_class_a_ops,
        "last_deploy_put_ops": put_ops,
        "last_deploy_head_ops": head_ops,
        "last_deploy_list_ops": list_ops,
        "last_deploy_delete_ops": delete_ops,
        "min_billed_days": STATIC_FOS_MIN_BILLED_DAYS,
    }


def _write_static_fos_usage(api: Any, config_store_id: str, usage: Mapping[str, Any]) -> None:
    encoded = json.dumps(usage, sort_keys=True, separators=(",", ":"))
    if len(encoded.encode("utf-8")) > CONFIG_STORE_MAX_ITEM_BYTES:
        raise ValueError(f"static_fos_usage exceeds {CONFIG_STORE_MAX_ITEM_BYTES} bytes")
    endpoint = f"{_stores.STORE_ENDPOINTS['config']}/{config_store_id}"
    # Store inside fla_config_bundle instead of a 21st Config Store key: default Fastly
    # accounts cap Config Stores at 20 items, and setup.rs loads all string keys from the bundle.
    existing = _config_items_map(api.request("GET", f"{endpoint}/items"))
    bundle = {key: existing[key] for key in BUNDLED_CONFIG_KEYS if key in existing}
    bundle[STATIC_FOS_USAGE_CONFIG_KEY] = encoded
    bundle_raw = json.dumps(bundle, sort_keys=True, separators=(",", ":"))
    if len(bundle_raw.encode("utf-8")) > CONFIG_STORE_MAX_ITEM_BYTES:
        raise ValueError(f"{CONFIG_BUNDLE_KEY} exceeds {CONFIG_STORE_MAX_ITEM_BYTES} bytes")
    api.request("PUT", f"{endpoint}/item/{CONFIG_BUNDLE_KEY}", {"item_value": bundle_raw}, form=True)


def prune_static_assets(
    api: Any,
    *,
    name: str,
    bucket: str,
    region: str,
    state_path: Path,
    active_build_sha: str,
    active_objects: Mapping[str, int],
    keep_builds: int = STATIC_FOS_DEFAULT_KEEP_BUILDS,
    put_ops: int = 0,
    transport: httpx.BaseTransport | None = None,
    now: datetime.datetime | None = None,
    max_workers: int = STATIC_FOS_UPLOAD_WORKERS,
) -> dict[str, Any]:
    """Delete unreferenced `static/` objects older than `keep_builds` and update the 30-day ledger."""
    if isinstance(max_workers, bool) or not isinstance(max_workers, int) or max_workers < 1:
        raise ValueError("max_workers must be a positive integer")
    if type(keep_builds) is not int or keep_builds < 1:
        raise ValueError("keep_builds must be an integer >= 1")
    if not isinstance(bucket, str) or not _STATIC_BUCKET_RE.fullmatch(bucket):
        raise ValueError(f"Invalid static FOS bucket name: {bucket!r}")
    if region not in FOS_REGIONS:
        raise ValueError(f"Unsupported FOS region: {region}")
    if not re.fullmatch(r"[a-f0-9]{40}", active_build_sha):
        raise ValueError("Static FOS pruning needs a 40-character lowercase active build SHA")
    if not active_objects:
        raise ValueError("Refusing to prune static assets with an empty active manifest")
    if type(put_ops) is not int or put_ops < 0:
        raise ValueError("put_ops must be a non-negative integer")
    validated_active: dict[str, int] = {}
    for key, size in active_objects.items():
        if not isinstance(key, str) or not key.startswith("static/") or type(size) is not int or size < 0:
            raise ValueError(f"Invalid active static object entry: {key!r}")
        _validate_static_object_key(key)
        validated_active[key] = size

    now_dt = (now or datetime.datetime.now(datetime.UTC)).astimezone(datetime.UTC)
    now_iso = _format_utc_z(now_dt)
    state = _load_static_fos_state(state_path)
    retained = [entry for entry in state["retained_builds"] if entry["build_sha"] != active_build_sha]
    new_retained = [{"build_sha": active_build_sha, "objects": validated_active}, *retained][:keep_builds]
    keep_keys: set[str] = set()
    for entry in new_retained:
        keep_keys.update(entry["objects"].keys())

    retired_ledger = _prune_retired_ledger(state["retired_ledger"], now=now_dt)
    cumulative_class_a_ops = state["cumulative_class_a_ops"]
    list_ops = 0
    delete_ops = 0
    deleted_count = 0
    deleted_bytes = 0
    completed = False

    prune_desc = f"{STATIC_FOS_PRUNE_DESC_PREFIX}{name}"
    temp_key = _create_temp_fos_key(
        api,
        description=prune_desc,
        permission="read-write-objects",
        buckets=[bucket],
    )
    try:
        pool_limits = httpx.Limits(max_connections=max_workers, max_keepalive_connections=max_workers)
        with _http_client(timeout=120.0, transport=transport, limits=pool_limits) as s3_client:
            listed: dict[str, int] = {}
            continuation_token: str | None = None
            seen_tokens: set[str] = set()
            while True:
                params: dict[str, str] = {"list-type": "2", "prefix": "static/"}
                if continuation_token is not None:
                    params["continuation-token"] = continuation_token
                list_resp = _s3_request(
                    "GET",
                    region,
                    bucket,
                    "",
                    access_key=temp_key["access_key"],
                    secret_key=temp_key["secret_key"],
                    query_params=params,
                    client=s3_client,
                    attempts=STATIC_FOS_UPLOAD_ATTEMPTS,
                )
                if list_resp.status_code != 200:
                    raise APIError(
                        f"Static FOS ListObjectsV2 failed with status {list_resp.status_code}",
                        status=list_resp.status_code,
                    )
                list_ops += 1
                page_items, is_truncated, next_token = _parse_list_objects_v2(list_resp.content)
                for obj_key, obj_size in page_items:
                    if obj_key.startswith("static/"):
                        listed[obj_key] = obj_size
                if not is_truncated:
                    break
                if not next_token or next_token in seen_tokens:
                    raise APIError("Static FOS ListObjectsV2 returned an invalid continuation token")
                seen_tokens.add(next_token)
                continuation_token = next_token

            to_delete: list[tuple[str, int]] = []
            for obj_key, obj_size in sorted(listed.items()):
                if obj_key in keep_keys:
                    continue
                if not obj_key.startswith("static/") or not _STATIC_KEY_SAFE_RE.fullmatch(obj_key):
                    LOG.warning(
                        json.dumps(
                            {
                                "timestamp": now_iso,
                                "event": "static_fos.prune_skipped_invalid_key",
                            }
                        )
                    )
                    continue
                to_delete.append((obj_key, obj_size))

            if to_delete:
                abort = threading.Event()

                def _delete_one(item: tuple[str, int]) -> tuple[str, int, int] | None:
                    obj_key, obj_size = item
                    if abort.is_set():
                        return None
                    del_resp = _s3_request(
                        "DELETE",
                        region,
                        bucket,
                        obj_key,
                        access_key=temp_key["access_key"],
                        secret_key=temp_key["secret_key"],
                        client=s3_client,
                        attempts=STATIC_FOS_UPLOAD_ATTEMPTS,
                    )
                    if del_resp.status_code not in {200, 204, 404}:
                        abort.set()
                        raise APIError(
                            f"Static FOS DELETE failed with status {del_resp.status_code}",
                            status=del_resp.status_code,
                        )
                    return obj_key, obj_size, del_resp.status_code

                workers = max(1, min(max_workers, len(to_delete)))
                first_exc: BaseException | None = None
                with ThreadPoolExecutor(max_workers=workers) as pool:
                    futures = [pool.submit(_delete_one, item) for item in to_delete]
                    for fut in as_completed(futures):
                        try:
                            res = fut.result()
                        except BaseException as exc:
                            abort.set()
                            if first_exc is None:
                                first_exc = exc
                            continue
                        if res is None:
                            continue
                        obj_key, obj_size, status = res
                        delete_ops += 1
                        if status in {200, 204}:
                            deleted_count += 1
                            deleted_bytes += obj_size
                            retired_ledger.append({"key": obj_key, "size": obj_size, "deleted_at": now_iso})
                if first_exc is not None:
                    raise first_exc
        completed = True
    finally:
        _delete_fos_key(api, temp_key["access_key"])
        if completed or list_ops or delete_ops:
            retired_ledger = _prune_retired_ledger(retired_ledger, now=now_dt)
            updated_state = {
                "retained_builds": new_retained if completed else state["retained_builds"],
                "retired_ledger": retired_ledger,
                "cumulative_class_a_ops": cumulative_class_a_ops + put_ops + list_ops + delete_ops,
            }
            _save(state_path, updated_state)

    retired_30d_bytes = sum(entry["size"] for entry in retired_ledger)
    return {
        "list_ops": list_ops,
        "delete_ops": delete_ops,
        "deleted_count": deleted_count,
        "deleted_bytes": deleted_bytes,
        "retired_30d_bytes": retired_30d_bytes,
        "retained_builds": len(new_retained),
        "cumulative_class_a_ops": cumulative_class_a_ops + put_ops + list_ops + delete_ops,
    }


def _open_regular_file(path: Path) -> io.BufferedReader:
    flags = os.O_RDONLY | getattr(os, "O_NOFOLLOW", 0)
    fd = os.open(path, flags)
    try:
        if not stat.S_ISREG(os.fstat(fd).st_mode):
            raise ValueError(f"Static assets archive must be a regular file: {path}")
        return os.fdopen(fd, "rb")
    except BaseException:
        os.close(fd)
        raise


def _open_verified_static_archive(path: Path, expected_sha256: str) -> io.BufferedReader:
    stream = _open_regular_file(path)
    try:
        actual = hashlib.file_digest(stream, "sha256").hexdigest()
        if actual != expected_sha256:
            raise ValueError("Static assets archive changed after the recorded build")
        stream.seek(0)
        return stream
    except BaseException:
        stream.close()
        raise


def _head_matches_variant(
    head_resp: httpx.Response,
    *,
    expected_size: int,
    expected_content_type: str,
    expected_encoding: str | None,
    expected_sha: str,
    read_data: Callable[[], bytes],
) -> bool:
    raw_len = head_resp.headers.get("content-length")
    if raw_len is None or not raw_len.isdigit() or int(raw_len) != expected_size:
        return False
    if head_resp.headers.get("content-type") != expected_content_type:
        return False
    actual_encoding = head_resp.headers.get("content-encoding")
    if expected_encoding is None:
        if actual_encoding:
            return False
    elif actual_encoding != expected_encoding:
        return False
    meta_sha = head_resp.headers.get("x-amz-meta-sha256")
    if meta_sha is not None:
        return meta_sha.strip().lower() == expected_sha
    etag = head_resp.headers.get("etag")
    if etag is None:
        return False
    clean_etag = etag.strip().strip('"').lower()
    if not re.fullmatch(r"[0-9a-f]{32}", clean_etag):
        return False
    return hashlib.md5(read_data(), usedforsecurity=False).hexdigest() == clean_etag


def upload_static_assets(
    api: Any,
    *,
    name: str,
    bucket: str,
    region: str,
    archive_path: Path | None = None,
    archive_file: io.BufferedReader | None = None,
    manifest: Mapping[str, Any],
    transport: httpx.BaseTransport | None = None,
    max_workers: int = STATIC_FOS_UPLOAD_WORKERS,
) -> dict[str, int]:
    """Upload static assets and variants via SigV4 PUT, skipping objects already matching integrity."""
    if isinstance(max_workers, bool) or not isinstance(max_workers, int) or max_workers < 1:
        raise ValueError("max_workers must be a positive integer")
    if not isinstance(bucket, str) or not _STATIC_BUCKET_RE.fullmatch(bucket):
        raise ValueError(f"Invalid static FOS bucket name: {bucket!r}")
    if (archive_path is None) == (archive_file is None):
        raise ValueError("Provide exactly one of archive_path or archive_file")
    if manifest.get("version") != 1:
        raise ValueError("Static manifest must be version 1")
    build_sha = manifest.get("build_sha", "")
    if not isinstance(build_sha, str) or not re.fullmatch(r"[a-f0-9]{40}", build_sha):
        raise ValueError("Static manifest needs a 40-character lowercase build SHA")
    assets = manifest.get("assets")
    if not isinstance(assets, list):
        raise ValueError("Static manifest assets must be a list")
    plan: list[tuple[str, str, str | None, str, int, tarfile.TarInfo]] = []
    seen_keys: set[str] = set()
    with contextlib.ExitStack() as stack:
        if archive_file is not None:
            stream_obj = archive_file
        else:
            assert archive_path is not None
            stream_obj = stack.enter_context(_open_regular_file(archive_path))
        archive = stack.enter_context(tarfile.open(fileobj=stream_obj, mode="r:gz"))
        members = {member.name: member for member in archive.getmembers() if member.isfile()}
        for asset in assets:
            if not isinstance(asset, dict):
                raise ValueError("Invalid static manifest entry")
            asset_path = asset.get("path")
            content_type = asset.get("content_type")
            variants = asset.get("variants")
            if not isinstance(asset_path, str) or not isinstance(content_type, str) or not isinstance(variants, dict):
                raise ValueError("Invalid static manifest entry")
            identity_variant = variants.get("identity")
            identity_sha = identity_variant.get("sha256") if isinstance(identity_variant, dict) else None
            expected_base_key = _expected_static_base_key(asset_path, identity_sha)
            if "key" in asset and asset.get("key") != expected_base_key:
                raise ValueError(f"Static manifest key does not match asset path: {asset.get('key')!r}")
            ext = Path(asset_path).suffix.lower()
            expected_ct = STATIC_CONTENT_TYPES.get(ext)
            if (
                any(ch in content_type for ch in ("\r", "\n"))
                or content_type not in _STATIC_ALLOWED_CONTENT_TYPES
                or expected_ct is None
                or content_type != expected_ct
            ):
                raise ValueError(f"Invalid Content-Type {content_type!r} for static asset {asset_path!r}")
            for variant_name, variant in variants.items():
                if variant_name not in _STATIC_VARIANT_ENCODINGS or not isinstance(variant, dict):
                    raise ValueError("Invalid static variant entry")
                key = variant.get("key")
                arcname = variant.get("archive_path")
                expected_sha = variant.get("sha256")
                expected_size = variant.get("size")
                encoding = variant.get("content_encoding")
                if (
                    not isinstance(key, str)
                    or not isinstance(arcname, str)
                    or not isinstance(expected_sha, str)
                    or not re.fullmatch(r"[0-9a-f]{64}", expected_sha)
                    or type(expected_size) is not int
                    or not (0 <= expected_size <= MAX_ASSET_BYTES)
                    or encoding != _STATIC_VARIANT_ENCODINGS[variant_name]
                ):
                    raise ValueError("Invalid static variant entry")
                suffix = "" if encoding is None else ".br" if encoding == "br" else ".gz"
                if key != f"{expected_base_key}{suffix}":
                    raise ValueError(f"Static variant key does not match asset path: {key!r}")
                _validate_static_object_key(key)
                if key in seen_keys:
                    raise ValueError(f"Duplicate static object key in manifest: {key!r}")
                seen_keys.add(key)
                if arcname != f"objects/{key}" or arcname.startswith("/") or ".." in arcname.split("/"):
                    raise ValueError(f"Unsafe static archive entry path: {arcname!r}")
                member = members.get(arcname)
                if member is None:
                    raise ValueError(f"Static archive is missing entry {arcname!r}")
                if member.size != expected_size:
                    raise ValueError(f"Static archive entry {arcname!r} size mismatch")
                plan.append((key, content_type, encoding, expected_sha, expected_size, member))

        upload_desc = f"{STATIC_FOS_UPLOAD_DESC_PREFIX}{name}"
        temp_key = _create_temp_fos_key(
            api,
            description=upload_desc,
            permission="read-write-objects",
            buckets=[bucket],
        )
        uploaded = 0
        skipped = 0
        head_ops = 0
        put_ops = 0
        try:
            if plan:
                workers = max(1, min(max_workers, len(plan)))
                pool_limits = httpx.Limits(max_connections=workers, max_keepalive_connections=workers)
                large_put_sem = threading.Semaphore(STATIC_FOS_LARGE_PUT_WORKERS)
                tar_lock = threading.Lock()
                abort = threading.Event()

                def _upload_one(
                    item: tuple[str, str, str | None, str, int, tarfile.TarInfo],
                    _client: httpx.Client,
                ) -> tuple[int, int, int, int]:
                    key, content_type, encoding, expected_sha, expected_size, member = item
                    if abort.is_set():
                        return 0, 0, 0, 0
                    arcname = member.name
                    cached_data: bytes | None = None

                    def _read_entry() -> bytes:
                        nonlocal cached_data
                        if cached_data is None:
                            with tar_lock:
                                entry_stream = archive.extractfile(member)
                                if entry_stream is None:
                                    raise ValueError(f"Could not read static archive entry {arcname!r}")
                                raw = entry_stream.read(expected_size + 1)
                            if len(raw) != expected_size or hashlib.sha256(raw).hexdigest() != expected_sha:
                                raise ValueError(f"Static archive entry {arcname!r} failed integrity check")
                            cached_data = raw
                        return cached_data

                    head_resp = _s3_request(
                        "HEAD",
                        region,
                        bucket,
                        key,
                        access_key=temp_key["access_key"],
                        secret_key=temp_key["secret_key"],
                        client=_client,
                        attempts=STATIC_FOS_UPLOAD_ATTEMPTS,
                    )
                    if head_resp.status_code == 200:
                        if _head_matches_variant(
                            head_resp,
                            expected_size=expected_size,
                            expected_content_type=content_type,
                            expected_encoding=encoding,
                            expected_sha=expected_sha,
                            read_data=_read_entry,
                        ):
                            return 0, 1, 1, 0
                    elif head_resp.status_code != 404:
                        abort.set()
                        raise APIError(
                            f"Static FOS HEAD failed with status {head_resp.status_code}",
                            status=head_resp.status_code,
                        )
                    if abort.is_set():
                        return 0, 0, 1, 0
                    data = _read_entry()
                    with large_put_sem if expected_size >= STATIC_FOS_LARGE_PUT_BYTES else contextlib.nullcontext():
                        if abort.is_set():
                            return 0, 0, 1, 0
                        put_resp = _s3_request(
                            "PUT",
                            region,
                            bucket,
                            key,
                            access_key=temp_key["access_key"],
                            secret_key=temp_key["secret_key"],
                            body=data,
                            content_type=content_type,
                            content_encoding=encoding,
                            extra_headers={"x-amz-meta-sha256": expected_sha},
                            client=_client,
                            attempts=STATIC_FOS_UPLOAD_ATTEMPTS,
                        )
                    if not (200 <= put_resp.status_code < 300):
                        abort.set()
                        raise APIError(
                            f"Static FOS PUT failed with status {put_resp.status_code}",
                            status=put_resp.status_code,
                        )
                    return 1, 0, 1, 1

                with _http_client(
                    timeout=STATIC_FOS_UPLOAD_TIMEOUT,
                    transport=transport,
                    limits=pool_limits,
                ) as s3_client:
                    first_exc: BaseException | None = None
                    with ThreadPoolExecutor(max_workers=workers) as pool:
                        futures = [pool.submit(_upload_one, item, s3_client) for item in plan]
                        for fut in as_completed(futures):
                            try:
                                u, s, h, p = fut.result()
                            except BaseException as exc:
                                abort.set()
                                if first_exc is None:
                                    first_exc = exc
                                continue
                            uploaded += u
                            skipped += s
                            head_ops += h
                            put_ops += p
                    if first_exc is not None:
                        raise first_exc
        finally:
            _delete_fos_key(api, temp_key["access_key"])
    return {"uploaded": uploaded, "skipped": skipped, "put_ops": put_ops, "head_ops": head_ops}


def prepare_front(
    api: Any,
    inventory_path: Path,
    *,
    rate_limiting: bool | None = None,
    frozen_source: str | None = None,
    early_hints: dict[str, Any] | None = None,
    build_sha: str | None = None,
    static_fos_region: str | None = None,
    static_manifest: Mapping[str, Any] | None = None,
) -> dict[str, Any]:
    """Prepare and validate a front draft; activation remains the release wrapper's job."""
    inventory = json.loads(inventory_path.read_text())
    if build_sha is None:
        build_sha = inventory.get("build_sha") or None
    if static_fos_region is None and isinstance(inventory.get("static_fos"), dict):
        saved_region = inventory["static_fos"].get("region")
        if saved_region in FOS_REGIONS:
            static_fos_region = str(saved_region)
    lint_front(
        inventory["rate_limiting"] if rate_limiting is None else rate_limiting,
        source=frozen_source,
        early_hints=early_hints,
        build_sha=build_sha,
        static_fos_region=static_fos_region,
        static_manifest=static_manifest,
    )
    front_service = inventory["services"]["front"]
    service_id = front_service["id"]
    remote = api.request("GET", f"/service/{service_id}")
    if remote["name"] != front_service["name"] or remote["type"] != "vcl":
        raise ValueError("Front inventory identity does not match the remote service")
    if rate_limiting is None:
        rate_limiting = account_has_rate_limiting(api, service_id)
        if rate_limiting is None:
            rate_limiting = inventory["rate_limiting"]
        lint_front(
            rate_limiting,
            source=frozen_source,
            early_hints=early_hints,
            build_sha=build_sha,
            static_fos_region=static_fos_region,
            static_manifest=static_manifest,
        )
    versions = api.request("GET", f"/service/{service_id}/version")
    latest = max(versions, key=lambda version: int(version["number"]))
    if latest.get("active") in (True, 1, "1", "true") or latest.get("locked") in (
        True,
        1,
        "1",
        "true",
    ):
        latest = api.request("PUT", f"/service/{service_id}/version/{latest['number']}/clone")
    version = int(latest["number"])
    front_service["version"] = version
    inventory["activated"] = False
    inventory["configured"] = False
    inventory["rate_limiting"] = rate_limiting
    _save(inventory_path, inventory)
    base = f"/service/{service_id}/version/{version}"
    content = load_vcl(
        rate_limiting,
        source=frozen_source,
        early_hints=early_hints,
        build_sha=build_sha,
        static_fos_region=static_fos_region,
        static_manifest=static_manifest,
    )
    if static_fos_region and _STATIC_FOS_BLOCK.search(content):
        ensure_static_fos_backend(api, base, static_fos_region)
    api.request(
        "PUT",
        base + "/vcl/main",
        {"content": content, "main": "true"},
        form=True,
    )
    if "req.http.x-fla-fos-service" in content:
        api.request(
            "PUT",
            base + "/condition/fla_app",
            {"statement": APP_CONDITION},
            form=True,
        )
    api.request("PUT", base + "/condition/fla_tick", {"statement": TICK_CONDITION}, form=True)
    ensure_flush_clock(api, base)
    validation = api.request("GET", base + "/validate")
    if validation.get("status") != "ok":
        raise APIError("Front draft validation failed; no version was activated")
    inventory["configured"] = True
    _save(inventory_path, inventory)
    return inventory


_git = _wasm_deploy._git


def verify_provenance(root: Path, package: Path) -> dict[str, str]:
    return _wasm_deploy.verify_package_provenance(root, package, git_fn=_git)


def wait_for_front(
    host: str,
    build_sha: str,
    *,
    timeout_s: float = 180,
    interval_s: float = 3,
    transport: httpx.BaseTransport | None = None,
) -> None:
    probe_host = public_host_for_domain(domain(host))
    if timeout_s <= 0 or interval_s <= 0:
        raise ValueError("Readiness timeout and interval must be positive")
    started = time.monotonic()
    deadline = started + timeout_s
    attempts = 0
    last_status = None
    expected_sha = _normalize_version(build_sha)
    while time.monotonic() < deadline:
        remaining = deadline - time.monotonic()
        if remaining <= 0:
            break
        attempts += 1
        try:
            with _http_client(timeout=min(10.0, remaining), transport=transport) as client:
                response = client.get(
                    f"https://{probe_host}/version",
                    headers={"Accept": "application/json", "Cache-Control": "no-cache"},
                )
            last_status = response.status_code
            if last_status >= 400:
                if last_status not in {404, 500, 502, 503, 504}:
                    raise APIError(f"Front readiness returned {last_status}; HTML remains unpurged")
            else:
                data = json.loads(response.content[:16384])
                if (
                    last_status == 200
                    and isinstance(data, dict)
                    and isinstance(data.get("build_sha"), str)
                    and _normalize_version(data["build_sha"]) == expected_sha
                ):
                    LOG.info(
                        json.dumps(
                            {
                                "timestamp": datetime.datetime.now(datetime.UTC).isoformat(),
                                "event": "front.ready",
                                "attempts": attempts,
                                "duration_ms": round((time.monotonic() - started) * 1000, 1),
                            }
                        )
                    )
                    return
        except APIError:
            raise
        except (
            httpx.HTTPError,
            TimeoutError,
            ConnectionError,
            OSError,
            UnicodeError,
            json.JSONDecodeError,
        ):
            last_status = None
        remaining = deadline - time.monotonic()
        if remaining > 0:
            time.sleep(min(interval_s, remaining))
    LOG.error(
        json.dumps(
            {
                "timestamp": datetime.datetime.now(datetime.UTC).isoformat(),
                "event": "front.readiness_failed",
                "attempts": attempts,
                "status": last_status,
                "duration_ms": round((time.monotonic() - started) * 1000, 1),
            }
        )
    )
    raise APIError(
        f"Front readiness timed out after {timeout_s:g}s (last status {last_status}); "
        "versions are activated, HTML remains unpurged"
    )


def purge_html(api: Any, inventory_path: Path) -> dict[str, Any]:
    inventory = json.loads(inventory_path.read_text())
    front = inventory["services"]["front"]
    remote = api.request("GET", f"/service/{front['id']}")
    if remote["name"] != front["name"] or remote["type"] != "vcl":
        raise ValueError("Front inventory identity does not match the remote service")
    if not inventory.get("activated"):
        raise ValueError("Purge-only requires an already activated installation")
    build_sha = inventory.get("build_sha", "")
    if not re.fullmatch(r"[a-f0-9]{40}", build_sha):
        raise ValueError("Purge-only requires the recorded deployed build SHA")
    wait_for_front(front["domain"], build_sha)
    api.request("POST", f"/service/{front['id']}/purge/fla-html")
    inventory["html_purged"] = True
    _save(inventory_path, inventory)
    return inventory


def print_setup_code(code: str, *, color: bool = False) -> None:
    shown = f"\033[1;32m{code}\033[0m" if color else code
    print("One-time admin setup code (shown only once; only its hash is stored): " + shown)
    print(
        "Open /share-login and enter it under First-time setup or admin reset "
        "('Initial setup code (first-time admin)')."
    )
    print("Expires 15 minutes after generation. Generating a replacement invalidates the previous code.")
    print(
        "New codes may take about a minute or longer to reach the app. "
        "API write success does not confirm edge readiness."
    )
    print("Wait before retrying; avoid repeated submissions or regenerating codes.")


def activate_version(api: Any, service_id: str, version: int, attempts: int = 3) -> None:
    # Fastly has returned 200 for an activation that never took effect.
    path = f"/service/{service_id}/version/{version}"
    for attempt in range(attempts):
        api.request("PUT", path + "/activate")
        for _ in range(5):
            if api.request("GET", path).get("active"):
                return
            time.sleep(1)
        LOG.warning("activation of %s version %s did not take", service_id, version)
    raise APIError(f"Service {service_id} version {version} is not active after activation")


@contextlib.contextmanager
def _open_static_inputs(
    package: Path,
    provenance: Mapping[str, str],
    static_assets: Path | None,
    static_manifest: Path | None,
) -> Iterator[tuple[io.BufferedReader | None, dict[str, Any] | None]]:
    has_manifest_digest = "static_manifest_sha256" in provenance
    has_assets_digest = "static_assets_sha256" in provenance
    if static_assets is None and static_manifest is None and not has_manifest_digest and not has_assets_digest:
        yield None, None
        return
    if not (has_manifest_digest and has_assets_digest):
        raise ValueError("Provenance must record both static_assets_sha256 and static_manifest_sha256")
    assets_digest = provenance["static_assets_sha256"]
    manifest_digest = provenance["static_manifest_sha256"]
    if not re.fullmatch(r"[a-f0-9]{64}", assets_digest) or not re.fullmatch(r"[a-f0-9]{64}", manifest_digest):
        raise ValueError("Invalid frozen build provenance")
    assets_path = static_assets or (package.parent / _wasm_deploy.STATIC_ASSETS_FILE)
    if not assets_path.is_file():
        raise ValueError(f"Missing static assets archive: {assets_path}")
    if static_manifest is not None:
        raw_manifest = static_manifest.read_bytes()
        if hashlib.sha256(raw_manifest).hexdigest() != manifest_digest:
            raise ValueError("Static manifest changed after the recorded build")
        manifest = json.loads(raw_manifest)
    else:
        manifest = _wasm_deploy.load_static_manifest(package, dict(provenance))
    if not isinstance(manifest, dict) or manifest.get("build_sha") != provenance.get("build_sha"):
        raise ValueError("Static manifest build SHA does not match provenance")
    with _open_verified_static_archive(assets_path, assets_digest) as archive_stream:
        yield archive_stream, manifest


def deploy(
    api: Any,
    inventory_path: Path,
    package: Path,
    name: str,
    *,
    announce: Callable[[str], None] | None = None,
    static_assets: Path | None = None,
    static_manifest: Path | None = None,
    keep_builds: int = STATIC_FOS_DEFAULT_KEEP_BUILDS,
    s3_transport: httpx.BaseTransport | None = None,
) -> dict[str, Any]:
    if type(keep_builds) is not int or keep_builds < 1:
        raise ValueError("keep_builds must be an integer >= 1")
    root = REPO_ROOT
    provenance = verify_provenance(root, package)
    with _open_static_inputs(package, provenance, static_assets, static_manifest) as (
        static_archive_stream,
        loaded_manifest,
    ):
        expected_names = resource_plan(name)["services"]
        inventory = json.loads(inventory_path.read_text())
        if inventory["install_name"] != name:
            raise ValueError("Inventory install name does not match --name")
        previous_build_sha = inventory.get("build_sha") if isinstance(inventory.get("build_sha"), str) else None
        for role, expected in expected_names.items():
            service = inventory["services"][role]
            remote = api.request("GET", f"/service/{service['id']}")
            if (
                service["name"] != expected
                or remote["name"] != expected
                or remote["type"] != ("vcl" if role == "front" else "wasm")
            ):
                raise ValueError("Deployment inventory identity does not match remote services")
        inventory["activated"] = False
        inventory["html_purged"] = False
        _save(inventory_path, inventory)
        package_hashes = []
        for role in ("compute", "worker"):
            service = inventory["services"][role]
            service_id = service["id"]
            versions = api.request("GET", f"/service/{service_id}/version")
            latest = max(versions, key=lambda version: int(version["number"]))
            if latest.get("active") in (True, 1, "1", "true") or latest.get("locked") in (
                True,
                1,
                "1",
                "true",
            ):
                latest = api.request("PUT", f"/service/{service_id}/version/{latest['number']}/clone")
            version = int(latest["number"])
            service["version"] = version
            service["activated"] = False
            _save(inventory_path, inventory)
            verify_provenance(root, package)
            api.upload_package(service_id, version, package)
            base = f"/service/{service_id}/version/{version}"
            prepare_storage_backends(api, base, inventory["services"]["front"]["domain"])
            details = api.request("GET", base + "/package")
            metadata = details.get("metadata", {})
            remote_hash = metadata.get("files_hash") or metadata.get("hashsum")
            if not isinstance(remote_hash, str) or not remote_hash:
                raise APIError("Uploaded package has no verifiable remote files hash")
            package_hashes.append(remote_hash)
            service["package_files_hash"] = remote_hash
            _save(inventory_path, inventory)
            if api.request("GET", base + "/validate").get("status") != "ok":
                raise APIError("Compute draft validation failed; no version was activated")
        if len(set(package_hashes)) != 1:
            raise APIError("Compute package hashes differ; no version was activated")
        subdir = "compute/cloud" if package.resolve().parent.parent.name == "cloud" else "app"
        frozen_front = _git(root, "show", f"{provenance['build_sha']}:{subdir}/vcl/front/main.vcl")
        early_hints = _wasm_deploy.load_early_hints(package, provenance)
        static_fos_region: str | None = None
        upload_stats: dict[str, int] | None = None
        if loaded_manifest is not None and static_archive_stream is not None:
            front_draft = _ensure_draft_version(api, inventory["services"]["front"]["id"])
            inventory = ensure_static_fos(api, inventory_path, name, front_version=front_draft, transport=s3_transport)
            static_meta = inventory["static_fos"]
            static_fos_region = static_meta["region"]
            upload_stats = upload_static_assets(
                api,
                name=name,
                bucket=static_meta["bucket"],
                region=static_meta["region"],
                archive_file=static_archive_stream,
                manifest=loaded_manifest,
                transport=s3_transport,
            )
            LOG.info(
                json.dumps(
                    {
                        "timestamp": datetime.datetime.now(datetime.UTC).isoformat(),
                        "event": "static_fos.uploaded",
                        **upload_stats,
                    }
                )
            )
            _update_static_fos_build_keys(api, inventory, provenance["build_sha"], previous_build_sha)
        inventory = prepare_front(
            api,
            inventory_path,
            frozen_source=frozen_front,
            early_hints=early_hints,
            build_sha=provenance["build_sha"],
            static_fos_region=static_fos_region,
            static_manifest=loaded_manifest,
        )
        inventory.update(provenance)
        _save(inventory_path, inventory)
        for role in ("worker", "compute", "front"):
            verify_provenance(root, package)
            service = inventory["services"][role]
            activate_version(api, service["id"], int(service["version"]))
            service["activated"] = True
            _save(inventory_path, inventory)
        if not inventory.get("admin_code_issued"):
            code = admin_reset(api, inventory["stores"]["secret"]["id"])
            inventory["admin_code_issued"] = True
            _save(inventory_path, inventory)
            if announce is not None:
                announce(code)
        inventory["activated"] = True
        _save(inventory_path, inventory)
        result = purge_html(api, inventory_path)
        if loaded_manifest is not None and upload_stats is not None:
            front_id = result["services"]["front"]["id"]
            api.request("POST", f"/service/{front_id}/purge/fla-static")
            result["static_purged"] = True
            _save(inventory_path, result)
            static_meta = result["static_fos"]
            active_objects, immutable_bytes, hashed_bytes = _manifest_objects_and_bytes(loaded_manifest)
            prune_stats = prune_static_assets(
                api,
                name=name,
                bucket=static_meta["bucket"],
                region=static_meta["region"],
                state_path=static_fos_state_path(inventory_path),
                active_build_sha=provenance["build_sha"],
                active_objects=active_objects,
                keep_builds=keep_builds,
                put_ops=upload_stats["put_ops"],
                transport=s3_transport,
            )
            LOG.info(
                json.dumps(
                    {
                        "timestamp": _format_utc_z(),
                        "event": "static_fos.pruned",
                        **prune_stats,
                    }
                )
            )
            usage = _build_static_fos_usage(
                updated_at=_format_utc_z(),
                immutable_bytes=immutable_bytes,
                hashed_bytes=hashed_bytes,
                object_count=len(active_objects),
                retired_30d_bytes=prune_stats["retired_30d_bytes"],
                put_ops=upload_stats["put_ops"],
                head_ops=upload_stats["head_ops"],
                list_ops=prune_stats["list_ops"],
                delete_ops=prune_stats["delete_ops"],
                cumulative_class_a_ops=prune_stats["cumulative_class_a_ops"],
            )
            config_store_id = result.get("stores", {}).get("config", {}).get("id")
            if isinstance(config_store_id, str) and config_store_id:
                _write_static_fos_usage(api, config_store_id, usage)
            else:
                LOG.warning(
                    json.dumps(
                        {
                            "timestamp": _format_utc_z(),
                            "event": "static_fos.usage_skipped_no_config_store",
                        }
                    )
                )
        return result


def _save(path: Path, inventory: dict[str, Any]) -> None:
    pending = path.with_name(path.name + f".{uuid.uuid4()}.new")
    try:
        descriptor = os.open(pending, os.O_CREAT | os.O_WRONLY | os.O_EXCL, 0o600)
        with os.fdopen(descriptor, "w") as stream:
            json.dump(inventory, stream, indent=2)
            stream.write("\n")
            stream.flush()
            os.fsync(stream.fileno())
        os.replace(pending, path)
    finally:
        pending.unlink(missing_ok=True)


def _all_resources(api: Any, path: str) -> list[dict[str, Any]]:
    items = []
    cursor = None
    seen = set()
    while True:
        suffix = f"?{httpx.QueryParams({'cursor': cursor})}" if cursor else ""
        result = api.request("GET", path + suffix)
        if isinstance(result, list):
            items.extend(result)
            return items
        items.extend(result["data"])
        cursor = result.get("meta", {}).get("next_cursor")
        if not cursor:
            return items
        if cursor in seen:
            raise APIError("Store listing returned a repeated pagination cursor")
        seen.add(cursor)


def _list_services(api: Any) -> list[dict[str, Any]]:
    existing_services: list[dict[str, Any]] = []
    page = 1
    while True:
        found = api.request("GET", f"/service?page={page}&per_page=100")
        existing_services.extend(found)
        if len(found) < 100:
            break
        page += 1
    return existing_services


def _validate_store_id(kind: str, store_id: str | None) -> None:
    if store_id is not None and not re.fullmatch(r"[a-zA-Z0-9_-]+", store_id):
        raise ValueError(f"Invalid {kind} store ID")


def _resolve_store(
    api: Any,
    kind: str,
    expected_name: str,
    explicit_id: str | None,
) -> dict[str, str]:
    endpoint = _stores.STORE_ENDPOINTS[kind]
    if explicit_id is not None:
        _validate_store_id(kind, explicit_id)
        remote = api.request("GET", f"{endpoint}/{explicit_id}")
        if not isinstance(remote, dict):
            raise APIError(f"Unexpected {kind} store response")
        return {
            "id": str(remote.get("id") or explicit_id),
            "name": str(remote.get("name") or expected_name),
        }
    matching = [
        store
        for store in _all_resources(api, endpoint)
        if store.get("name") == expected_name and not store.get("deleted_at")
    ]
    if len(matching) != 1:
        raise ValueError(f"Expected exactly one {kind} store named {expected_name}; supply --{kind}-store-id")
    return {"id": str(matching[0]["id"]), "name": str(matching[0]["name"])}


def _latest_version(api: Any, service_id: str) -> tuple[int, bool]:
    versions = api.request("GET", f"/service/{service_id}/version")
    if not isinstance(versions, list) or not versions:
        raise APIError(f"Service {service_id} has no versions")
    latest = max(versions, key=lambda item: int(item["number"]))
    number = int(latest["number"])
    immutable = latest.get("active") in (True, 1, "1", "true") or latest.get("locked") in (
        True,
        1,
        "1",
        "true",
    )
    return number, immutable


def _ensure_draft_version(api: Any, service_id: str) -> int:
    number, immutable = _latest_version(api, service_id)
    if immutable:
        cloned = api.request("PUT", f"/service/{service_id}/version/{number}/clone")
        return int(cloned["number"])
    return number


def _active_version(api: Any, service_id: str) -> int | None:
    versions = api.request("GET", f"/service/{service_id}/version")
    active = [
        int(item["number"])
        for item in (versions if isinstance(versions, list) else [])
        if isinstance(item, dict) and item.get("active") in (True, 1, "1", "true")
    ]
    return max(active) if active else None


def _served_version(api: Any, service_id: str) -> int:
    active = _active_version(api, service_id)
    return active if active is not None else _latest_version(api, service_id)[0]


def _clone_active_version(api: Any, service_id: str) -> int:
    """A draft built from what is serving, never from a leftover unlocked draft that may hold an unvetted package."""
    active = _active_version(api, service_id)
    if active is None:
        return _ensure_draft_version(api, service_id)
    cloned = api.request("PUT", f"/service/{service_id}/version/{active}/clone")
    return int(cloned["number"])


def _has_active_version(api: Any, service_id: str) -> bool:
    versions = api.request("GET", f"/service/{service_id}/version")
    return any(
        isinstance(item, dict) and item.get("active") in (True, 1, "1", "true")
        for item in (versions if isinstance(versions, list) else [])
    )


PEER_BACKEND_FIELDS = ("address", "override_host", "ssl_cert_hostname", "ssl_sni_hostname")


def _stale_peer_backends(api: Any, base: str, role: str, hosts: Mapping[str, str]) -> dict[str, str]:
    """Backends on `base` that point at a peer service other than its host in `hosts`, by peer role."""
    targets = {name: peer for name, peer in PEER_BACKENDS[role].items() if peer in hosts}
    if not targets:
        return {}
    backends = _by_name(api.request("GET", base + "/backend"))
    stale: dict[str, str] = {}
    for name, peer in targets.items():
        item = backends.get(name)
        if item is not None and any(str(item.get(field)) != hosts[peer] for field in PEER_BACKEND_FIELDS):
            stale[name] = peer
    return stale


def _normalize_origin(base_url: str) -> str:
    raw = base_url.strip()
    parsed = urllib.parse.urlsplit(raw)
    if parsed.scheme != "https":
        raise ValueError("Base URL must use https://")
    if (
        parsed.username
        or parsed.password
        or "@" in parsed.netloc
        or parsed.query
        or "?" in raw
        or parsed.fragment
        or "#" in raw
    ):
        raise ValueError("Base URL must be an origin without credentials, query, or fragment")
    if parsed.path not in ("", "/"):
        raise ValueError("Base URL must be an origin without a path")
    host = domain(parsed.hostname or "")
    port = parsed.port
    if port is not None and port != 443:
        return f"https://{host}:{port}"
    return f"https://{host}"


def _normalize_session_cookie(raw: str) -> str:
    value = raw.strip()
    if value.startswith("fla_session="):
        value = value[len("fla_session=") :].strip()
    if not value or any(ch in value for ch in ("\r", "\n", ";")):
        raise ValueError("Invalid admin session cookie")
    return value


def _config_items_map(raw: Any) -> dict[str, str]:
    items = raw["data"] if isinstance(raw, dict) and isinstance(raw.get("data"), list) else raw
    if not isinstance(items, list):
        return {}
    out: dict[str, str] = {}
    for item in items:
        if isinstance(item, dict) and "item_key" in item and "item_value" in item:
            out[str(item["item_key"])] = str(item["item_value"])
    return out


def _put_config_items(api: Any, endpoint: str, existing: Mapping[str, str], updates: Mapping[str, str]) -> None:
    """Writes Config Store items, then rewrites the runtime's cached bundle when bundled keys change."""
    for key, value in updates.items():
        api.request("PUT", f"{endpoint}/item/{key}", {"item_value": value}, form=True)
    if any(key in BUNDLED_CONFIG_KEYS for key in updates):
        merged = {**existing, **updates}
        bundle = {key: merged[key] for key in BUNDLED_CONFIG_KEYS if key in merged}
        prior_bundle_raw = existing.get(CONFIG_BUNDLE_KEY)
        if isinstance(prior_bundle_raw, str):
            try:
                prior_bundle = json.loads(prior_bundle_raw)
            except ValueError:
                prior_bundle = None
            if isinstance(prior_bundle, dict) and isinstance(prior_bundle.get(STATIC_FOS_USAGE_CONFIG_KEY), str):
                bundle[STATIC_FOS_USAGE_CONFIG_KEY] = prior_bundle[STATIC_FOS_USAGE_CONFIG_KEY]
        bundle_raw = json.dumps(bundle, sort_keys=True, separators=(",", ":"))
        if len(bundle_raw.encode("utf-8")) > CONFIG_STORE_MAX_ITEM_BYTES:
            raise ValueError(f"{CONFIG_BUNDLE_KEY} exceeds {CONFIG_STORE_MAX_ITEM_BYTES} bytes")
        api.request(
            "PUT",
            f"{endpoint}/item/{CONFIG_BUNDLE_KEY}",
            {"item_value": bundle_raw},
            form=True,
        )


def _discover_existing_domains(
    api: Any,
    plan: dict[str, Any],
    existing_services: Mapping[str, dict[str, Any]],
    config_store_id: str,
    inventory_path: Path | None,
) -> dict[str, str]:
    discovered: dict[str, str] = {}
    for role, host in load_inventory_domains(inventory_path).items():
        discovered[role] = host
    try:
        items = _config_items_map(api.request("GET", f"{_stores.STORE_ENDPOINTS['config']}/{config_store_id}/items"))
    except APIError:
        items = {}
    if "front" not in discovered and items.get("public_base_url"):
        parsed = urllib.parse.urlsplit(items["public_base_url"])
        if parsed.hostname:
            discovered["front"] = domain(parsed.hostname)
    if "compute" not in discovered and items.get("compute_host"):
        discovered["compute"] = domain(items["compute_host"])
    if "worker" not in discovered and items.get("worker_host"):
        discovered["worker"] = domain(items["worker_host"])
    for role in ("front", "compute", "worker"):
        remote = existing_services.get(plan["services"][role])
        if remote is None:
            continue
        try:
            ver, _ = _latest_version(api, remote["id"])
            domains_resp = api.request("GET", f"/service/{remote['id']}/version/{ver}/domain")
        except APIError:
            continue
        if isinstance(domains_resp, list):
            for entry in domains_resp:
                if isinstance(entry, dict) and isinstance(entry.get("name"), str) and entry["name"].strip():
                    discovered[role] = domain(entry["name"].strip())
                    break
    return discovered


def recover_relink(
    api: Any,
    plan: dict[str, Any],
    inventory_path: Path,
    *,
    api_token: str,
    kv_store_id: str | None = None,
    secret_store_id: str | None = None,
    config_store_id: str | None = None,
    rate_limiting: bool | None = None,
) -> dict[str, Any]:
    """Mode A recovery: recreate missing services and relink surviving KV, Secret, and Config stores."""
    if not api_token:
        raise ValueError("A Fastly API token is required before recovery")
    if not inventory_path.parent.is_dir():
        raise ValueError("Inventory parent directory must already exist")
    _validate_store_id("secret", secret_store_id)
    _validate_store_id("config", config_store_id)
    _validate_store_id("kv", kv_store_id)

    stores = {
        "secret": _resolve_store(api, "secret", plan["stores"]["secret"], secret_store_id),
        "config": _resolve_store(api, "config", plan["stores"]["config"], config_store_id),
        "kv": _resolve_store(api, "kv", plan["stores"]["kv"], kv_store_id),
    }

    existing_services = {svc["name"]: svc for svc in _list_services(api) if not svc.get("deleted_at")}

    # Reuse persisted/surviving/legacy domains unless explicitly overridden on the CLI.
    generated_flags = dict(plan.get("generated_domains", {}))
    if any(generated_flags.get(role, False) for role in ("front", "compute", "worker")):
        discovered = _discover_existing_domains(api, plan, existing_services, stores["config"]["id"], inventory_path)
        merged_hosts = dict(plan["domains"])
        changed = False
        for role in ("front", "compute", "worker"):
            if generated_flags.get(role, False) and role in discovered:
                merged_hosts[role] = discovered[role]
                generated_flags[role] = False
                changed = True
        if changed:
            plan = _rebuild_plan_with_domains(plan, merged_hosts, generated_flags)

    # Pre-flight validate all surviving services and required front dictionaries before any writes.
    for role in ("compute", "worker"):
        expected_name = plan["services"][role]
        remote = existing_services.get(expected_name)
        if remote is not None and remote.get("type") != "wasm":
            raise ValueError(f"Surviving {role} service {expected_name} is not a Compute service")

    front_name = plan["services"]["front"]
    front_remote = existing_services.get(front_name)
    surviving_front_ver: int | None = None
    surviving_front_dicts: dict[str, dict[str, str]] = {}
    if front_remote is None:
        if rate_limiting is None:
            raise ValueError("Front service must be recreated; supply --erl-service-id or --no-erl")
        lint_front(rate_limiting)
    else:
        if front_remote.get("type") != "vcl":
            raise ValueError(f"Surviving front service {front_name} is not a VCL service")
        front_id = front_remote["id"]
        surviving_front_ver = _served_version(api, front_id)
        dicts = api.request("GET", f"/service/{front_id}/version/{surviving_front_ver}/dictionary")
        by_name = {
            entry["name"]: entry
            for entry in (dicts if isinstance(dicts, list) else [])
            if isinstance(entry, dict) and "name" in entry
        }
        for dict_role, (dict_name, _private) in DICTIONARIES.items():
            matched = by_name.get(dict_name)
            if not matched:
                raise ValueError(f"Surviving front service {front_name} is missing required dictionary {dict_name}")
            surviving_front_dicts[dict_role] = {"id": matched["id"], "name": dict_name}
        if rate_limiting is None:
            detected = account_has_rate_limiting(api, front_id)
            rate_limiting = bool(detected) if detected is not None else False

    inventory: dict[str, Any] = {
        "install_name": plan["install_name"],
        "services": {},
        "stores": stores,
        "dictionaries": {},
        "rate_limiting": bool(rate_limiting),
        "activated": False,
        "admin_code_issued": True,
    }
    _save(inventory_path, inventory)

    recreated_services: list[str] = []
    reused_services: list[str] = []
    repaired_services: set[str] = set()

    for role in ("compute", "worker"):
        expected_name = plan["services"][role]
        remote = existing_services.get(expected_name)
        if remote is None:
            created = api.request(
                "POST",
                "/service",
                {"name": expected_name, "type": "wasm"},
                form=True,
            )
            sid = created["id"]
            inventory["services"][role] = {
                "id": sid,
                "name": expected_name,
                "version": 1,
                "domain": plan["domains"][role],
            }
            plan = _attach_domain_with_retry(
                api,
                role=role,
                service_id=sid,
                version=1,
                plan=plan,
                inventory=inventory,
                inventory_path=inventory_path,
            )
            for kind, link_name in LINKS.items():
                api.request(
                    "POST",
                    f"/service/{sid}/version/1/resource",
                    {"name": link_name, "resource_id": stores[kind]["id"]},
                    form=True,
                )
            for fields in plan["backends"][role]:
                api.request("POST", f"/service/{sid}/version/1/backend", fields, form=True)
            recreated_services.append(role)
        else:
            if remote.get("type") != "wasm":
                raise ValueError(f"Surviving {role} service {expected_name} is not a Compute service")
            sid = remote["id"]
            ver = _served_version(api, sid)
            resources = api.request("GET", f"/service/{sid}/version/{ver}/resource")
            by_name = {
                entry["name"]: entry
                for entry in (resources if isinstance(resources, list) else [])
                if isinstance(entry, dict) and "name" in entry
            }
            missing_or_wrong = [
                (kind, link_name)
                for kind, link_name in LINKS.items()
                if by_name.get(link_name, {}).get("resource_id") != stores[kind]["id"]
            ]
            if missing_or_wrong:
                ver = _clone_active_version(api, sid)
                draft_resources = api.request("GET", f"/service/{sid}/version/{ver}/resource")
                draft_by_name = {
                    entry["name"]: entry
                    for entry in (draft_resources if isinstance(draft_resources, list) else [])
                    if isinstance(entry, dict) and "name" in entry
                }
                for kind, link_name in missing_or_wrong:
                    existing_link = draft_by_name.get(link_name)
                    if existing_link and existing_link.get("id"):
                        api.request(
                            "DELETE",
                            f"/service/{sid}/version/{ver}/resource/{existing_link['id']}",
                        )
                    api.request(
                        "POST",
                        f"/service/{sid}/version/{ver}/resource",
                        {"name": link_name, "resource_id": stores[kind]["id"]},
                        form=True,
                    )
                repaired_services.add(role)
            inventory["services"][role] = {
                "id": sid,
                "name": expected_name,
                "version": ver,
                "domain": plan["domains"][role],
            }
            _save(inventory_path, inventory)
            reused_services.append(role)

    if front_remote is None:
        created = api.request(
            "POST",
            "/service",
            {"name": front_name, "type": "vcl"},
            form=True,
        )
        front_id = created["id"]
        inventory["services"]["front"] = {
            "id": front_id,
            "name": front_name,
            "version": 1,
            "domain": plan["domains"]["front"],
        }
        front_prefix = f"/service/{front_id}/version/1"
        plan = _attach_domain_with_retry(
            api,
            role="front",
            service_id=front_id,
            version=1,
            plan=plan,
            inventory=inventory,
            inventory_path=inventory_path,
        )
        for dict_role, (dict_name, private) in (*DICTIONARIES.items(), ("static_fos", STATIC_FOS_DICTIONARY)):
            created_dict = api.request(
                "POST",
                front_prefix + "/dictionary",
                {"name": dict_name, "write_only": "true" if private else "false"},
                form=True,
            )
            inventory["dictionaries"][dict_role] = {"id": created_dict["id"], "name": dict_name}
            _save(inventory_path, inventory)
        for name, expression, priority in (
            ("fla_app", APP_CONDITION, "20"),
            ("fla_tick", TICK_CONDITION, "10"),
            ("fla_clock_never", "false", "1"),
        ):
            api.request(
                "POST",
                front_prefix + "/condition",
                {
                    "name": name,
                    "type": "REQUEST",
                    "statement": expression,
                    "priority": priority,
                },
                form=True,
            )
        for healthcheck in (plan["healthcheck"], plan["flush_healthcheck"]):
            api.request("POST", front_prefix + "/healthcheck", healthcheck, form=True)
        for fields in plan["backends"]["front"]:
            api.request("POST", front_prefix + "/backend", fields, form=True)

        # Secret Store is write-only: rotate only front_key & cdn_key so new front matches surviving secrets.
        front_key = secrets.token_urlsafe(48)
        cdn_key = secrets.token_urlsafe(48)
        put_secret(api, stores["secret"]["id"], "front_key", front_key)
        put_secret(api, stores["secret"]["id"], "cdn_key", cdn_key)
        front_auth_id = inventory["dictionaries"]["front_auth"]["id"]
        api.request(
            "PUT",
            f"/service/{front_id}/dictionary/{front_auth_id}/item/front_key",
            {"item_value": front_key},
            form=True,
        )
        api.request(
            "PUT",
            f"/service/{front_id}/dictionary/{front_auth_id}/item/cdn_key",
            {"item_value": cdn_key},
            form=True,
        )
        api.request(
            "PUT",
            f"/service/{front_id}/dictionary/{front_auth_id}/item/auth_epoch",
            {"item_value": "0"},
            form=True,
        )
        api.request(
            "POST",
            front_prefix + "/vcl",
            {"name": "main", "main": "true", "content": load_vcl(bool(rate_limiting))},
            form=True,
        )
        validation = api.request("GET", front_prefix + "/validate")
        if validation.get("status") != "ok":
            raise APIError("Front draft validation failed; no version was activated")
        recreated_services.append("front")
    else:
        front_id = front_remote["id"]
        assert surviving_front_ver is not None
        inventory["dictionaries"].update(surviving_front_dicts)
        inventory["services"]["front"] = {
            "id": front_id,
            "name": front_name,
            "version": surviving_front_ver,
            "domain": plan["domains"]["front"],
        }
        _save(inventory_path, inventory)
        reused_services.append("front")

    # Recreated peers have new hosts; repoint every service's peer backends at the final ones.
    peer_hosts = {
        role: (
            public_host_for_domain(domain(plan["domains"][role])) if role == "front" else domain(plan["domains"][role])
        )
        for role in ("compute", "worker", "front")
        if role in recreated_services or not plan.get("generated_domains", {}).get(role, False)
    }
    reconciled_peer_backends: dict[str, list[str]] = {}
    pending_activation: list[tuple[str, str, int]] = []
    for role in ("compute", "worker", "front"):
        service = inventory["services"][role]
        sid = service["id"]
        recreated = role in recreated_services
        stale = _stale_peer_backends(api, f"/service/{sid}/version/{service['version']}", role, peer_hosts)
        if not stale and role not in repaired_services:
            continue
        # A repaired service already holds this run's clone of its active version.
        ver = int(service["version"]) if recreated or role in repaired_services else _clone_active_version(api, sid)
        base = f"/service/{sid}/version/{ver}"
        for name, peer in stale.items():
            host = peer_hosts[peer]
            api.request("PUT", f"{base}/backend/{name}", dict.fromkeys(PEER_BACKEND_FIELDS, host), form=True)
        if role != "front":
            prepare_storage_backends(api, base, plan["domains"]["front"])
        service["version"] = ver
        _save(inventory_path, inventory)
        if not stale:
            continue
        reconciled_peer_backends[role] = sorted(stale)
        if recreated:
            continue
        if api.request("GET", base + "/validate").get("status") != "ok":
            raise APIError(f"Recovered {role} draft validation failed; it was not activated")
        if _has_active_version(api, sid):
            pending_activation.append((role, sid, ver))

    config_store_endpoint = f"{_stores.STORE_ENDPOINTS['config']}/{stores['config']['id']}"
    existing_config = _config_items_map(api.request("GET", config_store_endpoint + "/items"))
    config_updates: dict[str, str] = {
        "install_name": plan["install_name"],
        "public_base_url": plan["public_base_url"],
        "fla_service_id": inventory["services"]["compute"]["id"],
        "worker_service_id": inventory["services"]["worker"]["id"],
        "front_service_id": front_id,
        "worker_host": plan["domains"]["worker"],
        "compute_host": plan["domains"]["compute"],
        "secret_store_id": stores["secret"]["id"],
        "config_store_id": stores["config"]["id"],
        "kv_store_id": stores["kv"]["id"],
        "front_auth_dictionary_id": inventory["dictionaries"]["front_auth"]["id"],
        "buckets_dictionary_id": inventory["dictionaries"]["buckets"]["id"],
        "credentials_dictionary_id": inventory["dictionaries"]["credentials"]["id"],
    }
    for key, default_val in plan["config_defaults"].items():
        if key not in existing_config:
            config_updates[key] = default_val
    _put_config_items(api, config_store_endpoint, existing_config, config_updates)

    # Activate only once the Config Store names the peers these surviving services now reach.
    activated_services: list[str] = []
    for role, sid, ver in pending_activation:
        activate_version(api, sid, ver)
        activated_services.append(role)

    inventory["configured"] = True
    _save(inventory_path, inventory)
    next_steps = [f"make cloud-deploy NAME={plan['install_name']}"]
    if "front" in recreated_services:
        next_steps.append(
            "Run Reconcile in Admin UI after deploy to repopulate per-service FOS dictionaries and region backend on the new Front VCL service"
        )
    return {
        "mode": "relink",
        "inventory": inventory,
        "recreated_services": recreated_services,
        "reused_services": reused_services,
        "reconciled_peer_backends": reconciled_peer_backends,
        "activated_services": activated_services,
        "front_keys_rotated": "front" in recreated_services,
        "next_steps": next_steps,
    }


def recover_fos(
    base_url: str,
    *,
    service_id: str,
    fos_bucket: str,
    fos_region: str,
    api_token: str,
    admin_cookie: str,
    fos_prefix: str = "",
    transport: httpx.BaseTransport | None = None,
    timeout: float = 90.0,
) -> dict[str, Any]:
    """Mode B recovery: invoke POST /api/admin/provision/recover on a fresh Cloud install."""
    origin = _normalize_origin(base_url)
    cookie_value = _normalize_session_cookie(admin_cookie)
    if not service_id.strip():
        raise ValueError("--service-id is required")
    if not fos_bucket.strip():
        raise ValueError("--bucket is required")
    if fos_region not in FOS_REGIONS:
        raise ValueError(f"Unsupported FOS region: {fos_region}")
    if not api_token:
        raise ValueError("FASTLY_API_TOKEN is required")

    payload: dict[str, Any] = {
        "token": api_token,
        "service_id": service_id.strip(),
        "fos_bucket": fos_bucket.strip(),
        "fos_region": fos_region,
    }
    if fos_prefix:
        payload["fos_prefix"] = fos_prefix

    path = "/api/admin/provision/recover"
    started = time.monotonic()
    status: int | None = None
    error_type: str | None = None
    try:
        with _http_client(timeout=timeout, transport=transport) as client:
            response = client.post(
                origin + path,
                headers={
                    "Origin": origin,
                    "Content-Type": "application/json",
                    "Accept": "application/json",
                    "Cookie": f"fla_session={cookie_value}",
                },
                json=payload,
            )
            status = response.status_code
            if status >= 400:
                error_type = f"http_{status}"
                raise APIError(f"Cloud POST {path} returned {status}")
            data = response.json()
            if not isinstance(data, dict):
                error_type = "invalid_json"
                raise APIError(f"Cloud POST {path} returned unexpected response")
            return data
    except APIError:
        raise
    except (httpx.HTTPError, TimeoutError, OSError, json.JSONDecodeError) as err:
        error_type = type(err).__name__
        raise APIError(f"Cloud POST {path} failed") from None
    finally:
        LOG.info(
            json.dumps(
                {
                    "event": "fla.recover_fos",
                    "method": "POST",
                    "path": path,
                    "status": status,
                    "duration_ms": round((time.monotonic() - started) * 1000, 1),
                    "error_type": error_type,
                }
            )
        )


def bootstrap(
    api: Any,
    plan: dict[str, Any],
    inventory_path: Path,
    *,
    rate_limiting: bool,
    api_token: str,
) -> dict[str, Any]:
    """Create drafts only. Each successful resource is checkpointed without secrets."""
    if not api_token:
        raise ValueError("A Fastly API token is required before bootstrap")
    lint_front(rate_limiting)
    if inventory_path.exists():
        raise ValueError("Inventory already exists; refuse to rotate a running install")
    if not inventory_path.parent.is_dir():
        raise ValueError("Inventory parent directory must already exist")
    existing_services = _list_services(api)
    for existing in existing_services:
        if existing["name"] in plan["services"].values() and not existing.get("deleted_at"):
            raise ValueError("A named install service already exists; refusing adoption")
    for kind, name in plan["stores"].items():
        if any(
            resource["name"] == name and not resource.get("deleted_at")
            for resource in _all_resources(api, _stores.STORE_ENDPOINTS[kind])
        ):
            raise ValueError("A named install store already exists; refusing adoption")

    inventory: dict[str, Any] = {
        "install_name": plan["install_name"],
        "services": {},
        "stores": {},
        "dictionaries": {},
        "rate_limiting": rate_limiting,
        "activated": False,
    }
    _save(inventory_path, inventory)
    for role, name in plan["services"].items():
        created = api.request(
            "POST",
            "/service",
            {"name": name, "type": "vcl" if role == "front" else "wasm"},
            form=True,
        )
        service = {
            "id": created["id"],
            "name": name,
            "version": 1,
            "domain": plan["domains"][role],
        }
        inventory["services"][role] = service
        plan = _attach_domain_with_retry(
            api,
            role=role,
            service_id=service["id"],
            version=1,
            plan=plan,
            inventory=inventory,
            inventory_path=inventory_path,
        )

    for kind, name in plan["stores"].items():
        created = api.request("POST", _stores.STORE_ENDPOINTS[kind], {"name": name})
        inventory["stores"][kind] = {"id": created["id"], "name": name}
        _save(inventory_path, inventory)

    for role in ("compute", "worker"):
        sid = inventory["services"][role]["id"]
        for kind, link_name in LINKS.items():
            api.request(
                "POST",
                f"/service/{sid}/version/1/resource",
                {"name": link_name, "resource_id": inventory["stores"][kind]["id"]},
                form=True,
            )
        for fields in plan["backends"][role]:
            api.request("POST", f"/service/{sid}/version/1/backend", fields, form=True)

    front_id = inventory["services"]["front"]["id"]
    front = f"/service/{front_id}/version/1"
    for role, (name, private) in (*DICTIONARIES.items(), ("static_fos", STATIC_FOS_DICTIONARY)):
        created = api.request(
            "POST",
            front + "/dictionary",
            {"name": name, "write_only": "true" if private else "false"},
            form=True,
        )
        inventory["dictionaries"][role] = {"id": created["id"], "name": name}
        _save(inventory_path, inventory)

    for name, expression, priority in (
        ("fla_app", APP_CONDITION, "20"),
        ("fla_tick", TICK_CONDITION, "10"),
        ("fla_clock_never", "false", "1"),
    ):
        api.request(
            "POST",
            front + "/condition",
            {
                "name": name,
                "type": "REQUEST",
                "statement": expression,
                "priority": priority,
            },
            form=True,
        )
    for healthcheck in (plan["healthcheck"], plan["flush_healthcheck"]):
        api.request("POST", front + "/healthcheck", healthcheck, form=True)
    for fields in plan["backends"]["front"]:
        api.request("POST", front + "/backend", fields, form=True)

    values = initial_secrets(api_token)
    for name, value in values.items():
        put_secret(api, inventory["stores"]["secret"]["id"], name, value)
    dictionary_id = inventory["dictionaries"]["front_auth"]["id"]
    api.request(
        "PUT",
        f"/service/{front_id}/dictionary/{dictionary_id}/item/front_key",
        {"item_value": values["front_key"]},
        form=True,
    )
    api.request(
        "PUT",
        f"/service/{front_id}/dictionary/{dictionary_id}/item/cdn_key",
        {"item_value": values["cdn_key"]},
        form=True,
    )
    api.request(
        "PUT",
        f"/service/{front_id}/dictionary/{dictionary_id}/item/auth_epoch",
        {"item_value": "0"},
        form=True,
    )
    config = {
        **plan["config_defaults"],
        "install_name": plan["install_name"],
        "public_base_url": plan["public_base_url"],
        "fla_service_id": inventory["services"]["compute"]["id"],
        "worker_service_id": inventory["services"]["worker"]["id"],
        "front_service_id": front_id,
        "worker_host": plan["domains"]["worker"],
        "compute_host": plan["domains"]["compute"],
        "secret_store_id": inventory["stores"]["secret"]["id"],
        "config_store_id": inventory["stores"]["config"]["id"],
        "kv_store_id": inventory["stores"]["kv"]["id"],
        "front_auth_dictionary_id": dictionary_id,
        "buckets_dictionary_id": inventory["dictionaries"]["buckets"]["id"],
        "credentials_dictionary_id": inventory["dictionaries"]["credentials"]["id"],
    }
    if os.environ.get("FLA_DEV_TELEMETRY"):
        config["dev_telemetry"] = os.environ["FLA_DEV_TELEMETRY"]
    for key, value in config.items():
        api.request(
            "PUT",
            f"{_stores.STORE_ENDPOINTS['config']}/{inventory['stores']['config']['id']}/item/{key}",
            {"item_value": value},
            form=True,
        )
    api.request(
        "POST",
        front + "/vcl",
        {"name": "main", "main": "true", "content": load_vcl(rate_limiting)},
        form=True,
    )
    validation = api.request("GET", front + "/validate")
    if validation.get("status") != "ok":
        raise APIError("Front draft validation failed; no version was activated")
    inventory["configured"] = True
    _save(inventory_path, inventory)
    return inventory


# The rest of the product reads its Fastly token as FASTLY_API_KEY; accept it here too so an
# install does not need a second, separately rotated copy of the same credential.
CREDENTIAL_FALLBACKS = {"FASTLY_API_TOKEN": ("FASTLY_API_KEY",)}


def _credential(env_name: str, prompt: str) -> str:
    _load_dotenv()
    value = os.environ.get(env_name)
    for fallback in CREDENTIAL_FALLBACKS.get(env_name, ()):
        value = value or os.environ.get(fallback)
    value = value or getpass.getpass(prompt)
    if not value:
        raise ValueError(f"{env_name} is required")
    return value


def main(argv: list[str] | None = None) -> int:
    logging.basicConfig(level=logging.INFO, format="%(message)s")
    parser = argparse.ArgumentParser(description=__doc__)
    subcommands = parser.add_subparsers(dest="command", required=True)
    install = subcommands.add_parser("bootstrap", help="Plan, or create unactivated drafts")
    install.add_argument("--name", default="fla")
    install.add_argument("--public-host")
    install.add_argument("--compute-host")
    install.add_argument("--worker-host")
    install.add_argument("--dry-run", action="store_true")
    install.add_argument("--apply", action="store_true")
    install.add_argument("--inventory", type=Path)
    install.add_argument("--erl-service-id", action="append", default=[])
    install.add_argument("--no-erl", action="store_true")
    front = subcommands.add_parser("front", help="Prepare a front VCL draft without activation")
    front.add_argument("--inventory", type=Path, required=True)
    front.add_argument("--apply", action="store_true")
    front.add_argument("--no-erl", action="store_true")
    release = subcommands.add_parser("deploy", help="Deploy a frozen package; call through make")
    release.add_argument("--name", default="fla")
    release.add_argument("--package", type=Path, required=True)
    release.add_argument("--static-assets", type=Path)
    release.add_argument("--static-manifest", type=Path)
    release.add_argument("--keep-builds", type=int, default=STATIC_FOS_DEFAULT_KEEP_BUILDS)
    release.add_argument("--inventory", type=Path)
    release.add_argument("--dry-run", action="store_true")
    upload_static = subcommands.add_parser(
        "upload-static", help="Upload static asset tarball into the install's private static FOS bucket"
    )
    upload_static.add_argument("--name", default="fla")
    upload_static.add_argument("--inventory", type=Path, required=True)
    upload_static.add_argument("--package", type=Path)
    upload_static.add_argument("--static-assets", type=Path, required=True)
    upload_static.add_argument("--static-manifest", type=Path, required=True)
    upload_static.add_argument("--apply", action="store_true")
    purge = subcommands.add_parser("purge-html", help="Finish only the deployed HTML purge")
    purge.add_argument("--inventory", type=Path, required=True)
    purge.add_argument("--dry-run", action="store_true")
    for command in ("admin-reset", "admin-setup-code"):
        reset = subcommands.add_parser(command, help="Rotate the one-time setup code")
        reset.add_argument("--secret-store-id")
        reset.add_argument("--name", default="fla")
        reset.add_argument("--apply", action="store_true")
        if command == "admin-reset":
            reset.add_argument(
                "--verbose",
                action="store_true",
                help="Show structured HTTP diagnostics",
            )
    recover = subcommands.add_parser(
        "recover",
        help="Recover from accidental service deletion (relink) or full KV loss (fos)",
    )
    recover.add_argument("--mode", choices=("relink", "fos"), required=True)
    recover.add_argument("--name", default="fla")
    recover.add_argument("--public-host")
    recover.add_argument("--compute-host")
    recover.add_argument("--worker-host")
    recover.add_argument("--inventory", type=Path)
    recover.add_argument("--dry-run", action="store_true")
    recover.add_argument("--apply", action="store_true")
    recover.add_argument("--kv-store-id")
    recover.add_argument("--secret-store-id")
    recover.add_argument("--config-store-id")
    recover.add_argument("--erl-service-id", action="append", default=[])
    recover.add_argument("--no-erl", action="store_true")
    recover.add_argument(
        "--base-url",
        help="Target Cloud install origin, e.g. https://fla.freetls.fastly.net",
    )
    recover.add_argument("--service-id", help="Monitored Fastly VCL service ID to recover")
    recover.add_argument(
        "--bucket",
        help="FOS bucket name containing meta/cloud_dr_state.json and processed/",
    )
    recover.add_argument("--region", help="FOS region (e.g. us-east-1)")
    recover.add_argument("--prefix", default="", help="Optional FOS key prefix")
    args = parser.parse_args(argv)
    log_level = LOG.level
    if args.command == "admin-reset":
        LOG.setLevel(logging.INFO if args.verbose else logging.WARNING)
    try:
        if args.command == "bootstrap":
            plan = resource_plan(
                args.name,
                public_host=args.public_host,
                compute_host=args.compute_host,
                worker_host=args.worker_host,
                existing_domains=load_inventory_domains(args.inventory),
            )
            if args.dry_run and args.apply:
                raise ValueError("--dry-run and --apply are mutually exclusive")
            if not args.apply:
                print(json.dumps(plan, indent=2))
                return 0
            if args.inventory is None:
                raise ValueError("--apply requires --inventory for partial-resource recovery")
            deploy_token = _credential("FASTLY_API_TOKEN", "Local deploy token: ")
            api = FastlyAPI(deploy_token)
            erl = False if args.no_erl else account_has_rate_limiting(api, *args.erl_service_id)
            if erl is None:
                raise ValueError("ERL capability unknown: supply --erl-service-id or explicitly --no-erl")
            inventory = bootstrap(
                api,
                plan,
                args.inventory,
                rate_limiting=erl,
                api_token=deploy_token,
            )
            print(json.dumps(inventory, indent=2))
            return 0
        if args.command == "front":
            if not args.apply:
                print(json.dumps({"action": "prepare front draft", "writes": False}))
                return 0
            api = FastlyAPI(_credential("FASTLY_API_TOKEN", "Local deploy token: "))
            inventory = prepare_front(api, args.inventory, rate_limiting=False if args.no_erl else None)
            print(json.dumps(inventory, indent=2))
            return 0
        if args.command == "purge-html":
            if args.dry_run:
                print(
                    json.dumps(
                        {
                            "action": "wait for deployed front, purge fla-html",
                            "writes": False,
                        }
                    )
                )
                return 0
            api = FastlyAPI(_credential("FASTLY_API_TOKEN", "Local deploy token: "))
            print(json.dumps(purge_html(api, args.inventory), indent=2))
            return 0
        if args.command == "deploy":
            resource_plan(args.name)
            inventory_path = args.inventory or Path(
                os.environ.get(
                    "FLA_INVENTORY",
                    str(VCL.parents[1] / "pkg" / f"{args.name}-resources.local.json"),
                )
            )
            if args.dry_run:
                print(
                    json.dumps(
                        {
                            "action": "deploy frozen paired package and front, purge fla-html",
                            "package": str(args.package),
                            "inventory": str(inventory_path),
                            "writes": False,
                        }
                    )
                )
                return 0
            verify_provenance(REPO_ROOT, args.package)
            api = FastlyAPI(_credential("FASTLY_API_TOKEN", "Local deploy token: "))
            result = deploy(
                api,
                inventory_path,
                args.package,
                args.name,
                announce=print_setup_code,
                static_assets=args.static_assets,
                static_manifest=args.static_manifest,
                keep_builds=args.keep_builds,
            )
            print(json.dumps(result, indent=2))
            return 0
        if args.command == "upload-static":
            resource_plan(args.name)
            package_path = args.package or (args.static_assets.parent / "fla.tar.gz")
            if not args.apply:
                print(
                    json.dumps(
                        {
                            "action": "upload static assets to install static FOS bucket",
                            "inventory": str(args.inventory),
                            "package": str(package_path),
                            "static_assets": str(args.static_assets),
                            "static_manifest": str(args.static_manifest),
                            "writes": False,
                        }
                    )
                )
                return 0
            with _DEPLOY_LOCK_PATH.open("a") as lock:
                try:
                    fcntl.flock(lock, fcntl.LOCK_EX | fcntl.LOCK_NB)
                except BlockingIOError as exc:
                    raise ValueError("Another deploy or static upload holds /tmp/fla-deploy.lock") from exc
                provenance = verify_provenance(REPO_ROOT, package_path)
                with _open_static_inputs(package_path, provenance, args.static_assets, args.static_manifest) as (
                    static_archive_stream,
                    manifest,
                ):
                    if static_archive_stream is None or manifest is None:
                        raise ValueError("Provenance has no static asset digests")
                    inventory = json.loads(args.inventory.read_text())
                    if inventory.get("install_name") != args.name:
                        raise ValueError("Inventory install name does not match --name")
                    static_meta = inventory.get("static_fos")
                    if (
                        not isinstance(static_meta, dict)
                        or not static_meta.get("bucket")
                        or not static_meta.get("region")
                    ):
                        raise ValueError("Inventory has no static_fos bucket/region; run deploy first")
                    api = FastlyAPI(_credential("FASTLY_API_TOKEN", "Local deploy token: "))
                    stats = upload_static_assets(
                        api,
                        name=args.name,
                        bucket=static_meta["bucket"],
                        region=static_meta["region"],
                        archive_file=static_archive_stream,
                        manifest=manifest,
                    )
                    state_path = static_fos_state_path(args.inventory)
                    state = _load_static_fos_state(state_path)
                    now_dt = datetime.datetime.now(datetime.UTC)
                    now_iso = _format_utc_z(now_dt)
                    retired_ledger = _prune_retired_ledger(state["retired_ledger"], now=now_dt)
                    cumulative_class_a_ops = state["cumulative_class_a_ops"] + stats["put_ops"]
                    _save(
                        state_path,
                        {
                            "retained_builds": state["retained_builds"],
                            "retired_ledger": retired_ledger,
                            "cumulative_class_a_ops": cumulative_class_a_ops,
                        },
                    )
                    active_objects, immutable_bytes, hashed_bytes = _manifest_objects_and_bytes(manifest)
                    config_store_id = inventory.get("stores", {}).get("config", {}).get("id")
                    if isinstance(config_store_id, str) and config_store_id:
                        usage = _build_static_fos_usage(
                            updated_at=now_iso,
                            immutable_bytes=immutable_bytes,
                            hashed_bytes=hashed_bytes,
                            object_count=len(active_objects),
                            retired_30d_bytes=sum(entry["size"] for entry in retired_ledger),
                            put_ops=stats["put_ops"],
                            head_ops=stats["head_ops"],
                            list_ops=0,
                            delete_ops=0,
                            cumulative_class_a_ops=cumulative_class_a_ops,
                        )
                        _write_static_fos_usage(api, config_store_id, usage)
            print(json.dumps(stats, indent=2))
            return 0
        if args.command == "recover":
            if args.dry_run and args.apply:
                raise ValueError("--dry-run and --apply are mutually exclusive")
            if args.mode == "relink":
                _validate_store_id("kv", args.kv_store_id)
                _validate_store_id("secret", args.secret_store_id)
                _validate_store_id("config", args.config_store_id)
                plan = resource_plan(
                    args.name,
                    public_host=args.public_host,
                    compute_host=args.compute_host,
                    worker_host=args.worker_host,
                    existing_domains=load_inventory_domains(args.inventory),
                )
                if not args.apply:
                    print(
                        json.dumps(
                            {
                                "mode": "relink",
                                "action": "recreate missing services and relink surviving stores",
                                "plan": plan,
                                "kv_store_id": args.kv_store_id,
                                "secret_store_id": args.secret_store_id,
                                "config_store_id": args.config_store_id,
                                "writes": False,
                            },
                            indent=2,
                        )
                    )
                    return 0
                if args.inventory is None:
                    raise ValueError("--apply requires --inventory for partial-resource recovery")
                deploy_token = _credential("FASTLY_API_TOKEN", "Local deploy token: ")
                api = FastlyAPI(deploy_token)
                if args.no_erl:
                    erl = False
                elif args.erl_service_id:
                    erl = account_has_rate_limiting(api, *args.erl_service_id)
                else:
                    erl = None
                result = recover_relink(
                    api,
                    plan,
                    args.inventory,
                    api_token=deploy_token,
                    kv_store_id=args.kv_store_id,
                    secret_store_id=args.secret_store_id,
                    config_store_id=args.config_store_id,
                    rate_limiting=erl,
                )
                print(json.dumps(result, indent=2))
                return 0
            # Mode B: --mode fos
            base_url = args.base_url
            if not base_url and args.inventory is not None:
                inv = json.loads(args.inventory.read_text())
                front_domain = inv.get("services", {}).get("front", {}).get("domain")
                if front_domain:
                    base_url = f"https://{public_host_for_domain(front_domain)}"
            if not base_url:
                raise ValueError("--mode fos requires --base-url or --inventory")
            origin = _normalize_origin(base_url)
            if not args.service_id or not args.bucket or not args.region:
                raise ValueError("--mode fos requires --service-id, --bucket, and --region")
            if args.region not in FOS_REGIONS:
                raise ValueError(f"Unsupported FOS region: {args.region}")
            if not args.apply:
                print(
                    json.dumps(
                        {
                            "mode": "fos",
                            "action": "POST /api/admin/provision/recover",
                            "base_url": origin,
                            "service_id": args.service_id,
                            "fos_bucket": args.bucket,
                            "fos_region": args.region,
                            "fos_prefix": args.prefix,
                            "writes": False,
                        },
                        indent=2,
                    )
                )
                return 0
            api_token = _credential("FASTLY_API_TOKEN", "Fastly API token: ")
            admin_cookie = _credential("FLA_ADMIN_COOKIE", "Admin session cookie (fla_session): ")
            result = recover_fos(
                origin,
                service_id=args.service_id,
                fos_bucket=args.bucket,
                fos_region=args.region,
                api_token=api_token,
                admin_cookie=admin_cookie,
                fos_prefix=args.prefix,
            )
            print(json.dumps(result, indent=2))
            return 0
        if not args.apply:
            print(json.dumps({"action": "replace admin_setup_hash", "writes": False}))
            return 0
        api = FastlyAPI(_credential("FASTLY_API_TOKEN", "Local deploy token: "))
        store_id = args.secret_store_id
        if store_id is None:
            name = resource_plan(args.name)["stores"]["secret"]
            matching = [
                store
                for store in _all_resources(api, _stores.STORE_ENDPOINTS["secret"])
                if store["name"] == name and not store.get("deleted_at")
            ]
            if len(matching) != 1:
                raise ValueError("Expected exactly one named Secret Store; supply --secret-store-id")
            store_id = matching[0]["id"]
        if not re.fullmatch(r"[a-zA-Z0-9_-]+", store_id):
            raise ValueError("Invalid Secret Store ID")
        code = admin_reset(api, store_id)
        print_setup_code(
            code,
            color=args.command == "admin-reset" and sys.stdout.isatty() and "NO_COLOR" not in os.environ,
        )
        return 0
    except (
        ValueError,
        APIError,
        OSError,
        tarfile.TarError,
        subprocess.CalledProcessError,
    ) as error:
        if isinstance(error, subprocess.CalledProcessError):
            print(
                "Error: a local validation command failed; operation stopped",
                file=sys.stderr,
            )
        else:
            print("Error: " + str(error), file=sys.stderr)
        return 1
    finally:
        LOG.setLevel(log_level)


if __name__ == "__main__":
    raise SystemExit(main())
