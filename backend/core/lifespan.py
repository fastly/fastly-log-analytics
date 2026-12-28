"""Application lifespan, startup initialization, and shutdown orchestration."""

from __future__ import annotations

import asyncio
import contextvars
import importlib
import logging
import os
import sys
import threading
from concurrent.futures import ThreadPoolExecutor
from contextlib import asynccontextmanager
from typing import Any

from fastapi import FastAPI

from backend import config as svcconfig
from backend.core import clickhouse as clickhouse_client
from backend.core import clickhouse as clickhouse_observer
from backend.core import fos_client as _fos
from backend.core import request_telemetry
from backend.core.clickhouse.workload import BACKGROUND_WORKLOAD, workload_scope
from backend.core.hooks import register_post_provision_hook
from backend.high_scale import postgres_control as console_access
from backend.high_scale.ingest_controller import (
    get_high_scale_service_registry,
    register_high_scale_services_from_environment,
)
from backend.high_scale.insights.rollup_migration import start_rollup_migration_worker
from backend.utils.remote_access import validate_admin_gateway_config
from backend.utils.telemetry import bridge_uvicorn_loggers

logger = logging.getLogger("backend.main")


def _initialize_service(cfg: dict):
    sid = cfg.get("service_id")
    if not sid:
        return
    # ThreadPoolExecutor worker threads don't inherit the parent's
    # ContextVar; process_context_scope sets both the ContextVar and pushes
    # onto the global active-contexts stack so out-of-thread I/O fallback
    # (get_process_context_with_fallback) attributes this worker's FOS
    # I/O correctly. A bare ContextVar setter (no scope) would race with
    # concurrent scheduler ticks: their process_context_scope exit pops the
    # empty stack and nulls the mirror, untagging any I/O still in flight.
    from backend.utils.telemetry import process_context_scope

    with process_context_scope(f"startup:init_service:{sid}"), workload_scope(BACKGROUND_WORKLOAD):
        try:
            # Reap any cron rows still marked 'running' from a previous process —
            # the in-memory progress dict (backend.cron_progress) is wiped on
            # restart, so those rows are guaranteed orphans. Without this, the UI
            # polls /api/cron-runs?status=running, sees the orphan, and the
            # CronLiveLog hangs on "Loading logs..." until the SSE 30s timeout.
            try:
                from backend.core import metadata as metadata_db

                n = metadata_db.reap_running_cron_runs(sid)
                if n:
                    logger.info("[fastapi] Service %s: reaped %d orphaned cron run(s).", sid, n)
            except Exception as e:
                msg = str(e)
                if "malformed" in msg or "is locked" in msg:
                    logger.info(
                        "[fastapi] Service %s: orphan-cron reap deferred (%s); WAL recovery will resolve on the next connection.",
                        sid,
                        msg,
                    )
                else:
                    logger.warning("[fastapi] Could not reap orphaned cron runs for %s: %s", sid, e)

            src = _fos.get_source_for_service(sid)
            if src:

                def _warm_sync_status() -> None:
                    try:
                        _admin_mod = importlib.import_module("backend.routers.admin")
                        _admin_mod.compute_sync_status_cached(sid)
                    except Exception as e:
                        logger.warning("[fastapi] Service %s: sync-status pre-warm failed: %s", sid, e)

                def _warm_scoring_status() -> None:
                    try:
                        _scoring_vcl_mod = importlib.import_module("backend.routers.session_scoring.scoring_vcl")
                        _scoring_vcl_mod.prewarm_scoring_status(sid)
                    except Exception as e:
                        logger.warning("[fastapi] Service %s: scoring-status pre-warm failed: %s", sid, e)

                def _warm_log_accounting() -> None:
                    try:
                        _accounting_mod = importlib.import_module("backend.services.log_accounting")
                        _accounting_mod.prewarm_log_accounting(sid)
                    except Exception as e:
                        logger.warning("[fastapi] Service %s: log-accounting pre-warm failed: %s", sid, e)

                def _warm_usage_storage() -> None:
                    try:
                        _usage_mod = importlib.import_module("backend.routers.usage")
                        _usage_mod.prewarm_usage_storage(sid)
                    except Exception as e:
                        logger.warning("[fastapi] Service %s: usage-storage pre-warm failed: %s", sid, e)

                with ThreadPoolExecutor(max_workers=4, thread_name_prefix="startup-warm") as warm_pool:
                    f_sync = warm_pool.submit(contextvars.copy_context().run, _warm_sync_status)
                    f_scoring = warm_pool.submit(contextvars.copy_context().run, _warm_scoring_status)
                    f_accounting = warm_pool.submit(contextvars.copy_context().run, _warm_log_accounting)
                    f_usage = warm_pool.submit(contextvars.copy_context().run, _warm_usage_storage)
                    f_sync.result()
                    f_scoring.result()
                    f_accounting.result()
                    f_usage.result()

                logger.info("[fastapi] Service %s initialised.", sid)
        except Exception as e:
            logger.warning("[fastapi] Could not initialise service %s: %s", sid, e)


def _refresh_all_usage_storage() -> None:
    try:
        configs = svcconfig.list_configs()
    except Exception as e:
        logger.warning("[fastapi] usage-storage periodic refresh failed listing configs: %s", e)
        return
    if not configs:
        return
    try:
        _usage_mod = importlib.import_module("backend.routers.usage")
    except Exception as e:
        logger.warning("[fastapi] usage-storage periodic refresh failed importing usage router: %s", e)
        return
    for cfg in configs:
        sid = cfg.get("service_id")
        if not sid:
            continue
        try:
            _usage_mod.prewarm_usage_storage(sid)
        except Exception as e:
            logger.warning("[fastapi] Service %s: usage-storage periodic refresh failed: %s", sid, e)


# Storage cost reads the whole source ledger, minutes of disk after a month of small objects. A visitor gets the last
# answer at once and starts a refresh behind it, so this only has to keep that answer from growing a day old.
_USAGE_STORAGE_REFRESH_S = 6 * 3600.0


def _start_usage_storage_refresher(
    stop_event: threading.Event,
    *,
    interval_seconds: float = _USAGE_STORAGE_REFRESH_S,
) -> threading.Thread:
    from backend.utils.telemetry import process_context_scope

    def _loop() -> None:
        while not stop_event.wait(interval_seconds):
            with process_context_scope("background:usage_storage_prewarm"), workload_scope(BACKGROUND_WORKLOAD):
                _refresh_all_usage_storage()

    thread = threading.Thread(
        target=_loop,
        name="usage-storage-refresher",
        daemon=True,
    )
    thread.start()
    return thread


def _ensure_pop_cache():
    """The canonical POP dataset is bundled; refresh overlays are admin-triggered and durable."""


def _ensure_scoring_matrix():
    """Pull the trained scoring matrix from FOS at startup for every
    scoring-enabled service.

    Without this, the /scoring/evaluation endpoint falls back to the
    bundled matrix.default.json (empty transitions → AUC ≈ 0.5) until
    an operator manually drops a matrix into the container. The fetch
    is best-effort per service: missing FOS object, no scoring enabled,
    S3 timeout — all silently no-op so a slow FOS doesn't block startup.

    Each service's matrix lands at the tenant-scoped path
    ``matrix_{sid}.json`` (matches what ``_load_matrix`` checks first in
    ``backend/routers/session_scoring/``) so multiple
    scoring-enabled services don't trample each other; previously writing to a
    single shared ``matrix.json`` broke multi-service setups where service A's
    matrix would serve service B until B's first retrain.
    """
    try:
        import json as _json

        from backend.core.metadata.base import fetch_matrix_from_fos

        _tenant_matrix_path = importlib.import_module(
            "backend.provision.session_scoring_orchestrator"
        )._tenant_matrix_path

        for cfg in svcconfig.list_configs():
            if not (cfg.get("scoring") or {}).get("enabled"):
                continue
            sid = cfg.get("service_id") or cfg.get("name")
            if not sid:
                continue
            try:
                matrix = fetch_matrix_from_fos(sid)
                if not matrix:
                    continue
                tenant_path = _tenant_matrix_path(sid)
                tenant_path.parent.mkdir(parents=True, exist_ok=True)
                with tenant_path.open("w") as f:
                    _json.dump(matrix, f)
                logging.info(
                    "[fastapi] Pulled scoring matrix from FOS for %s (version=%s) → %s",
                    sid,
                    matrix.get("version", "?"),
                    tenant_path.name,
                )
            except Exception as e:
                logging.warning("[fastapi] Could not pull scoring matrix for %s: %s", sid, e)
    except Exception as e:
        logging.warning("[fastapi] _ensure_scoring_matrix failed: %s", e)


_startup_complete = False


def _background_startup():
    global _startup_complete
    try:
        # Tag everything done here so the boto3 hooks attribute their
        # telemetry rows to "startup" instead of falling back to the thread name.
        # MUST be process_context_scope (the context manager): the scheduler
        # starts below and its first cron's scope exit would pop the
        # active-contexts stack and null the mirror, untagging any in-flight
        # FOS I/O from the init_service workers. The scope keeps "startup" on
        # the stack as a base so the mirror falls back to "startup" instead of
        # None when nested scopes (cron, init_service) exit.
        from backend.utils.telemetry import process_context_scope

        with process_context_scope("startup"), workload_scope(BACKGROUND_WORKLOAD):
            try:
                _fos.reload_default_source()
                logging.info("[fastapi] fos_client module initialised.")
            except Exception as e:
                logging.warning("[fastapi] reload_default_source failed: %s", e)

            _ensure_pop_cache()
            _ensure_scoring_matrix()

            # Pre-compile the bot-UA matcher off the request path. build_matcher
            # is mtime-cached, but a fresh process pays the full pattern compile
            # on the first bot_name field-values request otherwise
            # — ~300ms observed on prod after each deploy (2026-07-06). Best-
            # effort: on failure the first request compiles it as before.
            try:
                from backend.utils.bot_sources import build_matcher

                build_matcher()
                logging.info("[fastapi] Bot-UA matcher pre-compiled.")
            except Exception as e:
                logging.warning("[fastapi] bot matcher prewarm failed (first request pays the compile): %s", e)

            executor: ThreadPoolExecutor | None = None
            try:
                from backend.cron.scheduler import get_scheduler

                scheduler = get_scheduler()
                scheduler.start()
                logging.info("[fastapi] Scheduler started.")

                configs = svcconfig.list_configs()
                logging.info("[fastapi] Initialising %d services...", len(configs))

                executor = ThreadPoolExecutor(max_workers=4)
                futures = [executor.submit(_initialize_service, cfg) for cfg in configs]
                if configs and not os.environ.get("PYTEST_CURRENT_TEST"):
                    try:
                        _ingest_status_mod = importlib.import_module("backend.ingest_status")
                        futures.append(executor.submit(_ingest_status_mod.prewarm_ingest_status))
                    except Exception as e:
                        logging.warning("[fastapi] Ingest status pre-warm scheduling failed: %s", e)
                from concurrent.futures import wait as _futures_wait

                done, not_done = _futures_wait(futures, timeout=1.0)
                if not_done:
                    logging.info(
                        "[fastapi] Some services are taking longer to initialize; continuing startup in background."
                    )

            except Exception as e:
                logging.error("[fastapi] Background startup error: %s", e, exc_info=True)
            finally:
                if executor is not None:
                    executor.shutdown(wait=False)
    finally:
        _startup_complete = True
        for _mod_name in ("backend.routers.root_system", "backend.main"):
            _mod = sys.modules.get(_mod_name)
            if _mod is not None:
                _mod.__dict__["_startup_complete"] = True
        logging.info("[fastapi] Background startup complete. Server fully initialized.")


def _enforce_data_dir_mounted() -> None:
    """Refuse to start if STRICT_DATA_DIR_CHECK=1 and /app/data is not an
    actual mount point. Belt-and-suspenders against the broken-fstab
    failure mode where the bind-mount source dir exists on the boot disk
    but is NOT the intended persistent volume — containers would silently
    ingest into an ephemeral stub that vanishes on the next reboot.

    Set STRICT_DATA_DIR_CHECK=1 in production compose; local dev (where
    /app/data is a bind from the repo, not a mount point) leaves it unset.
    """
    if os.environ.get("STRICT_DATA_DIR_CHECK") != "1":
        return
    data_dir = "/app/data"
    if not os.path.ismount(data_dir):
        msg = (
            f"FATAL: {data_dir} is not a mount point. The persistent data volume "
            "appears to be missing or misconfigured. Refusing to start so ingested "
            "data isn't written to an ephemeral location. Fix the host fstab/mount, "
            "verify with `mountpoint /mnt/app-data`, and restart."
        )
        logging.critical(msg)
        raise RuntimeError(msg)


def _enforce_proxy_headers_configured() -> None:
    """Security regression guard for.

    The remote-access middleware reads ``request.client.host`` and trusts it as
    the client's real IP. That only works if uvicorn is launched with
    ``--proxy-headers --forwarded-allow-ips=<comma-separated-trusted-IPs>`` —
    without those flags the framework returns the loopback peer address for
    every Caddy-proxied request and every IP-based gate (rate-limiting, admin
    detection, whitelist) becomes ineffective.

    Production sets ``TRUSTED_PROXY_IPS=127.0.0.1`` in docker-compose.prod.yml
    alongside the uvicorn flags. If that env var is missing or empty at boot,
    refuse to start (or, for local dev where the var is unset, emit a loud
    WARNING) so a future config refactor cannot silently re-introduce the
    pre-patch vulnerability.

    Set ``REQUIRE_PROXY_HEADERS=1`` in production to make this a hard FATAL.
    Local dev / tests leave both env vars unset and the function is a no-op.

    Defense in depth: even when our own ``TRUSTED_PROXY_IPS`` env is set, we
    also probe uvicorn's own ``UVICORN_FORWARDED_ALLOW_IPS`` env var (the
    env-equivalent of the ``--forwarded-allow-ips`` CLI flag). If a future
    refactor passes the CLI flag without exporting our companion env var,
    uvicorn's variable lets us detect it.

    A wildcard (``*``) in either variable is ALWAYS fatal, strict mode or
    not: it makes uvicorn honor X-Forwarded-For from any TCP peer, so any
    direct client can stamp ``X-Forwarded-For: 127.0.0.1`` and be classified
    loopback-admin by the remote-access middleware. There is no deployment
    where that is a safe configuration — pin the proxy's real source
    IPs/subnet instead (e.g. the fixed compose-network subnet in
    docker-compose.multipod.yml).
    """
    trusted = (os.environ.get("TRUSTED_PROXY_IPS") or "").strip()
    uvicorn_trusted = (os.environ.get("UVICORN_FORWARDED_ALLOW_IPS") or "").strip()
    require_strict = os.environ.get("REQUIRE_PROXY_HEADERS") == "1" or os.environ.get("STRICT_DATA_DIR_CHECK") == "1"
    for var_name, var_value in (
        ("TRUSTED_PROXY_IPS", trusted),
        ("UVICORN_FORWARDED_ALLOW_IPS", uvicorn_trusted),
    ):
        if "*" in var_value:
            wildcard_msg = (
                f"FATAL: {var_name}={var_value!r} contains a wildcard. Trusting "
                "X-Forwarded-For from every peer lets any direct client spoof "
                "X-Forwarded-For: 127.0.0.1 and be classified loopback-admin. "
                "Pin the reverse proxy's real IPs or subnet instead (e.g. "
                "TRUSTED_PROXY_IPS=172.28.0.0/16 for the multipod compose "
                "network). Refusing to start."
            )
            logging.critical(wildcard_msg)
            raise RuntimeError(wildcard_msg)
    effective = trusted or uvicorn_trusted
    if effective:
        logging.info(
            "[fastapi] proxy-headers trust set: TRUSTED_PROXY_IPS=%s UVICORN_FORWARDED_ALLOW_IPS=%s",
            trusted or "(unset)",
            uvicorn_trusted or "(unset)",
        )
        return
    msg = (
        "TRUSTED_PROXY_IPS is unset. uvicorn must be launched with "
        "`--proxy-headers --forwarded-allow-ips=127.0.0.1` AND have "
        "TRUSTED_PROXY_IPS=127.0.0.1 in its environment so the remote-access "
        "middleware can read request.client.host as the real client IP. "
        "Without this, leftmost-XFF spoofing becomes exploitable "
        "and the admin Host-spoof bypass returns. See docker-compose.prod.yml."
    )
    if require_strict:
        logging.critical("FATAL: %s", msg)
        raise RuntimeError(msg)
    logging.warning("[fastapi] %s", msg)


def _post_provision_high_scale(svc_id: str, src: dict[str, Any], state: dict[str, Any]) -> None:
    from backend.high_scale.ingest_controller import (
        HighScaleServiceRegistration,
    )
    from backend.high_scale.ingest_controller import (
        get_high_scale_service_registry as resolve_high_scale_service_registry,
    )

    ch_client = None
    try:
        from backend.high_scale.archive.clickhouse_batch import install_clickhouse_schema

        ch_client = clickhouse_client.get_clickhouse_client()
        if ch_client is not None:
            install_clickhouse_schema(ch_client)
    except Exception:
        logger.debug("[provision] high-scale ClickHouse schema sync skipped/failed", exc_info=True)
    try:
        resolve_high_scale_service_registry().register(
            HighScaleServiceRegistration(
                service_id=svc_id,
                source_bucket=src.get("bucket") or state.get("fos_bucket_name") or "",
                source_prefix=src.get("prefix") or "",
                delete_raw_after_commit=bool(state.get("delete_after", True)),
            )
        )
    except Exception:
        logger.warning("[provision] high-scale registry registration skipped/failed", exc_info=True)
    if ch_client is not None:
        try:
            with console_access.provisioning_client(ch_client) as admin:
                console_access.provision_configured_services(admin, (svc_id,))
        except Exception:
            logger.debug("[provision] high-scale console provisioning skipped/failed", exc_info=True)


register_post_provision_hook(_post_provision_high_scale)


@asynccontextmanager
async def lifespan(app: FastAPI):
    """Own ClickHouse cleanup even if a later startup/shutdown step raises."""
    try:
        async with _application_lifespan(app):
            yield
    finally:
        await asyncio.to_thread(request_telemetry.force_flush)
        await asyncio.to_thread(_fos.clear_fos_client)
        from backend.utils.telemetry import log_flusher

        await asyncio.to_thread(log_flusher.stop_log_flusher)
        await asyncio.to_thread(clickhouse_observer.stop_clickhouse_observer)
        await asyncio.to_thread(console_access.close_console_clients)
        await asyncio.to_thread(clickhouse_client.close_clickhouse_client)


@asynccontextmanager
async def _application_lifespan(app: FastAPI):
    from backend.core.realtime import publisher as _rt_publisher
    from backend.cron.scheduler import get_scheduler
    from backend.cron.scheduler import publisher as _cron_runs_publisher
    from backend.ingest_status import publisher as _sync_status_publisher

    # Bind all in-process SSE publishers to this loop so worker threads
    # can fan tick-updates out to connected subscribers via
    # loop.call_soon_threadsafe. Must happen on the loop that will serve
    # requests; cheap and synchronous.
    _running_loop = asyncio.get_running_loop()
    _sync_status_publisher.bind_loop(_running_loop)
    _cron_runs_publisher.bind_loop(_running_loop)
    _rt_publisher.bind_loop(_running_loop)
    register_post_provision_hook(_post_provision_high_scale)

    # uvicorn has finished its own logging setup by now (it runs before
    # lifespan); re-point its loggers at the structlog root handler so access
    # lines render as JSON+trace_id in prod instead of plaintext.
    bridge_uvicorn_loggers()

    # Data-volume sanity check FIRST — before any dependency / scheduler /
    # ingestion logic that would otherwise blindly write to the wrong path.
    _enforce_data_dir_mounted()

    # Proxy-headers regression guard (security). Production
    # must have TRUSTED_PROXY_IPS set in env (mirrors the uvicorn
    # --forwarded-allow-ips flag). Without it, IP-based gates become
    # ineffective and the Host-spoof admin bypass returns.
    _enforce_proxy_headers_configured()
    validate_admin_gateway_config()

    # Ensure the Postgres metadata schema BEFORE anything issues a metadata
    # query so a stack that skipped scripts/setup_pg_schema.py does not fail
    # every metadata query with `relation "cron_runs" does not exist`.
    # Idempotent, once per process, cheap no-op when METADATA_DSN is unset,
    # and non-fatal on failure (logs CRITICAL — see ensure_pg_schema).
    from backend.core.metadata.base import ensure_pg_schema

    ensure_pg_schema()
    try:
        _fos.reload_default_source()
    except Exception as e:
        logging.warning("[fastapi] reload_default_source failed: %s", e)

    # Opt-in and fail explicitly; never claim a healthy ClickHouse dependency
    # or silently switch engines when this startup probe fails.
    migration_stop = threading.Event()
    migration_thread: threading.Thread | None = None
    clickhouse = clickhouse_client.get_clickhouse_client()
    if clickhouse is not None:
        await asyncio.to_thread(clickhouse.health)
        clickhouse_observer.start_clickhouse_observer()
        schema_synced = False
        try:
            from backend.high_scale.archive.clickhouse_batch import install_clickhouse_schema

            await asyncio.to_thread(install_clickhouse_schema, clickhouse)
            schema_synced = True
        except Exception as e:
            logging.warning("[fastapi] High-scale ClickHouse schema sync failed at startup: %s", e)
        registered_high_scale = register_high_scale_services_from_environment(
            get_high_scale_service_registry(),
            client=clickhouse,
            allow_empty=True,
        )
        if registered_high_scale:
            logging.info("[fastapi] Registered %d high-scale service(s).", len(registered_high_scale))
            if schema_synced:
                migration_thread = start_rollup_migration_worker(
                    clickhouse,
                    registered_high_scale,
                    migration_stop,
                )

            # Per-service least-privilege ClickHouse identities for analyst SQL (no-op without a console secret).
            def _provision() -> tuple[str, ...]:
                with console_access.provisioning_client(clickhouse) as admin:
                    return console_access.provision_configured_services(admin, registered_high_scale)

            provisioned = await asyncio.to_thread(_provision)
            if provisioned:
                logging.info("[fastapi] Provisioned analyst console access for %d service(s).", len(provisioned))

    try:
        import pyarrow  # noqa: F401
    except ImportError as e:
        logging.critical(
            "\n[CRITICAL] Missing required dependency: %s\n[CRITICAL] Please run: pip install -e .\n", e.name
        )

    prewarm_stop = threading.Event()
    prewarm_thread: threading.Thread | None = None
    # All initialisation (scheduler, status cache) runs in a
    # background daemon thread so slow S3 calls never block startup.
    # Skip during testing to avoid background logging after sys.stdout is closed.
    if "pytest" not in sys.modules:
        threading.Thread(target=_background_startup, daemon=True).start()
        if os.environ.get("FLA_DISABLE_STARTUP_PREWARM", "").strip().lower() not in {"1", "true", "yes", "on"}:
            prewarm_thread = _start_usage_storage_refresher(prewarm_stop)

    # Rehydrate any persisted analyst sessions so a uvicorn restart does not
    # silently log every analyst out mid-engagement.
    try:
        from backend.utils.tunnel import get_tunnel_manager

        kept = get_tunnel_manager().rehydrate_sessions()
        if kept:
            logging.info("[fastapi] Rehydrated %d analyst session(s) from share_db.", kept)
    except Exception:
        logging.exception("[fastapi] failed to rehydrate analyst sessions")

    try:
        yield
    finally:
        prewarm_stop.set()
        migration_stop.set()
        if migration_thread is not None:
            migration_thread.join(timeout=2.0)
        if prewarm_thread is not None:
            prewarm_thread.join(timeout=1.0)
        try:
            _bounded_scheduler_shutdown(get_scheduler(), timeout_secs=60.0)
        except Exception as e:
            logging.warning("[fastapi] Failed to stop scheduler: %s", e)

        logging.info("[fastapi] Shutdown complete.")


def _bounded_scheduler_shutdown(scheduler, *, timeout_secs: float = 60.0) -> None:
    """Stop the scheduler from accepting new jobs and wait up to
    ``timeout_secs`` for any currently-running jobs to finish.

    ``BackgroundScheduler.shutdown(wait=True)`` (the default) blocks
    indefinitely waiting for running jobs — fine when nothing is running
    (returns in ms) but a 4-minute ``_run_service_cron`` mid-flight at
    SIGTERM would otherwise be killed at Docker's 10 s grace period
    every restart, leaving orphan ``running`` ``cron_runs`` rows that
    ``reap_running_cron_runs`` has to reap on next boot.

    Bound the wait so a long-running cron gets a chance to land cleanly
    (sync.py's ``max_seconds=240`` is the hard ceiling on any one
    tick, but 60s covers the realistic finish-current-chunk case).
    If the deadline expires, log + return so the lifespan can keep
    going. The daemon worker threads die when the process exits;
    ``reap_running_cron_runs`` cleans up on next boot.

    Pairs with ``docker-compose.prod.yml``'s ``stop_grace_period: 75s``
    on the backend service (60 s drain budget + 15 s uvicorn /
    connection-close headroom). Without that bump, Docker SIGKILLs at
    10 s and the graceful wait is meaningless.

    Returns as soon as the scheduler reports done — if no crons are
    running, that's near-instant; the timeout is a ceiling, not a wait.
    """
    import time as _time

    done = threading.Event()
    err: list[BaseException] = []

    def _shutdown_worker() -> None:
        try:
            scheduler.shutdown(wait=True)
        except BaseException as e:  # noqa: BLE001 — surface unusual failures via logging
            err.append(e)
        finally:
            done.set()

    t0 = _time.monotonic()
    worker = threading.Thread(
        target=_shutdown_worker,
        name="scheduler_shutdown_wait",
        daemon=True,
    )
    worker.start()

    if done.wait(timeout=timeout_secs):
        elapsed = _time.monotonic() - t0
        if err:
            logging.warning(
                "[fastapi] Scheduler shutdown completed in %.2fs but raised: %s",
                elapsed,
                err[0],
            )
        else:
            logging.info("[fastapi] Scheduler stopped cleanly in %.2fs.", elapsed)
        return

    logging.warning(
        "[fastapi] Scheduler still draining after %.0fs grace; exiting anyway. "
        "Docker SIGKILL will reap stragglers; _recover_in_flight will reconcile on next boot.",
        timeout_secs,
    )
