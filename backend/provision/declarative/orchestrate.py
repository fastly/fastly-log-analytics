# ruff: noqa: T201
"""Declarative reconciliation control loops (VCL, CDN service, and multi-service IaC)."""

from __future__ import annotations

import copy
import json
import logging
import sys
import time
from collections.abc import Callable
from dataclasses import replace
from typing import Any

from backend.core.fastly.client import fastly, find_service_by_name
from backend.core.fastly.client import find_service_by_name as _orig_find_service_by_name
from backend.core.service_defaults import DEFAULT_LOG_PERIOD_SECONDS
from backend.provision.declarative.fastly_ops import (
    _activate_draft,
    _active_version_cache,
    _apply_diff,
    _clone_active_version,
    _ensure_cdn_domain,
    _fetch_active_version,
    _fetch_backends,
    _fetch_dictionaries,
    _fetch_domains,
    _fetch_highest_version,
    _fetch_logging_endpoints,
    _fetch_snippets,
    _get_cached_active_version,
    _invalidate_active_version_cache,
    _purge_rum_surrogate_key,
    _sync_write_only_dictionary_items,
    _update_local_config,
    _upload_rum_tracker_best_effort,
    _validate_draft,
    acquire_vcl_lock,
)
from backend.provision.declarative.models import (
    MANAGED_BACKEND_NAMES,
    MANAGED_DICTIONARY_NAMES,
    Backend,
    CmcdConfig,
    DeclarativeComputeService,
    DeclarativeKVStore,
    DeclarativeVCLService,
    DiffResult,
    FeatureState,
    LoggingEndpoint,
    ReconciliationResult,
    ScoringConfig,
    ServiceDictionary,
    UnifiedDesiredState,
    VCLSnippet,
    VclValidationError,
    compute_diff,
    service_timing_origins,
)
from backend.provision.declarative.vcl_builder import (
    _format_field_names,
    _is_managed_endpoint,
    _is_managed_snippet,
    desired_backends,
    desired_dictionaries,
    desired_logging_endpoints,
    desired_snippets,
)
from backend.provision.session_scoring_orchestrator import (
    _SCORER_PACKAGE,
    MATRIX_STORE_NAME_TEMPLATE,
    _deploy_wasm_package,
    _find_kv_store,
    _remove_scoring_custom_fields,
    _write_matrix_to_kv,
    delete_scoring_service,
    ensure_scoring_service,
    scorer_vcl_fingerprint,
)
from backend.utils.telemetry.logging_config import redact_error_text

fastly_integration: Any = sys.modules[__name__]
logger = logging.getLogger(__name__)


def _record_reconcile_audit(
    service_id: str,
    diff: DiffResult,
    current_endpoints: list[LoggingEndpoint],
    desired_endpoints: list[LoggingEndpoint],
    version: int,
) -> None:
    before = _format_field_names(current_endpoints)
    after = _format_field_names(desired_endpoints)
    if before == after:
        return
    details = {
        "source": "reconciler",
        "version": version,
        "groups_before": [],
        "groups_after": [],
        "fields_added": sorted(after - before),
        "fields_removed": sorted(before - after),
        "changes": diff.summary(),
    }
    try:
        from backend.core import metadata as metadata_db

        metadata_db.record_audit(service_id, "log_format_change", details, actor="reconciler")
    except Exception:
        logger.warning("Failed to record reconcile audit for %s", service_id, exc_info=True)


def _load_or_bootstrap_feature_state(service_id: str) -> FeatureState:
    from backend import config as svcconfig

    cfg = svcconfig.load_config(service_id)
    if cfg is None:
        raise RuntimeError(f"No service config found for {service_id}")
    return FeatureState.from_config(cfg)


def _with_service_timing_origins(service_id: str, token: str, state: FeatureState, *, persist: bool) -> FeatureState:
    """Scope RUM cross-host timing to the hostnames attached to the Fastly service itself.

    The list is stored in the service config so ``/rum/status`` drift detection sees the same
    VCL. A failed lookup keeps the stored list instead of silently dropping the header.
    """
    try:
        origins = service_timing_origins(_fetch_domains(service_id, token))
    except Exception:
        logger.warning("Could not read service hostnames for %s; keeping stored timing origins", service_id)
        return state
    if origins == state.rum_timing_allow_origins:
        return state
    if persist:
        _update_local_config(
            service_id, lambda cfg: cfg.setdefault("rum", {}).__setitem__("timing_allow_origins", origins)
        )
    return replace(state, rum_timing_allow_origins=origins)


def reconcile_vcl_state(
    service_id: str,
    token: str,
    dry_run: bool = False,
    status_cb: Callable[[str], None] | None = None,
    activate: bool = True,
) -> ReconciliationResult:
    """Execute the complete reconciliation control loop (Steps 1-8)."""
    result = ReconciliationResult(service_id=service_id)
    start_time = time.time()
    try:
        with acquire_vcl_lock(service_id), _active_version_cache():
            desired_state = _load_or_bootstrap_feature_state(service_id)
            if status_cb:
                status_cb("⏳ Fetching active configuration from Fastly...")
            if desired_state.rum_enabled:
                desired_state = _with_service_timing_origins(service_id, token, desired_state, persist=not dry_run)
            current_snippets = _fetch_snippets(service_id, token)
            current_endpoints = [
                e for e in _fetch_logging_endpoints(service_id, token) if _is_managed_endpoint(e.name, desired_state)
            ]
            current_backends = [b for b in _fetch_backends(service_id, token) if b.name in MANAGED_BACKEND_NAMES]
            # Never silently strip an active session_scorer backend when the stored service
            # config has no scoring state at all (e.g., another install owns scoring or config drifted).
            if any(b.name == "session_scorer" for b in current_backends) and not desired_state.scoring.enabled:
                from backend import config as svcconfig

                raw_cfg = svcconfig.load_config(service_id) or {}
                has_explicit_scoring = (
                    isinstance(raw_cfg.get("scoring"), dict) or raw_cfg.get("scoring_enabled") is False
                )
                if not has_explicit_scoring:
                    raise RuntimeError(
                        f"Refusing to reconcile {service_id}: live Fastly service has active 'session_scorer' "
                        "backend/VCL, but stored service config has no 'scoring' configuration. "
                        "Sync or explicitly configure 'scoring' before reconciling so session scoring is not stripped."
                    )
            current_dictionaries = [
                d for d in _fetch_dictionaries(service_id, token) if d.name in MANAGED_DICTIONARY_NAMES
            ]
            if status_cb:
                status_cb("⏳ Computing VCL configuration difference...")
            desired_snippets_list = desired_snippets(desired_state)
            desired_endpoints_list = desired_logging_endpoints(desired_state)
            desired_backends_list = desired_backends(desired_state)
            desired_dictionaries_list = desired_dictionaries(desired_state)
            for ep in desired_endpoints_list:
                if ep.format_string and len(ep.format_string) > 12288:
                    raise VclValidationError(
                        service_id=service_id,
                        draft_version=0,
                        errors=(
                            f"LOG_FORMAT_TOO_LONG: Logging endpoint '{ep.name}' format string length is {len(ep.format_string)} characters, "
                            "which exceeds Fastly's maximum allowed limit of 12288 characters. "
                            "Please disable some unused log field groups or shorten custom field expressions to fit within the limit."
                        ),
                    )
            diff = compute_diff(
                current_snippets,
                desired_snippets_list,
                current_endpoints,
                desired_endpoints_list,
                current_backends,
                desired_backends_list,
                current_dictionaries,
                desired_dictionaries_list,
            )
            diff.snippets_to_remove = [n for n in diff.snippets_to_remove if _is_managed_snippet(n)]
            if diff.is_empty():
                if not dry_run:
                    _sync_write_only_dictionary_items(
                        service_id, current_dictionaries, desired_dictionaries_list, token
                    )
                if desired_state.rum_enabled and not dry_run:
                    _upload_rum_tracker_best_effort(service_id, token, status_cb)
                return _finalize_reconcile_early_exit(result, service_id, token, start_time)
            if dry_run:
                result.changes_applied = diff.summary()
                return _finalize_reconcile_early_exit(result, service_id, token, start_time)
            draft_version = None
            try:
                if status_cb:
                    status_cb("⏳ Cloning active version to draft...")
                draft_version = _clone_active_version(service_id, token, desired_state)
                if status_cb:
                    status_cb("⏳ Applying custom snippets and VCL log format...")
                _apply_diff(
                    service_id,
                    token,
                    draft_version,
                    diff,
                    desired_endpoints=desired_endpoints_list,
                    desired_state=desired_state,
                    status_cb=status_cb,
                    current_snippets=current_snippets,
                    current_endpoints=current_endpoints,
                )
                if status_cb:
                    status_cb("⏳ Validating draft configuration...")
                if validation_errors := _validate_draft(service_id, token, draft_version):
                    raise VclValidationError(service_id, draft_version, validation_errors)
                result.draft_version = draft_version
                _sync_write_only_dictionary_items(service_id, current_dictionaries, desired_dictionaries_list, token)
                if activate:
                    if status_cb:
                        status_cb("⏳ Activating draft version...")
                    _activate_draft(service_id, token, draft_version)
                    result.activated_version = draft_version
                    _record_reconcile_audit(service_id, diff, current_endpoints, desired_endpoints_list, draft_version)
                    if desired_state.rum_enabled:
                        _upload_rum_tracker_best_effort(service_id, token, status_cb)
                    _purge_rum_surrogate_key(service_id, token)

                    def _set_last_activated_version(c: dict[str, Any]) -> None:
                        c["last_activated_version"] = draft_version

                    _update_local_config(service_id, _set_last_activated_version)
                elif status_cb:
                    status_cb(
                        f"✓ Configuration compiled and validated successfully in draft version {draft_version} (activation bypassed)."
                    )
                result.changes_applied = diff.summary()
            except Exception as rollback_err:
                if draft_version is not None:
                    safe_err = redact_error_text(rollback_err)
                    if status_cb:
                        status_cb(
                            f"🧹 Reconcile failed: {safe_err}. Broken draft version {draft_version} left as inactive draft (Fastly does not support deleting individual draft versions)."
                        )
                    logging.getLogger("backend.scheduler").warning(
                        f"Reconcile failed: {safe_err}. Broken draft version {draft_version} left in Fastly configuration."
                    )
                raise rollback_err
    finally:
        result.duration_ms = int((time.time() - start_time) * 1000)
    return result


def _reactivate_previous_version(service_id: str, token: str, prev_ver: int | None, *, message: str) -> None:
    try:
        new_ver = fastly_integration.fetch_active_version(service_id, token)
    except Exception:
        new_ver = None
    if new_ver is not None and prev_ver is not None and new_ver != prev_ver:
        try:
            fastly("PUT", f"/service/{service_id}/version/{prev_ver}/activate", token=token)
            _invalidate_active_version_cache(service_id)
        except Exception:
            logger.warning(message, prev_ver, service_id, exc_info=True)


def transactional_vcl_reconcile(
    service_id: str,
    token: str,
    mutate_fn: Callable[[dict[str, Any]], None] | None = None,
    *,
    prefer_deployed_snapshot: bool = False,
    dry_run: bool = False,
    activate: bool = True,
    status_cb: Callable[[str], None] | None = None,
) -> ReconciliationResult:
    """Snapshot config -> mutate -> reconcile VCL -> record deployed or roll back Fastly + config."""
    from backend import config as svcconfig

    with acquire_vcl_lock(service_id), _active_version_cache():
        baseline_raw = svcconfig.snapshot_config(service_id, prefer_deployed=prefer_deployed_snapshot)
        if baseline_raw is None:
            raise RuntimeError(f"No service config found for {service_id}")
        try:
            prev_ver = _get_cached_active_version(service_id, token)
        except Exception:
            prev_ver = None

        if mutate_fn is not None and svcconfig.mutate_config(service_id, mutate_fn) is None:
            raise RuntimeError(f"No service config found for {service_id}")

        try:
            result = reconcile_vcl_state(
                service_id,
                token,
                dry_run=dry_run,
                status_cb=status_cb,
                activate=activate,
            )
            if result.error:
                raise RuntimeError(result.error)
        except Exception:
            _reactivate_previous_version(
                service_id,
                token,
                prev_ver,
                message="Failed to re-activate previous Fastly version %s for %s during rollback",
            )
            svcconfig.restore_config_snapshot(service_id, baseline_raw)
            raise

        if dry_run:
            if mutate_fn is not None:
                svcconfig.restore_config_snapshot(service_id, baseline_raw)
            return result

        if not activate:
            svcconfig.restore_config_snapshot(service_id, baseline_raw)
            return result

        activated_ver = result.activated_version
        if activated_ver is None:
            try:
                activated_ver = _get_cached_active_version(service_id, token)
            except Exception:
                activated_ver = prev_ver
        svcconfig.record_deployed_config(service_id, activated_ver, previous_version=prev_ver)
        return result


def _finalize_reconcile_early_exit(
    result: ReconciliationResult,
    service_id: str,
    token: str,
    start_time: float,
    *,
    active_ver: int | None = None,
    lookup_active: bool = True,
) -> ReconciliationResult:
    if lookup_active:
        try:
            result.activated_version = _fetch_active_version(service_id, token)
        except RuntimeError:
            result.activated_version = None
    else:
        result.activated_version = active_ver
    result.duration_ms = int((time.time() - start_time) * 1000)
    return result


def reconcile_cdn_service_state(
    logging_service_id: str,
    token: str,
    dry_run: bool = False,
    status_cb: Callable[[str], None] | None = None,
    activate: bool = True,
    on_created: Callable[[str], None] | None = None,
) -> ReconciliationResult:
    """Execute the complete reconciliation control loop for the FOS Proxy / CDN service (Steps 1-8)."""
    from backend import config as svcconfig
    from backend.core.fastly.client import SHIELD_MAP, load_vcl, region_endpoint
    from backend.provision.fastly_api import _CDN_SNIPPETS

    cdn_managed_backend_names = {"fos_origin"}
    cdn_managed_dictionary_names = {"fos_credentials", "cdn_auth"}
    start_time = time.time()
    cfg = svcconfig.load_config(logging_service_id)
    if cfg is None:
        raise FileNotFoundError(f"Service configuration for {logging_service_id} not found.")
    fos_proxy_cfg = cfg.get("fos_proxy", {})
    cdn_service_id = fos_proxy_cfg.get("service_id") or cfg.get("cdn_service_id", "")
    cdn_service_name = (
        fos_proxy_cfg.get("service_name")
        or cfg.get("cdn_service_name", "")
        or f"Log Analysis CDN Service for {logging_service_id}"
    )
    cdn_url = fos_proxy_cfg.get("domain") or cfg.get("cdn_url", "")
    cdn_shield = fos_proxy_cfg.get("shield") or cfg.get("cdn_shield", "")
    cdn_secret = fos_proxy_cfg.get("secret") or cfg.get("cdn_secret", "")
    rate_limiting_enabled = (
        fos_proxy_cfg["rate_limiting_enabled"]
        if "rate_limiting_enabled" in fos_proxy_cfg
        else cfg.get("rate_limiting", True)
    )
    fos_access_key = cfg.get("fos_access_key_id", "")
    fos_secret_key = cfg.get("fos_secret_access_key", "")
    fos_bucket = cfg.get("fos_bucket", "") or cfg.get("fos_bucket_name", "")
    fos_region = cfg.get("fos_region", "us-east-1")
    fos_host = region_endpoint(fos_region)
    if not cdn_url:
        raise ValueError("CDN URL is required to reconcile CDN service state.")
    from backend.provision.opaque_names import (
        GLOBAL_SSL_SUFFIX,
        MAX_COLLISION_ATTEMPTS,
        fastly_service_domain_for_host,
        generate_opaque_cdn_prefix,
        is_domain_collision_error,
        public_host_for_domain,
    )

    raw_host = cdn_url.replace("https://", "").replace("http://", "").split("/")[0]
    domain = fastly_service_domain_for_host(raw_host)
    cdn_url = f"https://{public_host_for_domain(domain)}"
    created_cdn_service = False
    if not cdn_service_id:
        if status_cb:
            status_cb(f"⏳ Finding existing CDN service named '{cdn_service_name}'...")
        from backend.core.fastly import client as _fastly_service

        _find_fn = (
            _fastly_service.find_service_by_name
            if _fastly_service.find_service_by_name is not _orig_find_service_by_name
            else find_service_by_name
        )
        existing = _find_fn(cdn_service_name, token)
        if existing and existing.get("id") == logging_service_id:
            existing = None
            if status_cb:
                status_cb(
                    f"⚠️ Ignoring service {logging_service_id} as CDN candidate; the analytics CDN must be a separate service."
                )
        if existing:
            cdn_service_id = existing["id"]
            if status_cb:
                status_cb(f"✓ Found existing CDN service: {cdn_service_id}")
            if not dry_run:
                _ensure_cdn_domain(cdn_service_id, domain, token, status_cb=status_cb)
        else:
            if dry_run:
                if status_cb:
                    status_cb(f"ℹ️ [Dry Run] Would create new CDN service '{cdn_service_name}'")
                return ReconciliationResult(service_id="dry-run-cdn")
            if status_cb:
                status_cb(f"⏳ Creating new Fastly CDN service '{cdn_service_name}'...")
            svc = fastly("POST", "/service", {"name": cdn_service_name, "type": "vcl"}, token=token)
            cdn_service_id = svc["id"]
            created_cdn_service = True
            if on_created:
                on_created(cdn_service_id)
            if status_cb:
                status_cb(f"✓ Created CDN service {cdn_service_id}")
            service_comment = (
                f"CDN fronting service for the Fastly Object Storage log bucket associated with "
                f"service {logging_service_id}. Provides authenticated read access to stored log "
                f"files for the Fastly Log Analysis tool."
            )
            fastly("PUT", f"/service/{cdn_service_id}", {"comment": service_comment}, token=token)
            if status_cb:
                status_cb(f"⏳ Adding domain '{domain}' to CDN service...")

            retry_cdn_domain = bool(cfg.get("_system_generated_cdn_domain"))
            cdn_attempts = MAX_COLLISION_ATTEMPTS if retry_cdn_domain else 1
            for attempt in range(1, cdn_attempts + 1):
                try:
                    fastly(
                        "POST",
                        f"/service/{cdn_service_id}/version/1/domain",
                        {"name": domain, "comment": "Log Analysis CDN"},
                        token=token,
                    )
                    break
                except RuntimeError as exc:
                    if retry_cdn_domain and attempt < cdn_attempts and is_domain_collision_error(exc):
                        domain = f"{generate_opaque_cdn_prefix()}{GLOBAL_SSL_SUFFIX}"
                        cdn_url = f"https://{public_host_for_domain(domain)}"
                        if status_cb:
                            status_cb(
                                f"⚠️ CDN domain collision (attempt {attempt}/{cdn_attempts}); retrying with '{domain}'..."
                            )

                        def _persist_retry_cdn(c: dict[str, Any], _u: str = cdn_url) -> None:
                            c["cdn_url"] = _u
                            c.setdefault("fos_proxy", {})["domain"] = _u

                        _update_local_config(logging_service_id, _persist_retry_cdn)
                        continue
                    raise
            if status_cb:
                status_cb("✓ Domain added to CDN service")

        def _persist_cdn(c: dict[str, Any]) -> None:
            c.setdefault("fos_proxy", {}).update(
                {
                    "service_id": cdn_service_id,
                    "service_name": cdn_service_name,
                    "domain": cdn_url,
                    "shield": cdn_shield,
                    "secret": cdn_secret,
                }
            )
            c["cdn_service_id"] = cdn_service_id
            c["cdn_url"] = cdn_url

        _update_local_config(logging_service_id, _persist_cdn)
    result = ReconciliationResult(service_id=cdn_service_id, created=created_cdn_service)
    try:
        with acquire_vcl_lock(cdn_service_id), _active_version_cache():
            if status_cb:
                status_cb("⏳ Fetching active CDN configuration from Fastly...")
            current_snippets = _fetch_snippets(cdn_service_id, token)
            current_backends = [
                b for b in _fetch_backends(cdn_service_id, token) if b.name in cdn_managed_backend_names
            ]
            current_dictionaries = [
                d for d in _fetch_dictionaries(cdn_service_id, token) if d.name in cdn_managed_dictionary_names
            ]
            active_ver = _get_cached_active_version(cdn_service_id, token)
            current_vcl_content = ""
            if active_ver is not None:
                try:
                    vcl_resp = fastly("GET", f"/service/{cdn_service_id}/version/{active_ver}/vcl/main", token=token)
                    if isinstance(vcl_resp, dict):
                        current_vcl_content = vcl_resp.get("content", "")
                except Exception:
                    pass
            desired_vcl_content = load_vcl(rate_limiting=rate_limiting_enabled)
            desired_snippets_list = [
                VCLSnippet(name=name, subroutine=stype, body=content, priority=priority)
                for name, stype, content, priority in _CDN_SNIPPETS
            ]
            shield_pop = cdn_shield or SHIELD_MAP.get(fos_region, "iad-va-us")
            shield_val = shield_pop if shield_pop.lower() != "none" else ""
            desired_backends_list = [
                Backend(
                    name="fos_origin",
                    address=fos_host,
                    port=443,
                    ssl_check_cert=True,
                    ssl_hostname=fos_host,
                    use_ssl=True,
                    override_host=fos_host,
                    auto_loadbalance=False,
                    shield=shield_val,
                    connect_timeout=5000,
                    first_byte_timeout=60000,
                    between_bytes_timeout=30000,
                    ssl_cert_hostname=fos_host,
                    ssl_sni_hostname=fos_host,
                )
            ]
            fos_items = (
                {"access_key": fos_access_key, "secret_key": fos_secret_key, "bucket": fos_bucket, "region": fos_region}
                if fos_access_key
                else {}
            )
            desired_dictionaries_list = [
                ServiceDictionary(name="fos_credentials", write_only=True, items=fos_items),
                ServiceDictionary(
                    name="cdn_auth",
                    write_only=True,
                    items={"secret_key": cdn_secret, "secret": cdn_secret} if cdn_secret else {},
                ),
            ]
            diff = compute_diff(
                current_snippets,
                desired_snippets_list,
                [],
                [],
                current_backends,
                desired_backends_list,
                current_dictionaries,
                desired_dictionaries_list,
            )
            vcl_needs_update = current_vcl_content != desired_vcl_content
            if diff.is_empty() and not vcl_needs_update:
                if not dry_run:
                    _sync_write_only_dictionary_items(
                        cdn_service_id,
                        current_dictionaries,
                        desired_dictionaries_list,
                        token,
                        config_service_id=logging_service_id,
                    )
                if status_cb:
                    status_cb("✓ CDN service configuration is up-to-date and matches desired state. No changes needed.")
                return _finalize_reconcile_early_exit(
                    result, cdn_service_id, token, start_time, active_ver=active_ver, lookup_active=False
                )
            if dry_run:
                result.changes_applied = {**diff.summary(), "main_vcl_updated": vcl_needs_update}
                return _finalize_reconcile_early_exit(
                    result, cdn_service_id, token, start_time, active_ver=active_ver, lookup_active=False
                )
            draft_version = None
            try:
                if status_cb:
                    status_cb("⏳ Cloning active version to draft...")
                draft_version = _clone_active_version(cdn_service_id, token)
                if status_cb:
                    status_cb("⏳ Applying custom snippets and dictionaries...")
                _apply_diff(
                    cdn_service_id,
                    token,
                    draft_version,
                    diff,
                    desired_endpoints=[],
                    desired_state=None,
                    status_cb=status_cb,
                    current_snippets=current_snippets,
                )
                if vcl_needs_update:
                    if status_cb:
                        status_cb("⏳ Updating main VCL content...")
                    try:
                        fastly(
                            "PUT",
                            f"/service/{cdn_service_id}/version/{draft_version}/vcl/main",
                            {"content": desired_vcl_content},
                            token=token,
                        )
                    except Exception:
                        fastly(
                            "POST",
                            f"/service/{cdn_service_id}/version/{draft_version}/vcl",
                            {"name": "main", "content": desired_vcl_content, "main": True},
                            token=token,
                        )
                if status_cb:
                    status_cb("⏳ Validating draft configuration...")
                if validation_errors := _validate_draft(cdn_service_id, token, draft_version):
                    raise VclValidationError(cdn_service_id, draft_version, validation_errors)
                result.draft_version = draft_version
                _sync_write_only_dictionary_items(
                    cdn_service_id,
                    current_dictionaries,
                    desired_dictionaries_list,
                    token,
                    config_service_id=logging_service_id,
                )
                if activate:
                    if status_cb:
                        status_cb("⏳ Activating draft version...")
                    _activate_draft(cdn_service_id, token, draft_version)
                    result.activated_version = draft_version

                    def _persist_activation(c: dict[str, Any]) -> None:
                        c.setdefault("fos_proxy", {})["last_activated_version"] = draft_version
                        c["last_activated_version_cdn"] = draft_version

                    _update_local_config(logging_service_id, _persist_activation)
                elif status_cb:
                    status_cb(
                        f"✓ CDN configuration compiled and validated successfully in draft version {draft_version} (activation bypassed)."
                    )
                result.changes_applied = {**diff.summary(), "main_vcl_updated": vcl_needs_update}
            except Exception as rollback_err:
                if draft_version is not None and status_cb:
                    status_cb(
                        f"🧹 Reconcile failed: {redact_error_text(rollback_err)}. Broken draft version {draft_version} left as inactive draft."
                    )
                raise rollback_err
    finally:
        result.duration_ms = int((time.time() - start_time) * 1000)
    return result


def _bootstrap_featurestate_from_fastly(service_id: str, token: str) -> FeatureState:
    """Introspect active (or draft) Fastly version and reverse-engineer FeatureState (Gotcha 1)."""
    source_ver = fastly_integration.fetch_active_version(service_id, token) or _fetch_highest_version(service_id, token)
    if source_ver is None:
        return FeatureState(
            service_id=service_id,
            log_period=DEFAULT_LOG_PERIOD_SECONDS,
            sample_rate=100,
            edge_only=False,
            custom_condition="",
            fos_prefix="",
            fos_endpoint="fos.example.com",
        )
    snippets = fastly_integration.fetch_snippets(service_id, source_ver, token)
    endpoints = fastly_integration.fetch_logging_endpoints(service_id, source_ver, token)
    snippet_names = {s.name for s in snippets}
    rum_enabled = any("RUM" in name for name in snippet_names)
    scoring_enabled = any("Session Scoring" in name for name in snippet_names)
    cmcd_enabled = any("CMCD" in name for name in snippet_names)
    if not rum_enabled:
        try:
            vcl_resp = fastly("GET", f"/service/{service_id}/version/{source_ver}/vcl", token=token)
            if isinstance(vcl_resp, dict) and "items" in vcl_resp:
                vcl_content = " ".join([v.get("content", "") for v in vcl_resp["items"]])
                if "fos_origin" in vcl_content or "F_fos_origin" in vcl_content or "rum" in vcl_content.lower():
                    rum_enabled = True
                if "session_scorer" in vcl_content or "Session Scoring" in vcl_content:
                    scoring_enabled = True
        except Exception:
            pass
    log_period = DEFAULT_LOG_PERIOD_SECONDS
    rum_log_period = None
    for endpoint in endpoints:
        if (
            "Fastly Log Analytics" in endpoint.name or "Fastly Object Storage Logs" in endpoint.name
        ) and "RUM" not in endpoint.name:
            log_period = endpoint.period
        elif "RUM" in endpoint.name:
            rum_log_period = endpoint.period
    return FeatureState(
        service_id=service_id,
        log_period=log_period,
        sample_rate=100,
        edge_only=False,
        custom_condition="",
        fos_prefix="raw",
        fos_endpoint="fos.example.com",
        rum_enabled=rum_enabled,
        rum_log_period=rum_log_period,
        cmcd=CmcdConfig(enabled=cmcd_enabled),
        scoring=ScoringConfig(enabled=scoring_enabled, domain="" if not scoring_enabled else "scorer.example.com"),
    )


def build_desired_state(logging_service_id: str, token: str) -> UnifiedDesiredState:
    """Build the complete, unified desired infrastructure state from configuration."""
    state = _load_or_bootstrap_feature_state(logging_service_id)
    vcl_service = DeclarativeVCLService(
        name=state.logging_endpoint_name,
        custom_fields=state.log_fields.custom_fields,
        logging_endpoints=[ep if isinstance(ep, dict) else ep.to_dict() for ep in desired_logging_endpoints(state)],
        backends=[b if isinstance(b, dict) else b.to_dict() for b in desired_backends(state)],
        snippets=[s if isinstance(s, dict) else s.to_dict() for s in desired_snippets(state)],
    )
    compute_scorer = None
    kv_stores: dict[str, DeclarativeKVStore] = {}
    if state.scoring.enabled:
        from backend.provision.opaque_names import generate_opaque_scorer_domain
        from backend.provision.session_scoring.wasm_deploy import (
            _fetch_existing_scoring_domain,
            _persisted_scoring_domain,
        )
        from backend.provision.session_scoring_orchestrator import _resolve_tenant_matrix_for_deploy
        from backend.scoring import serialize_kv

        scorer_domain = (state.scoring.domain or "").strip() or _persisted_scoring_domain(logging_service_id)
        if not scorer_domain:
            existing_scorer = find_service_by_name(f"Session Scoring Service for {logging_service_id}", token)
            if existing_scorer and existing_scorer.get("id"):
                scorer_domain = _fetch_existing_scoring_domain(
                    existing_scorer["id"],
                    token,
                    versions=existing_scorer.get("versions")
                    if isinstance(existing_scorer.get("versions"), list)
                    else None,
                )
        if not scorer_domain:
            scorer_domain = generate_opaque_scorer_domain()
        store_name = MATRIX_STORE_NAME_TEMPLATE.format(sid=logging_service_id)
        compute_scorer = DeclarativeComputeService(
            name=f"Session Scoring Service for {logging_service_id}",
            package_path=str(_SCORER_PACKAGE),
            domains=[scorer_domain],
            linked_kv_stores=[store_name],
        )
        keys: dict[str, str] = {}
        if (matrix_path := _resolve_tenant_matrix_for_deploy(logging_service_id)) and matrix_path.exists():
            with matrix_path.open() as f:
                keys["matrix"] = serialize_kv(json.load(f)).hex()
        kv_stores[store_name] = DeclarativeKVStore(name=store_name, keys=keys, link_to_services=[compute_scorer.name])
    return UnifiedDesiredState(
        service_id=logging_service_id, vcl_service=vcl_service, compute_scorer=compute_scorer, kv_stores=kv_stores
    )


def discover_current_state(logging_service_id: str, token: str) -> dict[str, Any]:
    """Retrieve the active live infrastructure matching names in our scope."""
    store_name = MATRIX_STORE_NAME_TEMPLATE.format(sid=logging_service_id)
    store = _find_kv_store(store_name, token)
    return {
        "kv_stores": {store_name: store} if store else {},
        "compute_scorer": find_service_by_name(f"Session Scoring Service for {logging_service_id}", token),
    }


def verify_compute_scorer_readiness(
    compute_def: DeclarativeComputeService, token: str, status_cb: Callable[[str], None] | None = None
) -> None:
    """Probes the Compute Scorer domain to guarantee DNS and Edge Routing are active."""
    import socket

    import httpx
    from tenacity import RetryError, Retrying, retry_if_exception_type, stop_after_attempt, wait_exponential

    from backend.utils.webhook_url import restricted_webhook_host

    host = compute_def.domains[0]
    if restricted_webhook_host(host):
        raise ValueError("restricted_webhook_host")
    url = f"https://{host}/health"
    max_retries = 10
    try:
        for attempt in Retrying(
            stop=stop_after_attempt(max_retries),
            wait=wait_exponential(multiplier=1.0, exp_base=1.5, min=1.0, max=5.0),
            retry=retry_if_exception_type((httpx.HTTPError, RuntimeError)),
            sleep=lambda s: time.sleep(s),
            reraise=False,
        ):
            with attempt:
                idx = attempt.retry_state.attempt_number
                if status_cb:
                    status_cb(f"🔍 Issuing HTTP probe to {url} (attempt {idx}/{max_retries})...")
                try:
                    addresses = socket.getaddrinfo(host, 443, type=socket.SOCK_STREAM)
                except socket.gaierror:
                    addresses = []
                for _family, _kind, _proto, _canonical, sockaddr in addresses:
                    if restricted_webhook_host(str(sockaddr[0]).split("%", 1)[0]):
                        raise ValueError("restricted_webhook_address")
                try:
                    response = httpx.get(
                        url,
                        headers={"X-Edge-Scorer-Auth": "probe-sentinel"},
                        timeout=2.0,
                        follow_redirects=False,
                        trust_env=False,
                    )
                except Exception as e:
                    if status_cb:
                        status_cb(f"⚠️ Probe {idx} failed: {type(e).__name__}. Retrying...")
                    raise
                if response.status_code in (200, 401, 404):
                    if status_cb:
                        status_cb(f"✅ Compute Scorer is hot (status {response.status_code}).")
                    return
                raise RuntimeError(f"Unexpected status {response.status_code}")
    except RetryError as exc:
        raise RuntimeError(
            f"Readiness probe failed: Scorer service at {url} did not respond within timeout window."
        ) from exc


def reconcile_infrastructure(
    logging_service_id: str,
    token: str,
    dry_run: bool = False,
    status_cb: Callable[[str], None] | None = None,
    *,
    pre_mutate: Callable[[dict[str, Any]], None] | None = None,
) -> None:
    """The central unified IaC control loop managing all multi-service resource operations."""
    from backend.config import mutate_config, record_deployed_config, restore_config_snapshot, snapshot_config

    with acquire_vcl_lock(logging_service_id), _active_version_cache():
        if (orig_config_content := snapshot_config(logging_service_id)) is None:
            raise RuntimeError(f"Service configuration for {logging_service_id} is required for live deployment.")
        if dry_run:
            dry_desired = build_desired_state(logging_service_id, token)
            if not dry_desired.compute_scorer:
                if status_cb:
                    status_cb("⏳ Discovering active edge resources on Fastly account...")
                discover_current_state(logging_service_id, token)
            return

        try:
            prev_ver = _get_cached_active_version(logging_service_id, token)
        except Exception:
            prev_ver = None

        persisted = False

        def _persist(apply: Callable[[dict[str, Any]], None]) -> None:
            nonlocal persisted
            persisted = True
            if mutate_config(logging_service_id, apply) is None:
                raise RuntimeError(f"Service configuration for {logging_service_id} disappeared during reconciliation.")

        if pre_mutate is not None:
            _persist(pre_mutate)

        desired = build_desired_state(logging_service_id, token)
        if desired.compute_scorer:
            current: dict[str, Any] = {"kv_stores": {}, "compute_scorer": None}
        else:
            if status_cb:
                status_cb("⏳ Discovering active edge resources on Fastly account...")
            current = discover_current_state(logging_service_id, token)

        cfg = json.loads(snapshot_config(logging_service_id) or orig_config_content)
        created_scoring_resources: dict[str, str] = {}

        try:
            apply_phase3: Callable[[dict[str, Any]], None] | None = None
            if desired.compute_scorer:
                if status_cb:
                    status_cb("⏳ Phase 1: Reconciling edge KV Stores...")
                    status_cb("⏳ Phase 2: Reconciling Compute Scorer Service and uploading WASM package...")
                from backend.provision.opaque_names import generate_opaque_scorer_domain

                cfg_scoring = cfg.get("scoring") or {}
                persisted_scorer_domain = (cfg_scoring.get("scoring_domain") or cfg_scoring.get("domain") or "").strip()
                raw_desired_domain = desired.compute_scorer.domains[0] if desired.compute_scorer.domains else ""
                desired_scorer_domain = raw_desired_domain.strip() if isinstance(raw_desired_domain, str) else ""
                candidate_scorer_domain = (
                    persisted_scorer_domain or desired_scorer_domain or generate_opaque_scorer_domain()
                )

                def _persist_scorer_domain(selected_domain: str) -> None:
                    def _apply_dom(disk_cfg: dict[str, Any]) -> None:
                        s = disk_cfg.setdefault("scoring", {})
                        if isinstance(s, dict):
                            s["scoring_domain"] = selected_domain
                            s["domain"] = selected_domain

                    _persist(_apply_dom)

                if not persisted_scorer_domain:
                    _persist_scorer_domain(candidate_scorer_domain)

                import inspect

                ensure_kwargs: dict[str, Any] = {"status_cb": status_cb}
                ensure_sig = inspect.signature(ensure_scoring_service).parameters
                if "preferred_domain" in ensure_sig:
                    ensure_kwargs["preferred_domain"] = candidate_scorer_domain
                    ensure_kwargs["allow_domain_retry"] = not bool(persisted_scorer_domain)
                    ensure_kwargs["on_domain_selected"] = _persist_scorer_domain

                scoring_meta = ensure_scoring_service(logging_service_id, token, **ensure_kwargs)
                created_scoring_resources = dict(scoring_meta.get("created_resources") or {})
                scoring_service_id, matrix_store_id = (
                    scoring_meta["scoring_service_id"],
                    scoring_meta.get("scoring_matrix_store_id", ""),
                )
                _write_matrix_to_kv(matrix_store_id, logging_service_id, token, status_cb=status_cb)
                package_meta = _deploy_wasm_package(
                    scoring_service_id,
                    matrix_store_id,
                    token,
                    status_cb=status_cb,
                    prior_package_sha=cfg_scoring.get("deployed_package_sha", ""),
                    prior_files_hash=cfg_scoring.get("deployed_package_files_hash", ""),
                )
                resolved_domain = scoring_meta.get("scoring_domain") or (
                    desired.compute_scorer.domains[0] if desired.compute_scorer.domains else ""
                )
                if resolved_domain:
                    desired.compute_scorer.domains = [resolved_domain]
                cfg_scoring = cfg.get("scoring") or {}
                new_scoring: dict[str, Any] = {
                    "enabled": True,
                    "scoring_service_id": scoring_service_id,
                    **{
                        k: scoring_meta.get(k, "")
                        for k in (
                            "scoring_service_name",
                            "scoring_domain",
                            "scoring_keys_store_id",
                            "scoring_config_store_id",
                        )
                    },
                    "scoring_matrix_store_id": matrix_store_id,
                    "request_secret": scoring_meta.get("request_secret", cfg_scoring.get("request_secret", "")),
                    "aes_key_hex": scoring_meta.get("aes_key_hex", "") or cfg_scoring.get("aes_key_hex", ""),
                    "deployed_package_sha": package_meta["sha"],
                    "deployed_package_files_hash": package_meta["files_hash"],
                    "deployed_vcl_sha": scorer_vcl_fingerprint(logging_service_id),
                }

                def _set_scoring(disk_cfg: dict[str, Any]) -> None:
                    existing_scoring = disk_cfg.get("scoring")
                    base_scoring = copy.deepcopy(existing_scoring) if isinstance(existing_scoring, dict) else {}
                    base_scoring.update(copy.deepcopy(new_scoring))
                    disk_cfg["scoring"] = base_scoring

                apply_phase3 = _set_scoring
                if status_cb:
                    status_cb("⏳ Phase 2.5: Issuing HTTP readiness checks on deployed domain...")
                verify_compute_scorer_readiness(desired.compute_scorer, token, status_cb=status_cb)
            elif current["compute_scorer"]:
                if status_cb:
                    status_cb("⏳ Phase 4: Executing safe reverse-topological teardown of disabled assets...")
                    status_cb("⏳ Stripping VCL scoring backend and snippets first...")

                def _disable_scoring_keys(disk_cfg: dict[str, Any]) -> None:
                    _remove_scoring_custom_fields(disk_cfg)
                    if "scoring_enabled" in disk_cfg:
                        disk_cfg["scoring_enabled"] = False
                    if "scoring" in disk_cfg:
                        disk_cfg["scoring"]["enabled"] = False

                apply_phase3 = _disable_scoring_keys
            if status_cb:
                status_cb("⏳ Phase 3: Syncing VCL Edge Logging Configurations, Custom Fields, and Backends...")
            if apply_phase3 is not None:
                _persist(apply_phase3)
            vcl_result = reconcile_vcl_state(logging_service_id, token, dry_run=False, status_cb=status_cb)
            if not desired.compute_scorer and current["compute_scorer"]:
                if status_cb:
                    status_cb("⏳ Sleeping/Draining edge requests for 5 seconds to ensure clean cutover...")
                time.sleep(5.0)
                if status_cb:
                    status_cb("⏳ Deleting serverless Compute Scorer service and resources last...")
                old_matrix_store_id = (
                    current["kv_stores"]
                    .get(MATRIX_STORE_NAME_TEMPLATE.format(sid=logging_service_id), {})
                    .get("id", "")
                )
                prior_scoring = json.loads(orig_config_content).get("scoring") or {}
                delete_scoring_service(
                    scoring_service_id=current["compute_scorer"].get("id"),
                    scoring_keys_store_id=prior_scoring.get("scoring_keys_store_id", ""),
                    scoring_config_store_id=prior_scoring.get("scoring_config_store_id", ""),
                    scoring_matrix_store_id=old_matrix_store_id,
                    token=token,
                    status_cb=status_cb,
                )
                _persist(lambda disk_cfg: disk_cfg.pop("scoring", None))
            activated_ver = getattr(vcl_result, "activated_version", None)
            if activated_ver is None:
                try:
                    activated_ver = _get_cached_active_version(logging_service_id, token)
                except Exception:
                    activated_ver = prev_ver
            record_deployed_config(logging_service_id, activated_ver, previous_version=prev_ver)
            if status_cb:
                status_cb("✅ Infrastructure state reconciliation completed successfully.")
        except Exception as err:
            logger.error("IaC reconciliation failure, executing transactional configuration rollback", exc_info=True)
            if status_cb:
                status_cb(
                    f"❌ Error during reconciliation: {redact_error_text(err)}. Rolling back to previous configuration..."
                )
            _reactivate_previous_version(
                logging_service_id,
                token,
                prev_ver,
                message="Failed to re-activate previous Fastly version %s for %s during IaC rollback",
            )
            rollback_error: RuntimeError | None = None
            try:
                restore_config_snapshot(logging_service_id, orig_config_content)
            except Exception as restore_exc:
                rollback_error = RuntimeError(f"IaC rollback failed: {restore_exc}")
            if created_scoring_resources:
                delete_scoring_service(token=token, **created_scoring_resources)
            if rollback_error:
                raise rollback_error from err
            raise err
