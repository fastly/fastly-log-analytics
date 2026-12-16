"""Core provisioning orchestrator and state management."""

import copy
import json
import logging
import os
import shutil

from backend.core import log_fields as lf
from backend.core.faro_versions import DEFAULT_FARO_VERSION
from backend.core.fastly.client import is_mock_mode, logging_endpoint_role_error, region_endpoint
from backend.core.metadata.state_sync import strip_secrets
from backend.core.service_defaults import DEFAULT_LOG_PERIOD_SECONDS
from backend.provision.cli import ok, run_with_events, step, warn
from backend.provision.cmcd_fields import (
    _CMCD_CUSTOM_FIELDS as _CMCD_CUSTOM_FIELDS,
)
from backend.provision.cmcd_fields import (
    _CMCD_FIELD_NAMES as _CMCD_FIELD_NAMES,
)
from backend.provision.cmcd_fields import (
    CMCD_SNIPPET_NAME as CMCD_SNIPPET_NAME,
)
from backend.provision.cmcd_fields import (
    _bool_v1 as _bool_v1,
)
from backend.provision.cmcd_fields import (
    _bool_v2 as _bool_v2,
)
from backend.provision.cmcd_fields import (
    _cmcd_field_assignments_vcl as _cmcd_field_assignments_vcl,
)
from backend.provision.cmcd_fields import (
    _header_mode_vcl as _header_mode_vcl,
)
from backend.provision.cmcd_fields import (
    _query_string_mode_vcl as _query_string_mode_vcl,
)
from backend.provision.cmcd_fields import (
    _remove_cmcd_custom_fields as _remove_cmcd_custom_fields,
)
from backend.provision.cmcd_fields import (
    cmcd_snippet_names as cmcd_snippet_names,
)
from backend.provision.cmcd_fields import (
    generate_cmcd_vcl as generate_cmcd_vcl,
)
from backend.provision.cmcd_fields import (
    get_cmcd_fields as get_cmcd_fields,
)
from backend.provision.cmcd_fields import (
    reconcile_cfg_system_custom_fields as reconcile_cfg_system_custom_fields,
)
from backend.provision.cmcd_fields import (
    reconcile_cmcd_custom_fields as reconcile_cmcd_custom_fields,
)
from backend.provision.cmcd_fields import (
    reconcile_system_custom_fields as reconcile_system_custom_fields,
)
from backend.provision.cmcd_fields import (
    system_feature_flags as system_feature_flags,
)
from backend.provision.fos_setup import (
    _PROVISION_CLASS_A as _PROVISION_CLASS_A,
)
from backend.provision.fos_setup import (
    _get_fos_s3_client as _get_fos_s3_client,
)
from backend.provision.fos_setup import (
    _MockS3ClientForProvisioning as _MockS3ClientForProvisioning,
)
from backend.provision.fos_setup import (
    _ProvisioningPaginator as _ProvisioningPaginator,
)
from backend.provision.fos_setup import (
    _ProvisioningTracker as _ProvisioningTracker,
)
from backend.provision.fos_setup import (
    delete_fos_access_key,
    delete_fos_bucket,
    delete_fos_prefix,
    delete_fos_tokens_for_service,
    ensure_fos_access_key,
    ensure_fos_bucket,
)
from backend.provision.fos_setup import (
    find_fos_key as find_fos_key,
)
from backend.provision.fos_setup import (
    object_storage_enabled as object_storage_enabled,
)
from backend.provision.fos_setup import (
    product_enabled as product_enabled,
)
from backend.provision.rum_assets import (
    _NO_EXPECTATION as _NO_EXPECTATION,
)
from backend.provision.rum_assets import (
    _S3_LIST_XMLNS as _S3_LIST_XMLNS,
)
from backend.provision.rum_assets import (
    FARO_KEY_PREFIX as FARO_KEY_PREFIX,
)
from backend.provision.rum_assets import (
    FARO_KEY_SUFFIX as FARO_KEY_SUFFIX,
)
from backend.provision.rum_assets import (
    _faro_fos_key as _faro_fos_key,
)
from backend.provision.rum_assets import (
    _FaroPinChanged as _FaroPinChanged,
)
from backend.provision.rum_assets import (
    cleanup_old_faro_versions as cleanup_old_faro_versions,
)
from backend.provision.rum_assets import (
    delete_rum_tracker_js as delete_rum_tracker_js,
)
from backend.provision.rum_assets import (
    detect_faro_version_change as detect_faro_version_change,
)
from backend.provision.rum_assets import (
    download_and_upload_faro as download_and_upload_faro,
)
from backend.provision.rum_assets import (
    faro_bundle_intact as faro_bundle_intact,
)
from backend.provision.rum_assets import (
    faro_tracker_ready as faro_tracker_ready,
)
from backend.provision.rum_assets import (
    generate_rum_tracker_js as generate_rum_tracker_js,
)
from backend.provision.rum_assets import (
    sign_fos_request as sign_fos_request,
)
from backend.provision.rum_assets import (
    upload_rum_tracker_js as upload_rum_tracker_js,
)
from backend.utils.telemetry.logging_config import redact_error_text

logger = logging.getLogger(__name__)
_ORIG_DELETE_FOS_TOKENS = delete_fos_tokens_for_service

from backend.provision.declarative.reconciler import FeatureState, reconcile_vcl_state  # noqa: E402
from backend.provision.fastly_api import (  # noqa: E402
    delete_cdn_service,
    ensure_cdn_service,
    remove_logging_endpoint,
    validate_log_format,
)
from backend.provision.rum_orchestrator import (  # noqa: E402
    _FARO_PIN_KEYS as _FARO_PIN_KEYS,
)
from backend.provision.rum_orchestrator import (  # noqa: E402
    _RUM_CUSTOM_FIELDS as _RUM_CUSTOM_FIELDS,
)
from backend.provision.rum_orchestrator import (  # noqa: E402
    _RUM_FIELD_NAMES as _RUM_FIELD_NAMES,
)
from backend.provision.rum_orchestrator import (  # noqa: E402
    _purge_faro_surrogate_key as _purge_faro_surrogate_key,
)
from backend.provision.rum_orchestrator import (  # noqa: E402
    _restore_faro_pin as _restore_faro_pin,
)
from backend.provision.rum_orchestrator import (  # noqa: E402
    _set_faro_version as _set_faro_version,
)
from backend.provision.rum_orchestrator import (  # noqa: E402
    disable_rum as disable_rum,
)
from backend.provision.rum_orchestrator import (  # noqa: E402
    enable_rum as enable_rum,
)
from backend.provision.rum_orchestrator import (  # noqa: E402
    rum_vcl_fingerprint as rum_vcl_fingerprint,
)
from backend.provision.rum_orchestrator import (  # noqa: E402
    upgrade_faro_version as upgrade_faro_version,
)
from backend.utils.terraform_gen import (  # noqa: E402
    _dump as _dump,
)
from backend.utils.terraform_gen import (  # noqa: E402
    _terraform_template_escape as _terraform_template_escape,
)
from backend.utils.terraform_gen import (  # noqa: E402
    generate_terraform as generate_terraform,
)


def _sync_crontab():
    try:
        from backend.cron.scheduler import get_scheduler

        get_scheduler().reload()
    except Exception:
        pass


def _upload_faro_bundle_sync(service_id: str, version: str, token: str, *, status_cb=None):
    import asyncio

    from backend.provision.rum_assets import download_and_upload_faro

    return asyncio.run(download_and_upload_faro(service_id, version, token, status_cb=status_cb))


def _reject_unsafe_fos_component(field: str, value: str, *, allow_slash: bool) -> None:
    if not value:
        return
    bad = ("\\", "..", "\x00") if allow_slash else ("/", "\\", "..", "\x00")
    for tok in bad:
        if tok in value:
            raise ValueError(f"{field} contains an illegal path token {tok!r}")


def _effective_log_fields(state: dict, existing_cfg: dict) -> dict:
    if state.get("log_fields"):
        incoming_lf = dict(state["log_fields"])
        incoming_custom = incoming_lf.get("custom_fields")
        existing_lf = existing_cfg.get("log_fields") or {}
        existing_custom = list(existing_lf.get("custom_fields") or [])
        if "pii_query_params" in existing_lf:
            incoming_lf.setdefault("pii_query_params", existing_lf["pii_query_params"])
        if not incoming_custom and existing_custom:
            incoming_lf["custom_fields"] = lf._filter_user_custom_fields(existing_custom)
        else:
            incoming_lf["custom_fields"] = lf._filter_user_custom_fields(incoming_lf.get("custom_fields", []))
    else:
        incoming_lf = dict(existing_cfg.get("log_fields") or {})
        if "custom_fields" in incoming_lf:
            incoming_lf["custom_fields"] = lf._filter_user_custom_fields(list(incoming_lf["custom_fields"] or []))
        else:
            incoming_lf["custom_fields"] = []
    return incoming_lf


def write_service_config(state: dict):
    """Write or merge a service config in PostgreSQL (``service_configs`` table)."""
    from backend import config as svcconfig

    service_id = state.get("logging_service_id") or state.get("service_id")
    if not service_id:
        raise ValueError("ingest state missing logging_service_id / service_id")

    def _build_cfg(existing_cfg: dict) -> dict:
        import datetime as _dt

        cfg = copy.deepcopy(existing_cfg)
        fos_key = (
            state.get("fos_access_key_id") or state.get("fos_access_key") or existing_cfg.get("fos_access_key_id", "")
        )
        fos_secret = (
            state.get("fos_secret_access_key")
            or state.get("fos_secret_key")
            or existing_cfg.get("fos_secret_access_key", "")
        )
        bucket = state.get("fos_bucket") or state.get("fos_bucket_name") or existing_cfg.get("fos_bucket", "")
        fos_prefix = ""
        _reject_unsafe_fos_component("fos_bucket", bucket, allow_slash=False)
        region = state.get("fos_region") or existing_cfg.get("fos_region", "us-east-1")
        cdn_url = state.get("cdn_url") or existing_cfg.get("cdn_url", "")
        incoming_lf = _effective_log_fields(state, existing_cfg)

        created_at = existing_cfg.get("created_at") or _dt.datetime.now(_dt.UTC).isoformat()
        cfg.update(
            {
                "service_id": service_id,
                "name": state.get("name") or state.get("service_name") or existing_cfg.get("name") or service_id,
                "created_at": created_at,
                "storage_mode": (
                    "terraform"
                    if state.get("terraform_managed")
                    else (state.get("storage_mode") or existing_cfg.get("storage_mode", "cloud"))
                ),
                "terraform_managed": bool(
                    state.get("terraform_managed")
                    or state.get("storage_mode") == "terraform"
                    or existing_cfg.get("storage_mode") == "terraform"
                ),
                "fos_endpoint": region_endpoint(region),
                "fos_access_key_id": fos_key,
                "fos_secret_access_key": fos_secret,
                "fos_bucket": bucket,
                "fos_prefix": fos_prefix,
                "raw_layout_version": 3,
                "fos_region": region,
                "cdn_url": cdn_url,
                "cdn_secret": state.get("cdn_secret") or existing_cfg.get("cdn_secret", ""),
                "cdn_service_id": state.get("cdn_service_id") or existing_cfg.get("cdn_service_id", ""),
                "fastly_api_key": (
                    state.get("fastly_api_key") or state.get("admin_token") or existing_cfg.get("fastly_api_key", "")
                ),
                "log_retention_days": int(state.get("log_retention_days", existing_cfg.get("log_retention_days", 30))),
                "log_fields": incoming_lf,
            }
        )
        for preserved_key in (
            "scoring",
            "cmcd",
            "fos_proxy",
            "feature_enabled_fields",
            "metadata_retention",
            "remote_frontend",
        ):
            if preserved_key in state:
                if isinstance(state[preserved_key], dict) and isinstance(existing_cfg.get(preserved_key), dict):
                    merged_sub = dict(existing_cfg[preserved_key])
                    merged_sub.update(state[preserved_key])
                    cfg[preserved_key] = merged_sub
                else:
                    cfg[preserved_key] = state[preserved_key]
        if existing_cfg.get("ngwaf_workspace_id"):
            cfg["ngwaf_workspace_id"] = existing_cfg["ngwaf_workspace_id"]
        elif state.get("ngwaf_workspace_id"):
            cfg["ngwaf_workspace_id"] = state["ngwaf_workspace_id"]

        if isinstance(state.get("rum"), dict):
            merged_rum = dict(existing_cfg.get("rum") or {})
            merged_rum.update(state["rum"])
            cfg["rum"] = merged_rum

        logging_enabled = state.get("logging_enabled")
        if logging_enabled is None:
            logging_enabled = svcconfig.is_logging_enabled(existing_cfg)
        cfg["logging_enabled"] = bool(logging_enabled)

        rum_enabled = state.get("rum_enabled")
        if rum_enabled is None and isinstance(state.get("rum"), dict) and state["rum"].get("enabled") is not None:
            rum_enabled = bool(state["rum"]["enabled"])
        if rum_enabled is None:
            rum_enabled = svcconfig.is_rum_enabled(existing_cfg)
        if (
            bool(rum_enabled)
            or "rum_enabled" in state
            or "rum" in state
            or "rum" in cfg
            or "rum_enabled" in existing_cfg
        ):
            svcconfig.set_rum_enabled(cfg, bool(rum_enabled))
            if bool(rum_enabled) and not (cfg.get("rum") or {}).get("enabled_at"):
                cfg.setdefault("rum", {})["enabled_at"] = _dt.datetime.now(_dt.UTC).isoformat(timespec="seconds")
        else:
            cfg["rum_enabled"] = False

        if "log_period" in state:
            cfg["log_period"] = state["log_period"]
        elif "log_period" in state.get("provisioning", {}):
            cfg["log_period"] = state["provisioning"]["log_period"]
        log_period_secs = int(cfg.get("log_period", DEFAULT_LOG_PERIOD_SECONDS))
        sync_interval_seconds = max(5, log_period_secs)
        _rate_limiting = state.get("rate_limiting")
        if _rate_limiting is None:
            _rate_limiting = state.get("provisioning", {}).get("rate_limiting")
        if _rate_limiting is None:
            _rate_limiting = (existing_cfg.get("provisioning") or {}).get("rate_limiting")
        rate_limiting_val = True if _rate_limiting is None else bool(_rate_limiting)
        existing_prov = dict(existing_cfg.get("provisioning") or {})
        existing_cron_sync = dict(existing_prov.get("cron_sync") or {})
        prov_in = state.get("provisioning", {})
        cron_sync_in = prov_in.get("cron_sync", {})

        def _int_opt(key: str, default: int, *, sub: dict = cron_sync_in, ex: dict = existing_cron_sync) -> int:
            return int(state.get(key, sub.get(key, ex.get(key, default))))

        raw_snap = state.get("snapshot_interval_minutes", cron_sync_in.get("snapshot_interval_minutes"))
        if raw_snap is None:
            raw_snap = existing_cron_sync.get("snapshot_interval_minutes")
        snap_interval = svcconfig.resolve_snapshot_interval_minutes(None, raw_snap)

        existing_cron_sync.update(
            {
                "enabled": state.get(
                    "enable_cron_sync", cron_sync_in.get("enabled", existing_cron_sync.get("enabled", True))
                ),
                "delete_after": state.get(
                    "delete_after", cron_sync_in.get("delete_after", existing_cron_sync.get("delete_after", True))
                ),
                "interval_seconds": sync_interval_seconds,
                "log_enabled": True,
                "log_retention_days": _int_opt("log_retention_days", 30),
                "data_retention_days": _int_opt("data_retention_days", 30),
                "rum_retention_days": _int_opt("rum_retention_days", 30),
                "cache_retention_days": _int_opt("cache_retention_days", 90),
                "snapshot_interval_minutes": snap_interval,
            }
        )
        existing_prov.update(
            {
                "endpoint_name": prov_in.get(
                    "endpoint_name", existing_prov.get("endpoint_name", "Fastly Object Storage Logs")
                ),
                "cdn_service_id": state.get(
                    "cdn_service_id", prov_in.get("cdn_service_id", existing_prov.get("cdn_service_id", ""))
                )
                or existing_prov.get("cdn_service_id", ""),
                "cdn_url": cdn_url,
                "cdn_shield": state.get("cdn_shield", prov_in.get("cdn_shield", existing_prov.get("cdn_shield", ""))),
                "sample_rate": state.get(
                    "sample_rate", prov_in.get("sample_rate", existing_prov.get("sample_rate", "100"))
                ),
                "edge_only": state.get("edge_only", prov_in.get("edge_only", existing_prov.get("edge_only", False))),
                "custom_condition": state.get(
                    "custom_condition", prov_in.get("custom_condition", existing_prov.get("custom_condition", ""))
                ),
                "rate_limiting": rate_limiting_val,
                "cron_sync": existing_cron_sync,
                "temp_admin_key_id": state.get(
                    "temp_admin_key_id", prov_in.get("temp_admin_key_id", existing_prov.get("temp_admin_key_id"))
                ),
            }
        )
        cfg["provisioning"] = existing_prov
        return cfg

    def _apply(target: dict) -> None:
        merged = _build_cfg(target)
        target.clear()
        target.update(merged)

    with svcconfig.config_lock(service_id):
        if svcconfig.mutate_config(service_id, _apply) is None:
            first_cfg: dict = {}
            _apply(first_cfg)
            svcconfig.save_config(service_id, first_cfg)
    ok(f"Service config written → PostgreSQL service_configs ({service_id})")


class _PreflightError(Exception):
    pass


def _state_file_path() -> str:
    from backend import config as svcconfig

    svcconfig._ensure_dirs()
    return str(svcconfig.SYSTEM_DATA_DIR / "setup-state.json")


def save_state(state: dict):
    try:
        with open(_state_file_path(), "w") as f:
            json.dump(strip_secrets(state), f, indent=2)
    except Exception as e:
        logger.debug("Failed to save provisioning state: %s", e)


def load_state() -> dict:
    try:
        path = _state_file_path()
        if os.path.exists(path):
            with open(path) as f:
                state = strip_secrets(json.load(f))
                try:
                    with open(path, "w") as fw:
                        json.dump(state, fw, indent=2)
                except OSError:
                    pass
                return state
    except Exception as e:
        logger.debug("Failed to load provisioning state: %s", e)
    return {}


def ensure_logging_via_reconciler(state: dict, token: str, status_cb=None) -> int:
    """Apply logging and VCL configuration via declarative reconciliation."""
    from backend.core.fastly.client import get_active_version
    from backend.provision.cli import info, ok

    service_id = state.get("logging_service_id")
    if not service_id:
        raise ValueError("state missing logging_service_id")
    state["previous_logging_version"] = get_active_version(service_id, token)
    info("Reconciling VCL state via declarative model…")
    if status_cb:
        status_cb(f"🔄 Reconciling VCL state for {service_id}...")
    state_for_feature = dict(state)
    state_for_feature["service_id"] = service_id
    try:
        FeatureState.from_config(state_for_feature)
    except (KeyError, ValueError) as e:
        raise RuntimeError(f"Invalid feature state configuration: {e}") from e
    try:
        result = reconcile_vcl_state(service_id, token, dry_run=False, status_cb=status_cb)
    except Exception as e:
        raise RuntimeError(f"VCL reconciliation failed: {e}") from e
    if result.activated_version is None:
        active_version = get_active_version(service_id, token)
        if active_version is None:
            raise RuntimeError(f"Service {service_id} has no active version")
        ok(f"Logging configuration already in desired state (version {active_version})")
        if status_cb:
            status_cb("✅ Logging configuration already in desired state.")
        return active_version
    else:
        ok(f"Logging and VCL configuration deployed (version {result.activated_version})")
        if status_cb:
            status_cb("✅ Logging and VCL configuration deployed.")
        return result.activated_version


def provision(cfg: dict, _resume_from_state: bool = False):
    from backend import config as svcconfig
    from backend.core.fastly.client import fastly

    token = cfg["admin_token"]
    state = load_state() if _resume_from_state else {}
    state.update(cfg)
    if cfg.get("terraform_managed"):
        state["storage_mode"] = "terraform"
        state["terraform_managed"] = True
    state.setdefault("_created_resources", {"fos_key_ids": []})
    _check_service_id = cfg.get("logging_service_id")
    original_config = svcconfig.snapshot_config(_check_service_id) if _check_service_id else None
    if cfg.get("fos_access_key_id") and cfg.get("fos_secret_access_key"):
        state.setdefault("fos_access_key", cfg["fos_access_key_id"])
        state.setdefault("fos_secret_key", cfg["fos_secret_access_key"])
        state.setdefault("fos_key_id", cfg["fos_access_key_id"])
    total = 8
    try:
        yield {"type": "progress", "current": 0, "total": total}
        using_falco = bool(shutil.which("falco"))
        validator = "falco" if using_falco else "built-in checks"
        yield {"type": "status", "message": f"✈️ Step 1/8: Pre-flight validation ({validator})..."}
        step(1, total, f"Pre-flight validation ({validator})")
        existing_cfg = json.loads(original_config) if original_config is not None else {}
        fmt_errors = validate_log_format(_effective_log_fields(state, existing_cfg))
        if fmt_errors:
            for err in fmt_errors:
                yield {"type": "status", "message": f"  ERROR: {err}"}
            raise _PreflightError(f"Log format validation failed ({len(fmt_errors)} error(s)).")
        yield {"type": "status", "message": "✅ Pre-flight: Log format OK."}
        role_error = logging_endpoint_role_error(token)
        if role_error:
            raise _PreflightError(role_error)
        yield {"type": "status", "message": "✅ Pre-flight: Token role OK."}
        yield {"type": "progress", "current": 1, "total": total}
        yield {"type": "status", "message": "🔑 Step 2/8: Creating temporary Admin Fastly Object Storage key..."}
        step(2, total, "Creating temporary Admin Fastly Object Storage key")
        temp_desc = f"fos-log-analysis-temp-admin-{cfg['logging_service_id']}"
        temp_key = yield from run_with_events(
            ensure_fos_access_key, temp_desc, state, token, permission="read-write-admin"
        )
        state["temp_admin_access_key"] = temp_key["access_key"]
        state["temp_admin_secret_key"] = temp_key["secret_key"]
        state["temp_admin_key_id"] = temp_key["id"]
        state["_created_resources"]["fos_key_ids"].append(temp_key["id"])
        save_state(state)
        yield {"type": "progress", "current": 2, "total": total}
        yield {"type": "status", "message": "🪣 Step 3/8: Creating Fastly Object Storage bucket..."}
        step(3, total, "Creating Fastly Object Storage bucket")

        from backend.provision.opaque_names import generate_opaque_bucket_name, generate_opaque_cdn_prefix

        if not (cfg.get("fos_bucket_name") or "").strip():
            cfg["fos_bucket_name"] = generate_opaque_bucket_name()
            cfg["_system_generated_bucket"] = True
            state["fos_bucket_name"] = cfg["fos_bucket_name"]
            save_state(state)

        def _record_bucket_selected(selected_name: str) -> None:
            cfg["fos_bucket_name"] = selected_name
            state["fos_bucket_name"] = selected_name
            save_state(state)

        def _record_bucket_created():
            state["_created_resources"]["fos_bucket"] = cfg["fos_bucket_name"]
            save_state(state)

        import inspect

        bucket_sig = inspect.signature(ensure_fos_bucket).parameters
        bucket_kwargs: dict = {"service_id": cfg["logging_service_id"]}
        if "on_created" in bucket_sig:
            bucket_kwargs["on_created"] = _record_bucket_created
        if "system_generated" in bucket_sig and cfg.get("_system_generated_bucket"):
            bucket_kwargs["system_generated"] = True
        if "on_name_selected" in bucket_sig:
            bucket_kwargs["on_name_selected"] = _record_bucket_selected
        yield from run_with_events(
            ensure_fos_bucket,
            cfg["fos_bucket_name"],
            cfg["fos_region"],
            state["temp_admin_access_key"],
            state["temp_admin_secret_key"],
            **bucket_kwargs,
        )
        save_state(state)
        yield {"type": "progress", "current": 3, "total": total}
        yield {"type": "status", "message": "🔐 Step 4/8: Creating permanent Scoped Fastly Object Storage key..."}
        step(4, total, "Creating permanent Scoped Fastly Object Storage key")
        key_desc = f"fos-log-analysis-{cfg['logging_service_id']}"
        key = yield from run_with_events(
            ensure_fos_access_key,
            key_desc,
            state,
            token,
            permission="read-write-objects",
            buckets=[cfg["fos_bucket_name"]],
        )
        state["fos_access_key"] = key["access_key"]
        state["fos_secret_key"] = key["secret_key"]
        state["fos_key_id"] = key["id"]
        state["fos_key_description"] = key_desc
        state["_created_resources"]["fos_key_ids"].append(key["id"])
        save_state(state)
        write_service_config(state)
        ok("Service config persisted early (FOS ready) — survives stream interruption")
        yield {"type": "progress", "current": 4, "total": total}
        yield {"type": "status", "message": "🧹 Step 5/8: Cleaning up temporary admin key..."}
        step(5, total, "Cleaning up temporary admin key")
        if state.get("temp_admin_key_id"):
            temp_admin_key_id = state["temp_admin_key_id"]
            yield from run_with_events(delete_fos_access_key, temp_admin_key_id, token)
            for k in ["temp_admin_access_key", "temp_admin_secret_key", "temp_admin_key_id"]:
                state.pop(k, None)
            state["_created_resources"]["fos_key_ids"] = [
                key_id for key_id in state["_created_resources"]["fos_key_ids"] if key_id != temp_admin_key_id
            ]
            save_state(state)
        else:
            ok("Temporary key already removed")
        yield {"type": "progress", "current": 5, "total": total}
        yield {
            "type": "status",
            "message": "🌐 Step 6/8: Creating Fastly CDN service to front Fastly Object Storage...",
        }
        step(6, total, "Creating Fastly CDN service to front Fastly Object Storage")

        if not (cfg.get("cdn_url") or "").strip():
            cfg["cdn_url"] = f"https://{generate_opaque_cdn_prefix()}.global.ssl.fastly.net"
            cfg["_system_generated_cdn_domain"] = True
            state["cdn_url"] = cfg["cdn_url"]
            save_state(state)

        def _record_cdn_service_id(svc_id):
            state["cdn_service_id"] = svc_id
            state["_created_resources"]["cdn_service_id"] = svc_id
            save_state(state)

        cdn_svc = yield from run_with_events(
            ensure_cdn_service,
            cfg,
            state["fos_access_key"],
            state["fos_secret_key"],
            token,
            on_created=_record_cdn_service_id,
        )
        state["cdn_service_id"] = cdn_svc["id"]
        if cdn_svc.get("cdn_url"):
            cfg["cdn_url"] = cdn_svc["cdn_url"]
            state["cdn_url"] = cdn_svc["cdn_url"]
        if cdn_svc.get("rate_limiting") is not None:
            state["rate_limiting"] = cdn_svc["rate_limiting"]
        save_state(state)
        yield {"type": "progress", "current": 6, "total": total}
        yield {"type": "status", "message": "📡 Step 7/8: Reconciling logging configuration via declarative model..."}
        step(7, total, "Reconciling logging configuration")
        write_service_config(state)
        ok("Service config written (for reconciler)")
        if svcconfig.is_rum_enabled(state):
            rum_state_raw = state.get("rum")
            rum_state_cfg = rum_state_raw if isinstance(rum_state_raw, dict) else {}
            resolved_faro_version = rum_state_cfg.get("faro_version") or DEFAULT_FARO_VERSION
            yield {"type": "status", "message": f"⏳ Uploading Faro Web SDK v{resolved_faro_version}..."}
            try:
                yield from run_with_events(
                    _upload_faro_bundle_sync, state["logging_service_id"], resolved_faro_version, token
                )
            except Exception as faro_exc:  # noqa: BLE001
                logger.warning(
                    "[provision] Faro bundle upload failed for %s (non-fatal — "
                    "the RUM sync cron self-heals it on its next tick): %s",
                    state.get("logging_service_id"),
                    faro_exc,
                    exc_info=True,
                )
                warn(f"Faro Web SDK upload failed (non-fatal, cron will restore it): {faro_exc}")
                yield {
                    "type": "status",
                    "message": (
                        f"⚠ Faro Web SDK upload failed (non-fatal): {redact_error_text(faro_exc)}. "
                        "The RUM sync cron will restore the bundle automatically."
                    ),
                }
            else:
                from backend import config as svcconfig

                refreshed_cfg = svcconfig.load_config(state["logging_service_id"]) or {}
                refreshed_rum = refreshed_cfg.get("rum")
                if isinstance(refreshed_rum, dict):
                    state["rum"] = refreshed_rum
                else:
                    rum_state_cfg = dict(rum_state_cfg)
                    rum_state_cfg["faro_version"] = resolved_faro_version
                    state["rum"] = rum_state_cfg
                write_service_config(state)
                ok(f"Faro Web SDK v{resolved_faro_version} uploaded (for reconciler)")
        if state.get("terraform_managed"):
            state_for_feature = dict(state)
            state_for_feature["service_id"] = state["logging_service_id"]
            FeatureState.from_config(state_for_feature)
            yield {
                "type": "status",
                "message": "⏭ Step 7/8: Skipping Fastly VCL changes (service is managed by Terraform)...",
            }
            new_ver = None
        else:
            new_ver = yield from run_with_events(ensure_logging_via_reconciler, state, token)
        state["activated_logging_version"] = new_ver
        save_state(state)
        yield {"type": "progress", "current": 7, "total": total}
        yield {"type": "status", "message": "⚙️ Step 8/8: Finalizing service configuration..."}
        step(8, total, "Finalizing configuration")
        write_service_config(state)
        svc_id_done = state.get("logging_service_id")
        if svc_id_done and svcconfig.load_config(svc_id_done) is not None:
            svcconfig.record_deployed_config(
                svc_id_done,
                state.get("activated_logging_version"),
                previous_version=state.get("previous_logging_version"),
            )
        if is_mock_mode():
            yield {"type": "progress", "current": 8, "total": total}
            yield {
                "type": "done",
                "message": "🎉 Provisioning complete!",
                "activated_version": new_ver,
                "fos_bucket_name": state.get("fos_bucket_name", ""),
                "terraform_managed": bool(state.get("terraform_managed")),
            }
            return
        try:
            from backend.core import metadata as metadata_db
            from backend.core.fos_client import get_source_for_service
            from backend.high_scale.ingest_controller import (
                HighScaleServiceRegistration,
                get_high_scale_service_registry,
            )

            svc_id = state["logging_service_id"]
            src = get_source_for_service(svc_id)
            if src:
                ch_client = None
                try:
                    from backend.core.clickhouse import get_clickhouse_client
                    from backend.high_scale.archive.clickhouse_batch import install_clickhouse_schema

                    ch_client = get_clickhouse_client()
                    if ch_client is not None:
                        install_clickhouse_schema(ch_client)
                except Exception:
                    logger.debug("[provision] high-scale ClickHouse schema sync skipped/failed", exc_info=True)
                try:
                    get_high_scale_service_registry().register(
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
                        from backend.high_scale.postgres_control import console_access

                        with console_access.provisioning_client(ch_client) as admin:
                            console_access.provision_configured_services(admin, (svc_id,))
                    except Exception:
                        logger.debug("[provision] high-scale console provisioning skipped/failed", exc_info=True)
                initial_lf = state.get("log_fields", {})
                if initial_lf:
                    details = {
                        "preset": initial_lf.get("preset"),
                        "groups_before": [],
                        "groups_after": sorted(initial_lf.get("groups", [])),
                        "fields_added": [],
                        "fields_removed": [],
                        "format_hash": lf.format_hash(initial_lf),
                    }
                    metadata_db.record_audit(src["name"], "log_format_change", details, actor="provisioning")
        except Exception:
            logger.exception("[provision] post-provision audit step failed (non-fatal)")
        yield {"type": "progress", "current": 8, "total": total}
        yield {
            "type": "done",
            "message": "🎉 Provisioning complete!",
            "activated_version": new_ver,
            "fos_bucket_name": state.get("fos_bucket_name", ""),
            "terraform_managed": bool(state.get("terraform_managed")),
        }
        try:
            os.remove(_state_file_path())
        except FileNotFoundError:
            pass
    except _PreflightError as e:
        yield {"type": "error", "message": redact_error_text(e)}
        return
    except Exception as e:
        yield {
            "type": "status",
            "message": f"Provisioning failed: {redact_error_text(e)}. Starting full cleanup rollback...",
        }
        service_id = state.get("logging_service_id")
        rollback_failed = False
        previous_version = state.get("previous_logging_version")
        if previous_version is not None or state.get("activated_logging_version") is not None:
            if previous_version is None:
                rollback_failed = True
                yield {
                    "type": "status",
                    "message": "Rollback aborted: no previous logging version was recorded; created resources were left in place.",
                }
            else:
                try:
                    fastly(
                        "PUT",
                        f"/service/{service_id}/version/{previous_version}/activate",
                        token=token,
                    )
                    yield {
                        "type": "status",
                        "message": f"Restored logging service active version {previous_version}.",
                    }
                except Exception as rollback_exc:
                    rollback_failed = True
                    yield {
                        "type": "status",
                        "message": f"Rollback aborted: could not restore logging version {previous_version}: {redact_error_text(rollback_exc)}",
                    }
        if not rollback_failed:
            try:
                if original_config is None:
                    if service_id:
                        svcconfig.delete_config(service_id)
                elif service_id:
                    svcconfig.restore_config_snapshot(service_id, original_config)
                else:
                    raise RuntimeError("service id missing while restoring config")
            except Exception as rollback_exc:
                rollback_failed = True
                yield {
                    "type": "status",
                    "message": f"Rollback aborted: could not restore service config: {redact_error_text(rollback_exc)}",
                }
        created = state.get("_created_resources") or {}
        opts = {
            "remove_logging": False,
            "remove_rum": False,
            "remove_cdn": bool(created.get("cdn_service_id")),
            "remove_bucket": bool(created.get("fos_bucket")),
            "remove_scoring": False,
            "remove_fos_tokens": False,
            "fos_key_ids": list(created.get("fos_key_ids") or []),
        }
        cleanup_failures: list[str] = []
        if not rollback_failed:
            cleanup_failures = list((yield from perform_teardown(state, token, opts)) or [])
        if cleanup_failures:
            remaining = ", ".join(cleanup_failures)
            yield {
                "type": "error",
                "message": redact_error_text(
                    f"{e}; provisioning rollback incomplete, these resources remain and must be removed: {remaining}"
                ),
            }
            raise RuntimeError(
                f"{e}; provisioning rollback incomplete, these resources remain and must be removed: {remaining}"
            ) from e
        yield {"type": "error", "message": redact_error_text(e)}
        if rollback_failed:
            raise RuntimeError(f"{e}; provisioning rollback failed, created resources retained") from e
        raise


def perform_teardown(state: dict, token: str, opts: dict | None = None):
    """Tear down Fastly resources, yielding events; return the labels of steps that failed.

    Every delete helper treats an already-deleted resource as success, so a caller can re-run
    teardown after fixing whatever made a step fail. When logging endpoint removal fails, FOS key
    and bucket deletion are skipped (and reported as failures) so a still-active endpoint is never
    left pointing at deleted storage.
    """
    if opts is None:
        opts = {
            "remove_logging": True,
            "remove_rum": True,
            "remove_cdn": True,
            "remove_bucket": True,
            "remove_scoring": True,
            "remove_fos_tokens": True,
        }
    failures: list[str] = []

    def _failed(label: str, exc: BaseException) -> dict:
        failures.append(label)
        return {"type": "status", "message": f"Warning: {label} failed: {redact_error_text(exc)}"}

    def _skipped_for_logging(label: str) -> dict:
        failures.append(f"{label} (skipped)")
        return {
            "type": "status",
            "message": (
                f"Warning: {label} skipped because logging endpoint removal failed and the endpoint may still "
                "be writing to this bucket. Re-run teardown after the logging endpoint is removed."
            ),
        }

    logging_removal_failed = False
    total_steps = 5
    yield {"type": "progress", "current": 1, "total": total_steps}
    scoring_meta = state.get("scoring") or {}
    do_scoring = opts.get("remove_scoring", True) and (
        scoring_meta.get("enabled") or state.get("scoring_enabled") or bool(scoring_meta.get("scoring_service_id"))
    )
    step(1, total_steps, "Tearing down session scoring" if do_scoring else "Skipping session scoring teardown")
    if do_scoring:
        try:
            from backend.provision.session_scoring_orchestrator import teardown_scoring_resources

            failed = yield from run_with_events(
                teardown_scoring_resources, state["logging_service_id"], scoring_meta, token
            )
            for label, store_id in failed or []:
                failures.append(f"scoring {label} store {store_id}")
                yield {
                    "type": "status",
                    "message": f"Warning: scoring {label} store {store_id} not deleted — remove it manually.",
                }
        except Exception as exc:
            yield {
                "type": "status",
                "message": (
                    f"❌ Scoring teardown ABORTED (Compute service left in place on purpose): {redact_error_text(exc)} "
                    "Re-run teardown after resolving; continuing with the remaining steps."
                ),
            }
            failures.append("session scoring")
    yield {"type": "progress", "current": 2, "total": total_steps}
    step(
        2,
        total_steps,
        "Removing logging endpoint" if opts.get("remove_logging") else "Skipping logging endpoint removal",
    )
    endpoint_name = state.get("provisioning", {}).get("endpoint_name") or state.get("endpoint_name", "")
    if bool(state.get("terraform_managed")) or state.get("storage_mode") == "terraform":
        yield {"type": "status", "message": "Skipping logging endpoint removal (Terraform-managed service)"}
    elif (opts.get("remove_logging") or opts.get("remove_rum")) and state.get("logging_service_id") and endpoint_name:
        try:
            yield from run_with_events(
                remove_logging_endpoint,
                state["logging_service_id"],
                endpoint_name,
                token,
                remove_logging=opts.get("remove_logging", True),
                remove_rum=opts.get("remove_rum", True),
            )
        except Exception as exc:
            logging_removal_failed = True
            yield _failed("logging endpoint removal", exc)
    yield {"type": "progress", "current": 3, "total": total_steps}
    step(
        3,
        total_steps,
        "Deleting FOS access keys" if opts.get("remove_fos_tokens") else "Skipping FOS access keys deletion",
    )
    if logging_removal_failed and (opts.get("fos_key_ids") or opts.get("remove_fos_tokens")):
        yield _skipped_for_logging("FOS access key deletion")
    elif opts.get("fos_key_ids"):
        for key_id in opts["fos_key_ids"]:
            try:
                yield from run_with_events(delete_fos_access_key, key_id, token)
            except Exception as exc:
                yield _failed(f"FOS access key {key_id}", exc)
    elif opts.get("remove_fos_tokens"):
        try:
            from backend.provision import fos_setup as _fos_setup_mod

            _del_tokens = (
                delete_fos_tokens_for_service
                if delete_fos_tokens_for_service is not _ORIG_DELETE_FOS_TOKENS
                else _fos_setup_mod.delete_fos_tokens_for_service
            )
            yield from run_with_events(_del_tokens, state["logging_service_id"], token)
        except Exception as exc:
            yield _failed("FOS access key deletion", exc)
    yield {"type": "progress", "current": 4, "total": total_steps}
    step(4, total_steps, "Deleting FOS bucket" if opts.get("remove_bucket") else "Skipping FOS bucket deletion")
    remove_bucket = bool(opts.get("remove_bucket"))
    remove_cloud_files = not remove_bucket and bool(opts.get("remove_cloud_files"))
    if (remove_bucket or remove_cloud_files) and state.get("fos_bucket_name") and logging_removal_failed:
        yield _skipped_for_logging("FOS bucket deletion" if remove_bucket else "cloud files deletion")
    elif (remove_bucket or remove_cloud_files) and state.get("fos_bucket_name"):
        bucket_label = "FOS bucket deletion" if remove_bucket else "cloud files deletion"
        temp_key = None
        try:
            temp_desc = f"fos-log-analysis-temp-teardown-{state.get('logging_service_id', 'unknown')}"
            temp_key = yield from run_with_events(
                ensure_fos_access_key, temp_desc, {}, token, permission="read-write-admin"
            )
            if remove_bucket:
                yield from run_with_events(
                    delete_fos_bucket,
                    state["fos_bucket_name"],
                    state["fos_region"],
                    temp_key["access_key"],
                    temp_key["secret_key"],
                    service_id=state.get("logging_service_id"),
                )
            else:
                yield from run_with_events(
                    delete_fos_prefix,
                    state["fos_bucket_name"],
                    state["fos_region"],
                    temp_key["access_key"],
                    temp_key["secret_key"],
                    state.get("fos_prefix", ""),
                    service_id=state.get("logging_service_id"),
                )
        except Exception as exc:
            yield _failed(bucket_label, exc)
        if temp_key is not None:
            try:
                yield from run_with_events(delete_fos_access_key, temp_key["id"], token)
            except Exception as exc:
                yield _failed(f"temporary FOS access key {temp_key['id']}", exc)
    yield {"type": "progress", "current": 5, "total": total_steps}
    step(5, total_steps, "Deleting CDN service" if opts.get("remove_cdn") else "Skipping CDN service deletion")
    if (
        opts.get("remove_cdn")
        and state.get("cdn_service_id")
        and state.get("cdn_service_name")
        and state.get("cdn_service_id") != state.get("logging_service_id")
    ):
        try:
            yield from run_with_events(delete_cdn_service, state["cdn_service_id"], state["cdn_service_name"], token)
        except Exception as exc:
            yield _failed("CDN service deletion", exc)
    elif opts.get("remove_cdn") and state.get("cdn_service_id") == state.get("logging_service_id"):
        logger.error(
            "[provision] refusing to delete CDN service %s because it is the logging service",
            state.get("cdn_service_id"),
        )
        yield {
            "type": "status",
            "message": (
                f"Refusing to delete CDN service {state.get('cdn_service_id')}: it matches the logging service."
            ),
        }
    return failures


def cleanup_local_data(service_id: str, bucket: str = None, remove_data: bool = False):
    """Remove local config files, metadata, and cache associated with a service."""
    from backend import config as svcconfig

    if service_id:
        if svcconfig.delete_config(service_id):
            ok(f"Removed service config for {service_id}")
    if remove_data:
        if service_id:
            try:
                from backend.core import metadata as metadata_db

                metadata_db.teardown(service_id)
                ok(f"Cleaned up metadata for {service_id}")
            except Exception:
                pass
        if bucket:
            if any(c in bucket for c in ("/", "\\", "..", "\x00")):
                logger.warning("[teardown] refusing to remove cache for bucket=%r with path-shape characters", bucket)
            else:
                for base in [os.getcwd(), os.path.join(os.path.dirname(__file__), "..", "..")]:
                    cache_root = os.path.realpath(os.path.join(base, "cache"))
                    svc_cache_dir = os.path.realpath(os.path.join(cache_root, bucket))
                    try:
                        common = os.path.commonpath([cache_root, svc_cache_dir])
                    except ValueError:
                        continue
                    if common != cache_root:
                        logger.warning(
                            "[teardown] refusing to remove cache: resolved path %s escapes %s",
                            svc_cache_dir,
                            cache_root,
                        )
                        continue
                    if os.path.exists(svc_cache_dir):
                        shutil.rmtree(svc_cache_dir)
                        ok(f"Removed local cache: {svc_cache_dir}")
    _sync_crontab()


def _build_log_fields_config(args) -> dict:
    preset_name = getattr(args, "preset", None) or "standard"
    preset = lf.PRESETS.get(preset_name)
    if preset is None:
        raise ValueError(f"Unknown log-fields preset: {preset_name!r}")
    groups = list(preset["groups"])
    for g in getattr(args, "enable_group", None) or []:
        if g not in groups:
            groups.append(g)
    for g in getattr(args, "disable_group", None) or []:
        if g in groups:
            groups.remove(g)
    field_overrides = dict(preset.get("field_overrides") or {})
    field_overrides.update({fid: True for fid in (getattr(args, "enable_field", None) or [])})
    field_overrides.update({fid: False for fid in (getattr(args, "disable_field", None) or [])})
    return {"schema_version": 2, "preset": preset_name, "groups": sorted(groups), "field_overrides": field_overrides}
