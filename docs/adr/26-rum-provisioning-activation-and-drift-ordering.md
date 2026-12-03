# ADR-26 (ADR-026) — RUM Provisioning Post-Activation Ordering and VCL Drift Fingerprint Refresh

**Status:** Accepted
**Date:** 2026-12-02

## Context

Real User Monitoring (RUM) provisioning in `backend/provision/rum_orchestrator.py` coordinates two external systems whose state transitions are not jointly transactional: Fastly service VCL versions (compiled, optionally activated via `reconcile_vcl_state`) and Fastly Object Storage (FOS) assets (`rum/rum-tracker.js` and versioned Faro Web SDK bundles under `rum/`), alongside local service configuration (`cfg["rum"]` and `cfg["rum_vcl_sha"]`).

Two subtle ordering bugs arise if FOS uploads, config rollbacks, or VCL fingerprint writes happen on the wrong side of Fastly VCL activation:

1. **Premature Tracker Publication or Post-Activation Config Desync (`enable_rum`):** Browser requests to `GET /js/rum.js` are routed by the generated RUM asset-fetch VCL snippet to `/rum/rum-tracker.js` on FOS, and the tracker script immediately fetches `/js/faro-sdk.js` through the same Fastly service. Uploading `rum/rum-tracker.js` before VCL activation points browsers at routes that are not live yet (and may never go live when `activate=False`). Conversely, if VCL activation succeeds and the subsequent `upload_rum_tracker_js()` call fails transiently, rolling back local service config would falsely mark RUM disabled in local config while live Fastly VCL is actively serving RUM routes.
2. **False Permanent VCL Drift After Faro SDK Upgrades (`upgrade_faro_version`):** `rum_vcl_fingerprint(service_id, cfg)` incorporates `cfg["rum"]["faro_version"]` into its hash because the generated VCL snippet pins the active Faro bundle path. When `upgrade_faro_version()` updates `faro_version` and activates the reconciled VCL without refreshing `cfg["rum_vcl_sha"]`, `/api/rum/status` compares the old stored `rum_vcl_sha` against `rum_vcl_fingerprint()` of the new config and reports `vcl_drift = True` indefinitely — even though the live Fastly VCL matches the upgraded version. Conversely, when `activate=False` (draft-only validation), refreshing `rum_vcl_sha` or deleting prior Faro bundles from FOS would corrupt drift detection and break the still-live previous VCL version.

## Decision

### 1. Post-Activation, Non-Rollback `rum/rum-tracker.js` Upload in `enable_rum`
- `enable_rum()` invokes `upload_rum_tracker_js()` **only after** `reconcile_vcl_state()` has activated the target Fastly version (`result.activated_version is not None`, or `activate=True` in Terraform-managed mode). When `activate=False`, tracker upload is skipped because the draft VCL route is not live.
- Once Fastly VCL activation succeeds, local config is committed to reality (`svcconfig.record_deployed_config`). Any exception from `upload_rum_tracker_js()` is logged as a non-blocking warning and surfaced via `status_cb` — `enable_rum()` **never** rolls back local config after live Fastly activation. Both `reconcile_vcl_state()`'s post-activation asset hook and subsequent idempotent VCL reconciles retry the tracker upload safely.

### 2. Activation-Gated `rum_vcl_sha` Refresh and Old-Bundle Cleanup in `upgrade_faro_version`
- `upgrade_faro_version()` refreshes `target["rum_vcl_sha"] = rum_vcl_fingerprint(logging_service_id, target)` via `svcconfig.mutate_config()` (and calls `record_deployed_config`) **only when** the upgraded VCL version is activated (`result.activated_version is not None`, or `activate=True` in Terraform-managed mode).
- If `reconcile_vcl_state()` raises before activation, `upgrade_faro_version()` restores the entire prior `rum` config block (`_restore_faro_pin`, covering both `faro_version` and `faro_content_hash`) so config never claims an undeployed SDK version.
- When `activate=False`, `rum_vcl_sha` retains the currently active version's fingerprint and `cleanup_old_faro_versions()` is skipped so FOS continues serving the bundle referenced by live VCL.

## Implementation & Code Pointers

- [`backend/provision/rum_orchestrator.py`](../../backend/provision/rum_orchestrator.py) — `enable_rum` post-activation `upload_rum_tracker_js` ordering and warning-only error handling; `upgrade_faro_version` post-activation `rum_vcl_fingerprint` refresh, `_restore_faro_pin` rollback on reconcile failure, and activation-gated `cleanup_old_faro_versions`; `rum_vcl_fingerprint` hash inputs.
- [`backend/routers/rum/provisioning.py`](../../backend/routers/rum/provisioning.py) — `_rum_status_sync` comparing stored `rum_vcl_sha` against `rum_vcl_fingerprint(service_id)` to compute `vcl_drift`.

## Consequences

- `/api/rum/status` accurately reports `vcl_drift = False` immediately after activated Faro SDK upgrades while still flagging genuine unactivated (`activate=False`) drafts as drifted relative to updated config.
- Transient FOS upload hiccups after live VCL activation degrade gracefully with an operator warning instead of leaving local config out of sync with active Fastly edge routing.
