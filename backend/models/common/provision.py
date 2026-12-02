"""Provisioning, RUM setup, NGWAF workspace, Terraform preview, and control-room models."""

from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, Field, RootModel

from backend.core.service_defaults import (
    DEFAULT_SNAPSHOT_INTERVAL_MINUTES,
    SnapshotIntervalMinutes,
)
from backend.models.common.base import PassthroughModel, WireSafeModel

# ── Control Room Models (folded from control_room.py) ─────────────────────────


class CorrelateRequest(BaseModel):
    dimension: str
    window_minutes: int = Field(default=5, ge=1, le=60)
    limit: int = Field(default=10, ge=1, le=100)


class RealtimeSeedResponse(WireSafeModel):
    ticks: list[dict[str, Any]]


class CorrelatorTopRow(WireSafeModel):
    value: str | int | float | None
    count: int


class CorrelatorFreshness(WireSafeModel):
    latest_log_at: str | None = None
    lag_seconds: int


class CorrelateResponse(WireSafeModel):
    dimension: str
    top: list[CorrelatorTopRow]
    freshness: CorrelatorFreshness


# ── Provisioning Models (folded from provision.py) ────────────────────────────


class ProvisionExecuteRequest(BaseModel):
    """Body for ``POST /api/provision/execute``."""

    token: str
    service_id: str
    service_name: str | None = None
    endpoint_name: str = "Fastly Object Storage Logs"
    fos_region: str = "us-east-1"
    fos_bucket_name: str = ""
    fos_prefix: str = ""
    sample_rate: str = "100"
    edge_only: bool = True
    custom_condition: str | None = None
    log_period: str = "1 minute"
    cdn_service_name: str | None = None
    cdn_url: str | None = None
    cdn_shield: str = "none"
    enable_cron_sync: bool = True
    delete_after: bool = True
    log_retention_days: int = 30
    rum_retention_days: int = 30
    snapshot_interval_minutes: SnapshotIntervalMinutes = DEFAULT_SNAPSHOT_INTERVAL_MINUTES
    log_fields: str | None = None
    cmcd_enabled: bool = False
    cmcd_mode: str | None = None
    cmcd_version: int | None = None
    logging_enabled: bool = True
    rum_enabled: bool = False
    rum_log_period: str | None = None
    faro_version: str | None = None
    rum_custom_condition: str | None = None
    bucket_generated: bool = True
    cdn_domain_generated: bool = False
    ngwaf_workspace_id: str | None = None
    terraform_managed: bool = False


class ProvisionValidateRequest(BaseModel):
    """Body for ``POST /api/provision/validate``."""

    token: str = ""
    service_id: str = ""


class ProvisionReconcileRequest(BaseModel):
    """Body for ``POST /api/provision/reconcile``."""

    service_id: str = ""
    token: str = ""


class ProvisionTeardownRequest(BaseModel):
    """Body for ``POST /api/provision/teardown``."""

    token: str = ""
    service_id: str | None = None
    remove_logging: bool = True
    remove_rum: bool = True
    remove_cdn: bool = True
    remove_bucket: bool = True
    remove_cloud_files: bool = True
    remove_scoring: bool = True
    remove_cache: bool = True
    remove_cron: bool = False
    remove_fos_tokens: bool = True


class RumDisableRequest(BaseModel):
    """Body for ``POST /api/services/{service_id}/rum/disable``."""

    token: str = ""
    remove_cloud_files: bool = True
    remove_bucket: bool = False
    activate: bool = True


class RumEnableRequest(BaseModel):
    """Body for ``POST /api/services/{service_id}/rum/enable``."""

    token: str = ""
    activate: bool = True


class RumUpgradeRequest(BaseModel):
    """Body for ``POST /api/services/{service_id}/rum/upgrade``."""

    version: str
    token: str = ""
    activate: bool = True


class RumSettingsUpdateRequest(BaseModel):
    """Body for ``POST /api/services/{service_id}/rum/settings``."""

    capture_vitals: bool = True
    capture_performance: bool = True
    capture_errors: bool = True
    capture_events: bool = True
    capture_resources: bool = True
    sample_rate: float = Field(default=1.0, ge=0.01, le=1.0)
    error_sample_rate: float = Field(default=1.0, ge=0.01, le=1.0)
    resource_sample_rate: float = Field(default=0.1, ge=0.01, le=1.0)
    custom_condition: str = ""
    faro_version: str | None = None
    log_period: int | None = Field(default=None, ge=1, le=3600)
    retention_days: int | None = Field(default=None, ge=0, le=3650)
    token: str = ""


class ProvisionConfigRequest(PassthroughModel):
    """Body shape shared by ``/provision/terraform/preview`` and ``/provision/terraform/export``."""

    token: str | None = None
    service_id: str | None = None
    logging_service_id: str | None = None
    service_name: str | None = None
    endpoint_name: str | None = None
    fos_region: str | None = None
    fos_bucket_name: str | None = None
    fos_prefix: str | None = None
    sample_rate: str | int | None = None
    edge_only: bool | None = None
    custom_condition: str | None = None
    log_period: str | int | None = None
    rum_log_period: str | int | None = None
    cdn_service_name: str | None = None
    cdn_prefix: str | None = None
    cdn_url: str | None = None
    cdn_shield: str | None = None
    cdn_secret: str | None = None
    enable_cron_sync: bool | None = None
    delete_after: bool | None = None
    log_retention_days: int | None = None
    snapshot_interval_minutes: SnapshotIntervalMinutes | None = None
    log_fields: str | dict[str, Any] | None = None
    logging_enabled: bool | None = None
    rum_enabled: bool | None = None
    rum_custom_condition: str | None = None
    faro_version: str | None = None
    cmcd_enabled: bool | None = None
    cmcd_mode: str | None = None
    cmcd_version: int | None = None
    service_only: bool = True


class ProvisionTokenInfo(PassthroughModel):
    id: str | None = None
    name: str | None = None
    user_id: str | None = None
    type: Literal["user", "automation"] | None = None


class ProvisionDefaults(PassthroughModel):
    endpoint_name: str | None = None
    fos_region: str | None = None
    fos_bucket_name: str | None = None
    fos_prefix: str | None = None
    sample_rate: int | None = None
    edge_only: bool | None = None
    log_period: str | None = None
    cdn_service_name: str | None = None
    cdn_prefix: str | None = None


class ProvisionValidateResponse(PassthroughModel):
    service_name: str | None = None
    token_info: ProvisionTokenInfo | None = None
    defaults: ProvisionDefaults | None = None


class ProvisionCheckDomainResponse(PassthroughModel):
    available: bool | None = None
    reason: str | None = None
    note: str | None = None


class NgwafWorkspace(PassthroughModel):
    id: str | None = None
    name: str | None = None


class NgwafWorkspacesResponse(PassthroughModel):
    workspaces: list[NgwafWorkspace] | None = None
    note: str | None = None
    error: str | None = None
    message: str | None = None
    error_hint: str | None = None
    debug_raw: str | None = Field(default=None, alias="_debug_raw")


class NgwafWorkspaceCreateRequest(PassthroughModel):
    ngwaf_workspace_id: str | None = None


class NgwafWorkspaceSetResponse(PassthroughModel):
    ok: bool | None = None
    ngwaf_workspace_id: str | None = None


class TerraformPreviewResponse(RootModel[dict[str, str]]):
    pass


class RumVersionsResponse(PassthroughModel):
    available: list[str] = []
    current: str | None = None
    latest: str | None = None
    update_available: bool = False
