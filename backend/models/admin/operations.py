"""Admin maintenance, metadata retention, debug settings, and usage/billing models."""

from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, Field

from backend.core.service_defaults import DEFAULT_SNAPSHOT_INTERVAL_MINUTES
from backend.core.storage_billing import StorageBillingInterval
from backend.models.common.base import BaseResponse, PassthroughModel


class RefreshPopLocationsRequest(BaseModel):
    """Body for ``POST /api/admin/pop-locations/refresh`` — the Fastly API
    key used to pull the live POP catalog."""

    token: str = Field(..., description="Fastly API key")


class ResetLogsRequest(BaseModel):
    """Body for ``POST /api/admin/reset-logs`` — a destructive wipe of one
    service's log data. ``confirm`` must equal the resolved service id
    (belt-and-suspenders alongside the ``x-service-id``/``?service_id``
    resolution) so a stale/mistargeted request fails loud instead of
    silently wiping the wrong service."""

    confirm: str = Field(..., description="Must equal the target service_id.")
    delete_raw_logs: bool = Field(
        False,
        description="Also delete not-yet-ingested raw .gz logs in cloud storage. "
        "Default off — see the re-ingestion-storm warning in the design doc.",
    )
    preserve_usage_history: bool = Field(True, description="Keep Class A/B usage-log (billing) history.")


class _BillingRatesMixin(BaseModel):
    class_a_rate_per_1k: float | None = None
    class_b_rate_per_10k: float | None = None
    cdn_egress_rate_per_gb: float | None = None
    cdn_request_rate_per_10k: float | None = None
    storage_rate_per_gb_month: float | None = None
    compute_request_rate_per_million: float | None = None
    compute_vcpu_rate_per_million_ms: float | None = None
    compute_vcpu_free_ms_per_request: float | None = None
    compute_vcpu_excess_rate_per_second: float | None = None
    compute_vcpu_rounding_ms: float | None = None
    kv_class_a_rate_per_million: float | None = None
    kv_class_b_rate_per_million: float | None = None
    kv_storage_rate_per_gb_month: float | None = None
    min_billed_days: int | float | None = None
    billing_zone: str | None = None


class UsageLoggingUpdateBody(_BillingRatesMixin):
    """Body for ``PATCH /api/admin/usage-logging``.

    All fields are optional — only keys explicitly present in the request
    are applied (preserves the existing partial-update semantics). Numeric
    fields are validated for positivity at the handler so the existing
    error envelope stays intact; the model just pins types for OpenAPI."""

    enabled: bool | None = None
    retention_days: float | None = None


# Same contract as the scoring read models (backend/models/analytics/sessions.py):
# ``extra="allow"`` so undeclared/future producer keys pass through verbatim,
# all-Optional fields so validation can never 500, and
# ``response_model_exclude_unset=True`` at the decorator so branch-dependent
# key sets stay byte-identical on the wire.
# Field lists derive from the producers, not from any frontend consumer.


class UsageLoggingConfigResponse(_BillingRatesMixin, PassthroughModel):
    """Merged global usage-logging config (``_USAGE_LOGGING_DEFAULTS`` +
    stored overrides). GET and PATCH both return this shape. The two
    day-count fields are ``int | float`` because the defaults are ints but
    a PATCH body stores floats — smart-union keeps whichever arrives."""

    enabled: bool | None = None
    retention_days: int | float | None = None
    class_a_rate_per_1k: int | float | None = None
    class_b_rate_per_10k: int | float | None = None
    cdn_egress_rate_per_gb: int | float | None = None
    cdn_request_rate_per_10k: int | float | None = None
    storage_rate_per_gb_month: int | float | None = None


class SyncStartResponse(PassthroughModel):
    """Outcome and run ID from ``POST /admin/sync/{service_id}``."""

    ok: bool = True
    message: str | None = None
    run_id: int | str | None = None


class MetadataRetentionValues(PassthroughModel):
    """Resolved retention days (defaults merged with per-service cfg)."""

    usage_log_days: int | None = None
    ingested_files_days: int | None = None
    cron_runs_days: int | None = None


class MetadataRetentionResponse(PassthroughModel):
    retention: MetadataRetentionValues | None = None


class MetadataTableStat(PassthroughModel):
    """Per-table row count + estimated bytes."""

    rows: int | None = None
    bytes: int | None = None


class MetadataStorageResponse(PassthroughModel):
    """``GET /admin/metadata-storage`` — feeds the Metadata Storage card."""

    tables: dict[str, MetadataTableStat] | None = None
    db_bytes: int | None = None
    db_path: str | None = None
    retention: MetadataRetentionValues | None = None


class MetadataRetentionUpdate(PassthroughModel):
    usage_log_days: int | str | None = None
    ingested_files_days: int | str | None = None
    cron_runs_days: int | str | None = None


class QuarantineDeleteResponse(PassthroughModel):
    purged: int


class DebugSettingsResponse(PassthroughModel):
    query_debug_visibility: str
    api_call_debug_visibility: str


class DebugSettingsUpdateBody(BaseModel):
    query_debug_visibility: str | None = None
    api_call_debug_visibility: str | None = None


class _PrefillRatesBase(_BillingRatesMixin, BaseResponse):
    """Shared base for /api/usage/prefill and /api/usage/prefill/rates.

    Holds the fields the cost-page stat cards need on first paint
    (rates, local config, byte estimates). The full PrefillResponse
    adds the Fastly-stats + ClickHouse-derived fields on top.
    """

    avg_log_file_size_kb: float | None = None
    estimated_bytes_per_line: int | None = None
    data_days: int = 0
    log_period_seconds: int | None = None
    rum_log_period: int | None = None
    sample_rate: int = 100
    edge_only: bool = False
    delete_after: bool = True
    log_retention_days: int = 30
    rum_retention_days: int = 30
    snapshot_interval_minutes: int = DEFAULT_SNAPSHOT_INTERVAL_MINUTES
    avg_nodes_per_flush: int | None = None
    min_billed_days: int | None = None
    billing_zone: str | None = "MBZ200"
    fos_region: str | None = None


class CloudMeasuredEstimate(PassthroughModel):
    """Optional Cloud steady-state measured inputs/units attached to prefill."""

    inputs: dict[str, Any] | None = None
    units: dict[str, Any] | None = None
    measuredInputs: dict[str, Any] | None = None
    measuredUnits: dict[str, Any] | None = None
    window: dict[str, Any] | None = None
    compaction: dict[str, Any] | None = None
    serviceCompaction: dict[str, Any] | None = None
    rumEnabled: bool | None = None
    relay: int | None = None
    rates: dict[str, Any] | None = None
    usageLogging: bool | None = None
    fosRegion: str | None = None


class PrefillResponse(_PrefillRatesBase):
    requests_per_day: int | None = None
    edge_requests_per_day: int | None = None
    edge_ratio: float | None = None
    rum_beacons_per_day: int | None = None
    measured_bytes_per_line: float | None = None
    measured_compressed_bytes_per_line: float | None = None
    cloud_measured: CloudMeasuredEstimate | None = None


class PrefillRatesResponse(_PrefillRatesBase):
    """Fast-path subset of PrefillResponse for /api/usage/prefill/rates.
    Omits ``requests_per_day`` / ``edge_requests_per_day`` (Fastly stats)
    and ``edge_ratio`` (ClickHouse) since those gate on the lazy /prefill call.
    """


class IncurredCostPart(BaseModel):
    label: str
    usd: float


class IncurredCostLine(BaseModel):
    id: str
    label: str
    usd: float | None = None
    detail: str
    source: Literal["fastly", "logged", "none"]
    parts: list[IncurredCostPart] | None = None


class IncurredCostSummary(BaseModel):
    total: float
    lines: list[IncurredCostLine]
    telemetryUsd: float | None = None


class UsageAvailability(BaseModel):
    status: Literal["ok", "partial", "unavailable"]
    complete: bool
    reason: str | None = None
    provenance: list[str] = Field(default_factory=list)


class CurrentStorageResponse(BaseResponse):
    live_bytes: int
    live_files: int
    deleted_bytes: int
    deleted_bytes_complete: bool = False
    deleted_bytes_provenance: str = "unknown"
    quarantine_bytes: int = 0
    total_billed_bytes: int
    total_billed_gb_hours: float = 0.0
    storage_billing_complete: bool = False
    storage_billing_provenance: list[str] = Field(default_factory=list)
    incomplete_rows: int | None = None
    incomplete_bytes: int | None = None
    live_billed_gb_hours: float = 0.0
    deleted_billed_gb_hours: float = 0.0
    minimum_billed_gb_hours: float = 0.0
    storage_intervals: list[StorageBillingInterval] = Field(default_factory=list)
    observed_at: str | None = None
    archive_bytes: int = 0
    archive_objects: int = 0
    archive_expired_bytes: int = 0
    compaction_deleted_bytes: int = 0
    total_files: int
    total_bytes: int
    start: str
    end: str
    rum_bytes: int = 0
    regular_log_bytes: int = 0
    # Data kept after processing (High-Scale archive, Cloud Parquet), split by domain.
    processed_request_bytes: int = 0
    processed_rum_bytes: int = 0
    processed_objects: int = 0  # objects holding the request data
    # True when raw logs are deleted after ingest, so rum_bytes / regular_log_bytes are deleted-but-billed.
    raw_logs_deleted: bool = True
    # High-Scale only: raw files still stored. When set, rum_bytes / regular_log_bytes are only the deleted ones.
    raw_stored_request_bytes: int | None = None
    raw_stored_rum_bytes: int | None = None
    compute_requests: int | None = None
    compute_vcpu_ms: float | None = None
    compute_billed_vcpu_ms: float | None = None
    kv_ops: int | None = None
    incurred: IncurredCostSummary | None = None
    availability: UsageAvailability | None = None


class UsageComputePoint(BaseModel):
    time: str
    app_requests: int = 0
    worker_requests: int = 0
    app_vcpu_ms: float = 0
    worker_vcpu_ms: float = 0
    billed_ms: float = 0


class UsageComputeResponse(BaseResponse):
    # "logged": High-Scale counted the scorer's requests from its own logs (Platform Metrics unread).
    source: Literal["fastly", "logged", "unavailable", "not_applicable"]
    reason: str | None = None
    # "scorer": High-Scale's session-scoring Compute service; Cloud's app + worker report no scope.
    scope: Literal["scorer"] | None = None
    # Logging sample rate (percent) the logged count was scaled by.
    sample_rate: int | None = None
    requests: int = 0
    vcpu_ms: float = 0
    billed_ms: float = 0
    bandwidth_bytes: int | None = None
    kv_class_a: int = 0
    kv_class_b: int = 0
    app_requests: int = 0
    worker_requests: int = 0
    app_vcpu_ms: float = 0
    worker_vcpu_ms: float = 0
    covered_from: str | None = None
    covered_to: str | None = None
    data: list[UsageComputePoint] = Field(default_factory=list)
    availability: UsageAvailability | None = None


class UsageOperationsPoint(BaseModel):
    date: str
    class_a: int
    class_b: int
    kv_class_a: int | None = None
    kv_class_b: int | None = None


class UsageOperationsResponse(BaseResponse):
    data: list[UsageOperationsPoint]
    total_class_a: int
    total_class_b: int
    granularity: str
    note: str
    fos_fields_found: list[str]
    source: Literal["local", "fastly"] = "local"
    complete: bool = True
    reason: str | None = None
    provenance: list[str] = Field(default_factory=list)
    availability: UsageAvailability | None = None


class UsageBandwidthPoint(BaseModel):
    time: str
    bandwidth_bytes: int
    requests: int


class UsageBandwidthResponse(BaseResponse):
    data: list[UsageBandwidthPoint]
    total_bytes: int
    total_requests: int = 0
    total_log_bytes: int
    granularity: str
    complete: bool = False
    reason: str | None = None
    covered_from: int | None = None
    covered_to: int | None = None
    availability: UsageAvailability | None = None


class UsageLogActivityPoint(BaseModel):
    time: str
    row_count: int
    bytes: int
    api_requests: int | None = None
    # Fastly's authoritative count of log records emitted to FOS for this
    # bucket — same field as /api/admin/log-accounting. Overlaying this on
    # the Processed chart lets the user directly compare emissions vs ingest.
    fastly_log_records: int | None = None


class UsageLogActivityResponse(BaseResponse):
    data: list[UsageLogActivityPoint]
    total_rows: int
    total_bytes: int
    total_api_requests: int | None = None
    total_fastly_log_records: int | None = None
    granularity: str
    reason: str | None = None
    availability: UsageAvailability | None = None


class RumBreakdownPoint(BaseModel):
    date: str
    beacon_count: int
    estimated_class_a_ops: int
    estimated_cost_usd: float


class UsageRumBreakdownResponse(BaseResponse):
    data: list[RumBreakdownPoint]
    total_beacons: int
    total_estimated_class_a: int
    total_estimated_cost_usd: float
    class_a_rate_per_1k: float | None = None
    average_beacons_per_day: float
    note: str
    availability: UsageAvailability | None = None
