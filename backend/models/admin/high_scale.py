"""High-Scale topology, ClickHouse status/replay, admin status/ingest ledger, and NGWAF/rDNS status models."""

from __future__ import annotations

from datetime import datetime
from typing import Annotated, Any, Literal, Self

from pydantic import BaseModel, ConfigDict, Field, field_validator, model_validator

from backend.models.admin.health_and_sync import MAX_PAGE_SIZE
from backend.models.common.base import (
    BaseResponse,
    ErrorDetail,
    JsonDict,
    WireSafeModel,
    resolve_legacy_range_shorthand,
)

# ── High-Scale Models (folded from high_scale.py) ─────────────────────────────


class HighScaleRequestFactRequest(BaseModel):
    start_time: str | None = None
    end_time: str | None = None
    limit: int = Field(default=MAX_PAGE_SIZE, ge=1, le=MAX_PAGE_SIZE)
    cursor: str | None = None
    status: str | int | None = None
    domain: str | None = None
    pop: str | None = None
    country: str | None = None
    batch_id: str | None = None
    emulate_standard: bool = False

    @model_validator(mode="before")
    @classmethod
    def _resolve_legacy_range_shorthand(cls, data: Any) -> Any:
        if not isinstance(data, dict):
            return data
        return resolve_legacy_range_shorthand(data)


class ServingWatermarkResponse(BaseModel):
    service_id: str
    domain: str
    owner_epoch: int
    coverage_start: datetime | None
    coverage_end: datetime | None
    last_accepted_cursor: str | None
    last_archived_event_id: str | None
    last_visible_event_id: str | None
    exact: bool


class QueryResponseMetadataResponse(BaseModel):
    status: Literal["complete", "partial", "queued", "running", "failed"]
    exact: bool
    coverage: float
    freshness_lag_seconds: float
    watermark: ServingWatermarkResponse
    approximation_error: float | None
    error: str | None
    mode: Literal["clickhouse"] = "clickhouse"


class HighScaleRequestFactResponse(BaseResponse):
    rows: list[dict[str, Any]]
    metadata: QueryResponseMetadataResponse
    next_cursor: str | None


# ── Admin Status Models (folded from admin_status.py) ─────────────────────────

Reference = Annotated[str, Field(min_length=1, max_length=128, pattern=r"^[A-Za-z0-9_-]+$")]


class ClickHouseActiveGeneration(BaseModel):
    generation: str
    dataset_id: str
    coverage_start: str
    coverage_end: str
    expires_at: str
    expired: bool
    target_matches: bool
    coverage_age_seconds: float


class InsightsRollupMigrationStatus(BaseModel):
    service_id: str
    migration_id: str
    status: Literal["pending", "running", "monitoring", "failed"]
    cursor_hour: datetime
    audit_hour: datetime
    next_run_at: datetime
    initial_completed_at: datetime | None = None
    audit_completed_at: datetime | None = None
    rollback_until: datetime | None = None
    next_full_audit_at: datetime | None = None
    membership_version: str | None = None
    frontier_generation: int | None = None
    settled_through: datetime | None = None
    settled_watermark_generation: int | None = None
    source_frontier_through: datetime | None = None
    source_frontier_generation: int | None = None
    v1_mv_retired_at: datetime | None = None
    v1_table_retired_at: datetime | None = None
    retirement_status: Literal["pending", "running", "monitoring", "failed"] | None = None
    retirement_last_error: str | None = None
    lease_owner: str | None = None
    lease_until: datetime | None = None
    lease_generation: int
    hours_scanned: int
    hours_changed: int
    last_error: str | None = None
    run_hours_scanned: int
    run_hours_changed: int


class ClickHouseStatusResponse(BaseResponse):
    service_id: str
    enabled: bool
    health: Literal["ok", "disabled", "unavailable"]
    schema_version: int | None = None
    publication_counts: dict[str, int] | None = None
    oldest_pending_age_seconds: float | None = None
    last_published_at: str | None = None
    active_generation: ClickHouseActiveGeneration | None = None
    expired_dataset_count: int | None = None
    insights_rollup_migration: InsightsRollupMigrationStatus | None = None


class ClickHouseReplayRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    service_id: str = Field(min_length=1, max_length=128)
    dataset_id: Reference | None = None
    generation: Reference | None = None
    dry_run: bool = True
    limit: int = Field(default=100, ge=1, le=1000, strict=True)

    @model_validator(mode="after")
    def exactly_one_reference(self) -> Self:
        if (self.dataset_id is None) == (self.generation is None):
            raise ValueError("provide exactly one of dataset_id or generation")
        return self


class ClickHouseReplayResponse(BaseResponse):
    service_id: str
    dry_run: bool
    operation: Literal["rebuild", "resume"]
    dataset_id: str
    generation: str | None
    limit: int
    artifact_count: int
    planned_artifacts: int
    attempted: int = 0
    published: int = 0
    activated: bool = False


class ClickHouseReplayErrorResponse(BaseResponse):
    detail: ErrorDetail


class InProcessScheduleEntry(WireSafeModel):
    name: str
    trigger: str
    next_run_at: float | None = None


class InProcessActiveRun(WireSafeModel):
    run_id: int
    service_id: str | None = None
    task: str | None = None
    started_at: float | None = None


class IngestStatusResponse(WireSafeModel):
    """``ledger`` is ``{ingest_ledger.status: count}`` summed across services,
    so it keeps open string keys."""

    ledger: dict[str, int] | None = None
    inprocess_schedules: list[InProcessScheduleEntry] | None = None
    inprocess_active_runs: list[InProcessActiveRun] | None = None


class IngestLedgerEntry(WireSafeModel):
    """Single row from ``ingest_ledger`` exposed on ``/api/admin/ingest/ledger``."""

    service_id: str
    object_key: str
    source_type: Literal["request", "rum"]
    status: str
    attempts: int = 0
    error_kind: str | None = None
    last_error: str | None = None
    claimed_by: str | None = None
    claimed_at: float | None = None
    discovered_at: float | None = None
    committed_at: float | None = None
    next_attempt_at: float | None = None
    originating_task: str | None = None
    originating_run_id: int | None = None
    size_bytes: int | None = None


class IngestLedgerListResponse(WireSafeModel):
    items: list[IngestLedgerEntry]
    total: int


class IngestLedgerItemTarget(WireSafeModel):
    service_id: str
    object_key: str


class IngestLedgerActionRequest(WireSafeModel):
    """Target either specific ``items`` or all rows matching ``status`` (optionally
    scoped to ``service_id``)."""

    items: list[IngestLedgerItemTarget] | None = None
    status: Literal["dead_letter", "quarantined", "problem"] | None = None
    service_id: str | None = None


class IngestLedgerActionResponse(WireSafeModel):
    ok: bool = True
    affected: int = 0


class NgwafStatusResponse(WireSafeModel):
    """``total_cached_bots`` / ``workspaces`` / ``top_bots`` come from the cache stats;
    ``service_workspace_id`` / ``service_configured`` only when ``service_id`` was passed."""

    ok: bool
    total_cached_bots: int | None = None
    workspaces: dict[str, str | None] | None = None
    top_bots: dict[str, int] | None = None
    service_workspace_id: str | None = None
    service_configured: bool | None = None


class RdnsStatsResponse(WireSafeModel):
    ok: bool
    stats: JsonDict | None = None


class HighScaleRestoreFromFosRequest(BaseModel):
    model_config = ConfigDict(extra="forbid")

    service_id: str = Field(min_length=1, max_length=64, pattern=r"^[A-Za-z0-9_-]+$")
    bucket: str = Field(min_length=1, max_length=255)
    region: str = Field(min_length=1, max_length=64, pattern=r"^[a-z0-9-]+$")
    prefix: str = Field(default="", max_length=512)
    archive_prefix: str = Field(default="high-scale/archive", max_length=512)
    fastly_api_key: str = Field(min_length=1)
    restore_serving_state: bool = True

    @field_validator("region", mode="before")
    @classmethod
    def _strip_region(cls, value: Any) -> Any:
        if isinstance(value, str):
            return value.strip()
        return value

    @model_validator(mode="after")
    def _validate_credentials(self) -> Self:
        self.bucket = self.bucket.strip()
        self.region = self.region.strip()
        self.prefix = self.prefix.strip()
        self.archive_prefix = self.archive_prefix.strip()
        if not self.bucket:
            raise ValueError("bucket must not be blank")
        if not self.region:
            raise ValueError("region must not be blank")

        api_key = (self.fastly_api_key or "").strip()
        if not api_key:
            raise ValueError("fastly_api_key must not be blank")

        self.fastly_api_key = api_key
        return self


class HighScaleRestoreFromFosResponse(BaseModel):
    status: Literal["ok"] = "ok"
    service_id: str
    dr_state_restored: bool
    views_restored: int
    alerts_restored: int
    scoring_labels_restored: int
    audit_logs_restored: int
    manifests_registered: int
    domains_rebuilt: dict[str, dict[str, Any]]
