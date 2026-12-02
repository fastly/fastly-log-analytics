from __future__ import annotations

from typing import Any

from pydantic import Field

from backend.models.analytics._common import _OkWireSafeBase
from backend.models.common import WireSafeModel


class RumStatusResponse(WireSafeModel):
    enabled: bool | None = None
    enabled_at: str | None = None
    deployed_vcl_sha: str | None = None
    current_vcl_sha: str | None = None
    vcl_drift: bool | None = None
    capture_vitals: bool | None = None
    capture_performance: bool | None = None
    capture_errors: bool | None = None
    capture_events: bool | None = None
    capture_resources: bool | None = None
    sample_rate: float | None = None
    error_sample_rate: float | None = None
    resource_sample_rate: float | None = None
    custom_condition: str | None = None
    log_period: int | None = None
    retention_days: int | None = None
    supports_storage_purge: bool = True


class RumSettingsUpdateResponse(_OkWireSafeBase):
    message: str | None = None
    skipped: bool | None = None


class RumBeaconHealthResponse(WireSafeModel):
    enabled: bool | None = None
    beacon_fire_rate: int | None = None
    recent_beacons: int | None = None
    last_beacon_time: str | None = None
    setup_complete: bool | None = None
    message: str | None = None


RumNumber = int | float


class RumCwvDistribution(WireSafeModel):
    good: RumNumber
    needs_improvement: RumNumber
    poor: RumNumber


class RumCwvVital(WireSafeModel):
    p75: RumNumber | None
    distribution: RumCwvDistribution | None


class RumFidVital(WireSafeModel):
    p75: RumNumber | None
    fcp: RumNumber | None
    ttfb: RumNumber | None


class RumVitals(WireSafeModel):
    lcp: RumCwvVital
    cls: RumCwvVital
    inp: RumCwvVital
    fid: RumFidVital
    fcp: RumCwvVital | None = None
    ttfb: RumCwvVital | None = None


class RumWorstPage(WireSafeModel):
    path: str
    views: int
    avg_load_time: RumNumber | None
    lcp_p75: RumNumber | None
    cls_p75: RumNumber | None
    error_rate: RumNumber


class RumJsError(WireSafeModel):
    message: str | None
    file: str
    line: int
    col: int
    count: int


class RumTrends(WireSafeModel):
    timestamps: list[str]
    lcp: list[RumNumber | None]
    cls: list[RumNumber | None]
    error_rate: list[RumNumber | None]
    pageviews: list[int] | None = None
    interactions: list[int] | None = None
    errors: list[int] | None = None
    fcp: list[RumNumber | None] | None = None
    ttfb: list[RumNumber | None] | None = None


class RumEnvironments(WireSafeModel):
    browsers: dict[str, int]
    os: dict[str, int]
    devices: dict[str, int]


class RumSlowestUrlItem(WireSafeModel):
    url: str
    requests: int
    avg: RumNumber
    p50: RumNumber
    p95: RumNumber
    p99: RumNumber
    matched_requests: int = 0
    edge_avg: RumNumber | None = None
    edge_p50: RumNumber | None = None
    edge_p95: RumNumber | None = None
    edge_p99: RumNumber | None = None


class RumSlowestNetworkItem(WireSafeModel):
    asn: str
    label: str
    requests: int
    avg: RumNumber
    p50: RumNumber
    p95: RumNumber
    p99: RumNumber
    matched_requests: int = 0
    edge_avg: RumNumber | None = None
    edge_p50: RumNumber | None = None
    edge_p95: RumNumber | None = None
    edge_p99: RumNumber | None = None


class RumRequestLogResponse(WireSafeModel):
    found: bool
    req_id: str
    request: dict[str, Any] | None = None


class RumWaterfallResponse(WireSafeModel):
    found: bool
    waterfall: dict[str, Any] | None = None


class RumAnalyticsResponse(WireSafeModel):
    is_mock: bool | None = None
    no_data: bool | None = None
    estimated: bool | None = None
    approx: bool | None = Field(default=None, alias="_approx")
    approx_note: str | None = Field(default=None, alias="_approx_note")
    beacon_count: int | None = None
    pageview_count: int | None = None
    interaction_count: int | None = None
    error_count: int | None = None
    message: str | None = None
    error: str | None = None
    vitals: RumVitals | None = None
    worst_pages: list[RumWorstPage] | None = None
    slowest_urls: list[RumSlowestUrlItem] | None = None
    slowest_networks: list[RumSlowestNetworkItem] | None = None
    errors: list[RumJsError] | None = None
    trends: RumTrends | None = None
    environments: RumEnvironments | None = None


class RumLiveEventItem(WireSafeModel):
    time: str
    type: str
    path: str
    desc: str
    browser: str
    os: str
    req_id: str | None = None
    resource_url: str | None = None
    metric_name: str | None = None
    metric_value: RumNumber | None = None
    raw_log: dict[str, Any] = {}
