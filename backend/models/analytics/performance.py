from __future__ import annotations

from typing import Any, Literal

from pydantic import BaseModel, ConfigDict, Field

from backend.models.analytics._common import (
    AnalyticsCompletenessMixin,
    _move_fields,
    _UrlRequestsWireBase,
)
from backend.models.common import (
    BaseResponse,
    RangeKeyedRequest,
    WireSafeModel,
)

PerformanceSectionName = Literal["waterfall", "top_urls", "top_asns", "ttl_dist", "scatter"]


class PerformanceRequest(RangeKeyedRequest):
    sort_by: Literal["avg", "p50", "p95", "p99"] = "p50"
    sections: list[PerformanceSectionName] | None = None


class _PerformanceLatencyTailMixin(WireSafeModel):
    avg: float | None = None
    p50: float | None = None
    p95: float | None = None
    p99: float | None = None

    @classmethod
    def __pydantic_init_subclass__(cls, **kwargs: Any) -> None:
        super().__pydantic_init_subclass__(**kwargs)
        _move_fields(cls, "avg", "p50", "p95", "p99")


class PerformanceUrlRow(_UrlRequestsWireBase, _PerformanceLatencyTailMixin):
    pass


class PerformanceAsnRow(_PerformanceLatencyTailMixin):
    asn: int | str
    label: str | None = None
    requests: int


class PerformanceTtlBucket(WireSafeModel):
    bucket: str
    count: int


class PerformanceScatterPoint(WireSafeModel):
    origin: float | None = None
    edge: float | None = None
    cache: str | None = None


class PerformanceWaterfallAvg(WireSafeModel):
    edge_processing: float | None
    origin_wait: float | None
    origin_download: float | None
    client_download: float | None


class PerformanceWaterfallTimePoint(WireSafeModel):
    bucket: str
    edge_processing: float | None = None
    origin_wait: float | None = None
    origin_download: float | None = None
    client_download: float | None = None
    total_requests: int | None = None
    first_byte_requests: int | None = None
    last_byte_requests: int | None = None


class PerformanceWaterfall(WireSafeModel):
    avg: PerformanceWaterfallAvg | None = None
    total_requests: int | None = None
    first_byte_requests: int | None = None
    last_byte_requests: int | None = None
    timeseries: list[PerformanceWaterfallTimePoint] = []


class PerformanceAggregatesResponse(AnalyticsCompletenessMixin, BaseResponse):
    model_config = ConfigDict(populate_by_name=True)

    top_urls: list[PerformanceUrlRow] = []
    top_asns: list[PerformanceAsnRow] = []
    ttl_dist: list[PerformanceTtlBucket] = []
    scatter: list[PerformanceScatterPoint] = []
    waterfall: PerformanceWaterfall = Field(default_factory=PerformanceWaterfall)
    approx: bool = Field(default=False, alias="_approx")


class AssetTypeBreakdownRow(BaseModel):
    asset_type: str
    requests: int
    egress_bytes: int
    cache_hit_ratio: float
    compression_rate: float | None


class CachePerformanceRow(BaseModel):
    asset_type: str
    cache_status: str
    requests: int
    bytes: int


class CompressionPerformanceRow(BaseModel):
    asset_type: str
    content_encoding: str
    requests: int
    bytes: int


class _UrlRequestsBase(BaseModel):
    url: str
    requests: int


class LargeUncompressedAssetRow(_UrlRequestsBase):
    asset_type: str | None = None
    content_encoding: str | None = None
    avg_size_bytes: float | None = None
    avg_bytes: float
    total_bytes: int
    status: int


class LowTtlAssetRow(_UrlRequestsBase):
    avg_ttl: float
    avg_ttl_seconds: float | None = None
    asset_type: str
    cache_status: str = "MISS"
    hit_ratio_pct: float = 0.0


class AssetsAggregatesResponse(AnalyticsCompletenessMixin, BaseResponse):
    asset_type_breakdown: list[AssetTypeBreakdownRow] = []
    cache_performance: list[CachePerformanceRow] = []
    compression_performance: list[CompressionPerformanceRow] = []
    large_uncompressed_assets: list[LargeUncompressedAssetRow] = []
    low_ttl_assets: list[LowTtlAssetRow] = []
    missing_fields: list[str] = Field(default_factory=list)


class AssetsRequest(RangeKeyedRequest):
    sections: list[str] | None = None
