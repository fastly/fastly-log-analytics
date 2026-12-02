from __future__ import annotations

from pydantic import BaseModel

from backend.models.common import RangeKeyedRequest


class BubbleUpRequest(RangeKeyedRequest):
    baseline_start_time: str | int | None = None
    baseline_end_time: str | int | None = None
    dimensions: list[str] | None = None


class BubbleUpDimensionValue(BaseModel):
    value: str
    sel_share: float
    base_share: float
    delta: float
    lift: float


class BubbleUpDimension(BaseModel):
    dimension: str
    divergence: float
    unique_ratio: float
    values: list[BubbleUpDimensionValue]


class BubbleUpResponse(BaseModel):
    dimensions: list[BubbleUpDimension]
