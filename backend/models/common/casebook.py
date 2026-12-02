from __future__ import annotations

from typing import Literal

from pydantic import BaseModel


class Hypothesis(BaseModel):
    claim: str
    status: str
    evidence: str


class Casebook(BaseModel):
    id: str
    service_id: str
    title: str
    summary: str
    status: Literal["open", "mitigated", "resolved"]
    pinned_charts: str
    bubbleup_diffs: str
    patterns: str
    sample_req_ids: str
    hypotheses: str
    unknowns: str
    confidence: Literal["high", "medium", "low"]
    coverage: str
    limitation: str
    created_by: str
    created_at: float
    updated_at: float


class CasebookCreate(BaseModel):
    service_id: str
    title: str
    summary: str
    status: Literal["open", "mitigated", "resolved"]
    pinned_charts: str
    bubbleup_diffs: str
    patterns: str
    sample_req_ids: str
    hypotheses: str
    unknowns: str
    confidence: Literal["high", "medium", "low"]
    coverage: str
    limitation: str


class CasebookUpdate(BaseModel):
    title: str | None = None
    summary: str | None = None
    status: Literal["open", "mitigated", "resolved"] | None = None
    pinned_charts: str | None = None
    bubbleup_diffs: str | None = None
    patterns: str | None = None
    sample_req_ids: str | None = None
    hypotheses: str | None = None
    unknowns: str | None = None
    confidence: Literal["high", "medium", "low"] | None = None
    coverage: str | None = None
    limitation: str | None = None
