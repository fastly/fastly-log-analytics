"""Insight definitions and metadata catalog for log analytics."""

from __future__ import annotations

from typing import Any

from catalog_data import CATALOGS


def _i(
    id_: str,
    cat: str,
    title: str,
    desc: str,
    fields: list[str],
    groups: list[str] | None = None,
) -> dict[str, Any]:
    return {
        "id": id_,
        "category": cat,
        "title": title,
        "description": desc,
        "required_fields": fields,
        "required_groups": groups or [],
    }


INSIGHT_DEFINITIONS: list[dict[str, Any]] = CATALOGS["insight_definitions"]


def insight_result_limit(insight_id: str) -> int:
    definition = next(item for item in INSIGHT_DEFINITIONS if item["id"] == insight_id)
    limit = definition["result_limit"]
    if isinstance(limit, bool) or not isinstance(limit, int) or limit <= 0:
        raise ValueError(f"{insight_id}: result_limit must be a positive integer")
    return limit
