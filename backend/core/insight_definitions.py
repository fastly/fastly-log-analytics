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
