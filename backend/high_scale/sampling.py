"""Sampling-probability helpers and ClickHouse sample-weight SQL."""

from __future__ import annotations

import math
import re
from collections.abc import Mapping
from typing import Any

from backend.utils.runtime_modes import _env_flag_enabled

# ifNull makes the type Float64, so a weighted sum over no rows is 0 rather than NULL.
_SQL_SAMPLE_WEIGHT = (
    "ifNull(if(isFinite(toFloat64OrNull(custom_fields['sample_prob'])) "
    "AND toFloat64OrNull(custom_fields['sample_prob']) > 0 "
    "AND toFloat64OrNull(custom_fields['sample_prob']) <= 1, "
    "1.0 / toFloat64OrNull(custom_fields['sample_prob']), 1.0), 1.0)"
)
_SQL_SAMPLE_WEIGHT_ALIAS = "_sample_weight"


def _weighted_rollups_write_enabled() -> bool:
    """Return whether High-Scale additive weighted rollup columns should be written.

    Integration note: wire to ``backend.core.clickhouse.constants.weighted_rollups_write_enabled``
    once merged with WT1.
    """
    return _env_flag_enabled("HIGH_SCALE_WEIGHTED_ROLLUPS_WRITE")


def canonical_sample_prob(value: float | None) -> float:
    """Return a usable sampling probability; invalid values mean unsampled."""
    try:
        probability = float(value) if value is not None else 1.0
    except (TypeError, ValueError):
        return 1.0
    if not math.isfinite(probability) or probability <= 0.0 or probability > 1.0:
        return 1.0
    return probability


def canonical_sample_weight(value: object) -> float:
    """Return ``1.0 / p`` when ``value`` is a finite probability in ``(0, 1]`` with finite inverse, else ``1.0``."""
    if isinstance(value, bool) or value is None or value == "":
        return 1.0
    try:
        probability = value if type(value) is float else float(value)  # type: ignore[arg-type]
    except (OverflowError, TypeError, ValueError):
        return 1.0
    if not math.isfinite(probability) or probability <= 0.0 or probability > 1.0:
        return 1.0
    weight = 1.0 / probability
    return weight if math.isfinite(weight) else 1.0


def request_sample_weight(row: Mapping[str, Any]) -> float:
    """Resolve the canonical inverse-probability weight for a request-domain row."""
    top = row.get("sample_prob")
    if top is not None and top != "":
        return canonical_sample_weight(top)
    promoted = row.get("_cf_sample_prob")
    if promoted is not None and promoted != "":
        return canonical_sample_weight(promoted)
    nested = row.get("custom_fields")
    if isinstance(nested, Mapping):
        cf_prob = nested.get("sample_prob")
        if cf_prob is not None and cf_prob != "":
            return canonical_sample_weight(cf_prob)
    return 1.0


def rum_sample_weight(row: Mapping[str, Any]) -> float:
    """Resolve the canonical inverse-probability weight for a RUM-domain row."""
    return canonical_sample_weight(row.get("sample_rate"))


def weight_clickhouse_counts(sql: str) -> str:
    """Apply the canonical request sampling weight to fact-level count aggregates."""
    weighted = re.sub(
        r"\bcountIf\s*\(([^()]*)\)",
        rf"sumIf({_SQL_SAMPLE_WEIGHT_ALIAS}, \1)",
        sql,
        flags=re.IGNORECASE,
    )
    weighted = re.sub(
        r"\bcount\s*\(\s*\)",
        f"sum({_SQL_SAMPLE_WEIGHT_ALIAS})",
        weighted,
        flags=re.IGNORECASE,
    )
    return weighted


def clickhouse_sample_weight_sql() -> str:
    return _SQL_SAMPLE_WEIGHT
