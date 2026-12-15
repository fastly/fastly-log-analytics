"""Sampling-probability helpers and ClickHouse sample-weight SQL."""

from __future__ import annotations

import math
import re

# ifNull makes the type Float64, so a weighted sum over no rows is 0 rather than NULL.
_SQL_SAMPLE_WEIGHT = (
    "ifNull(if(isFinite(toFloat64OrNull(custom_fields['sample_prob'])) "
    "AND toFloat64OrNull(custom_fields['sample_prob']) > 0 "
    "AND toFloat64OrNull(custom_fields['sample_prob']) <= 1, "
    "1.0 / toFloat64OrNull(custom_fields['sample_prob']), 1.0), 1.0)"
)
_SQL_SAMPLE_WEIGHT_ALIAS = "_sample_weight"


def canonical_sample_prob(value: float | None) -> float:
    """Return a usable sampling probability; invalid values mean unsampled."""
    try:
        probability = float(value) if value is not None else 1.0
    except (TypeError, ValueError):
        return 1.0
    if not math.isfinite(probability) or probability <= 0.0 or probability > 1.0:
        return 1.0
    return probability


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
