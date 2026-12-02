"""Horvitz-Thompson weighted total/rate estimators + Empirical Bernstein confidence intervals."""

from __future__ import annotations

import math
import re
from collections.abc import Sequence

_APPROX_NOTE = "Request counts are inverse-probability estimates from sample_prob."
_SQL_SAMPLE_WEIGHT = (
    "if(isFinite(toFloat64OrNull(custom_fields['sample_prob'])) "
    "AND toFloat64OrNull(custom_fields['sample_prob']) > 0 "
    "AND toFloat64OrNull(custom_fields['sample_prob']) <= 1, "
    "1.0 / toFloat64OrNull(custom_fields['sample_prob']), 1.0)"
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


def _validate_lengths(values: Sequence[float], probabilities: Sequence[float | None]) -> None:
    if len(values) != len(probabilities):
        raise ValueError("values and probabilities must have the same length")


def sampling_approximation(probabilities: Sequence[float | None]) -> dict[str, object]:
    sampled = [canonical_sample_prob(value) for value in probabilities]
    minimum = min(sampled, default=1.0)
    if minimum >= 1.0:
        return {}
    return {
        "_approx": True,
        "_approx_note": _APPROX_NOTE,
        "sampling": {"weighted": True, "min_sample_prob": minimum},
    }


def ht_total(values: Sequence[float], probabilities: Sequence[float | None]) -> float:
    """Compute Horvitz-Thompson estimate of the total."""
    _validate_lengths(values, probabilities)
    return sum(y / canonical_sample_prob(p) for y, p in zip(values, probabilities, strict=True))


def empirical_bernstein_bound(
    values: Sequence[float], probabilities: Sequence[float | None], delta: float = 0.05
) -> float:
    """Compute Empirical Bernstein confidence bound margin."""
    _validate_lengths(values, probabilities)
    if not values:
        return 0.0

    probs = [canonical_sample_prob(p) for p in probabilities]
    var_hat = sum(((1.0 - p) / (p * p)) * (y * y) for y, p in zip(values, probs, strict=True))
    m = max(abs(y) / p for y, p in zip(values, probs, strict=True))

    log_term = math.log(3.0 / delta)
    return math.sqrt(2 * var_hat * log_term) + (3 * m * log_term)


def ht_estimator_with_ci(
    values: Sequence[float], probabilities: Sequence[float | None], delta: float = 0.05
) -> tuple[float, float, float]:
    """Returns (estimate, lower_bound, upper_bound)."""
    _validate_lengths(values, probabilities)
    if not values:
        return 0.0, 0.0, 0.0

    estimate = ht_total(values, probabilities)
    bound = empirical_bernstein_bound(values, probabilities, delta)

    return estimate, max(0.0, estimate - bound), estimate + bound
