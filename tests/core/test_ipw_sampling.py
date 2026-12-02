import math

import pytest

from backend.high_scale.sampling import (
    canonical_sample_prob,
    ht_estimator_with_ci,
    ht_total,
    sampling_approximation,
)
from backend.provision.declarative.models import FeatureState

pytestmark = pytest.mark.no_postgres


def test_ht_total():
    values = [10.0, 20.0]
    probs = [0.5, 0.2]
    assert ht_total(values, probs) == 10.0 / 0.5 + 20.0 / 0.2


def test_empirical_bernstein():
    values = [10.0, 20.0]
    probs = [0.5, 0.2]
    est, lower, upper = ht_estimator_with_ci(values, probs)
    assert est == 120.0
    assert lower >= 0.0
    assert upper > est


def test_empty():
    est, lower, upper = ht_estimator_with_ci([], [])
    assert est == 0.0
    assert lower == 0.0
    assert upper == 0.0


def test_invalid_sample_probabilities_are_unsampled_rows() -> None:
    assert [canonical_sample_prob(value) for value in (None, 0, -1, math.nan, 2)] == [1, 1, 1, 1, 1]
    assert canonical_sample_prob(0.25) == 0.25
    assert ht_total([1, 1, 1], [1, 0, 0.25]) == 6


def test_estimators_reject_mismatched_inputs() -> None:
    with pytest.raises(ValueError, match="same length"):
        ht_total([1, 2], [1])
    with pytest.raises(ValueError, match="same length"):
        ht_estimator_with_ci([1], [])


def test_sampling_approximation_metadata() -> None:
    assert sampling_approximation([1, None, 0]) == {}
    assert sampling_approximation([1, 0.25]) == {
        "_approx": True,
        "_approx_note": "Request counts are inverse-probability estimates from sample_prob.",
        "sampling": {"weighted": True, "min_sample_prob": 0.25},
    }


def test_ipw_sampling_feature_state_flag():
    cfg = FeatureState.from_config(
        {
            "service_id": "svc123",
            "log_period": 60,
            "provisioning": {"sample_rate": 10, "ipw_sampling": True},
            "fos_endpoint": "fos.example.com",
            "fos_prefix": "",
        },
    )
    assert cfg.ipw_sampling is True
    assert cfg.sample_rate == 10
