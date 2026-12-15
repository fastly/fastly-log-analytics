import math

import pytest

from backend.high_scale.sampling import (
    canonical_sample_prob,
)
from backend.provision.declarative.models import FeatureState

pytestmark = pytest.mark.no_postgres


def test_invalid_sample_probabilities_are_unsampled_rows() -> None:
    assert [canonical_sample_prob(value) for value in (None, 0, -1, math.nan, 2)] == [1, 1, 1, 1, 1]
    assert canonical_sample_prob(0.25) == 0.25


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
