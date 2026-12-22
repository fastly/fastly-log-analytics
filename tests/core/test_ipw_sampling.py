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


def test_ipw_sampling_emits_inline_sample_prob_and_shares_tier1_condition() -> None:
    from backend.core.vcl_generator import IPW_TIER1_VCL_CONDITION, generate_log_format
    from backend.provision.declarative.vcl_builder import generate_log_format as build_log_format

    fmt = generate_log_format({"groups": ["A"], "ipw_sampling": True, "sample_rate": 10})
    assert '"sample_prob":' in fmt
    assert IPW_TIER1_VCL_CONDITION in fmt
    assert '"1.0", "0.10"' in fmt
    assert "req.http.x-fla-sample-prob" in fmt

    # At 100% sampling, IPW does not force-enable sample_prob or emit a fractional weight.
    full = generate_log_format({"groups": ["A"], "ipw_sampling": True, "sample_rate": 100})
    assert '"sample_prob":' not in full

    state = FeatureState.from_config(
        {
            "service_id": "svc123",
            "log_period": 60,
            "provisioning": {"sample_rate": 25, "ipw_sampling": True},
            "fos_endpoint": "fos.example.com",
            "fos_prefix": "",
        }
    )
    built = build_log_format(state)
    assert '"sample_prob":' in built
    assert '"1.0", "0.25"' in built
