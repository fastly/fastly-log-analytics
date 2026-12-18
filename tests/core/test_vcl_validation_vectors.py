import json
import shutil
from pathlib import Path

import pytest

from backend.core.catalog import validate_vcl_custom_condition, validate_vcl_log_expression
from backend.core.vcl_generator import generate_log_format, lint_log_format
from backend.provision.fastly_api import generate_capture_vcl

pytestmark = pytest.mark.no_postgres

ROOT = Path(__file__).parents[2]


def _vectors() -> dict:
    return json.loads((ROOT / "catalog_data/vcl_validation_vectors.json").read_text())


def test_vcl_reject_vectors_are_rejected_by_python() -> None:
    vectors = _vectors()["vcl"]
    for entry in vectors["custom_condition"]:
        rejected = validate_vcl_custom_condition(entry["value"]) is not None
        assert rejected is (not entry["valid"]), entry["name"]
    for entry in vectors["log_expression"]:
        rejected = bool(validate_vcl_log_expression(entry["value"]))
        assert rejected is (not entry["valid"]), entry["name"]


def test_url_scrub_and_hmac_vectors_preserve_parameter_order_and_actions() -> None:
    for entry in _vectors()["url"]:
        output = generate_log_format(entry["config"])
        for fragment in entry["contains"]:
            assert fragment in output, entry["name"]


@pytest.mark.skipif(shutil.which("falco") is None, reason="falco executable not found in PATH")
def test_full_feature_vector_stays_within_fastly_budget_and_falco_lints() -> None:
    for entry in _vectors()["budget"]:
        output = generate_log_format(entry["config"])
        assert len(output.encode()) <= entry["max_bytes"], entry["name"]
        valid, message = lint_log_format(output, generate_capture_vcl(entry["config"]))
        assert valid, message
