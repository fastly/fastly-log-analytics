"""Parity checks locking Python, Rust, and TypeScript pricing defaults to shared/pricing_manifest.json."""

from __future__ import annotations

import json
import re
from pathlib import Path
from typing import Any

import pytest

from backend import config as svcconfig

_REPO_ROOT = Path(__file__).resolve().parents[2]
_MANIFEST_PATH = _REPO_ROOT / "shared" / "pricing_manifest.json"
_RUST_FN_MAP = {
    "compute_request_rate_per_million": "rate_compute_request_rate_per_million",
    "compute_vcpu_rate_per_million_ms": "rate_compute_vcpu_rate_per_million_ms",
    "compute_vcpu_free_ms_per_request": "rate_compute_vcpu_free_ms",
    "compute_vcpu_excess_rate_per_second": "rate_compute_vcpu_excess",
    "compute_vcpu_rounding_ms": "rate_compute_vcpu_rounding_ms",
    "cdn_request_rate_per_10k": "rate_cdn_request_rate_per_10k",
    "kv_class_a_rate_per_million": "rate_kv_class_a_rate_per_million",
    "kv_class_b_rate_per_million": "rate_kv_class_b_rate_per_million",
    "kv_storage_rate_per_gb_month": "rate_kv_storage_rate_per_gb_month",
    "secret_rate_per_month": "rate_secret_rate_per_month",
}


def _load_manifest() -> dict[str, Any]:
    return json.loads(_MANIFEST_PATH.read_text(encoding="utf-8"))


@pytest.mark.no_postgres
def test_backend_config_and_admin_queries_match_pricing_manifest() -> None:
    manifest = _load_manifest()
    assert svcconfig.BILLING_ZONE_RATES == manifest["billing_zone_rates"]
    defaults = svcconfig._USAGE_LOGGING_DEFAULTS
    assert defaults["billing_zone"] == manifest["default_billing_zone"]
    assert defaults["min_billed_days"] == manifest["min_billed_days"]
    for key, value in manifest["rates"].items():
        if key == "secret_rate_per_month":
            continue
        assert defaults[key] == value, key

    admin_src = (_REPO_ROOT / "backend" / "routers" / "admin" / "admin_queries.py").read_text(encoding="utf-8")
    assert "svcconfig.BILLING_ZONE_RATES" in admin_src
    assert 'defaults["class_a_rate_per_1k"]' in admin_src
    assert 'defaults["class_b_rate_per_10k"]' in admin_src
    assert 'defaults["cdn_egress_rate_per_gb"]' in admin_src
    assert not re.search(r"""class_a_rate_per_1k["']\s*,\s*0\.005\b""", admin_src)
    assert not re.search(r"""class_b_rate_per_10k["']\s*,\s*0\.01\b""", admin_src)


@pytest.mark.no_postgres
def test_rust_settings_match_pricing_manifest() -> None:
    manifest = _load_manifest()
    rust_src = (_REPO_ROOT / "compute" / "cloud" / "src" / "auth" / "settings.rs").read_text(encoding="utf-8")
    fn_values = {
        m.group(1): float(m.group(2))
        for m in re.finditer(r"fn (rate_[a-z0-9_]+)\(\)\s*->\s*f64\s*\{\s*([0-9.]+)\s*\}", rust_src)
    }
    for key, fn_name in _RUST_FN_MAP.items():
        assert fn_values[fn_name] == manifest["rates"][key], key

    default_match = re.search(r"impl Default for UsageLogging\s*\{[\s\S]*?Self\s*\{([\s\S]*?)\}\s*\}", rust_src)
    assert default_match is not None
    default_body = default_match.group(1)
    min_days = re.search(r"min_billed_days:\s*([0-9.]+)", default_body)
    assert min_days is not None and float(min_days.group(1)) == manifest["min_billed_days"]
    for key in (
        "class_a_rate_per_1k",
        "class_b_rate_per_10k",
        "cdn_egress_rate_per_gb",
        "storage_rate_per_gb_month",
    ):
        match = re.search(rf"{key}:\s*([0-9.]+)", default_body)
        assert match is not None and float(match.group(1)) == manifest["rates"][key], key


@pytest.mark.no_postgres
def test_frontend_rate_files_match_pricing_manifest() -> None:
    manifest = _load_manifest()
    rates_src = (_REPO_ROOT / "frontend" / "lib" / "cloud-engine" / "usage" / "rates.ts").read_text(encoding="utf-8")
    assert f'DEFAULT_BILLING_ZONE = "{manifest["default_billing_zone"]}"' in rates_src
    assert f"FREE_SECRETS = {manifest['free_secrets']}" in rates_src

    zone_block = re.search(r"BILLING_ZONE_RATES\s*=\s*\{([^}]+)\}", rates_src)
    assert zone_block is not None
    ts_zones = {m.group(1): float(m.group(2)) for m in re.finditer(r"(\w+):\s*([0-9.]+)", zone_block.group(1))}
    assert ts_zones == manifest["billing_zone_rates"]

    list_block = re.search(r"LIST_RATES\s*=\s*\{([^}]+)\}", rates_src)
    assert list_block is not None
    ts_rates = {m.group(1): float(m.group(2)) for m in re.finditer(r"(\w+):\s*([0-9.]+)", list_block.group(1))}
    assert ts_rates["min_billed_days"] == manifest["min_billed_days"]
    for key, value in manifest["rates"].items():
        assert ts_rates[key] == value, key

    pricing_src = (_REPO_ROOT / "frontend" / "lib" / "cloud-engine" / "usage" / "pricing.ts").read_text(
        encoding="utf-8"
    )
    next_block = re.search(r"CDN_EGRESS_NEXT_TIER[^=]*=\s*\{([^}]+)\}", pricing_src)
    assert next_block is not None
    ts_next = {
        str(float(m.group(1))): float(m.group(2)) for m in re.finditer(r"([0-9.]+):\s*([0-9.]+)", next_block.group(1))
    }
    assert ts_next == {str(float(k)): float(v) for k, v in manifest["cdn_egress_next_tier"].items()}

    incurred_src = (_REPO_ROOT / "frontend" / "lib" / "usage-incurred.ts").read_text(encoding="utf-8")
    assert f"CDN_FREE_EGRESS_GB_PER_MONTH = {manifest['cdn_free_egress_gb_per_month']}" in incurred_src
    req_match = re.search(r"CDN_FREE_REQUESTS_PER_MONTH\s*=\s*([0-9_]+)", incurred_src)
    assert req_match is not None
    assert int(req_match.group(1).replace("_", "")) == manifest["cdn_free_requests_per_month"]
    mode_block = re.search(r"INCURRED_PRICING_MODES\s*=\s*\{([^}]+)\}", incurred_src)
    assert mode_block is not None
    for product, mode in re.findall(r"(\w+):\s*'([^']+)'", mode_block.group(1)):
        assert manifest["products"][product]["incurred_pricing_mode"] == mode, product
