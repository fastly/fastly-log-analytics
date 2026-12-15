"""``catalog_data/scoring_defaults.json`` holds the session-scoring defaults Python, Rust and TS share."""

from __future__ import annotations

import json
from pathlib import Path

from backend.provision.session_scoring.wasm_deploy import (
    _ENFORCE_STATUS_CODE_MAX,
    _ENFORCE_STATUS_CODE_MIN,
    DEFAULT_ASSET_EXT_REGEX,
    DEFAULT_ENFORCE_STATUS_CODE,
)

SPEC = json.loads(
    (Path(__file__).resolve().parents[2] / "catalog_data" / "scoring_defaults.json").read_text(encoding="utf-8")
)


def test_python_scoring_defaults_equal_the_shared_json() -> None:
    assert DEFAULT_ASSET_EXT_REGEX == SPEC["default_asset_ext_regex"]
    assert DEFAULT_ENFORCE_STATUS_CODE == SPEC["enforce_status_code"]["default"]
    assert _ENFORCE_STATUS_CODE_MIN == SPEC["enforce_status_code"]["min"]
    assert _ENFORCE_STATUS_CODE_MAX == SPEC["enforce_status_code"]["max"]
