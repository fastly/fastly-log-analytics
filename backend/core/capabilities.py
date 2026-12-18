"""Canonical edition capability profiles used in bootstrap metadata."""

from __future__ import annotations

import json
from copy import deepcopy
from pathlib import Path
from typing import Any

_CAPABILITIES_PATH = Path(__file__).resolve().parents[2] / "catalog_data" / "capabilities.json"
_CAPABILITIES: dict[str, dict[str, Any]] = json.loads(_CAPABILITIES_PATH.read_text(encoding="utf-8"))


def capability_profile(edition: str) -> dict[str, Any]:
    """Return a fresh capability profile; metadata never grants authorization."""
    try:
        return deepcopy(_CAPABILITIES[edition])
    except KeyError as exc:
        raise ValueError(f"unknown capability edition: {edition}") from exc
