"""Shared product catalog data."""

from __future__ import annotations

import json
from importlib.resources import files
from typing import Any


def load_catalogs() -> dict[str, list[dict[str, Any]]]:
    resource = files(__package__).joinpath("catalogs.json")
    return json.loads(resource.read_text(encoding="utf-8"))


CATALOGS = load_catalogs()
