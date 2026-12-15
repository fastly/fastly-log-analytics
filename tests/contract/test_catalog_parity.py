import json
from importlib.resources import files
from pathlib import Path

import pytest

from backend.core.insight_definitions import INSIGHT_DEFINITIONS
from backend.routers.query import _get_presets

FIXTURE_PATH = Path(__file__).parent / "fixtures" / "catalog_parity.json"


def _snapshot_definitions(definitions: list[dict]) -> list[dict]:
    return [{key: value for key, value in definition.items() if key != "cloud_rollup"} for definition in definitions]


@pytest.mark.no_postgres
def test_neutral_catalog_is_packaged_and_matches_canonical_snapshot() -> None:
    fixture = json.loads(FIXTURE_PATH.read_text(encoding="utf-8"))
    catalog = json.loads(files("catalog_data").joinpath("catalogs.json").read_text(encoding="utf-8"))
    query_presets = [
        {**preset, "sql": preset["sql"].replace("{table}", "__TABLE__")} for preset in catalog["query_presets"]
    ]

    assert _snapshot_definitions(catalog["insight_definitions"]) == fixture["insight_definitions"]
    assert query_presets == fixture["query_presets"]


@pytest.mark.no_postgres
def test_backend_catalogs_match_canonical_snapshot() -> None:
    fixture = json.loads(FIXTURE_PATH.read_text(encoding="utf-8"))
    query_presets = _get_presets({"name": "__TABLE__", "service_id": "svc-parity"})
    for preset in query_presets:
        preset["sql"] = preset["sql"].replace("logs_table", "__TABLE__")

    assert _snapshot_definitions(INSIGHT_DEFINITIONS) == fixture["insight_definitions"]
    assert query_presets == fixture["query_presets"]
