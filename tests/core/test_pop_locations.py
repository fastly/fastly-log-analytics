from __future__ import annotations

import json
from pathlib import Path

import pytest

from backend.utils import pop_utils
from backend.utils.pop_utils import POP_DATA_SOURCE, POP_DATA_VERSION

pytestmark = pytest.mark.no_postgres
ROOT = Path(__file__).resolve().parents[2]


def test_high_scale_pop_baseline_matches_canonical_bundle(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    monkeypatch.setattr(pop_utils, "CACHE_FILE", str(tmp_path / "missing-overlay.json"))
    canonical = json.loads((ROOT / "catalog_data" / "pop_locations.json").read_text())
    rows = {row["code"]: row for row in pop_utils.get_pop_locations()}

    assert POP_DATA_SOURCE == "bundled_fastly_pop_coordinates"
    assert POP_DATA_VERSION == "2026-11"
    assert set(rows) == set(canonical)
    assert rows["SJC"]["coordinates"] == {
        "latitude": canonical["SJC"][0],
        "longitude": canonical["SJC"][1],
    }


def test_high_scale_pop_refresh_overlay_reads_durable_service_config(
    monkeypatch: pytest.MonkeyPatch,
    tmp_path: Path,
) -> None:
    monkeypatch.setattr(pop_utils, "CACHE_FILE", str(tmp_path / "missing-overlay.json"))
    monkeypatch.setattr(
        "backend.config.list_configs",
        lambda: [
            {
                "pop_locations_overlay": {
                    "version": "2026-12-01T00:00:00Z",
                    "pops": [
                        {
                            "code": "SJC",
                            "name": "San Jose refreshed",
                            "coordinates": {"latitude": 1.25, "longitude": -2.5},
                        }
                    ],
                }
            }
        ],
    )

    sjc = next(row for row in pop_utils.get_pop_locations() if row["code"] == "SJC")

    assert sjc["name"] == "San Jose refreshed"
    assert sjc["coordinates"] == {"latitude": 1.25, "longitude": -2.5}
