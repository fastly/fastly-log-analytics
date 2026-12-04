from __future__ import annotations

import json
import re
from pathlib import Path

import pytest

from backend.core import catalog
from backend.core.clickhouse import client as ch_client
from backend.core.presets import PRESETS
from backend.core.vcl_generator import format_hash, generate_log_format
from backend.high_scale import _common as hs_common
from backend.high_scale import aggregate_query as hs_agg
from backend.high_scale import dashboard as hs_dash
from backend.high_scale.ingest_controller import service as hs_ingest
from backend.provision import fastly_api

ROOT = Path(__file__).resolve().parents[2]
pytestmark = pytest.mark.no_postgres

_EXPECTED_HASHES = {
    "minimal": "sha256:d98b0aa865c766dadc1e4f957b3333c20ec697f1cd08f38db646023e0139072b",
    "standard": "sha256:e1a1b8533e060cf0854753471cbafb57cb193203f2fb9f596782a037cabeff49",
    "security": "sha256:952000125d31847a898e79fa57403fc8f04a17b3fbe7a015078a8e4211e739d4",
    "performance": "sha256:328dfbee6ed66b926285293bd1e047a19a370b80ab4c65230f8602266d9d7657",
    "streaming": "sha256:4e27a4586b8ccf3983d2114142d397878222aa5c6dea402237051782fbb1ca74",
    "full": "sha256:06a0a2a98c2f41b372761d02b0dd297e6368b30c8df573ce16fc9e7f4b844288",
    "all_with_tls_cipher": "sha256:0fc94e20905eb1f6174f21100246f50f478cb66226b6b14c96ded8a9e8ed0ebb",
}


def test_preset_log_formats_and_hashes_are_byte_identical() -> None:
    configs = {name: {"preset": name} for name in PRESETS}
    configs["all_with_tls_cipher"] = {
        "groups": list(PRESETS["full"]["groups"]),
        "field_overrides": {"tls_cipher": True},
    }
    for name, cfg in configs.items():
        _ = generate_log_format(cfg)
        assert format_hash(cfg) == _EXPECTED_HASHES[name], f"{name} hash drifted!"


def test_logged_catalog_entries_have_contiguous_unique_wire_slots() -> None:
    logged = [f for f in catalog.LOG_FIELD_CATALOG if f["vcl"] is not None]
    non_logged = [f for f in catalog.LOG_FIELD_CATALOG if f["vcl"] is None]
    slots = [f.get("wire_slot") for f in logged]
    assert all(isinstance(s, int) and s >= 0 for s in slots)
    assert slots == list(range(len(logged)))
    assert all(f.get("wire_slot") is None for f in non_logged)


def test_edge_data_mapping_is_derived_from_catalog() -> None:
    assert hasattr(catalog, "get_edge_data_mapping")
    assert fastly_api.EDGE_DATA_MAPPING == catalog.get_edge_data_mapping()


def test_materialized_cf_keys_match_clickhouse_schema() -> None:
    sql_text = (ROOT / "backend" / "high_scale" / "sql" / "request_schema.sql").read_text(encoding="utf-8")
    schema_keys = set(re.findall(r"ADD COLUMN IF NOT EXISTS `_cf_([A-Za-z0-9_]+)`", sql_text))
    assert ch_client._MATERIALIZED_CF_KEYS == schema_keys


def test_high_scale_dimension_registries_derived_from_catalog() -> None:
    assert hs_common._FIELD_DIMENSIONS == catalog.get_hs_field_dimensions()
    assert hs_ingest.DIMENSIONS_BY_DOMAIN["request"] == tuple(hs_common._FIELD_DIMENSIONS.values())
    assert hs_agg._REQUEST_CUSTOM_FIELD_DIMENSIONS == catalog.get_hs_extra_agg_dimensions()
    flattened = tuple(f for grp in hs_dash._DASHBOARD_BUCKET_GROUPS for f in grp)
    assert set(flattened) == set(catalog.get_hs_dashboard_bucket_fields())


def test_request_log_schema_covers_all_logged_catalog_fields() -> None:
    contract = json.loads((ROOT / "catalog_data" / "request_log_schema.json").read_text(encoding="utf-8"))
    covered = {col["name"] for col in contract["shared"]} | {col["name"] for col in contract["extensions"]["cloud"]}
    logged_ids = {f["id"] for f in catalog.LOG_FIELD_CATALOG if f["vcl"] is not None}
    assert logged_ids <= covered


def test_cloud_catalog_json_exports_wire_slots_summary_and_sketches() -> None:
    cloud_cat = json.loads(
        (ROOT / "compute" / "cloud" / "src" / "logging" / "catalog.json").read_text(encoding="utf-8")
    )
    logged_slots = [f["wire_slot"] for f in cloud_cat["fields"] if f.get("vcl") is not None]
    assert logged_slots == list(range(len(logged_slots)))
    assert cloud_cat["summary_fields"] == catalog.get_cloud_summary_fields()
    assert cloud_cat["ip_sketch_fields"] == catalog.get_cloud_ip_sketch_fields()


def test_catalog_artifacts_generator_check_passes() -> None:
    import subprocess
    import sys

    proc = subprocess.run(
        [sys.executable, str(ROOT / "scripts" / "generate_catalog_artifacts.py"), "--check"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr + proc.stdout


def test_catalog_groups_and_duckdb_types_exclude_virtual_and_internal() -> None:
    api_group_ids = [g["id"] for g in catalog.get_groups_for_api()]
    expected_group_ids = [gid for gid in catalog.GROUP_INFO if gid != "VIRTUAL"]
    assert api_group_ids == expected_group_ids

    duckdb_types = catalog.get_catalog_duckdb_types()
    non_table_ids = {
        str(entry["id"])
        for entry in catalog.LOG_FIELD_CATALOG
        if entry.get("group") in ("METRICS", "VIRTUAL", "INTERNAL")
    }
    assert non_table_ids.isdisjoint(duckdb_types.keys())
