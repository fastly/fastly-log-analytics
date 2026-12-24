from __future__ import annotations

import json
import re
import runpy
from pathlib import Path
from typing import Any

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
    "security": "sha256:5e124e665875234f44f9724e2b1b866049e9faa6c59f9c8258559665808405ef",
    "performance": "sha256:328dfbee6ed66b926285293bd1e047a19a370b80ab4c65230f8602266d9d7657",
    "streaming": "sha256:050d584c669f4bb8d975e543e7fcb2fe38290b6b4ebb780ddb430b17729da4d4",
    "full": "sha256:11210267aa848f9595bc44207b4e683a153118d0e9a3e4c02c9a6e7ef52aae4a",
    "all_with_tls_cipher": "sha256:0edc6f36c6e95ec977cf1a3578807391226d502e499b3f39f2c9a083770ca3ff",
    "all_with_new_7": "sha256:15a87019ad0c427b91539d376613fa6e3d26786f6b044733c89ca6407aa2f5c0",
}


def test_preset_log_formats_and_hashes_are_byte_identical() -> None:
    configs = {name: {"preset": name} for name in PRESETS}
    configs["all_with_tls_cipher"] = {
        "groups": list(PRESETS["full"]["groups"]),
        "field_overrides": {"tls_cipher": True},
    }
    configs["all_with_new_7"] = {
        "groups": list(PRESETS["full"]["groups"]),
        "field_overrides": {
            "tls_cipher": True,
            "content_type": True,
            "fastly_error": True,
            "resp_vary": True,
            "cc_flags": True,
            "ddos_detected": True,
            "req_is_range": True,
            "vcl_generation": True,
        },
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
    schema_types = {
        name: col_type.strip()
        for name, col_type in re.findall(
            r"(?m)^\s+`_cf_([A-Za-z0-9_]+)`\s+(.+?)\s+DEFAULT\s+'',$",
            sql_text,
        )
    }
    expected_specs = {**ch_client._SYSTEM_MATERIALIZED_CF_SPECS, **catalog.get_materialized_cf_specs()}
    assert ch_client._MATERIALIZED_CF_KEYS == set(schema_types)
    assert schema_types == expected_specs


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
    plan = catalog.get_cloud_summary_plan()
    assert {key: cloud_cat[key] for key in plan} == plan
    assert cloud_cat["ip_sketch_fields"] == catalog.get_cloud_ip_sketch_fields()
    enum_field_tables, enum_encodings = catalog.get_vcl_enum_encoding_tables()
    assert cloud_cat["enum_field_tables"] == enum_field_tables
    assert cloud_cat["enum_encodings"] == enum_encodings
    from backend.provision.session_scoring.orchestrate import _SCORING_CUSTOM_FIELDS

    assert cloud_cat["scoring_fields"] == [{**cf, "duckdb_type": cf["sql_type"]} for cf in _SCORING_CUSTOM_FIELDS]


def test_virtual_csv_source_reaches_generated_widget_prerequisites(monkeypatch: pytest.MonkeyPatch) -> None:
    from scripts import generate_catalog_artifacts as generator

    field = catalog._v(
        "extension_signals",
        "Extension signals",
        "Individual signals from a CSV field.",
        csv_source_field="waf_sig",
        required_fields=("ua",),
        required_any_fields=("ja3", "ja4"),
    )
    csv_only = catalog._v(
        "extension_tokens",
        "Extension tokens",
        "Individual tokens from a CSV field.",
        csv_source_field="edge_score_reason",
    )
    monkeypatch.setattr(
        catalog, "LOG_FIELD_CATALOG", catalog._CatalogList([*catalog.LOG_FIELD_CATALOG, field, csv_only])
    )
    rendered = generator._render_ts()
    prereqs, _ = json.JSONDecoder().raw_decode(
        rendered.split(
            "export const GENERATED_VIRTUAL_FIELD_PREREQS: Record<string, GeneratedVirtualFieldPrereqs> = ", 1
        )[1]
    )
    assert prereqs["extension_signals"] == {
        "required_fields": ["ua", "waf_sig"],
        "required_any_fields": ["ja3", "ja4"],
    }
    assert prereqs["extension_tokens"] == {"required_fields": ["edge_score_reason"]}
    assert prereqs["waf_sig_ind"]["required_fields"] == ["waf_sig"]


@pytest.mark.parametrize(
    ("requirement", "name"),
    [
        ("required_fields", "ngwaf_actoin"),
        ("required_any_fields", "ngwaf_actoin"),
        ("required_fields", "_bot_name"),
        ("required_any_fields", "ngwaf_configured"),
        ("required_fields", "requests"),
        ("required_any_fields", ""),
    ],
)
def test_widget_prerequisites_reject_unknown_or_unloggable_refs(
    monkeypatch: pytest.MonkeyPatch, requirement: str, name: str
) -> None:
    from scripts import generate_catalog_artifacts as generator

    field = catalog._v("extension_probe", "Probe", "Probe.", **{requirement: (name,)})
    monkeypatch.setattr(catalog, "LOG_FIELD_CATALOG", catalog._CatalogList([*catalog.LOG_FIELD_CATALOG, field]))
    with pytest.raises(ValueError, match="extension_probe"):
        generator._render_ts()


@pytest.mark.parametrize("requirement", ["required_fields", "required_any_fields"])
def test_widget_prerequisite_lists_reject_strings(requirement: str) -> None:
    with pytest.raises(ValueError, match="extension_probe"):
        catalog._v("extension_probe", "Probe", "Probe.", **{requirement: ""})


@pytest.mark.parametrize("all_fields", [(), ("ua",)])
def test_widget_explicit_empty_any_is_rejected(monkeypatch: pytest.MonkeyPatch, all_fields: tuple[str, ...]) -> None:
    from scripts import generate_catalog_artifacts as generator

    field = catalog._v("extension_probe", "Probe", "Probe.", required_fields=all_fields, required_any_fields=())
    monkeypatch.setattr(catalog, "LOG_FIELD_CATALOG", catalog._CatalogList([*catalog.LOG_FIELD_CATALOG, field]))
    with pytest.raises(ValueError, match="extension_probe.*required_any_fields"):
        generator._render_ts()


def test_widget_omitted_any_and_empty_all_are_allowed(monkeypatch: pytest.MonkeyPatch) -> None:
    from scripts import generate_catalog_artifacts as generator

    fields = [
        catalog._v("extension_omitted", "Omitted", "Probe."),
        catalog._v("extension_empty_all", "Empty all", "Probe.", required_fields=()),
        catalog._v("extension_nonempty_any", "Nonempty any", "Probe.", required_fields=(), required_any_fields=("ua",)),
    ]
    monkeypatch.setattr(catalog, "LOG_FIELD_CATALOG", catalog._CatalogList([*catalog.LOG_FIELD_CATALOG, *fields]))
    rendered = generator._render_ts()
    prereqs, _ = json.JSONDecoder().raw_decode(
        rendered.split(
            "export const GENERATED_VIRTUAL_FIELD_PREREQS: Record<string, GeneratedVirtualFieldPrereqs> = ", 1
        )[1]
    )
    assert prereqs["extension_omitted"] == {}
    assert prereqs["extension_empty_all"] == {}
    assert prereqs["extension_nonempty_any"] == {"required_any_fields": ["ua"]}


@pytest.mark.parametrize("requirement", ["required_by", "required_any_fields"])
def test_generated_widget_prerequisites_reject_strings(monkeypatch: pytest.MonkeyPatch, requirement: str) -> None:
    from scripts import generate_catalog_artifacts as generator

    field = catalog._v("extension_probe", "Probe", "Probe.")
    field[requirement] = ""
    monkeypatch.setattr(catalog, "LOG_FIELD_CATALOG", catalog._CatalogList([*catalog.LOG_FIELD_CATALOG, field]))
    with pytest.raises(ValueError, match="extension_probe"):
        generator._render_ts()


def test_dynamic_widget_requirements_preserve_wire_output(monkeypatch: pytest.MonkeyPatch) -> None:
    from scripts import generate_catalog_artifacts as generator

    field = catalog._v(
        "extension_probe",
        "Probe",
        "Probe.",
        required_fields=("ua", catalog._CustomFieldRef("arbitrary_customer_field")),
        required_any_fields=("waf_sig", catalog._CustomFieldRef("ngwaf_action")),
    )
    monkeypatch.setattr(catalog, "LOG_FIELD_CATALOG", catalog._CatalogList([*catalog.LOG_FIELD_CATALOG, field]))
    rendered = generator._render_ts()
    prereqs, _ = json.JSONDecoder().raw_decode(
        rendered.split(
            "export const GENERATED_VIRTUAL_FIELD_PREREQS: Record<string, GeneratedVirtualFieldPrereqs> = ", 1
        )[1]
    )
    assert prereqs["extension_probe"] == {
        "required_fields": ["ua", "arbitrary_customer_field"],
        "required_any_fields": ["waf_sig", "ngwaf_action"],
    }
    assert prereqs["_ngwaf_bot_name"]["required_any_fields"] == ["waf_sig", "ngwaf_action", "waf_req_id"]


@pytest.mark.parametrize("name", ["", "not valid", "status", "edge_score_reason", "_bot_name"])
def test_dynamic_widget_requirements_reject_invalid_custom_names(monkeypatch: pytest.MonkeyPatch, name: str) -> None:
    from scripts import generate_catalog_artifacts as generator

    field = catalog._v("extension_probe", "Probe", "Probe.", required_any_fields=(catalog._CustomFieldRef(name),))
    monkeypatch.setattr(catalog, "LOG_FIELD_CATALOG", catalog._CatalogList([*catalog.LOG_FIELD_CATALOG, field]))
    with pytest.raises(ValueError, match="extension_probe"):
        generator._render_ts()


@pytest.mark.parametrize("source", ["missing_field", "extension_signals", "waf_sig_ind", ""])
def test_virtual_csv_source_must_be_a_logged_field(monkeypatch: pytest.MonkeyPatch, source: str) -> None:
    field = catalog._v("extension_signals", "Extension signals", "CSV source.", csv_source_field=source)
    monkeypatch.setattr(catalog, "LOG_FIELD_CATALOG", catalog._CatalogList([*catalog.LOG_FIELD_CATALOG, field]))

    with pytest.raises(ValueError, match="extension_signals"):
        catalog._validate_virtual_csv_sources()


@pytest.mark.parametrize("source", ["status", "edge_score_l1", "timestamp"])
def test_virtual_csv_source_must_have_a_cloud_string_column(monkeypatch: pytest.MonkeyPatch, source: str) -> None:
    field = catalog._v("extension_signals", "Extension signals", "CSV source.", csv_source_field=source)
    monkeypatch.setattr(catalog, "LOG_FIELD_CATALOG", catalog._CatalogList([*catalog.LOG_FIELD_CATALOG, field]))
    with pytest.raises(ValueError, match="extension_signals"):
        catalog._validate_virtual_csv_sources()


@pytest.mark.parametrize(("sql_type", "override"), [("BIGINT", "VARCHAR"), ("VARCHAR", "BIGINT")])
def test_virtual_csv_source_rejects_mismatched_compute_and_query_types(
    monkeypatch: pytest.MonkeyPatch, sql_type: str, override: str
) -> None:
    source = catalog._to_catalog_entry(
        catalog.LogField(
            semantic=catalog.Semantic(
                code="extension_count",
                label="Extension count",
                group=catalog.Group.A,
                storage_kind=catalog.SqlType(sql_type),
                description="Synthetic input.",
                query_type=override,
            ),
            capture=catalog.Capture(vcl='"extension_count":1', wire_slot=77, typical_bytes=1),
        )
    )
    field = catalog._v("extension_signals", "Extension signals", "CSV source.", csv_source_field="extension_count")
    monkeypatch.setattr(catalog, "LOG_FIELD_CATALOG", catalog._CatalogList([*catalog.LOG_FIELD_CATALOG, source, field]))
    with pytest.raises(ValueError, match="extension_signals"):
        catalog._validate_virtual_csv_sources()


def test_virtual_csv_source_rejects_cycles(monkeypatch: pytest.MonkeyPatch) -> None:
    first = catalog._v("extension_first", "First", "CSV source.", csv_source_field="extension_second")
    second = catalog._v("extension_second", "Second", "CSV source.", csv_source_field="extension_first")
    monkeypatch.setattr(catalog, "LOG_FIELD_CATALOG", catalog._CatalogList([*catalog.LOG_FIELD_CATALOG, first, second]))

    with pytest.raises(ValueError, match="extension_first"):
        catalog._validate_virtual_csv_sources()


@pytest.mark.parametrize("source", ["edge_score_reason", "waf_sig"])
def test_virtual_csv_field_cannot_shadow_system_source(monkeypatch: pytest.MonkeyPatch, source: str) -> None:
    field = catalog._v("edge_score_reason", "Extension signals", "CSV source.", csv_source_field=source)
    monkeypatch.setattr(catalog, "LOG_FIELD_CATALOG", catalog._CatalogList([*catalog.LOG_FIELD_CATALOG, field]))
    with pytest.raises(ValueError, match="edge_score_reason"):
        catalog._validate_virtual_csv_sources()


def test_virtual_csv_field_cannot_shadow_logged_field(monkeypatch: pytest.MonkeyPatch) -> None:
    field = catalog._v("url", "Extension signals", "CSV source.", csv_source_field="waf_sig")
    monkeypatch.setattr(catalog, "LOG_FIELD_CATALOG", catalog._CatalogList([*catalog.LOG_FIELD_CATALOG, field]))
    with pytest.raises(ValueError, match="url"):
        catalog._validate_virtual_csv_sources()


def test_invalid_virtual_csv_source_rejects_catalog_import(monkeypatch: pytest.MonkeyPatch) -> None:
    from backend.core import system_custom_fields

    monkeypatch.setattr(
        system_custom_fields,
        "_SCORING_CUSTOM_FIELDS",
        [field for field in system_custom_fields._SCORING_CUSTOM_FIELDS if field["name"] != "edge_score_reason"],
    )
    with pytest.raises(ValueError, match="edge_score_reason_ind"):
        runpy.run_path(str(ROOT / "backend" / "core" / "catalog.py"))


@pytest.mark.parametrize("name", ["extension_route", "extension_agent"])
def test_categorical_declaration_reaches_existing_summary_plan(monkeypatch: pytest.MonkeyPatch, name: str) -> None:
    slot = max(entry["wire_slot"] for entry in catalog.LOG_FIELD_CATALOG if entry.get("wire_slot") is not None) + 1
    field = catalog._to_catalog_entry(
        catalog.LogField(
            semantic=catalog.Semantic(
                code=name,
                label=name,
                group=catalog.Group.A,
                storage_kind=catalog.SqlType.VARCHAR,
                description="Synthetic category.",
            ),
            capture=catalog.Capture(vcl=f'"{name}":"x"', wire_slot=slot),
            cloud=catalog.Cloud(categorical_rollup="categorical_count_v1"),
        )
    )
    monkeypatch.setattr(catalog, "LOG_FIELD_CATALOG", catalog._CatalogList([*catalog.LOG_FIELD_CATALOG, field]))
    fields = catalog.get_cloud_summary_fields()
    assert name in fields
    plan = catalog.get_cloud_summary_plan()
    assert name not in plan["summary_fields"]
    assert plan["categorical_rollups"][name] == {
        "version": 1,
        "kind": "categorical_count",
        "empty": "include",
        "nulls": "omit",
        "coverage": "all_source_markers_v1",
        "position": fields.index(name),
    }


@pytest.mark.parametrize(
    "change",
    [
        {"categorical_rollup": "unknown"},
        {"categorical_rollup": {"kind": "categorical_count_v1"}},
        {"sql_type": "FLOAT"},
        {"cloud_duckdb_type": "DOUBLE"},
        {"vcl": None},
        {"wire_slot": None},
        {"wire_slot": 255},
    ],
)
def test_categorical_declaration_rejects_unimplementable_semantics(
    monkeypatch: pytest.MonkeyPatch, change: dict[str, Any]
) -> None:
    field = catalog._to_catalog_entry(
        catalog.LogField(
            semantic=catalog.Semantic(
                code="extension_route",
                label="Route",
                group=catalog.Group.A,
                storage_kind=catalog.SqlType.VARCHAR,
                description="Synthetic category.",
            ),
            capture=catalog.Capture(vcl='"extension_route":"x"', wire_slot=77),
        )
    )
    field.update({"categorical_rollup": "categorical_count_v1", **change})
    monkeypatch.setattr(catalog, "LOG_FIELD_CATALOG", catalog._CatalogList([*catalog.LOG_FIELD_CATALOG, field]))
    with pytest.raises(ValueError, match="extension_route.*categorical"):
        catalog.get_cloud_summary_fields()


def test_synthetic_catalog_field_reaches_generated_contracts(monkeypatch: pytest.MonkeyPatch) -> None:
    from scripts import generate_catalog_artifacts as generator

    class MemoryFile:
        def __init__(self, value: str) -> None:
            self.value = value

        def read_text(self, *, encoding: str) -> str:
            return self.value

        def write_text(self, value: str, *, encoding: str) -> None:
            self.value = value

    slot = max(entry["wire_slot"] for entry in catalog.LOG_FIELD_CATALOG if entry.get("wire_slot") is not None) + 1
    field = catalog._to_catalog_entry(
        catalog.LogField(
            semantic=catalog.Semantic(
                code="extension_probe",
                label="Extension Probe",
                group=catalog.Group.A,
                storage_kind=catalog.SqlType.VARCHAR,
                description="Synthetic field.",
            ),
            capture=catalog.Capture(vcl='"extension_probe":"x"', wire_slot=slot, typical_bytes=16),
            cloud=catalog.Cloud(summary=True, card_category="request"),
            presentation=catalog.Presentation(dashboard_category="request"),
        )
    )
    monkeypatch.setattr(catalog, "LOG_FIELD_CATALOG", catalog._CatalogList([*catalog.LOG_FIELD_CATALOG, field]))
    schema = MemoryFile(generator.SCHEMA_PATH.read_text(encoding="utf-8"))
    monkeypatch.setattr(generator, "SCHEMA_PATH", schema)
    definitions = json.loads(generator.CATALOGS_PATH.read_text(encoding="utf-8"))
    definitions["insight_definitions"].append(
        {
            "id": "extension_probe_detector",
            "required_fields": ["extension_probe"],
            "cloud_rollup": {"all": ["ins_ip/ip_win"]},
        }
    )
    monkeypatch.setattr(generator, "CATALOGS_PATH", MemoryFile(json.dumps(definitions)))

    assert any("extension_probe" in error for error in generator._check_schema_contracts())
    original_schema = schema.value
    assert generator._check_schema_contracts()
    assert schema.value == original_schema

    rendered = generator._render_ts()

    def generated(name: str) -> Any:
        value = rendered.split(f"export const {name}:", 1)[1].split(" = ", 1)[1]
        return json.JSONDecoder().raw_decode(value)[0]

    assert generated("GENERATED_CLOUD_WIRE_SLOTS")["extension_probe"] == slot
    assert generated("GENERATED_CLOUD_REQUEST_DUCKDB_TYPES")["extension_probe"] == "VARCHAR"
    assert "extension_probe" in generated("GENERATED_CARD_FIELDS")
    assert "extension_probe" in generated("GENERATED_CLOUD_SUMMARY_FIELDS")
    assert generated("GENERATED_INSIGHT_SUMMARY_CONTRACT")["extension_probe_detector"] == {
        "all": ["ins_ip/ip_win"],
        "required_fields": ["extension_probe"],
    }


@pytest.mark.parametrize("category_key", ["cloud_card_category", "dashboard_category"])
@pytest.mark.parametrize("category", ["requset", ""])
def test_generator_rejects_unknown_card_category(
    monkeypatch: pytest.MonkeyPatch, category_key: str, category: str
) -> None:
    from scripts import generate_catalog_artifacts as generator

    slot = max(entry["wire_slot"] for entry in catalog.LOG_FIELD_CATALOG if entry.get("wire_slot") is not None) + 1
    field = catalog._to_catalog_entry(
        catalog.LogField(
            semantic=catalog.Semantic(
                code="extension_probe",
                label="Extension Probe",
                group=catalog.Group.A,
                storage_kind=catalog.SqlType.VARCHAR,
                description="Synthetic field.",
            ),
            capture=catalog.Capture(vcl='"extension_probe":"x"', wire_slot=slot),
            cloud=catalog.Cloud(summary=True),
        )
    )
    field[category_key] = category
    monkeypatch.setattr(catalog, "LOG_FIELD_CATALOG", catalog._CatalogList([*catalog.LOG_FIELD_CATALOG, field]))
    with pytest.raises(ValueError, match=f"extension_probe.*{category_key}.*{category}"):
        generator._render_ts()
    if category_key == "cloud_card_category":
        with pytest.raises(ValueError, match=f"extension_probe.*{category_key}.*{category}"):
            catalog.get_cloud_summary_fields()


def test_cloud_only_card_reaches_ui_with_generated_edition_restriction(monkeypatch: pytest.MonkeyPatch) -> None:
    from scripts import generate_catalog_artifacts as generator

    field = catalog._to_catalog_entry(
        catalog.LogField(
            semantic=catalog.Semantic(
                code="extension_cloud_card",
                label="Cloud Card",
                group=catalog.Group.A,
                storage_kind=catalog.SqlType.VARCHAR,
                description="Synthetic logged field.",
            ),
            capture=catalog.Capture(vcl='"extension_cloud_card":"x"', wire_slot=77),
            cloud=catalog.Cloud(card_category="request", dashboard_cloud_only=True),
        )
    )
    monkeypatch.setattr(catalog, "LOG_FIELD_CATALOG", catalog._CatalogList([*catalog.LOG_FIELD_CATALOG, field]))
    rendered = generator._render_ts()

    def generated(name: str) -> Any:
        value = rendered.split(f"export const {name}:", 1)[1].split(" = ", 1)[1]
        return json.JSONDecoder().raw_decode(value)[0]

    ui = generated("GENERATED_UI_CARD_CATEGORIES")
    assert "extension_cloud_card" in next(category["cardIds"] for category in ui if category["id"] == "request")
    assert "extension_cloud_card" in generated("GENERATED_TOP_N_CARD_IDS")
    assert generated("GENERATED_CLOUD_ONLY_CARD_IDS") == ["extension_cloud_card"]


@pytest.mark.parametrize("value", [0, "", None])
def test_cloud_only_card_rejects_nonboolean_falsy_declarations(value: Any) -> None:
    with pytest.raises(ValueError, match="dashboard_cloud_only must be a boolean"):
        catalog.Cloud(card_category="request", dashboard_cloud_only=value)


@pytest.mark.parametrize(("vcl", "category"), [('"x":"y"', None), (None, "request")])
def test_cloud_only_card_requires_logged_cloud_card(
    monkeypatch: pytest.MonkeyPatch, vcl: str | None, category: str | None
) -> None:
    field = catalog._to_catalog_entry(
        catalog.LogField(
            semantic=catalog.Semantic(
                code="extension_cloud_card",
                label="Card",
                group=catalog.Group.A,
                storage_kind=catalog.SqlType.VARCHAR,
                description="Synthetic field.",
            ),
            capture=catalog.Capture(vcl=vcl, wire_slot=77 if vcl is not None else None),
            cloud=catalog.Cloud(card_category=category),
        )
    )
    field["dashboard_cloud_only"] = True
    monkeypatch.setattr(catalog, "LOG_FIELD_CATALOG", catalog._CatalogList([*catalog.LOG_FIELD_CATALOG, field]))
    with pytest.raises(ValueError, match="extension_cloud_card.*requires a logged Cloud card"):
        catalog.get_ui_card_categories()


@pytest.mark.parametrize(
    ("group", "vcl"),
    [
        ("METRICS", '"x":"y"'),
        ("INTERNAL", '"x":"y"'),
        ("VIRTUAL", '"x":"y"'),
        ("custom", '"x":"y"'),
        ("A", ""),
    ],
)
def test_cloud_only_card_rejects_non_loggable_fields(monkeypatch: pytest.MonkeyPatch, group: str, vcl: str) -> None:
    field = catalog._to_catalog_entry(
        catalog.LogField(
            semantic=catalog.Semantic(
                code="extension_cloud_card",
                label="Card",
                group=catalog.Group.A,
                storage_kind=catalog.SqlType.VARCHAR,
                description="Synthetic field.",
            ),
            capture=catalog.Capture(vcl=vcl, wire_slot=77),
            cloud=catalog.Cloud(card_category="request"),
        )
    )
    field["group"] = group
    field["dashboard_cloud_only"] = True
    monkeypatch.setattr(catalog, "LOG_FIELD_CATALOG", catalog._CatalogList([*catalog.LOG_FIELD_CATALOG, field]))
    with pytest.raises(ValueError, match="extension_cloud_card.*requires a logged Cloud card"):
        catalog.get_ui_card_categories()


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


SHIPPED_MAX_WIRE_SLOT = 76


def test_shipped_wire_slot_identities_are_immutable() -> None:
    shipped = tuple(
        (
            "timestamp ts_ms ip status elapsed cache resp_bytes host url method proto ua referer "
            "req_bytes req_header_bytes resp_header_content_encoding ttl age hits digest pop backend "
            "edge ttfb server_region is_ipv6 conn_requests tls country city region lat lon metro "
            "asn tcp_rtt transport ploss rtt_min rtt_var retrans bw c_speed c_type delivery_rate "
            "data_segs_out ja3 ja4 tls_ciphers_sha p_type p_desc waf waf_resp waf_ms waf_sig "
            "waf_req_id q_rtt q_rtt_var q_lost q_cwnd ottfb ottlb oconnect_ms ost obytes oip "
            "oretries rid prid io_input_bytes io_output_bytes io_input_format io_output_format "
            "sample_prob trace_id span_id tls_cipher"
        ).split()
    )
    actual = {f["wire_slot"]: f["id"] for f in catalog.LOG_FIELD_CATALOG if f["vcl"] is not None}
    assert tuple(actual.get(slot) for slot in range(len(shipped))) == shipped


def test_legacy_shipped_wire_slots_guards_tail_after_76() -> None:
    max_slot = max(int(f["wire_slot"]) for f in catalog.LOG_FIELD_CATALOG if f["vcl"] is not None)
    convert_rs = (ROOT / "compute" / "cloud" / "src" / "ingest" / "convert.rs").read_text(encoding="utf-8")
    m = re.search(r"const LEGACY_SHIPPED_WIRE_SLOTS:\s*&\[usize\]\s*=\s*&\[([^\]]+)\]", convert_rs)
    assert m is not None
    legacy_slots = [int(x.strip()) for x in m.group(1).split(",") if x.strip()]
    assert legacy_slots == sorted(set(legacy_slots))
    assert {56, 73, 76} <= set(legacy_slots)
    assert max(legacy_slots) <= max_slot
    if max_slot > SHIPPED_MAX_WIRE_SLOT:
        assert max_slot in legacy_slots, (
            f"New shipped logged slot {max_slot} > {SHIPPED_MAX_WIRE_SLOT} requires adding {max_slot} to LEGACY_SHIPPED_WIRE_SLOTS"
        )


def test_request_log_schema_ends_with_custom_fields_and_matches_types() -> None:
    contract = json.loads((ROOT / "catalog_data" / "request_log_schema.json").read_text(encoding="utf-8"))
    shared = contract["shared"]
    assert shared[-1]["name"] == "custom_fields"
    shared_by_name = {col["name"]: col["type"] for col in shared}
    cloud_by_name = {col["name"]: col["type"] for col in contract["extensions"]["cloud"]}
    for entry in catalog.LOG_FIELD_CATALOG:
        if entry["vcl"] is None:
            continue
        fid = str(entry["id"])
        schema_type = shared_by_name.get(fid) or cloud_by_name.get(fid)
        expected_type = "TIMESTAMPTZ" if fid == "timestamp" else catalog._sql_type_to_duckdb(entry)
        assert schema_type == expected_type, f"Type mismatch for {fid}: {schema_type} vs {expected_type}"


def test_generator_fixtures_check_passes() -> None:
    import subprocess
    import sys

    proc = subprocess.run(
        [sys.executable, str(ROOT / "compute" / "cloud" / "tools" / "generator_fixtures.py"), "--check"],
        capture_output=True,
        text=True,
        check=False,
    )
    assert proc.returncode == 0, proc.stderr + proc.stdout


def test_high_scale_derived_sets_and_pii_parity() -> None:
    from backend.core import share_db
    from backend.high_scale import pipe_compiler
    from backend.models.analytics.security import SecurityAggregatesResponse
    from backend.repositories.utils.response_shaping import domains

    assert hs_common._BOOLEAN_DIMENSIONS == catalog.get_boolean_field_ids()
    assert hs_common._BOOLEAN == catalog.get_boolean_field_ids()
    assert hs_common._ROUNDED_INT_DIMENSIONS == catalog.get_rounded_int_field_ids()
    assert hs_common._ROUNDED == catalog.get_rounded_int_field_ids()
    assert hs_common._INT_CARD_FIELDS == catalog.get_int_card_field_ids()
    assert hs_common._VIRTUAL_CSV_COLUMNS == catalog.get_virtual_csv_columns()
    assert hs_common._VCL_ENUM_DECODE_MAP == catalog.get_vcl_enum_decode_map()
    assert (
        catalog.get_numeric_query_columns() | {"metric_value", "error_line", "error_col"}
    ) == pipe_compiler._NUMERIC_PIPE_COLUMNS

    assert catalog.get_catalog_pii_field_ids("ip") <= share_db.PII_IP_KEYS
    assert catalog.get_catalog_pii_field_ids("session") <= share_db.PII_SESSION_KEYS
    assert catalog.get_catalog_pii_field_ids("ip") <= catalog.get_ip_pii_fields()
    assert catalog.get_catalog_pii_field_ids("session") <= catalog.get_session_pii_fields()

    default_secs = {name for name, _ in domains.SECURITY_SECTION_DEFAULTS}
    assert default_secs <= set(SecurityAggregatesResponse.model_fields)
    assert set(domains.SECURITY_EMPTY_CORE_SECTIONS) <= default_secs


def test_system_feature_fields_in_request_log_schema() -> None:
    import json

    req_schema = json.loads((ROOT / "catalog_data" / "request_log_schema.json").read_text(encoding="utf-8"))
    by_name = {col["name"]: col for col in req_schema["shared"]}
    for cf in catalog.get_system_feature_custom_fields():
        name = cf["name"]
        assert name in by_name, f"System feature field {name!r} missing from catalog_data/request_log_schema.json"
        expected = catalog._sql_type_to_duckdb(cf)
        actual = by_name[name]["type"]
        if name in {"edge_score_l1", "edge_score_l2"}:
            assert actual in {"BIGINT", "DOUBLE"}
        else:
            assert actual == expected, f"Type mismatch for {name!r} in request_log_schema.json"


def test_security_breakdown_specs_match_cloud_engine() -> None:
    from typing import get_args

    from backend.high_scale.security import SECURITY_BREAKDOWN_SPECS
    from backend.models.analytics.security import SecurityAggregatesResponse, SecuritySectionName

    security_breakdowns = json.loads((ROOT / "catalog_data" / "security_breakdowns.json").read_text(encoding="utf-8"))
    spec_rows = security_breakdowns["specs"]
    security_ts = (ROOT / "frontend" / "lib" / "cloud-engine" / "security.ts").read_text(encoding="utf-8")
    bots_cfg_ts = (ROOT / "frontend" / "app" / "security" / "_sections" / "botsSectionConfig.tsx").read_text(
        encoding="utf-8"
    )
    assert "SECURITY_SHARED_BREAKDOWN_SPECS" in security_ts
    assert "toCloudBreakdownSpec" in security_ts
    assert "Object.fromEntries" in security_ts

    assert set(SECURITY_BREAKDOWN_SPECS) == {row["section"] for row in spec_rows}
    assert set(SECURITY_BREAKDOWN_SPECS) <= set(SecurityAggregatesResponse.model_fields)
    assert set(SECURITY_BREAKDOWN_SPECS) <= set(get_args(SecuritySectionName))

    opt_in_cards_m = re.search(r"OPT_IN_UI_METADATA:[^=]*=\s*\{(.*?)\n\}", bots_cfg_ts, re.S)
    assert opt_in_cards_m is not None, "OPT_IN_UI_METADATA not found in botsSectionConfig.tsx"
    card_sections = set(re.findall(r"^\s{2}([a-z_][a-z0-9_]*):\s*\{", opt_in_cards_m.group(1), re.M))
    for row in spec_rows:
        if row.get("opt_in_field"):
            assert row["section"] in card_sections


def test_cmcd_json_matches_python_cmcd_fields() -> None:
    import json

    from backend.provision.cmcd_fields import _CMCD_CUSTOM_FIELDS

    cmcd_json = json.loads((ROOT / "compute" / "cloud" / "src" / "logging" / "cmcd.json").read_text(encoding="utf-8"))
    by_name = {f["name"]: f for f in cmcd_json["fields"]}
    assert [f["name"] for f in cmcd_json["fields"]] == [f["name"] for f in _CMCD_CUSTOM_FIELDS]
    for field in _CMCD_CUSTOM_FIELDS:
        item = by_name[field["name"]]
        assert item["vcl_log_expression"] == field["vcl_log_expression"]
        assert item["collection_stage"] == field["collection_stage"]
        assert item["duckdb_type"] == field["sql_type"]
        assert item["value_type"] == field["value_type"]
        assert item["bytes_estimate"] == field["bytes_estimate"]
        assert item["enabled"] == field["enabled"]


def test_widget_prerequisites_reference_real_logged_catalog_fields() -> None:
    catalogs = json.loads((ROOT / "catalog_data" / "catalogs.json").read_text(encoding="utf-8"))
    raw_widgets = catalogs.get("widgets")
    assert isinstance(raw_widgets, dict) and raw_widgets

    logged_ids = {f["id"] for f in catalog.LOG_FIELD_CATALOG if f.get("vcl") is not None}
    group_labels = catalog.get_field_group_labels()
    prereqs = catalog.get_widget_prereqs()
    assert set(prereqs) == set(raw_widgets)

    for widget_id, spec in prereqs.items():
        req_all = spec.get("required_fields", [])
        req_any = spec.get("required_any_fields", [])
        assert req_all or req_any, f"{widget_id} must require at least one field"
        for field_id in [*req_all, *req_any]:
            assert field_id in logged_ids, f"{widget_id} references unknown/unlogged field {field_id!r}"
        for group_id in spec.get("required_groups", []):
            assert group_id in group_labels, f"{widget_id} references unknown group {group_id!r}"


@pytest.mark.parametrize(
    "bad_widgets",
    [
        {"bad_unknown": {"required_fields": ["nonexistent_field"]}},
        {"bad_virtual": {"required_fields": ["_bot_name"]}},
        {"bad_empty": {"required_fields": []}},
        {"bad_no_reqs": {"prereq_message": "missing fields"}},
        {"bad_key": {"required_fields": ["ttfb"], "extra_key": True}},
    ],
)
def test_widget_prerequisites_reject_invalid_specs(bad_widgets: dict[str, Any]) -> None:
    with pytest.raises(ValueError):
        catalog.get_widget_prereqs(bad_widgets)


def test_generated_ts_exports_widget_prereqs_and_group_labels() -> None:
    from scripts import generate_catalog_artifacts as generator

    rendered = generator._render_ts()
    group_labels, _ = json.JSONDecoder().raw_decode(
        rendered.split("export const GENERATED_FIELD_GROUP_LABELS: Record<string, string> = ", 1)[1]
    )
    widget_prereqs, _ = json.JSONDecoder().raw_decode(
        rendered.split("export const GENERATED_WIDGET_PREREQS: Record<string, GeneratedWidgetPrereq> = ", 1)[1]
    )
    assert group_labels == catalog.get_field_group_labels()
    assert widget_prereqs == catalog.get_widget_prereqs()
    assert "export function areCatalogRequirementsMet(" in rendered
