"""Generate frontend catalog metadata and verify request_log_schema completeness."""

from __future__ import annotations

import argparse
import json
import re
import sys
from pathlib import Path
from typing import Any

ROOT = Path(__file__).resolve().parents[1]
if str(ROOT) not in sys.path:
    sys.path.insert(0, str(ROOT))

from backend.core import catalog  # noqa: E402

SCHEMA_PATH = ROOT / "catalog_data" / "request_log_schema.json"
CATALOGS_PATH = ROOT / "catalog_data" / "catalogs.json"
SOURCE_MARKER_METADATA_PATH = ROOT / "compute" / "cloud" / "src" / "logging" / "source_marker_metadata.json"
TS_PATH = ROOT / "frontend" / "lib" / "generated" / "catalogMeta.generated.ts"
CAPABILITIES_PATH = ROOT / "catalog_data" / "capabilities.json"
CAPABILITIES_TS_PATH = ROOT / "frontend" / "lib" / "generated" / "capabilities.generated.ts"
CAPABILITIES_RUST_PATH = ROOT / "compute" / "cloud" / "src" / "capabilities_generated.rs"
REQUEST_SCHEMA_SQL_PATH = ROOT / "backend" / "high_scale" / "sql" / "request_schema.sql"
RUM_SCHEMA_PATH = ROOT / "catalog_data" / "rum_schema.json"
RUM_SCHEMA_TS_PATH = ROOT / "frontend" / "lib" / "generated" / "rumSchema.generated.ts"
SECURITY_BREAKDOWNS_PATH = ROOT / "catalog_data" / "security_breakdowns.json"
SECURITY_BREAKDOWNS_TS_PATH = ROOT / "frontend" / "lib" / "cloud-engine" / "security-breakdowns.ts"
_CF_MAT_BLOCK_RE = re.compile(r"(?ms)^-- CF_MATERIALIZED_BEGIN\n.*?^-- CF_MATERIALIZED_END$")


def _schema_target_type(entry: dict[str, Any]) -> str:
    if entry.get("id") == "timestamp":
        return "TIMESTAMPTZ"
    return catalog._sql_type_to_duckdb(entry)


def _insight_summary_contract(definitions: list[dict[str, Any]], known_fields: set[str]) -> dict[str, Any]:
    allowed = {
        "all",
        "window_all",
        "any",
        "uncut",
        "extra_fields",
        "exclude_fields",
        "initially_deferred",
        "schema_unevaluated",
        "raw_only",
        "window_only",
        "retain_if_missing",
    }
    seen_ids: set[str] = set()
    for definition in definitions:
        detector_id = definition.get("id")
        if not isinstance(detector_id, str) or not detector_id:
            raise ValueError("insight id must be a non-empty string")
        if detector_id in seen_ids:
            raise ValueError(f"{detector_id}: duplicate insight id")
        seen_ids.add(detector_id)
        if "result_limit" in definition:
            limit = definition["result_limit"]
            if isinstance(limit, bool) or not isinstance(limit, int) or limit <= 0:
                raise ValueError(f"{detector_id}: result_limit must be a positive integer")
        required_fields = definition.get("required_fields")
        if not isinstance(required_fields, list) or not all(
            isinstance(field, str) and field for field in required_fields
        ):
            raise ValueError(f"{detector_id}: required_fields must be a list of non-empty strings")
        if "cloud_rollup" not in definition:
            raise ValueError(f"{definition['id']}: missing cloud_rollup metadata")
        spec = definition["cloud_rollup"]
        if not isinstance(spec, dict):
            raise ValueError(f"{definition['id']}: cloud_rollup must be an object")
        invalid_keys = set(spec) - allowed
        if invalid_keys:
            raise ValueError(f"{definition['id']}: unsupported cloud_rollup keys: {sorted(invalid_keys)}")
        for key in ("initially_deferred", "schema_unevaluated", "raw_only", "window_only"):
            if key in spec and not isinstance(spec[key], bool):
                raise ValueError(f"{definition['id']}: {key} must be a boolean")
        if "retain_if_missing" in spec and spec["retain_if_missing"] not in ("coverage", "required_fields"):
            raise ValueError(f"{definition['id']}: invalid retain_if_missing")
        for key in ("all", "window_all", "uncut", "extra_fields", "exclude_fields"):
            if key in spec and (
                not isinstance(spec[key], list) or not all(isinstance(value, str) and value for value in spec[key])
            ):
                raise ValueError(f"{definition['id']}: {key} must be a list of non-empty strings")
        if "any" in spec and (
            not isinstance(spec["any"], list)
            or not spec["any"]
            or not all(
                isinstance(choice, dict)
                and set(choice) == {"field", "group"}
                and all(isinstance(value, str) and value for value in choice.values())
                for choice in spec["any"]
            )
        ):
            raise ValueError(f"{definition['id']}: any must contain field and group strings")
        alternatives = definition.get("required_any_fields", [])
        if "required_any_fields" in definition and (
            not isinstance(alternatives, list) or not alternatives or not all(isinstance(f, str) for f in alternatives)
        ):
            raise ValueError(f"{definition['id']}: invalid required_any_fields")
        if (
            alternatives
            and (not spec.get("raw_only") or "any" in spec)
            and set(alternatives) != {choice["field"] for choice in spec.get("any", [])}
        ):
            raise ValueError(f"{definition['id']}: summary choices do not match required_any_fields")
        if set(spec.get("exclude_fields", [])) - set(definition["required_fields"]):
            raise ValueError(f"{definition['id']}: excluded fields must be required by the insight")
        fields = [
            *definition["required_fields"],
            *alternatives,
            *spec.get("extra_fields", []),
            *spec.get("exclude_fields", []),
            *(choice["field"] for choice in spec.get("any", [])),
        ]
        unknown = set(fields) - known_fields
        if unknown:
            raise ValueError(f"{definition['id']}: unknown cloud_rollup fields: {sorted(unknown)}")
    return {
        definition["id"]: {
            **{
                key: value
                for key, value in definition["cloud_rollup"].items()
                if key not in {"extra_fields", "exclude_fields"}
            },
            "required_fields": [
                field
                for field in [*definition["required_fields"], *definition["cloud_rollup"].get("extra_fields", [])]
                if field not in definition["cloud_rollup"].get("exclude_fields", [])
            ],
        }
        for definition in definitions
        if "cloud_rollup" in definition
    }


def _cloud_column_type(raw_type: str) -> str:
    return raw_type if raw_type in ("BIGINT", "DOUBLE", "BOOLEAN") else "VARCHAR"


def _render_ts() -> str:
    definitions = json.loads(CATALOGS_PATH.read_text(encoding="utf-8"))["insight_definitions"]
    source_marker_bit = json.loads(SOURCE_MARKER_METADATA_PATH.read_text(encoding="utf-8"))[
        "complete_probability_v2_bit"
    ]
    if source_marker_bit != 255:
        raise ValueError("complete-probability marker must use the reserved 32-byte bitmap bit")
    schema_contract = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))
    known_fields = {str(entry["id"]) for entry in catalog.LOG_FIELD_CATALOG}
    known_fields.update(
        str(col["name"])
        for col in [*schema_contract.get("shared", []), *schema_contract.get("extensions", {}).get("cloud", [])]
    )
    insight_summary_contract = _insight_summary_contract(definitions, known_fields)
    ui_cats = catalog.get_ui_card_categories()
    cloud_only_cards = catalog.get_cloud_only_dashboard_card_ids()
    cloud_cats = catalog.get_cloud_card_categories()
    cloud_ids = [fid for cat in cloud_cats for fid in cat["cardIds"]]
    by_id = {str(entry["id"]): entry for entry in catalog.LOG_FIELD_CATALOG}
    cloud_wire_slots = {
        str(entry["id"]): entry["wire_slot"]
        for entry in catalog.LOG_FIELD_CATALOG
        if isinstance(entry.get("wire_slot"), int)
    }
    duckdb_types = catalog.get_catalog_duckdb_types()
    cloud_duckdb_types = {k: _cloud_column_type(v) for k, v in duckdb_types.items() if k not in ("timestamp", "ts_ms")}
    request_duckdb_types: dict[str, str] = {}
    for col in [*schema_contract.get("shared", []), *schema_contract.get("extensions", {}).get("cloud", [])]:
        name = str(col["name"])
        raw_t = str(col["type"]).upper()
        if name in ("timestamp", "ts_ms") or raw_t.startswith("MAP("):
            continue
        norm_t = _cloud_column_type(raw_t)
        request_duckdb_types[name] = norm_t
        for alias in col.get("aliases", []):
            if alias != "event_timestamp":
                request_duckdb_types.setdefault(str(alias), norm_t)
    for k, v in cloud_duckdb_types.items():
        request_duckdb_types[k] = v

    card_labels = {fid: str(by_id[fid]["label"]) for fid in cloud_ids if fid in by_id}
    boolean_cards = [fid for fid in cloud_ids if cloud_duckdb_types.get(fid) == "BOOLEAN"]
    number_cards = [fid for fid in cloud_ids if cloud_duckdb_types.get(fid) in ("BIGINT", "DOUBLE")]
    common_filter_ids = catalog.get_common_filter_field_ids()
    excluded_filter_picker_ids = catalog.get_excluded_filter_picker_field_ids()
    loggable_group_ids = [
        gid for gid in catalog.GROUP_INFO if isinstance(gid, str) and gid not in ("METRICS", "VIRTUAL", "INTERNAL")
    ]
    cloud_summary_fields = catalog.get_cloud_summary_fields()
    cloud_ip_sketch_fields = catalog.get_cloud_ip_sketch_fields()
    virtual_field_ids = catalog.get_virtual_field_ids()
    virtual_csv_columns = catalog.get_virtual_csv_columns()
    virtual_field_prereqs = catalog.get_virtual_field_prereqs()
    field_group_labels = catalog.get_field_group_labels()
    widget_prereqs = catalog.get_widget_prereqs()
    canonical_system_field_names = sorted(catalog.get_canonical_system_field_names())
    system_field_prefixes = list(catalog.SYSTEM_CUSTOM_FIELD_PREFIXES)
    top_n_card_ids = catalog.get_top_n_dashboard_card_ids()
    default_off_ids = catalog.get_default_off_field_ids()
    numeric_query_columns = sorted(catalog.get_numeric_query_columns())
    ip_pii_fields = sorted(catalog.get_ip_pii_fields())
    session_pii_fields = sorted(catalog.get_session_pii_fields())

    from backend.high_scale import rum as hs_rum
    from backend.provision.session_scoring.orchestrate import _SCORING_CUSTOM_FIELDS

    rum_filter_columns = sorted(hs_rum._SHARED_FILTER_COLUMNS)
    rum_query_schemas = _build_rum_query_schemas()
    column_alias_groups = [
        [str(col["name"]), *[str(alias) for alias in col["aliases"]]]
        for col in [*schema_contract.get("shared", []), *schema_contract.get("extensions", {}).get("cloud", [])]
        if col.get("aliases")
    ]

    scoring_attach_fields = [
        {
            "name": str(f["name"]),
            "label": str(f["label"]),
            "description": str(f["description"]),
            "vcl_log_expression": str(f["vcl_log_expression"]),
            "collection_stage": str(f.get("collection_stage", "deliver")),
            "sql_type": str(f.get("sql_type", "VARCHAR")),
            "duckdb_type": str(f.get("sql_type", "VARCHAR")),
            "value_type": str(f.get("value_type", "string")),
            "bytes_estimate": int(f.get("bytes_estimate", 16)),
            "filterable": True,
            "show_in_dashboard": False,
            "show_in_logs": True,
        }
        for f in _SCORING_CUSTOM_FIELDS
    ]

    lines = [
        "// Generated by scripts/generate_catalog_artifacts.py from backend/core/catalog.py. Do not edit.",
        "",
        "export type GeneratedDuckDBColumnType = 'BIGINT' | 'DOUBLE' | 'BOOLEAN' | 'VARCHAR';",
        "",
        "export type GeneratedInsightSummaryRequirement = { all?: string[]; window_all?: string[]; any?: { group: string; field: string }[]; uncut?: string[]; required_fields: string[]; initially_deferred?: boolean; schema_unevaluated?: boolean; raw_only?: boolean; window_only?: boolean; retain_if_missing?: 'coverage' | 'required_fields' };",
        "",
        f"export const GENERATED_INSIGHT_SUMMARY_CONTRACT: Record<string, GeneratedInsightSummaryRequirement> = {json.dumps(insight_summary_contract, indent=2)};",
        "",
        f"export const GENERATED_CLOUD_WIRE_SLOTS: Record<string, number> = {json.dumps(cloud_wire_slots, indent=2)};",
        f"export const GENERATED_SOURCE_MARKER_COMPLETE_PROBABILITY_V2_BIT = {source_marker_bit};",
        "",
        "export type GeneratedCardTint = { bg: string; border: string; dot: string };",
        "",
        "export type GeneratedCardCategory = {",
        "  id: string;",
        "  label: string;",
        "  cardIds: string[];",
        "  tint: GeneratedCardTint;",
        "};",
        "",
        "export type GeneratedVirtualFieldPrereqs = { required_fields?: string[]; required_any_fields?: string[]; requires_capability?: string; prereq_message?: string; filter_label?: string };",
        "",
        "export type GeneratedWidgetPrereq = { required_fields?: string[]; required_any_fields?: string[]; required_groups?: string[]; prereq_message?: string };",
        "",
        "export type GeneratedScoringAttachField = {",
        "  name: string;",
        "  label: string;",
        "  description: string;",
        "  vcl_log_expression: string;",
        "  collection_stage: string;",
        "  sql_type: string;",
        "  duckdb_type: string;",
        "  value_type: string;",
        "  bytes_estimate: number;",
        "  filterable: boolean;",
        "  show_in_dashboard: boolean;",
        "  show_in_logs: boolean;",
        "};",
        "",
        f"export const GENERATED_UI_CARD_CATEGORIES: GeneratedCardCategory[] = {json.dumps(ui_cats, indent=2)};",
        "",
        f"export const GENERATED_CLOUD_ONLY_CARD_IDS: string[] = {json.dumps(cloud_only_cards, indent=2)};",
        "",
        f"export const GENERATED_CLOUD_CARD_CATEGORIES: GeneratedCardCategory[] = {json.dumps(cloud_cats, indent=2)};",
        "",
        f"export const GENERATED_CARD_LABELS: Record<string, string> = {json.dumps(card_labels, indent=2)};",
        "",
        f"export const GENERATED_CARD_FIELDS: string[] = {json.dumps(cloud_ids, indent=2)};",
        "",
        f"export const GENERATED_COMMON_FILTER_FIELD_IDS: string[] = {json.dumps(common_filter_ids, indent=2)};",
        "",
        f"export const GENERATED_EXCLUDED_FILTER_PICKER_FIELD_IDS: string[] = {json.dumps(excluded_filter_picker_ids, indent=2)};",
        "",
        f"export const GENERATED_BOOLEAN_CARD_FIELDS: string[] = {json.dumps(boolean_cards, indent=2)};",
        "",
        f"export const GENERATED_NUMBER_CARD_FIELDS: string[] = {json.dumps(number_cards, indent=2)};",
        "",
        f"export const GENERATED_CATALOG_DUCKDB_TYPES: Record<string, GeneratedDuckDBColumnType> = {json.dumps(cloud_duckdb_types, indent=2)};",
        "",
        f"export const GENERATED_CLOUD_REQUEST_DUCKDB_TYPES: Record<string, GeneratedDuckDBColumnType> = {json.dumps(request_duckdb_types, indent=2)};",
        "",
        f"export const GENERATED_LOGGABLE_GROUP_IDS: string[] = {json.dumps(loggable_group_ids, indent=2)};",
        "",
        f"export const GENERATED_CLOUD_SUMMARY_FIELDS: string[] = {json.dumps(cloud_summary_fields, indent=2)};",
        "",
        f"export const GENERATED_CLOUD_IP_SKETCH_FIELDS: string[] = {json.dumps(cloud_ip_sketch_fields, indent=2)};",
        "",
        f"export const GENERATED_VIRTUAL_FIELD_IDS: string[] = {json.dumps(virtual_field_ids, indent=2)};",
        "",
        f"export const GENERATED_VIRTUAL_CSV_COLUMNS: Record<string, string> = {json.dumps(virtual_csv_columns, indent=2)};",
        "",
        f"export const GENERATED_VIRTUAL_FIELD_PREREQS: Record<string, GeneratedVirtualFieldPrereqs> = {json.dumps(virtual_field_prereqs, indent=2)};",
        "",
        f"export const GENERATED_FIELD_GROUP_LABELS: Record<string, string> = {json.dumps(field_group_labels, indent=2)};",
        "",
        f"export const GENERATED_WIDGET_PREREQS: Record<string, GeneratedWidgetPrereq> = {json.dumps(widget_prereqs, indent=2)};",
        "",
        "export function areCatalogRequirementsMet(",
        "  prereq: GeneratedWidgetPrereq | string | undefined,",
        "  isFieldActive: (id: string) => boolean,",
        "): boolean {",
        "  const spec = typeof prereq === 'string' ? GENERATED_WIDGET_PREREQS[prereq] : prereq;",
        "  if (!spec) return true;",
        "  const reqAll = spec.required_fields ?? [];",
        "  const reqAny = spec.required_any_fields ?? [];",
        "  return reqAll.every(isFieldActive) && (reqAny.length === 0 || reqAny.some(isFieldActive));",
        "}",
        "",
        f"export const GENERATED_CANONICAL_SYSTEM_FIELD_NAMES: readonly string[] = {json.dumps(canonical_system_field_names, indent=2)};",
        "",
        f"export const GENERATED_SYSTEM_FIELD_PREFIXES: readonly string[] = {json.dumps(system_field_prefixes, indent=2)};",
        "",
        f"export const GENERATED_TOP_N_CARD_IDS: string[] = {json.dumps(top_n_card_ids, indent=2)};",
        "",
        f"export const GENERATED_DEFAULT_OFF_FIELD_IDS: string[] = {json.dumps(default_off_ids, indent=2)};",
        "",
        f"export const GENERATED_NUMERIC_QUERY_COLUMNS: string[] = {json.dumps(numeric_query_columns, indent=2)};",
        "",
        f"export const GENERATED_IP_PII_FIELDS: string[] = {json.dumps(ip_pii_fields, indent=2)};",
        "",
        f"export const GENERATED_SESSION_PII_FIELDS: string[] = {json.dumps(session_pii_fields, indent=2)};",
        "",
        f"export const GENERATED_SCORING_ATTACH_FIELDS: readonly GeneratedScoringAttachField[] = {json.dumps(scoring_attach_fields, indent=2)};",
        "",
        f"export const GENERATED_RUM_FILTER_COLUMNS: readonly string[] = {json.dumps(rum_filter_columns, indent=2)};",
        "",
        f"export const GENERATED_RUM_QUERY_SCHEMAS: Record<'client_vitals' | 'client_errors', {{ name: string; type: string }}[]> = {json.dumps(rum_query_schemas, indent=2)};",
        "",
        f"export const GENERATED_COLUMN_ALIAS_GROUPS: readonly (readonly string[])[] = {json.dumps(column_alias_groups, indent=2)};",
        "",
    ]
    return "\n".join(lines)


def _load_capabilities() -> dict[str, dict[str, Any]]:
    data = json.loads(CAPABILITIES_PATH.read_text(encoding="utf-8"))
    required = {
        "edition",
        "auth_mode",
        "alerts",
        "operational_logs",
        "postgres_metadata_storage",
        "ngwaf_workspaces",
        "sqlite_debug_profiler",
        "fos_multi_service_restore",
        "heartbeat_required",
        "browser_parquet_cache",
        "realtime_error_sse",
        "quarantine_line_evidence",
        "query_engine",
        "inprocess_ingest_scheduler",
        "cdn_proxy_provisioning",
        "native_service_reconcile",
        "min_log_period_seconds",
        "analytics_rollup_first",
        "invitable_roles",
    }
    if set(data) != {"high_scale", "cloud"}:
        raise ValueError("catalog_data/capabilities.json must contain high_scale and cloud profiles")
    for edition, profile in data.items():
        if set(profile) != required or profile["edition"] != edition:
            raise ValueError(f"invalid capability profile: {edition}")
        if profile["query_engine"] not in {"clickhouse", "duckdb_wasm"}:
            raise ValueError(f"invalid query_engine profile: {edition}")
        min_period = profile["min_log_period_seconds"]
        if isinstance(min_period, bool) or not isinstance(min_period, int) or min_period <= 0:
            raise ValueError(f"invalid min_log_period_seconds profile: {edition}")
        if not isinstance(profile["invitable_roles"], list) or not all(
            isinstance(role, str) for role in profile["invitable_roles"]
        ):
            raise ValueError(f"invalid invitable_roles profile: {edition}")
    return data


def _render_capabilities_ts(data: dict[str, dict[str, Any]]) -> str:
    lines = [
        "// Generated by scripts/generate_catalog_artifacts.py from catalog_data/capabilities.json. Do not edit.",
        "",
        "import type { ProductRole } from '@/types/product-role';",
        "",
        "export interface GeneratedBootstrapCapabilities {",
        "  edition: 'high_scale' | 'cloud';",
        "  auth_mode: 'share_passcode_oauth' | 'passkey';",
        "  alerts: boolean;",
        "  operational_logs: boolean;",
        "  postgres_metadata_storage: boolean;",
        "  ngwaf_workspaces: boolean;",
        "  sqlite_debug_profiler: boolean;",
        "  fos_multi_service_restore: boolean;",
        "  heartbeat_required: boolean;",
        "  browser_parquet_cache: boolean;",
        "  realtime_error_sse: boolean;",
        "  quarantine_line_evidence: boolean;",
        "  query_engine: 'clickhouse' | 'duckdb_wasm';",
        "  inprocess_ingest_scheduler: boolean;",
        "  cdn_proxy_provisioning: boolean;",
        "  native_service_reconcile: boolean;",
        "  min_log_period_seconds: number;",
        "  analytics_rollup_first: boolean;",
        "  invitable_roles: ProductRole[];",
        "}",
        "",
    ]
    for name in ("high_scale", "cloud"):
        constant = "HIGH_SCALE" if name == "high_scale" else "CLOUD"
        lines.append(
            f"export const {constant}_CAPABILITIES: GeneratedBootstrapCapabilities = {json.dumps(data[name], indent=2)}"
        )
        lines[-1] += ";"
        lines.append("")
    return "\n".join(lines)


def _render_capabilities_rust(data: dict[str, dict[str, Any]]) -> str:
    lines = [
        "// Generated by scripts/generate_catalog_artifacts.py from catalog_data/capabilities.json. Do not edit.",
        "",
        "#[derive(Clone, Copy)]",
        "pub struct CapabilityProfile {",
        "    pub edition: &'static str,",
        "    pub auth_mode: &'static str,",
        "    pub alerts: bool,",
        "    pub operational_logs: bool,",
        "    pub postgres_metadata_storage: bool,",
        "    pub ngwaf_workspaces: bool,",
        "    pub sqlite_debug_profiler: bool,",
        "    pub fos_multi_service_restore: bool,",
        "    pub heartbeat_required: bool,",
        "    pub browser_parquet_cache: bool,",
        "    pub realtime_error_sse: bool,",
        "    pub quarantine_line_evidence: bool,",
        "    pub query_engine: &'static str,",
        "    pub inprocess_ingest_scheduler: bool,",
        "    pub cdn_proxy_provisioning: bool,",
        "    pub native_service_reconcile: bool,",
        "    pub min_log_period_seconds: u32,",
        "    pub analytics_rollup_first: bool,",
        "    pub invitable_roles: &'static [&'static str],",
        "}",
        "",
    ]
    for name in ("high_scale", "cloud"):
        constant = "HIGH_SCALE" if name == "high_scale" else "CLOUD"
        profile = data[name]
        lines.extend(
            [
                f"pub const {constant}_CAPABILITIES: CapabilityProfile = CapabilityProfile {{",
                f'    edition: "{profile["edition"]}",',
                f'    auth_mode: "{profile["auth_mode"]}",',
            ]
        )
        for field in (
            "alerts",
            "operational_logs",
            "postgres_metadata_storage",
            "ngwaf_workspaces",
            "sqlite_debug_profiler",
            "fos_multi_service_restore",
            "heartbeat_required",
            "browser_parquet_cache",
            "realtime_error_sse",
            "quarantine_line_evidence",
        ):
            lines.append(f"    {field}: {str(profile[field]).lower()},")
        lines.append(f'    query_engine: "{profile["query_engine"]}",')
        for field in (
            "inprocess_ingest_scheduler",
            "cdn_proxy_provisioning",
            "native_service_reconcile",
        ):
            lines.append(f"    {field}: {str(profile[field]).lower()},")
        lines.append(f"    min_log_period_seconds: {profile['min_log_period_seconds']},")
        lines.append(f"    analytics_rollup_first: {str(profile['analytics_rollup_first']).lower()},")
        roles = ", ".join(f'"{role}"' for role in profile["invitable_roles"])
        lines.extend([f"    invitable_roles: &[{roles}],", "};", ""])
    return "\n".join(lines)


def _normalize_rum_query_type(raw_type: str) -> str:
    upper = raw_type.upper()
    if "DATETIME" in upper or "TIMESTAMP" in upper:
        return "timestamp"
    if "FLOAT" in upper or "DOUBLE" in upper:
        return "double"
    if "UINT" in upper or upper == "INT" or upper == "INTEGER":
        return "integer"
    if "BIGINT" in upper:
        return "bigint"
    return "string"


def _load_rum_schema() -> dict[str, Any]:
    contract = json.loads(RUM_SCHEMA_PATH.read_text(encoding="utf-8"))
    if contract.get("version") != "rum-v1":
        raise ValueError("catalog_data/rum_schema.json has an unsupported version")
    tables = contract.get("tables")
    if not isinstance(tables, dict) or set(tables) != {"client_vitals", "client_errors"}:
        raise ValueError("catalog_data/rum_schema.json must define client_vitals and client_errors")
    for table_name, table in tables.items():
        if not isinstance(table, dict):
            raise ValueError(f"{table_name}: RUM schema table must be an object")
        columns = table.get("duckdb_columns")
        if not isinstance(columns, dict) or not columns:
            raise ValueError(f"{table_name}: duckdb_columns must be a non-empty object")
        if any(not isinstance(name, str) or not name for name in columns):
            raise ValueError(f"{table_name}: duckdb column names must be non-empty strings")
        if any(value not in {"BIGINT", "DOUBLE", "BOOLEAN", "VARCHAR"} for value in columns.values()):
            raise ValueError(f"{table_name}: unsupported DuckDB column type")
    return contract


def _build_rum_query_schemas() -> dict[str, list[dict[str, str]]]:
    contract = _load_rum_schema()
    internal_cols = frozenset(
        {
            "service_id",
            "ingest_timestamp",
            "source_object_key",
            "source_object_version",
            "line_ordinal",
            "transform_version",
            "batch_id",
            "publication_state",
        }
    )
    out: dict[str, list[dict[str, str]]] = {}
    for dataset in ("client_vitals", "client_errors"):
        merged: dict[str, str] = {"timestamp": "timestamp"}
        for column in contract["tables"][dataset]["high_scale_columns"]:
            col = str(column["name"])
            col_type = _normalize_rum_query_type(str(column["type"]))
            if col in internal_cols or col == "event_timestamp":
                continue
            merged.setdefault(col, col_type)
        for col, raw_type in contract["tables"][dataset]["duckdb_columns"].items():
            col_type = _normalize_rum_query_type(raw_type)
            merged.setdefault(col, col_type)
        out[dataset] = [{"name": name, "type": typ} for name, typ in merged.items()]
    return out


def _render_rum_schema_ts() -> str:
    contract = _load_rum_schema()
    lines = [
        "// Generated by scripts/generate_catalog_artifacts.py from catalog_data/rum_schema.json. Do not edit.",
        "",
        'export type RumDuckDBColumnType = "BIGINT" | "DOUBLE" | "BOOLEAN" | "VARCHAR";',
        "",
    ]
    for dataset, const_name in (
        ("client_vitals", "RUM_VITALS_COLUMNS"),
        ("client_errors", "RUM_ERRORS_COLUMNS"),
    ):
        lines.append(f"export const {const_name}: Readonly<Record<string, RumDuckDBColumnType>> = {{")
        lines.extend(
            f'  {name}: "{column_type}",' for name, column_type in contract["tables"][dataset]["duckdb_columns"].items()
        )
        lines.append("};")
        lines.append("")
    return "\n".join(lines)


def _ts_single_quoted(value: str) -> str:
    escaped = value.replace("\\", "\\\\").replace("'", "\\'").replace("\n", "\\n").replace("\r", "\\r")
    return f"'{escaped}'"


def _render_security_breakdown_specs() -> str:
    data = json.loads(SECURITY_BREAKDOWNS_PATH.read_text(encoding="utf-8"))
    specs = data.get("specs")
    if not isinstance(specs, list) or not specs:
        raise ValueError("catalog_data/security_breakdowns.json must contain a non-empty 'specs' list")
    lines = ["export const SECURITY_SHARED_BREAKDOWN_SPECS = {"]
    for entry in specs:
        if not isinstance(entry, dict):
            raise ValueError("security breakdown spec must be an object")
        section = str(entry["section"])
        lines.append(f"  {section}: {{")
        lines.append(f"    section: {_ts_single_quoted(section)},")
        lines.append(f"    field: {_ts_single_quoted(str(entry['field']))},")
        lines.append(f"    keyField: {_ts_single_quoted(str(entry['key_field']))},")
        lines.append(f"    keyHeader: {_ts_single_quoted(str(entry['key_header']))},")
        lines.append(f"    filterColumn: {_ts_single_quoted(str(entry['filter_column']))},")
        if "key_max_width_class" in entry:
            lines.append(f"    keyMaxWidthClass: {_ts_single_quoted(str(entry['key_max_width_class']))},")
        lines.append(f"    limit: {int(entry['limit'])},")
        lines.append(f"    includeUniqIp: {str(bool(entry['include_uniq_ip'])).lower()},")
        lines.append(f"    includeSharePct: {str(bool(entry['include_share_pct'])).lower()},")
        lines.append(f"    tieBreakAsc: {str(bool(entry['tie_break_asc'])).lower()},")
        if "require_available_column" in entry:
            lines.append(f"    requireAvailableColumn: {str(bool(entry['require_available_column'])).lower()},")
        lines.append(f"    rejectOnCustomClientIp: {str(bool(entry['reject_on_custom_client_ip'])).lower()},")
        if "opt_in_field" in entry:
            lines.append(f"    optInField: {_ts_single_quoted(str(entry['opt_in_field']))},")
        lines.append("  },")
    lines.append("} as const satisfies Record<string, SharedSecurityBreakdownSpec>;")
    return "\n".join(lines)


def _replace_security_breakdown_specs(ts_text: str) -> str:
    rendered = _render_security_breakdown_specs()
    pattern = re.compile(
        r"export const SECURITY_SHARED_BREAKDOWN_SPECS = \{.*?\n\} as const satisfies Record<string, SharedSecurityBreakdownSpec>;",
        re.S,
    )
    if not pattern.search(ts_text):
        raise ValueError(f"SECURITY_SHARED_BREAKDOWN_SPECS not found in {SECURITY_BREAKDOWNS_TS_PATH}")
    return pattern.sub(lambda _m: rendered, ts_text, count=1)


def _render_cf_materialized_block() -> str:
    from backend.core.clickhouse import client as ch_client

    cf_specs = {**ch_client._SYSTEM_MATERIALIZED_CF_SPECS, **catalog.get_materialized_cf_specs()}
    cols = [f"    `_cf_{key}` {col_type} DEFAULT ''," for key, col_type in sorted(cf_specs.items())]
    return "\n".join(["-- CF_MATERIALIZED_BEGIN", *cols, "-- CF_MATERIALIZED_END"])


def _system_feature_schema_entries() -> list[dict[str, Any]]:
    return [dict(cf, id=str(cf["name"])) for cf in catalog.get_system_feature_custom_fields()]


_COMPAT_SYSTEM_SCHEMA_TYPES: dict[str, set[str]] = {
    "edge_score_l1": {"BIGINT", "DOUBLE"},
    "edge_score_l2": {"BIGINT", "DOUBLE"},
}


def _check_schema_contracts() -> list[str]:
    contract = json.loads(SCHEMA_PATH.read_text(encoding="utf-8"))
    shared = contract["shared"]
    errors: list[str] = []
    if not shared or shared[-1].get("name") != "custom_fields":
        errors.append("catalog_data/request_log_schema.json shared[-1] must be custom_fields")
    by_name = {str(col["name"]): col for col in [*shared, *contract.get("extensions", {}).get("cloud", [])]}
    expected_entries = [
        *[entry for entry in catalog.LOG_FIELD_CATALOG if entry.get("vcl") is not None],
        *_system_feature_schema_entries(),
    ]
    missing = sorted(str(entry["id"]) for entry in expected_entries if str(entry["id"]) not in by_name)
    if missing:
        errors.append("catalog_data/request_log_schema.json missing catalog/system fields: " + ", ".join(missing))
    for entry in expected_entries:
        fid = str(entry["id"])
        if fid not in by_name:
            continue
        expected_type = _schema_target_type(entry)
        actual_type = by_name[fid].get("type")
        allowed_types = _COMPAT_SYSTEM_SCHEMA_TYPES.get(fid, {expected_type})
        if actual_type not in allowed_types:
            errors.append(
                f"request_log_schema.json column {fid!r} has type {actual_type!r}, expected {sorted(allowed_types)}"
            )
    return errors


def main() -> int:
    parser = argparse.ArgumentParser()
    parser.add_argument("--check", action="store_true")
    args = parser.parse_args()

    errors = _check_schema_contracts()
    if errors:
        for err in errors:
            print(err, file=sys.stderr)
        return 1

    rendered_ts = _render_ts()
    capabilities = _load_capabilities()
    rendered_capabilities_ts = _render_capabilities_ts(capabilities)
    rendered_capabilities_rust = _render_capabilities_rust(capabilities)
    sql_text = REQUEST_SCHEMA_SQL_PATH.read_text(encoding="utf-8")
    rendered_rum_schema_ts = _render_rum_schema_ts()
    security_breakdowns_text = SECURITY_BREAKDOWNS_TS_PATH.read_text(encoding="utf-8")
    rendered_security_breakdowns = _replace_security_breakdown_specs(security_breakdowns_text)
    if not _CF_MAT_BLOCK_RE.search(sql_text):
        print(
            f"Missing CF_MATERIALIZED_BEGIN/END markers in {REQUEST_SCHEMA_SQL_PATH.relative_to(ROOT)}", file=sys.stderr
        )
        return 1
    rendered_sql = _CF_MAT_BLOCK_RE.sub(lambda _m: _render_cf_materialized_block(), sql_text, count=1)

    if args.check:
        if not TS_PATH.is_file() or TS_PATH.read_text(encoding="utf-8") != rendered_ts:
            print(f"stale generated catalog artifact: {TS_PATH.relative_to(ROOT)}", file=sys.stderr)
            return 1
        if (
            not CAPABILITIES_TS_PATH.is_file()
            or CAPABILITIES_TS_PATH.read_text(encoding="utf-8") != rendered_capabilities_ts
        ):
            print(f"stale generated capability artifact: {CAPABILITIES_TS_PATH.relative_to(ROOT)}", file=sys.stderr)
            return 1
        if (
            not CAPABILITIES_RUST_PATH.is_file()
            or CAPABILITIES_RUST_PATH.read_text(encoding="utf-8") != rendered_capabilities_rust
        ):
            print(f"stale generated capability artifact: {CAPABILITIES_RUST_PATH.relative_to(ROOT)}", file=sys.stderr)
            return 1
        if sql_text != rendered_sql:
            print(
                f"stale ClickHouse materialized CF columns: {REQUEST_SCHEMA_SQL_PATH.relative_to(ROOT)}",
                file=sys.stderr,
            )
            return 1
        if not RUM_SCHEMA_TS_PATH.is_file() or RUM_SCHEMA_TS_PATH.read_text(encoding="utf-8") != rendered_rum_schema_ts:
            print(f"stale generated RUM schema artifact: {RUM_SCHEMA_TS_PATH.relative_to(ROOT)}", file=sys.stderr)
            return 1
        if security_breakdowns_text != rendered_security_breakdowns:
            print(
                f"stale generated security breakdown specs: {SECURITY_BREAKDOWNS_TS_PATH.relative_to(ROOT)}",
                file=sys.stderr,
            )
            return 1
        return 0

    TS_PATH.parent.mkdir(parents=True, exist_ok=True)
    TS_PATH.write_text(rendered_ts, encoding="utf-8")
    CAPABILITIES_TS_PATH.write_text(rendered_capabilities_ts, encoding="utf-8")
    CAPABILITIES_RUST_PATH.write_text(rendered_capabilities_rust, encoding="utf-8")
    RUM_SCHEMA_TS_PATH.write_text(rendered_rum_schema_ts, encoding="utf-8")
    if sql_text != rendered_sql:
        REQUEST_SCHEMA_SQL_PATH.write_text(rendered_sql, encoding="utf-8")
    if security_breakdowns_text != rendered_security_breakdowns:
        SECURITY_BREAKDOWNS_TS_PATH.write_text(rendered_security_breakdowns, encoding="utf-8")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
