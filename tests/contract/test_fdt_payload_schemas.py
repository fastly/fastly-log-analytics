from __future__ import annotations

import json
from pathlib import Path

import pytest

from scripts import generate_route_catalog as route_gen

ROOT = Path(__file__).resolve().parents[2]
CONTRACTS = ROOT / "catalog_data" / "contracts"
pytestmark = pytest.mark.no_postgres


def _load(name: str) -> dict:
    return json.loads((CONTRACTS / name).read_text(encoding="utf-8"))


def test_fdt_contract_schemas_are_json_documents_with_stable_ids() -> None:
    for name in (
        "provision_reconcile_sse.schema.json",
        "cloud_events.schema.json",
        "routes.schema.json",
    ):
        schema = _load(name)
        assert schema["$schema"] == "https://json-schema.org/draft/2020-12/schema"
        assert schema["$id"].startswith("https://fastly.com/fla/contracts/")


def test_reconcile_schema_covers_every_sse_frame_type() -> None:
    schema = _load("provision_reconcile_sse.schema.json")
    assert set(schema["$defs"]) == {"status", "reconciliation_result", "done", "error"}
    assert {prop for choice in schema["oneOf"] for prop in [choice["$ref"].split("/")[-1]]} == set(schema["$defs"])
    assert {example["type"] for definition in schema["$defs"].values() for example in definition["examples"]} == {
        "status",
        "reconciliation_result",
        "done",
        "error",
    }


def test_cloud_event_schema_covers_every_readiness_event() -> None:
    schema = _load("cloud_events.schema.json")
    assert set(schema["$defs"]) == {"service", "loading", "query", "worker"}
    assert {prop for choice in schema["oneOf"] for prop in [choice["$ref"].split("/")[-1]]} == set(schema["$defs"])
    assert schema["$defs"]["query"]["required"] == [
        "route",
        "search",
        "serviceId",
        "section",
        "id",
        "state",
        "totalRows",
    ]
    assert "rangedFiles" in schema["$defs"]["loading"]["properties"]["progress"]["properties"]
    worker_props = schema["$defs"]["worker"]["properties"]
    for field in (
        "planMs",
        "cacheLookupMs",
        "fetchWaitMs",
        "decodeMs",
        "mergeMs",
        "replanCount",
        "rejectedCount",
        "rejectedReason",
        "rejectedCounts",
        "rejectedKinds",
    ):
        assert field in worker_props
    assert "sampling_untrusted" in worker_props["rejectedReason"]["enum"]
    assert "sampling_untrusted" in worker_props["rejectedCounts"]["properties"]
    assert set(worker_props["rejectedKinds"]["properties"]) == {"day", "hour", "open", "summary"}


def test_routes_schema_names_all_consumer_flags_and_catalog_stays_generated() -> None:
    schema = _load("routes.schema.json")
    route_properties = schema["$defs"]["route"]["properties"]
    for flag in (
        "analyst_cloud_visible",
        "cloud_readiness_wait",
        "cloud_raw_scan_prewarm",
        "cloud_rollup_prewarm",
        "early_hints_duckdb",
        "requires_query_params",
    ):
        assert route_properties[flag]["type"] == "boolean"
    nav_properties = schema["$defs"]["nav"]["properties"]
    assert {
        "requires_cmcd",
        "requires_rum",
        "cloud_only",
    } <= set(nav_properties)
    route_gen.validate_route_catalog(route_gen.load_route_catalog())
    assert route_gen.sync_all(check=True) == []
