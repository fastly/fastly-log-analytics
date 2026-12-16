import sys
from unittest.mock import MagicMock

import pytest

from backend.core.insight_definitions import INSIGHT_DEFINITIONS
from backend.repositories.insights import registry
from scripts.generate_catalog_artifacts import _insight_summary_contract


@pytest.mark.no_postgres
def test_backend_detector_requirements_are_declared_in_availability_catalog() -> None:
    definitions = {definition["id"]: definition for definition in INSIGHT_DEFINITIONS}
    detectors = registry.get_all()
    assert {detector.id for detector in detectors} == definitions.keys(), (
        "detector registry and availability catalog differ"
    )
    for detector in detectors:
        declared = definitions[detector.id]
        fields = set(declared["required_fields"])
        alternatives = set(declared.get("required_any_fields", []))
        if len(alternatives) == 1:
            fields.update(alternatives)
        missing = set(detector.required_fields) - fields - {"timestamp"}
        assert not missing, f"{detector.id} availability omits required fields: {sorted(missing)}"


@pytest.mark.no_postgres
@pytest.mark.parametrize("detector_id", ["repeated_patterns_fp", "impossible_distance"])
def test_raw_fingerprint_detectors_require_one_enabled_fingerprint(
    detector_id: str, monkeypatch: pytest.MonkeyPatch
) -> None:
    from backend.routers.bootstrap import insight_availability

    monkeypatch.setattr("backend.routers.bootstrap.require_service_in_scope", lambda *_: None)
    monkeypatch.setattr("backend.config.load_config", lambda *_: {})
    monkeypatch.setattr("backend.config.is_edge_only", lambda *_: False)
    definition = next(item for item in INSIGHT_DEFINITIONS if item["id"] == detector_id)
    enabled = set(definition["required_fields"])
    for extra, expected in [(set(), False), ({"ja3"}, True), ({"ja4"}, True)]:
        monkeypatch.setattr("backend.config.active_log_field_ids", MagicMock(return_value=enabled | extra))
        result = insight_availability(MagicMock(), {"name": "test"})
        assert next(item for item in result["insights"] if item["id"] == detector_id)["available"] is expected


@pytest.mark.no_postgres
def test_missing_backend_detector_is_detected(monkeypatch: pytest.MonkeyPatch) -> None:
    detectors = registry.get_all()
    monkeypatch.setattr(registry, "get_all", lambda: detectors[:-1])
    with pytest.raises(AssertionError, match="detector registry"):
        test_backend_detector_requirements_are_declared_in_availability_catalog()


@pytest.mark.no_postgres
def test_backend_required_field_cannot_be_weakened_to_an_alternative(monkeypatch: pytest.MonkeyPatch) -> None:
    from backend.routers.bootstrap import insight_availability

    definitions = [
        {
            **item,
            "required_fields": [field for field in item["required_fields"] if field != "ja4"],
            "required_any_fields": ["ja3", "ja4"],
            "cloud_rollup": {key: value for key, value in item["cloud_rollup"].items() if key != "exclude_fields"},
        }
        if item["id"] == "residential_fingerprint_dispersion"
        else item
        for item in INSIGHT_DEFINITIONS
    ]
    residential_definition = next(item for item in definitions if item["id"] == "residential_fingerprint_dispersion")
    _insight_summary_contract([residential_definition], {"ja3", "ja4", "ip", "asn", "p_type", "timestamp"})
    monkeypatch.setattr(sys.modules[__name__], "INSIGHT_DEFINITIONS", definitions)
    monkeypatch.setattr("backend.core.log_fields.INSIGHT_DEFINITIONS", definitions)
    monkeypatch.setattr("backend.routers.bootstrap.require_service_in_scope", lambda *_: None)
    monkeypatch.setattr("backend.config.load_config", lambda *_: {})
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda *_: ["ja3", "ip", "asn", "p_type", "timestamp"])
    monkeypatch.setattr("backend.config.is_edge_only", lambda *_: False)
    result = insight_availability(MagicMock(), {"name": "test"})
    residential = next(item for item in result["insights"] if item["id"] == "residential_fingerprint_dispersion")
    assert residential["available"] is True
    with pytest.raises(AssertionError, match="residential_fingerprint_dispersion.*ja4"):
        test_backend_detector_requirements_are_declared_in_availability_catalog()


@pytest.mark.no_postgres
def test_single_alternative_still_guarantees_the_required_field(monkeypatch: pytest.MonkeyPatch) -> None:
    definitions = [
        {
            **item,
            "required_fields": [field for field in item["required_fields"] if field != "ja4"],
            "required_any_fields": ["ja4"],
            "cloud_rollup": {
                **{key: value for key, value in item["cloud_rollup"].items() if key not in {"exclude_fields", "any"}},
                "any": [{"field": "ja4", "group": "ins_ip/rfd_ja4"}],
            },
        }
        if item["id"] == "residential_fingerprint_dispersion"
        else item
        for item in INSIGHT_DEFINITIONS
    ]
    residential_definition = next(item for item in definitions if item["id"] == "residential_fingerprint_dispersion")
    _insight_summary_contract([residential_definition], {"ja4", "ip", "asn", "p_type", "timestamp"})
    monkeypatch.setattr(sys.modules[__name__], "INSIGHT_DEFINITIONS", definitions)
    test_backend_detector_requirements_are_declared_in_availability_catalog()


@pytest.mark.no_postgres
@pytest.mark.parametrize(
    "metadata",
    [
        {"unknown": True},
        {"extra_fields": ["missing_field"]},
        {"any": [{"group": "ins_ip/ip", "field": "missing_field"}]},
    ],
)
def test_invalid_rollup_metadata_is_rejected(metadata: dict) -> None:
    definitions = [{"id": "test", "required_fields": ["ip"], "cloud_rollup": metadata}]
    with pytest.raises(ValueError, match="test"):
        _insight_summary_contract(definitions, {"ip"})


@pytest.mark.no_postgres
def test_missing_rollup_metadata_is_rejected() -> None:
    with pytest.raises(ValueError, match="test"):
        _insight_summary_contract([{"id": "test", "required_fields": ["ip"]}], {"ip"})


@pytest.mark.no_postgres
def test_duplicate_insight_ids_are_rejected() -> None:
    definitions = [
        {"id": "test", "required_fields": ["ip"], "cloud_rollup": {}},
        {"id": "test", "required_fields": ["ip"], "cloud_rollup": {"raw_only": True}},
    ]
    with pytest.raises(ValueError, match="test"):
        _insight_summary_contract(definitions, {"ip"})


@pytest.mark.no_postgres
@pytest.mark.parametrize("required", ["", None, [""], [123]])
def test_malformed_required_fields_are_rejected(required: object) -> None:
    definitions = [{"id": "test", "required_fields": required, "cloud_rollup": {}}]
    with pytest.raises(ValueError, match="test.*required_fields"):
        _insight_summary_contract(definitions, {"ip"})


@pytest.mark.no_postgres
@pytest.mark.parametrize("limit", [0, -1, True, 1.5, "5", None])
def test_invalid_result_limit_is_rejected(limit: object) -> None:
    definitions = [{"id": "test", "required_fields": ["ip"], "cloud_rollup": {}, "result_limit": limit}]
    with pytest.raises(ValueError, match="test.*result_limit"):
        _insight_summary_contract(definitions, {"ip"})


@pytest.mark.no_postgres
def test_positive_result_limit_is_accepted() -> None:
    definitions = [{"id": "test", "required_fields": ["ip"], "cloud_rollup": {}, "result_limit": 1}]
    assert _insight_summary_contract(definitions, {"ip"})["test"]["required_fields"] == ["ip"]


@pytest.mark.no_postgres
def test_empty_all_with_alternatives_preserves_any_semantics() -> None:
    choices = [{"field": "ja3", "group": "g3"}, {"field": "ja4", "group": "g4"}]
    definitions = [
        {
            "id": "test",
            "required_fields": [],
            "required_any_fields": ["ja3", "ja4"],
            "cloud_rollup": {"any": choices},
        }
    ]
    assert _insight_summary_contract(definitions, {"ja3", "ja4"}) == {"test": {"required_fields": [], "any": choices}}


@pytest.mark.no_postgres
def test_excluding_a_field_not_required_by_the_insight_is_rejected() -> None:
    definitions = [{"id": "test", "required_fields": ["ip"], "cloud_rollup": {"exclude_fields": ["status"]}}]
    with pytest.raises(ValueError, match="test"):
        _insight_summary_contract(definitions, {"ip", "status"})


@pytest.mark.no_postgres
@pytest.mark.parametrize(
    "metadata",
    [
        {"raw_only": "false"},
        {"all": "ins_ip/ip"},
        {"uncut": [123]},
        {"any": []},
        {"any": [{"field": "ip"}]},
        {"any": [{"field": "ip", "group": ""}]},
        {"retain_if_missing": True},
        {"retain_if_missing": []},
        {"retain_if_missing": "missing"},
    ],
)
def test_malformed_rollup_metadata_is_rejected(metadata: dict) -> None:
    definitions = [{"id": "test", "required_fields": ["ip"], "cloud_rollup": metadata}]
    with pytest.raises(ValueError, match="test"):
        _insight_summary_contract(definitions, {"ip"})


@pytest.mark.no_postgres
@pytest.mark.parametrize("insight_id", ["botnet_grouping", "residential_fingerprint_dispersion"])
def test_insight_result_limit_is_declared_as_ten(insight_id: str) -> None:
    from backend.core.insight_definitions import insight_result_limit

    assert insight_result_limit(insight_id) == 10


@pytest.mark.no_postgres
@pytest.mark.parametrize("policy", ["coverage", "required_fields"])
def test_missing_proof_policy_survives_catalog_generation(policy: str) -> None:
    definitions = [{"id": "test", "required_fields": ["ip"], "cloud_rollup": {"retain_if_missing": policy}}]
    assert _insight_summary_contract(definitions, {"ip"})["test"]["retain_if_missing"] == policy


@pytest.mark.no_postgres
@pytest.mark.parametrize(
    ("alternatives", "choices"),
    [
        (["missing"], [{"field": "missing", "group": "field_ip_totals/missing"}]),
        (["ja3", "ja4"], [{"field": "ja4", "group": "field_ip_totals/ja4"}]),
    ],
)
def test_shared_alternatives_are_valid_and_match_summary_choices(alternatives: list[str], choices: list[dict]) -> None:
    definitions = [
        {
            "id": "test",
            "required_fields": ["ip"],
            "required_any_fields": alternatives,
            "cloud_rollup": {"any": choices},
        }
    ]
    with pytest.raises(ValueError, match="test"):
        _insight_summary_contract(definitions, {"ip", "ja3", "ja4"})
