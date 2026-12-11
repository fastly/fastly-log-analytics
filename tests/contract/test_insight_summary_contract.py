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
        fields = set(declared["required_fields"]) | set(declared.get("required_any_fields", []))
        missing = set(detector.required_fields) - fields - {"timestamp"}
        assert not missing, f"{detector.id} availability omits required fields: {sorted(missing)}"


@pytest.mark.no_postgres
def test_missing_backend_detector_is_detected(monkeypatch: pytest.MonkeyPatch) -> None:
    detectors = registry.get_all()
    monkeypatch.setattr(registry, "get_all", lambda: detectors[:-1])
    with pytest.raises(AssertionError, match="detector registry"):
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
    ],
)
def test_malformed_rollup_metadata_is_rejected(metadata: dict) -> None:
    definitions = [{"id": "test", "required_fields": ["ip"], "cloud_rollup": metadata}]
    with pytest.raises(ValueError, match="test"):
        _insight_summary_contract(definitions, {"ip"})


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
