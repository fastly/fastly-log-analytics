from __future__ import annotations

import pytest
from hypothesis import given
from hypothesis import strategies as st

import backend.core.log_fields as fr
from backend.core import log_fields as lf
from backend.core.log_fields import (
    _BUILTIN_FIELD_NAMES,
    BY_CODE,
    BY_GROUP,
    DEFAULT_OFF_FIELD_IDS,
    INSIGHT_DEFINITIONS,
    LOG_FIELD_CATALOG,
    REGISTRY,
    LogField,
)


def test_registry_invariants_and_parity() -> None:
    assert isinstance(REGISTRY, tuple)
    assert len(REGISTRY) > 0
    assert all(isinstance(f, LogField) for f in REGISTRY)
    with pytest.raises((AttributeError, TypeError)):
        REGISTRY[0].code = "mutated"  # type: ignore[misc]
    with pytest.raises(TypeError):
        BY_CODE["bogus"] = REGISTRY[0]  # type: ignore[index]

    for f in REGISTRY:
        assert fr.get(f.code) is f
        assert fr.try_get(f.code) is f
        assert f.is_derived is (f.vcl is None)
        assert isinstance(f.required_by, tuple)
        assert all(isinstance(i, str) and i for i in f.required_by)
    assert fr.try_get("__not_a_real_code__") is None
    with pytest.raises(KeyError):
        fr.get("__not_a_real_code__")

    codes = [f.code for f in REGISTRY]
    assert len(codes) == len(set(codes))
    assert {entry["id"] for entry in LOG_FIELD_CATALOG} == set(BY_CODE) == set(_BUILTIN_FIELD_NAMES)

    default_off_codes = {f.code for f in REGISTRY if f.default_off}
    assert (
        default_off_codes
        == {entry["id"] for entry in LOG_FIELD_CATALOG if entry.get("default_off")}
        == DEFAULT_OFF_FIELD_IDS
    )
    assert default_off_codes == {
        "trace_id",
        "span_id",
        "sample_prob",
        "tls_cipher",
        "content_type",
        "fastly_error",
        "resp_vary",
        "cc_flags",
        "ddos_detected",
        "req_is_range",
        "vcl_generation",
    }
    assert fr.get("tls_cipher").group == "H"
    assert fr.get("tls_cipher").individually_toggleable is True
    assert fr.get("tls_cipher").default_off is True
    assert "cookie_session" not in BY_CODE

    for fid in ("waf",):
        vcl = fr.get(fid).vcl or ""
        assert 'waf.inspection.verdict !~ "(?i)^(none)?$"' in vcl
    packed_by_id = {fid: (sub, expr) for fid, sub, expr in fr.LOG_PACKED_HEADERS}
    for fid, sub in (("waf_resp", "wr"), ("waf_ms", "wm")):
        assert (
            fr.get(fid).vcl or ""
        ) == f'"{fid}":%{{if(req.http.x-fla-log:{sub}, req.http.x-fla-log:{sub}, "null")}}V'
        assert packed_by_id[fid][0] == sub
        assert 'waf.inspection.verdict !~ "(?i)^(none)?$"' in packed_by_id[fid][1]
    for fid in (
        "content_type",
        "fastly_error",
        "resp_vary",
        "cc_flags",
        "ddos_detected",
        "req_is_range",
        "vcl_generation",
    ):
        entry = fr.get(fid)
        assert entry.default_off is True
        assert entry.individually_toggleable is True

    seen: set[str] = set()
    for group, fields in BY_GROUP.items():
        for f in fields:
            assert f.group is group
            assert f.code not in seen
            seen.add(f.code)
    assert seen == set(BY_CODE)

    for insight in INSIGHT_DEFINITIONS:
        for code in insight["required_fields"]:
            assert fr.try_get(code) is not None or code in fr._CANONICAL_SYSTEM_FIELD_SPECS


@pytest.mark.security_regression
def test_wire_order_matches_legacy_emission_order() -> None:
    legacy_emission_order = tuple(entry["id"] for entry in LOG_FIELD_CATALOG if entry["vcl"] is not None)
    assert tuple(f.code for f in REGISTRY if not f.is_derived) == legacy_emission_order


@given(code=st.sampled_from(sorted(f.code for f in REGISTRY)))
def test_hypothesis_every_code_lookup_succeeds(code: str) -> None:
    f = fr.get(code)
    assert f.code == code
    _ = f.is_derived


_RE_EXPORTED_NAMES = (
    "generate_log_format",
    "format_hash",
    "get_lf_config",
    "estimate_log_line_bytes",
    "resolve_enabled_fields",
    "check_log_line_budget",
    "validate_custom_field",
    "get_required_edge_headers",
    "get_catalog_for_api",
    "get_groups_for_api",
    "LOG_FIELD_CATALOG",
    "GROUP_INFO",
    "PRESETS",
    "INSIGHT_DEFINITIONS",
    "VALID_NAME_RE",
)


@pytest.mark.parametrize("name", _RE_EXPORTED_NAMES)
def test_re_exported_symbol_is_same_object_as_log_fields(name: str) -> None:
    assert getattr(fr, name) is getattr(lf, name)


def test_log_field_nested_profiles_and_validation() -> None:
    from types import MappingProxyType

    from backend.core import catalog, catalog_presentation, vcl_validation
    from backend.core.catalog import Capture, Cloud, Group, HighScale, Presentation, Semantic, SqlType

    waf_req_id = catalog.get("waf_req_id")
    assert isinstance(waf_req_id.semantic, Semantic)
    assert isinstance(waf_req_id.capture, Capture)
    assert isinstance(waf_req_id.high_scale, HighScale)
    assert isinstance(waf_req_id.cloud, Cloud)
    assert isinstance(waf_req_id.presentation, Presentation)
    assert waf_req_id.capture.vcl_format is not None
    assert waf_req_id.capture.vcl_format != waf_req_id.capture.vcl

    p_type = catalog.get("p_type")
    assert isinstance(p_type.capture.enum_encode, MappingProxyType)
    with pytest.raises(TypeError):
        p_type.capture.enum_encode["x"] = "y"  # type: ignore[index]
    with pytest.raises((AttributeError, TypeError)):
        p_type.cloud.summary = False  # type: ignore[misc]

    assert catalog._UI_CATEGORY_DEFS is catalog_presentation._UI_CATEGORY_DEFS
    assert catalog.validate_vcl_log_expression is vcl_validation.validate_vcl_log_expression
    assert catalog.validate_vcl_custom_condition is vcl_validation.validate_vcl_custom_condition

    with pytest.raises(ValueError, match="pii_kind"):
        Semantic(code="x", label="X", group=Group.A, storage_kind=SqlType.VARCHAR, pii_kind="ip")
    with pytest.raises(ValueError, match="ip_sketch_order"):
        Cloud(ip_sketch=False, ip_sketch_order=1)
    with pytest.raises(ValueError, match="dashboard_category"):
        Presentation(dashboard_category="nonexistent")
    with pytest.raises(ValueError, match="wire_slot"):
        LogField(
            semantic=Semantic(code="x", label="X", group=Group.A, storage_kind=SqlType.VARCHAR),
            capture=Capture(vcl='"x":"1"'),
            high_scale=HighScale(),
            cloud=Cloud(),
            presentation=Presentation(),
        )
    with pytest.raises(ValueError, match="categorical"):
        LogField(
            semantic=Semantic(code="x", label="X", group=Group.A, storage_kind=SqlType.UINTEGER),
            capture=Capture(vcl='"x":1', wire_slot=99),
            high_scale=HighScale(),
            cloud=Cloud(categorical_rollup="categorical_count_v1"),
            presentation=Presentation(),
        )


@pytest.mark.no_postgres
def test_full_se_demo_log_format_under_11800_and_packs_log_headers() -> None:
    from backend.core.system_custom_fields import SYSTEM_FEATURE_CUSTOM_FIELDS
    from backend.core.vcl_generator import generate_log_format
    from backend.provision.fastly_api import generate_capture_vcl

    new7 = ["content_type", "fastly_error", "resp_vary", "cc_flags", "ddos_detected", "req_is_range", "vcl_generation"]
    cfg = {
        "groups": list("ABCDEFGHIJKLM"),
        "field_overrides": {fid: True for fid in ["tls_cipher", *new7]},
        "custom_fields": [
            *[dict(f) for f in SYSTEM_FEATURE_CUSTOM_FIELDS["cmcd"]],
            *[dict(f) for f in SYSTEM_FEATURE_CUSTOM_FIELDS["scoring"]],
        ],
    }
    fmt = generate_log_format(cfg)
    assert len(fmt.encode("utf-8")) < 11_800, f"got {len(fmt.encode('utf-8'))} B"
    capture = generate_capture_vcl(cfg)
    assert "unset req.http.x-fla-log;" in capture["recv"]
    assert "unset bereq.http.x-fla-log;" in capture["miss"]
    assert "set req.http.x-fla-log:wr = " in capture["log"]
    assert "set req.http.x-fla-log:wm = " in capture["log"]
    assert "set req.http.x-fla-log:rt = " in capture["log"]
    assert "retrans" in fr.get_required_edge_headers(cfg)
