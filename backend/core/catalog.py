"""Log field catalog, typed registry, field resolution, and custom-field validation.

Every loggable field is defined in ``LOG_FIELD_CATALOG`` below; ``REGISTRY``,
``BY_CODE``, and ``BY_GROUP`` are derived at import time and stay byte-for-byte
equivalent (guarded by ``tests/core/test_field_registry.py``).
"""

from __future__ import annotations

import re
from collections.abc import Mapping
from dataclasses import dataclass
from dataclasses import field as _dc_field
from enum import StrEnum
from types import MappingProxyType
from typing import Any

from backend.core.catalog_presentation import (
    _COMMON_FILTER_ORDER as _COMMON_FILTER_ORDER,
)
from backend.core.catalog_presentation import (
    _UI_CARD_ORDER as _UI_CARD_ORDER,
)
from backend.core.catalog_presentation import (
    _UI_CATEGORY_DEFS as _UI_CATEGORY_DEFS,
)
from backend.core.catalog_presentation import VALID_UI_CATEGORIES
from backend.core.presets import PRESETS
from backend.core.system_custom_fields import (
    _CMCD_CUSTOM_FIELDS,
    _RUM_CUSTOM_FIELDS,
    _SCORING_CUSTOM_FIELDS,
)
from backend.core.vcl_validation import (
    _FORBIDDEN_VCL_CONDITION_IDENTIFIERS_RE as _FORBIDDEN_VCL_CONDITION_IDENTIFIERS_RE,
)
from backend.core.vcl_validation import (
    _FORBIDDEN_VCL_IDENTIFIERS_RE as _FORBIDDEN_VCL_IDENTIFIERS_RE,
)
from backend.core.vcl_validation import (
    _VCL_BS_QUOTE_ERR as _VCL_BS_QUOTE_ERR,
)
from backend.core.vcl_validation import (
    _VCL_CONTROL_CHAR_RE as _VCL_CONTROL_CHAR_RE,
)
from backend.core.vcl_validation import (
    _VCL_DEFERRED_QUOTE_ERRS as _VCL_DEFERRED_QUOTE_ERRS,
)
from backend.core.vcl_validation import (
    _VCL_FN_BOUNDARY as _VCL_FN_BOUNDARY,
)
from backend.core.vcl_validation import (
    _VCL_FORBIDDEN_HEADER_COOKIE_FN_RE as _VCL_FORBIDDEN_HEADER_COOKIE_FN_RE,
)
from backend.core.vcl_validation import (
    _VCL_HEX_DIGITS as _VCL_HEX_DIGITS,
)
from backend.core.vcl_validation import (
    _VCL_ID_BOUNDARY as _VCL_ID_BOUNDARY,
)
from backend.core.vcl_validation import (
    _VCL_PCT_ESCAPE_ERR as _VCL_PCT_ESCAPE_ERR,
)
from backend.core.vcl_validation import (
    _VCL_RTIME_BOUNDARY as _VCL_RTIME_BOUNDARY,
)
from backend.core.vcl_validation import (
    _VCL_TABLE_LOOKUP_RE as _VCL_TABLE_LOOKUP_RE,
)
from backend.core.vcl_validation import (
    check_vcl_quotes_and_parens as check_vcl_quotes_and_parens,
)
from backend.core.vcl_validation import (
    validate_vcl_custom_condition as validate_vcl_custom_condition,
)
from backend.core.vcl_validation import (
    validate_vcl_log_expression as validate_vcl_log_expression,
)

FASTLY_LOG_LINE_DELIVER_MAX = 16 * 1024  # 16 KiB hard cap, silent truncation
FASTLY_LOG_LINE_SAFE_MAX = int(FASTLY_LOG_LINE_DELIVER_MAX * 0.60)
_NUMERIC_FIELD_MAX_LEN = 20

VALID_NAME_RE = re.compile(r"^[a-z][a-z0-9_]{0,47}$")

_SQL_RESERVED = frozenset(
    "select from where table column index view join on as is in not null true false "
    "and or case when then else end order group by having limit offset union all "
    "distinct with insert update delete create drop alter add set values into exists "
    "between like ilike cast try_cast extract interval timestamp date time integer "
    "varchar boolean double bigint float struct list map dt timestamp_hour".split()
)
_DUCKDB_RESERVED = _SQL_RESERVED

_SQL_TYPE_VALUE_TYPE_COMPAT: dict[str, set[str]] = {
    "VARCHAR": {"string", "ip", "url"},
    "INTEGER": {"numeric"},
    "BIGINT": {"numeric"},
    "DOUBLE": {"numeric"},
    "BOOLEAN": {"boolean"},
}


class _CatalogEntry(dict[str, Any]):
    """Dict-backed catalog entry that also exposes attribute access and cloud key aliases."""

    _vcl_format_override: str | None = None

    @property
    def name(self) -> str:
        return str(super().__getitem__("id"))

    @property
    def group(self) -> str | None:
        return super().get("group")

    @property
    def vcl_format(self) -> str | None:
        if self._vcl_format_override is not None:
            return self._vcl_format_override
        val = super().get("vcl")
        return None if val is None else str(val)

    @property
    def storage_kind(self) -> str:
        return str(super().__getitem__("sql_type"))

    @property
    def query_type(self) -> str:
        return str(super().get("cloud_duckdb_type", super().__getitem__("sql_type")))

    def __getitem__(self, key: str) -> Any:
        if super().__contains__(key):
            return super().__getitem__(key)
        if key == "name":
            return super().__getitem__("id")
        if key == "vcl_format":
            return self.vcl_format
        if key == "duckdb_type":
            return super().__getitem__("sql_type")
        raise KeyError(key)


class _CatalogList(list[dict[str, Any]]):
    """List of catalog entries that also supports string field-ID membership and key lookup."""

    def __contains__(self, item: object) -> bool:
        if isinstance(item, str):
            return any(entry["id"] == item for entry in self)
        return super().__contains__(item)

    def __getitem__(self, index: Any) -> Any:
        if isinstance(index, str):
            for entry in self:
                if entry["id"] == index:
                    return entry
            raise KeyError(index)
        return super().__getitem__(index)

    def get(self, key: str, default: Any = None) -> Any:
        for entry in self:
            if entry["id"] == key:
                return entry
        return default


class _CustomFieldRef(str):
    """An intentional service-defined custom-field prerequisite."""


# fmt: off

CONN_SPEED_ENCODE: dict[str, str] = {
    "broadband": "B",
    "cable": "C",
    "dialup": "D",
    "mobile": "M",
    "oc12": "2",
    "oc3": "3",
    "t1": "1",
    "t3": "T",
    "satellite": "S",
    "wireless": "W",
    "xdsl": "X",
}

PROXY_TYPE_ENCODE: dict[str, str] = {
    "anonymous": "A",
    "aol": "O",
    "blackberry": "K",
    "consumer-privacy": "P",
    "corporate": "C",
    "edu": "E",
    "hosting": "H",
    "public": "U",
    "transparent": "T",
}

PROXY_DESC_ENCODE: dict[str, str] = {
    "apple": "a",
    "cloud": "c",
    "cloud-security": "s",
    "dns": "d",
    "google": "g",
    "tor-exit": "x",
    "tor-relay": "r",
    "vpn": "v",
    "web-browser": "w",
}


def vcl_encode_chain(vcl_var: str, encode: dict[str, str]) -> str:
    """Return a VCL if/else expression that encodes known values to single chars."""
    expr = vcl_var
    for value, code in reversed(list(encode.items())):
        expr = f'if({vcl_var} == "{value}", "{code}", {expr})'
    expr = f'if({vcl_var} == "?", "", {expr})'
    return expr


class SqlType(StrEnum):
    """Logical SQL column types in use across the field catalog."""

    TIMESTAMP = "TIMESTAMP"
    VARCHAR = "VARCHAR"
    BOOLEAN = "BOOLEAN"
    UTINYINT = "UTINYINT"
    USMALLINT = "USMALLINT"
    UINTEGER = "UINTEGER"
    UBIGINT = "UBIGINT"
    BIGINT = "BIGINT"
    INTEGER = "INTEGER"
    FLOAT = "FLOAT"
    DOUBLE = "DOUBLE"


class Group(StrEnum):
    """Field grouping (`CORE` replaces legacy `None` sentinel)."""

    CORE = "CORE"
    A = "A"
    B = "B"
    C = "C"
    D = "D"
    E = "E"
    F = "F"
    G = "G"
    H = "H"
    I = "I"  # noqa: E741
    J = "J"
    K = "K"
    L = "L"
    M = "M"
    METRICS = "METRICS"
    VIRTUAL = "VIRTUAL"
    INTERNAL = "INTERNAL"

    @classmethod
    def from_legacy(cls, raw: str | None) -> Group:
        return cls.CORE if raw is None else cls(raw)


import sys as _sys
import types as _types

if __name__ not in _sys.modules:
    _sys.modules[__name__] = _types.ModuleType(__name__)


def _is_non_bool_int(val: Any) -> bool:
    return isinstance(val, int) and not isinstance(val, bool)


@dataclass(frozen=True, slots=True)
class Semantic:
    """Identity, grouping, typing, and dependency metadata for a catalog field."""

    code: str
    label: str
    group: Group
    storage_kind: SqlType
    description: str = ""
    query_type: str | None = None
    pii: bool = False
    pii_kind: str | None = None
    required_by: tuple[str, ...] = ()
    required_any_fields: tuple[str, ...] = ()
    requires_capability: str | None = None
    prereq_message: str | None = None
    csv_source_field: str | None = None
    round_to_int: bool = False

    def __post_init__(self) -> None:
        if not isinstance(self.code, str) or not self.code:
            raise ValueError("Semantic.code must be a non-empty string")
        if not isinstance(self.label, str) or not self.label:
            raise ValueError(f"{self.code}: Semantic.label must be a non-empty string")
        if not isinstance(self.group, Group):
            raise ValueError(f"{self.code}: Semantic.group must be a Group")
        if not isinstance(self.storage_kind, SqlType):
            raise ValueError(f"{self.code}: Semantic.storage_kind must be a SqlType")
        if not isinstance(self.pii, bool):
            raise ValueError(f"{self.code}: Semantic.pii must be a boolean")
        if self.pii_kind not in (None, "ip", "session"):
            raise ValueError(f"{self.code}: unsupported pii_kind {self.pii_kind!r}")
        if self.pii_kind is not None and not self.pii:
            raise ValueError(f"{self.code}: pii_kind requires pii=True")


@dataclass(frozen=True, slots=True)
class Capture:
    """VCL log-emission, wire-slot, truncation, and edge-capture settings for a field."""

    vcl: str | None = None
    vcl_format: str | None = None
    wire_slot: int | None = None
    typical_bytes: int = 0
    substr_cap: int | None = None
    edge_capture: tuple[str, str] | None = None
    edge_http_header: str | None = None
    default_limit: int | None = None
    origin_timing_hook: bool = False
    enum_encode: Mapping[str, str] | None = None
    enum_encode_table: str | None = None
    individually_toggleable: bool = False
    default_off: bool = False

    def __post_init__(self) -> None:
        if not _is_non_bool_int(self.typical_bytes) or self.typical_bytes < 0:
            raise ValueError(f"Capture.typical_bytes must be a non-negative integer, got {self.typical_bytes!r}")
        if self.wire_slot is not None and (not _is_non_bool_int(self.wire_slot) or self.wire_slot < 0):
            raise ValueError(f"Capture.wire_slot must be a non-negative integer, got {self.wire_slot!r}")
        if self.default_limit is not None and (not _is_non_bool_int(self.default_limit) or self.default_limit <= 0):
            raise ValueError(f"Capture.default_limit must be a positive integer, got {self.default_limit!r}")
        if self.substr_cap is not None and (not _is_non_bool_int(self.substr_cap) or self.substr_cap <= 0):
            raise ValueError(f"Capture.substr_cap must be a positive integer, got {self.substr_cap!r}")
        if self.edge_capture is not None:
            if (
                not isinstance(self.edge_capture, tuple)
                or len(self.edge_capture) != 2
                or not all(isinstance(part, str) and part for part in self.edge_capture)
            ):
                raise ValueError("Capture.edge_capture must be a (key, expr) tuple of non-empty strings")
        if self.enum_encode is not None:
            if not isinstance(self.enum_encode, Mapping) or not all(
                isinstance(k, str) and isinstance(v, str) for k, v in self.enum_encode.items()
            ):
                raise ValueError("Capture.enum_encode must be a mapping of string keys to string codes")
            if not isinstance(self.enum_encode, MappingProxyType):
                object.__setattr__(self, "enum_encode", MappingProxyType(dict(self.enum_encode)))
        if self.enum_encode_table is not None and self.enum_encode is None:
            raise ValueError("Capture.enum_encode_table requires enum_encode")


@dataclass(frozen=True, slots=True)
class HighScale:
    """ClickHouse materialization and High-Scale dimension/bucket metadata."""

    materialized_cf: str | None = None
    hs_dimension_col: str | None = None
    hs_extra_agg_dim: bool = False
    hs_dashboard_bucket_group: int | None = None

    def __post_init__(self) -> None:
        if self.materialized_cf is not None and (not isinstance(self.materialized_cf, str) or not self.materialized_cf):
            raise ValueError("HighScale.materialized_cf must be a non-empty string")
        if self.hs_dimension_col is not None and (
            not isinstance(self.hs_dimension_col, str) or not self.hs_dimension_col
        ):
            raise ValueError("HighScale.hs_dimension_col must be a non-empty string")
        if self.hs_dashboard_bucket_group is not None and (
            not _is_non_bool_int(self.hs_dashboard_bucket_group) or self.hs_dashboard_bucket_group < 0
        ):
            raise ValueError(
                f"HighScale.hs_dashboard_bucket_group must be a non-negative integer, got {self.hs_dashboard_bucket_group!r}"
            )


@dataclass(frozen=True, slots=True)
class Cloud:
    """Cloud summary, sketch, rollup, and card-placement metadata."""

    summary: bool = False
    categorical_rollup: str | None = None
    ip_sketch: bool = False
    ip_sketch_order: int | None = None
    card_category: str | None = None
    dashboard_cloud_only: bool = False

    def __post_init__(self) -> None:
        if not isinstance(self.dashboard_cloud_only, bool):
            raise ValueError("Cloud.dashboard_cloud_only must be a boolean")
        if self.ip_sketch_order is not None and (
            not _is_non_bool_int(self.ip_sketch_order) or self.ip_sketch_order < 0
        ):
            raise ValueError(f"Cloud.ip_sketch_order must be a non-negative integer, got {self.ip_sketch_order!r}")
        if self.ip_sketch_order is not None and not self.ip_sketch:
            raise ValueError("Cloud.ip_sketch_order requires ip_sketch=True")
        if self.categorical_rollup is not None and self.categorical_rollup != "categorical_count_v1":
            raise ValueError(f"Cloud.categorical_rollup unsupported: {self.categorical_rollup!r}")
        if self.card_category is not None and self.card_category not in VALID_UI_CATEGORIES:
            raise ValueError(f"Cloud.card_category invalid: {self.card_category!r}")
        if self.dashboard_cloud_only and not self.card_category:
            raise ValueError("Cloud.dashboard_cloud_only requires card_category")


@dataclass(frozen=True, slots=True)
class Presentation:
    """Dashboard category, filter placement, formatting, and help-text metadata."""

    dashboard_category: str | None = None
    filter_common: bool = False
    filter_picker: bool = True
    filter_label: str | None = None
    formatter: str | None = None
    unit: str | None = None
    precision: int | None = None
    note: str | None = None

    def __post_init__(self) -> None:
        if self.dashboard_category is not None and self.dashboard_category not in VALID_UI_CATEGORIES:
            raise ValueError(f"Presentation.dashboard_category invalid: {self.dashboard_category!r}")
        if self.precision is not None and (not _is_non_bool_int(self.precision) or self.precision < 0):
            raise ValueError(f"Presentation.precision must be a non-negative integer, got {self.precision!r}")


@dataclass(frozen=True, slots=True)
class LogField:
    """One row of the field catalog (frozen + slotted typed read view)."""

    semantic: Semantic
    capture: Capture = _dc_field(default_factory=Capture)
    high_scale: HighScale = _dc_field(default_factory=HighScale)
    cloud: Cloud = _dc_field(default_factory=Cloud)
    presentation: Presentation = _dc_field(default_factory=Presentation)

    def __post_init__(self) -> None:
        if self.capture.vcl is not None and self.capture.wire_slot is None:
            raise ValueError(f"{self.semantic.code}: logged field must declare wire_slot")
        if self.cloud.categorical_rollup is not None and (
            self.semantic.storage_kind != SqlType.VARCHAR
            or self.semantic.query_type not in (None, "VARCHAR")
            or self.capture.wire_slot is None
            or not 0 <= self.capture.wire_slot < 255
            or not self.capture.vcl
        ):
            raise ValueError(f"{self.semantic.code}: unsupported categorical rollup or source coverage")
        if self.cloud.dashboard_cloud_only and (
            not self.capture.vcl or self.semantic.group in (Group.VIRTUAL, Group.METRICS, Group.INTERNAL)
        ):
            raise ValueError(f"{self.semantic.code}: dashboard_cloud_only requires a logged Cloud card")

    @property
    def code(self) -> str:
        return self.semantic.code

    @property
    def label(self) -> str:
        return self.semantic.label

    @property
    def group(self) -> Group:
        return self.semantic.group

    @property
    def storage_kind(self) -> SqlType:
        return self.semantic.storage_kind

    @property
    def description(self) -> str:
        return self.semantic.description

    @property
    def vcl(self) -> str | None:
        return self.capture.vcl

    @property
    def typical_bytes(self) -> int:
        return self.capture.typical_bytes

    @property
    def required_by(self) -> tuple[str, ...]:
        return self.semantic.required_by

    @property
    def substr_cap(self) -> int | None:
        return self.capture.substr_cap

    @property
    def individually_toggleable(self) -> bool:
        return self.capture.individually_toggleable

    @property
    def default_off(self) -> bool:
        return self.capture.default_off

    @property
    def formatter(self) -> str | None:
        return self.presentation.formatter

    @property
    def unit(self) -> str | None:
        return self.presentation.unit

    @property
    def precision(self) -> int | None:
        return self.presentation.precision

    @property
    def note(self) -> str | None:
        return self.presentation.note

    @property
    def is_derived(self) -> bool:
        return self.capture.vcl is None


_SUBSTR_RE = re.compile(r"substr\([^,]+,\s*0,\s*(\d+)\)")


def _detect_substr_cap(vcl: str | None) -> int | None:
    if vcl is None or not (m := _SUBSTR_RE.search(vcl)):
        return None
    try:
        return int(m.group(1))
    except ValueError:  # pragma: no cover
        return None


def _to_catalog_entry(lf: LogField) -> _CatalogEntry:
    s, c, hs, cl, p = lf.semantic, lf.capture, lf.high_scale, lf.cloud, lf.presentation
    d = _CatalogEntry(
        {
            "id": s.code,
            "group": None if s.group is Group.CORE else str(s.group),
            "label": s.label,
            "description": s.description,
        }
    )
    for k, v in (("formatter", p.formatter), ("precision", p.precision), ("unit", p.unit), ("note", p.note)):
        if v is not None:
            d[k] = v
    d.update({"vcl": c.vcl, "sql_type": str(s.storage_kind), "typical_bytes": c.typical_bytes})
    if s.pii_kind is not None:
        d["pii_kind"] = s.pii_kind
    for k, v in (
        ("individually_toggleable", c.individually_toggleable),
        ("pii", s.pii),
        ("default_off", c.default_off),
    ):
        if v:
            d[k] = True
    if s.round_to_int:
        d["round_to_int"] = True
    if s.csv_source_field is not None:
        d["csv_source_field"] = s.csv_source_field
    if s.required_any_fields:
        d["required_any_fields"] = list(s.required_any_fields)
    if c.wire_slot is not None:
        d["wire_slot"] = c.wire_slot
    if c.edge_capture is not None:
        d["edge_capture"] = c.edge_capture
    if hs.materialized_cf is not None:
        d["materialized_cf"] = hs.materialized_cf
    if hs.hs_dimension_col is not None:
        d["hs_dimension_col"] = hs.hs_dimension_col
    if hs.hs_extra_agg_dim:
        d["hs_extra_agg_dim"] = True
    if hs.hs_dashboard_bucket_group is not None:
        d["hs_dashboard_bucket_group"] = hs.hs_dashboard_bucket_group
    if cl.summary:
        d["cloud_summary"] = True
    if cl.categorical_rollup is not None:
        d["categorical_rollup"] = cl.categorical_rollup
    if cl.ip_sketch:
        d["cloud_ip_sketch"] = True
    if p.dashboard_category is not None:
        d["dashboard_category"] = p.dashboard_category
    if cl.card_category is not None:
        d["cloud_card_category"] = cl.card_category
    if cl.dashboard_cloud_only:
        d["dashboard_cloud_only"] = True
    if p.filter_common:
        d["filter_common"] = True
    if not p.filter_picker:
        d["filter_picker"] = False
    if s.query_type is not None:
        d["cloud_duckdb_type"] = s.query_type
    if c.default_limit is not None:
        d["default_limit"] = c.default_limit
    if c.edge_http_header is not None:
        d["edge_http_header"] = c.edge_http_header
    if c.origin_timing_hook:
        d["origin_timing_hook"] = True
    if c.enum_encode is not None:
        d["enum_encode"] = dict(c.enum_encode)
    if c.enum_encode_table is not None:
        d["enum_encode_table"] = c.enum_encode_table
    if cl.ip_sketch_order is not None:
        d["cloud_ip_sketch_order"] = cl.ip_sketch_order
    if s.requires_capability is not None:
        d["requires_capability"] = s.requires_capability
    if s.prereq_message is not None:
        d["prereq_message"] = s.prereq_message
    if p.filter_label is not None:
        d["filter_label"] = p.filter_label
    d["required_by"] = list(s.required_by)
    if c.vcl_format is not None:
        d._vcl_format_override = c.vcl_format
    return d


def _m(
    id: str,
    label: str,
    description: str,
    formatter: str,
    storage_kind: str = "DOUBLE",
    unit: str | None = None,
) -> _CatalogEntry:
    return _to_catalog_entry(
        LogField(
            semantic=Semantic(
                code=id,
                label=label,
                group=Group.METRICS,
                storage_kind=SqlType(storage_kind),
                description=description,
            ),
            presentation=Presentation(formatter=formatter, unit=unit),
        )
    )


def _v(
    id: str,
    label: str,
    description: str,
    *,
    materialized_cf: str | None = None,
    hs_dimension_col: str | bool = False,
    cloud_summary: bool = False,
    cloud_card_category: str | None = None,
    dashboard_category: str | None = None,
    csv_source_field: str | None = None,
    required_fields: tuple[str, ...] | None = None,
    required_any_fields: tuple[str, ...] | None = None,
    requires_capability: str | None = None,
    prereq_message: str | None = None,
    filter_label: str | None = None,
) -> _CatalogEntry:
    for key, fields in (("required_fields", required_fields), ("required_any_fields", required_any_fields)):
        if fields is not None and not isinstance(fields, (list, tuple)):
            raise ValueError(f"{id}: {key} must be a list or tuple of field references")
    hs_dim = id if hs_dimension_col is True else (hs_dimension_col if hs_dimension_col else None)
    entry = _to_catalog_entry(
        LogField(
            semantic=Semantic(
                code=id,
                label=label,
                group=Group.VIRTUAL,
                storage_kind=SqlType.VARCHAR,
                description=description,
                required_by=tuple(required_fields) if required_fields is not None else (),
                required_any_fields=tuple(required_any_fields) if required_any_fields is not None else (),
                requires_capability=requires_capability,
                prereq_message=prereq_message,
                csv_source_field=csv_source_field,
            ),
            high_scale=HighScale(materialized_cf=materialized_cf, hs_dimension_col=hs_dim),
            cloud=Cloud(summary=cloud_summary, card_category=cloud_card_category),
            presentation=Presentation(dashboard_category=dashboard_category, filter_label=filter_label),
        )
    )
    if required_any_fields is not None and not required_any_fields:
        entry["required_any_fields"] = []
    return entry


def _g(
    label: str,
    description: str,
    *,
    locked: bool = False,
    requires: str | None = None,
    note: str | None = None,
    recommended_with: list[str] | None = None,
    ngwaf_only: bool = False,
) -> dict[str, Any]:
    d: dict[str, Any] = {"label": label, "description": description, "locked": locked, "requires": requires}
    if note is not None:
        d["note"] = note
    if recommended_with is not None:
        d["recommended_with"] = recommended_with
    if ngwaf_only:
        d["ngwaf_only"] = True
    return d


LOG_FIELD_CATALOG: list[dict[str, Any]] = _CatalogList([
    _to_catalog_entry(LogField(semantic=Semantic(code='timestamp', label='Timestamp', group=Group.CORE, storage_kind=SqlType.TIMESTAMP, description='UTC timestamp of the request start time (ISO 8601 with timezone).', query_type='TIMESTAMPTZ'), capture=Capture(vcl='"timestamp":"%{strftime(\\{"%Y-%m-%dT%H:%M:%S%z"\\},time.start)}V"', wire_slot=0, typical_bytes=40))),
    _to_catalog_entry(LogField(semantic=Semantic(code='ts_ms', label='Timestamp (ms)', group=Group.CORE, storage_kind=SqlType.TIMESTAMP, description='Request start time in milliseconds since the Unix epoch. Routes rows into windows and orders window files.', query_type='BIGINT'), capture=Capture(vcl='"ts_ms":%{time.start.msec}V', wire_slot=1, typical_bytes=22))),
    _to_catalog_entry(LogField(semantic=Semantic(code='ip', label='Client IP', group=Group.CORE, storage_kind=SqlType.VARCHAR, description='Client IP address. Captured at the real edge via x-fos-edge-data header; falls back to client.ip for requests answered before capture ran (e.g. redirects).', pii=True, pii_kind='ip', required_by=('low_and_slow', 'credential_enumeration', 'content_discovery', 'botnet_grouping')), capture=Capture(vcl='"ip":"%{json.escape(if(req.http.x-fos-edge-data:ip != "", req.http.x-fos-edge-data:ip, if(req.http.Fastly-Client-IP != "", req.http.Fastly-Client-IP, client.ip)))}V"', wire_slot=2, typical_bytes=22, edge_capture=('ip', 'client.ip')), high_scale=HighScale(hs_dimension_col='client_ip', hs_dashboard_bucket_group=1), cloud=Cloud(summary=True, card_category='request'), presentation=Presentation(dashboard_category='request', filter_common=True))),
    _to_catalog_entry(LogField(semantic=Semantic(code='status', label='Response Status', group=Group.CORE, storage_kind=SqlType.USMALLINT, description='HTTP response status code (e.g. 200, 404, 503).', required_by=('error_spikes', 'city_error_spikes', 'credential_enumeration', 'content_discovery', 'waf_signal_spikes', 'image_optimization_opportunities')), capture=Capture(vcl='"status":%{if(resp.status > 0, "" + resp.status, "null")}V', wire_slot=3, typical_bytes=17), high_scale=HighScale(materialized_cf='LowCardinality(String)', hs_dimension_col='status', hs_extra_agg_dim=True, hs_dashboard_bucket_group=0), cloud=Cloud(summary=True, card_category='request'), presentation=Presentation(dashboard_category='request', filter_common=True, formatter='status'))),
    _to_catalog_entry(LogField(semantic=Semantic(code='elapsed', label='Elapsed Time (µs)', group=Group.CORE, storage_kind=SqlType.UBIGINT, description='Total request processing time in microseconds.', required_by=('latency_regression', 'city_latency_regressions', 'network_asn_health', 'tail_latency', 'region_latency')), capture=Capture(vcl='"elapsed":%{if(time.elapsed.usec != "", time.elapsed.usec, "null")}V', wire_slot=4, typical_bytes=18), high_scale=HighScale(materialized_cf='String'), presentation=Presentation(formatter='number', unit='µs'))),
    _to_catalog_entry(LogField(semantic=Semantic(code='cache', label='Cache State', group=Group.CORE, storage_kind=SqlType.VARCHAR, description='Fastly cache state (fastly.info.state): HIT, HIT-STALE, MISS, PASS, HITPASS, HIT-SYNTH, ERROR, etc., with optional -CLUSTER, -WAIT and -REFRESH suffixes.', required_by=('cache_collapse', 'cache_hit_cliff', 'cache_pressure', 'vary_fragmentation')), capture=Capture(vcl='"cache":"%{json.escape(fastly_info.state)}V"', wire_slot=5, typical_bytes=18), high_scale=HighScale(materialized_cf='LowCardinality(String)', hs_dimension_col='cache', hs_extra_agg_dim=True, hs_dashboard_bucket_group=0), cloud=Cloud(summary=True, card_category='request'), presentation=Presentation(dashboard_category='request', filter_common=True))),
    _to_catalog_entry(LogField(semantic=Semantic(code='resp_bytes', label='Response Bytes', group=Group.CORE, storage_kind=SqlType.UBIGINT, description='Bytes delivered to the client in the response body.', required_by=('cache_pressure', 'network_asn_health', 'image_optimization_opportunities')), capture=Capture(vcl='"resp_bytes":%{if(resp.bytes_written > 0, "" + resp.bytes_written, "0")}V', wire_slot=6, typical_bytes=18), high_scale=HighScale(materialized_cf='String'), presentation=Presentation(formatter='bytes'))),
    _to_catalog_entry(LogField(semantic=Semantic(code='host', label='Host', group=Group.A, storage_kind=SqlType.VARCHAR, description='HTTP Host header (domain name) captured at the true client edge before any rewrites.', required_by=('new_probe_urls',)), capture=Capture(vcl='"host":"%{json.escape(substr(if(req.http.x-fos-edge-data:host != "", req.http.x-fos-edge-data:host, req.http.Host), 0, 512))}V"', wire_slot=7, typical_bytes=22, edge_capture=('host', 'req.http.Host')), high_scale=HighScale(materialized_cf='LowCardinality(String)', hs_dimension_col='host', hs_extra_agg_dim=True, hs_dashboard_bucket_group=1), cloud=Cloud(summary=True, card_category='request'), presentation=Presentation(dashboard_category='request', filter_common=True))),
    _to_catalog_entry(LogField(semantic=Semantic(code='url', label='URL', group=Group.A, storage_kind=SqlType.VARCHAR, description='Request URL path and query string. Average ~30 bytes; varies widely.', required_by=('error_spikes', 'latency_regression', 'new_probe_urls', 'low_and_slow', 'credential_enumeration', 'content_discovery', 'tail_latency', 'image_optimization_opportunities', 'vary_fragmentation')), capture=Capture(vcl='"url":"%{json.escape(substr(req.url, 0, 2000))}V"', wire_slot=8, typical_bytes=37, default_limit=2000), high_scale=HighScale(hs_dimension_col='url', hs_dashboard_bucket_group=0), cloud=Cloud(summary=True, card_category='request'), presentation=Presentation(dashboard_category='request', filter_common=True))),
    _to_catalog_entry(LogField(semantic=Semantic(code='method', label='HTTP Method', group=Group.A, storage_kind=SqlType.VARCHAR, description='Request method: GET, POST, HEAD, PUT, DELETE, etc.', required_by=('method_drift',)), capture=Capture(vcl='"method":"%{json.escape(substr(req.method, 0, 128))}V"', wire_slot=9, typical_bytes=19), high_scale=HighScale(materialized_cf='LowCardinality(String)', hs_dimension_col='method', hs_extra_agg_dim=True, hs_dashboard_bucket_group=0), cloud=Cloud(summary=True, categorical_rollup="categorical_count_v1", card_category='request'), presentation=Presentation(dashboard_category='request', filter_common=True))),
    _to_catalog_entry(LogField(semantic=Semantic(code='proto', label='HTTP Version', group=Group.A, storage_kind=SqlType.VARCHAR, description='HTTP protocol version: 1.0, 1.1, 2.0, or 3.0.'), capture=Capture(vcl='"proto":"%{if(req.proto != "", regsub(req.proto, "^HTTP/", ""), "")}V"', wire_slot=10, typical_bytes=15), high_scale=HighScale(materialized_cf='LowCardinality(String)', hs_dimension_col='proto', hs_extra_agg_dim=True, hs_dashboard_bucket_group=0), cloud=Cloud(summary=True, card_category='request'), presentation=Presentation(dashboard_category='request', filter_common=True, formatter='number', precision=1))),
    _to_catalog_entry(LogField(semantic=Semantic(code='ua', label='User-Agent', group=Group.A, storage_kind=SqlType.VARCHAR, description='Client browser or bot identifier. Largest single field — bots inflate this significantly.', required_by=('ua_monoculture', 'botnet_grouping', 'image_optimization_opportunities')), capture=Capture(vcl='"ua":"%{json.escape(substr(if(req.http.x-fos-edge-data:ua != "", req.http.x-fos-edge-data:ua, req.http.User-Agent), 0, 1000))}V"', wire_slot=11, typical_bytes=90, edge_capture=('ua', 'req.http.User-Agent'), edge_http_header='User-Agent', default_limit=1000, individually_toggleable=True), high_scale=HighScale(materialized_cf='LowCardinality(String)', hs_dimension_col='ua', hs_extra_agg_dim=True, hs_dashboard_bucket_group=2), cloud=Cloud(summary=True, card_category='request'), presentation=Presentation(dashboard_category='request', filter_common=True, note='Largest single field — bots tend to have verbose user-agents.'))),
    _to_catalog_entry(LogField(semantic=Semantic(code='referer', label='Referer', group=Group.A, storage_kind=SqlType.VARCHAR, description='Referring URL. Often empty; useful for traffic source analysis.', required_by=('referer_monoculture',)), capture=Capture(vcl='"referer":"%{json.escape(substr(if(req.http.x-fos-edge-data:referer != "", req.http.x-fos-edge-data:referer, req.http.Referer), 0, 1000))}V"', wire_slot=12, typical_bytes=44, edge_capture=('referer', 'req.http.Referer'), edge_http_header='Referer', default_limit=1000, individually_toggleable=True), high_scale=HighScale(materialized_cf='LowCardinality(String)', hs_dimension_col='referer', hs_extra_agg_dim=True, hs_dashboard_bucket_group=1), cloud=Cloud(summary=True, card_category='request'), presentation=Presentation(dashboard_category='request', filter_common=True))),
    _to_catalog_entry(LogField(semantic=Semantic(code='req_bytes', label='Request Body Size', group=Group.A, storage_kind=SqlType.UBIGINT, description='Request body size in bytes from Content-Length header. Zero for GET/HEAD or any request without Content-Length.', required_by=('request_size_anomaly',)), capture=Capture(vcl='"req_bytes":%{if(req.http.Content-Length ~ "^[0-9]+$", req.http.Content-Length, "0")}V', wire_slot=13, typical_bytes=13), presentation=Presentation(formatter='bytes'))),
    _to_catalog_entry(LogField(semantic=Semantic(code='req_header_bytes', label='Request Header Size', group=Group.A, storage_kind=SqlType.UINTEGER, description='Total bytes in the request headers. Large values are an injection or WAF bypass signal.', required_by=('request_size_anomaly',)), capture=Capture(vcl='"req_header_bytes":%{if(req.header_bytes_read > 0, "" + req.header_bytes_read, "0")}V', wire_slot=14, typical_bytes=20), high_scale=HighScale(materialized_cf='String'), presentation=Presentation(formatter='bytes'))),
    _to_catalog_entry(LogField(semantic=Semantic(code='resp_header_content_encoding', label='Response Content-Encoding', group=Group.A, storage_kind=SqlType.VARCHAR, description='Content-Encoding of the response served to the client (gzip / br / zstd, or empty when the response was sent uncompressed). Low-cardinality. Read directly from the final response at log time — no edge capture needed.', required_by=('payload_compression_regression',)), capture=Capture(vcl='"resp_header_content_encoding":"%{json.escape(resp.http.Content-Encoding)}V"', wire_slot=15, typical_bytes=38, individually_toggleable=True), high_scale=HighScale(materialized_cf='LowCardinality(String)', hs_dimension_col='resp_header_content_encoding', hs_extra_agg_dim=True, hs_dashboard_bucket_group=1), cloud=Cloud(summary=True, categorical_rollup="categorical_count_v1", card_category='request'), presentation=Presentation(dashboard_category='request'))),
    _to_catalog_entry(LogField(semantic=Semantic(code='ttl', label='Object TTL', group=Group.B, storage_kind=SqlType.FLOAT, description='Time-to-live assigned by origin headers. Null when object is not cacheable.', required_by=('cache_pressure', 'cache_ttl_mismatch'), round_to_int=True), capture=Capture(vcl='"ttl":%{if(obj.ttl > 0s, regsub("" + obj.ttl, "(\\.[0-9]+)?s$", ""), "null")}V', wire_slot=16, typical_bytes=18), high_scale=HighScale(materialized_cf='String'), presentation=Presentation(filter_picker=False, formatter='number', unit='s', precision=0))),
    _to_catalog_entry(LogField(semantic=Semantic(code='age', label='Object Age', group=Group.B, storage_kind=SqlType.FLOAT, description='How long the object has been in the Fastly cache (seconds).', required_by=('cache_pressure', 'cache_ttl_mismatch'), round_to_int=True), capture=Capture(vcl='"age":%{if(obj.age > 0s, regsub("" + obj.age, "(\\.[0-9]+)?s$", ""), "null")}V', wire_slot=17, typical_bytes=17), high_scale=HighScale(materialized_cf='String'), presentation=Presentation(filter_picker=False, formatter='number', unit='s', precision=0))),
    _to_catalog_entry(LogField(semantic=Semantic(code='hits', label='Object Hit Count', group=Group.B, storage_kind=SqlType.UINTEGER, description='Number of times this cached object has been served.', required_by=('cache_ttl_mismatch',)), capture=Capture(vcl='"hits":%{if(obj.hits > 0, "" + obj.hits, "null")}V', wire_slot=18, typical_bytes=14), high_scale=HighScale(materialized_cf='LowCardinality(String)'), presentation=Presentation(filter_picker=False))),
    _to_catalog_entry(LogField(semantic=Semantic(code='digest', label='Content Digest', group=Group.B, storage_kind=SqlType.VARCHAR, description='Content hash for exact object identity. Required for Cache Pressure Analysis.', required_by=('cache_pressure', 'pop_latency_regression')), capture=Capture(vcl='"digest":"%{req.digest}V"', wire_slot=19, typical_bytes=47), high_scale=HighScale(materialized_cf='String', hs_dimension_col='digest', hs_extra_agg_dim=True, hs_dashboard_bucket_group=0), cloud=Cloud(summary=True, card_category='cache'), presentation=Presentation(dashboard_category='cache', note='Required for Cache Pressure Analysis (eviction detection).'))),
    _to_catalog_entry(LogField(semantic=Semantic(code='pop', label='Edge PoP', group=Group.C, storage_kind=SqlType.VARCHAR, description='Fastly Point of Presence code (e.g. JFK, LHR, SYD).', required_by=('cache_pressure',)), capture=Capture(vcl='"pop":"%{server.datacenter}V"', wire_slot=20, typical_bytes=18), high_scale=HighScale(materialized_cf='LowCardinality(String)', hs_dimension_col='pop', hs_extra_agg_dim=True, hs_dashboard_bucket_group=2), cloud=Cloud(summary=True, card_category='edge'), presentation=Presentation(dashboard_category='edge', filter_common=True, formatter='pop'))),
    _to_catalog_entry(LogField(semantic=Semantic(code='backend', label='Backend', group=Group.C, storage_kind=SqlType.VARCHAR, description='Origin backend name as configured in Fastly.'), capture=Capture(vcl='"backend":"%{json.escape(req.backend)}V"', wire_slot=21, typical_bytes=21), high_scale=HighScale(materialized_cf='LowCardinality(String)', hs_dimension_col='backend', hs_extra_agg_dim=True, hs_dashboard_bucket_group=1), cloud=Cloud(summary=True, card_category='edge'), presentation=Presentation(dashboard_category='edge', filter_common=True))),
    _to_catalog_entry(LogField(semantic=Semantic(code='edge', label='Edge Hit', group=Group.C, storage_kind=SqlType.BOOLEAN, description='True when the request hit the real edge (not a shield or restart).'), capture=Capture(vcl='"edge":%{if(fastly.ff.visits_this_service == 0, "1", "0")}V', wire_slot=22, typical_bytes=9), high_scale=HighScale(materialized_cf='LowCardinality(String)', hs_dimension_col='edge', hs_extra_agg_dim=True, hs_dashboard_bucket_group=0), cloud=Cloud(summary=True, card_category='edge'), presentation=Presentation(dashboard_category='edge', filter_common=True))),
    _to_catalog_entry(LogField(semantic=Semantic(code='ttfb', label='Time to First Byte (s)', group=Group.C, storage_kind=SqlType.FLOAT, description='Seconds from request receipt to first byte of response from origin. Subtract from elapsed to isolate Fastly processing time.', required_by=('region_latency',)), capture=Capture(vcl='"ttfb":%{if(time.to_first_byte > 0s, regsub("" + time.to_first_byte, "s$", ""), "null")}V', wire_slot=23, typical_bytes=14), high_scale=HighScale(materialized_cf='String'), presentation=Presentation(formatter='number', unit='s', precision=3))),
    _to_catalog_entry(LogField(semantic=Semantic(code='server_region', label='Server Region', group=Group.C, storage_kind=SqlType.VARCHAR, description='Fastly billing region of the serving PoP (e.g. NA, EU, APAC). Captured at edge for accurate attribution through shields.', required_by=('region_latency',)), capture=Capture(vcl='"server_region":"%{json.escape(if(req.http.x-fos-edge-data:srv_region != "", req.http.x-fos-edge-data:srv_region, server.region))}V"', wire_slot=24, typical_bytes=20, edge_capture=('srv_region', 'server.region')), high_scale=HighScale(materialized_cf='LowCardinality(String)', hs_dimension_col='server_region', hs_extra_agg_dim=True, hs_dashboard_bucket_group=1), cloud=Cloud(summary=True, card_category='edge'), presentation=Presentation(dashboard_category='edge'))),
    _to_catalog_entry(LogField(semantic=Semantic(code='is_ipv6', label='IPv6', group=Group.C, storage_kind=SqlType.BOOLEAN, description='True when the client connected over IPv6. IPv6 clients can have different routing and latency profiles.'), capture=Capture(vcl='"is_ipv6":%{if(req.http.x-fos-edge-data:is_ipv6 ~ "^[0-9]+$", req.http.x-fos-edge-data:is_ipv6, if(req.is_ipv6, "1", "0"))}V', wire_slot=25, typical_bytes=12, edge_capture=('is_ipv6', 'if(req.is_ipv6, "1", "0")')), high_scale=HighScale(materialized_cf='LowCardinality(String)', hs_dimension_col='is_ipv6', hs_extra_agg_dim=True, hs_dashboard_bucket_group=0), cloud=Cloud(summary=True, card_category='edge'), presentation=Presentation(dashboard_category='edge'))),
    _to_catalog_entry(LogField(semantic=Semantic(code='conn_requests', label='Conn. Request Count', group=Group.C, storage_kind=SqlType.USMALLINT, description='Number of requests made on this TCP/QUIC connection. High values indicate HTTP/2 keep-alive multiplexing.', required_by=('connection_abuse',)), capture=Capture(vcl='"conn_requests":%{if(req.http.x-fos-edge-data:conn_reqs ~ "^[0-9]+$", req.http.x-fos-edge-data:conn_reqs, if(client.requests > 0, "" + client.requests, "null"))}V', wire_slot=26, typical_bytes=20, edge_capture=('conn_reqs', 'if(client.requests > 0, "" + client.requests, "null")')), high_scale=HighScale(materialized_cf='LowCardinality(String)'), presentation=Presentation(filter_picker=False))),
    _to_catalog_entry(LogField(semantic=Semantic(code='tls', label='TLS Version', group=Group.C, storage_kind=SqlType.VARCHAR, description='TLS protocol version as a float: 1.2 or 1.3.'), capture=Capture(vcl='"tls":"%{json.escape(if(req.http.x-fos-edge-data:tls != "", req.http.x-fos-edge-data:tls, if(tls.client.protocol != "", regsub(tls.client.protocol, "^TLSv", ""), "")))}V"', wire_slot=27, typical_bytes=10, edge_capture=('tls', 'if(tls.client.protocol != "", regsub(tls.client.protocol, "^TLSv", ""), "null")')), high_scale=HighScale(materialized_cf='LowCardinality(String)', hs_dimension_col='tls', hs_extra_agg_dim=True, hs_dashboard_bucket_group=0), cloud=Cloud(summary=True, card_category='edge'), presentation=Presentation(dashboard_category='edge', filter_common=True, formatter='number', precision=1))),
    _to_catalog_entry(LogField(semantic=Semantic(code='country', label='Country', group=Group.D, storage_kind=SqlType.VARCHAR, description='ISO 3166-1 alpha-2 country code (e.g. US, DE, JP). Enables world map.', required_by=('new_country_traffic', 'city_surges', 'city_error_spikes', 'city_latency_regressions', 'new_city_traffic')), capture=Capture(vcl='"country":"%{json.escape(if(req.http.x-fos-edge-data:country != "", req.http.x-fos-edge-data:country, client.geo.country_code))}V"', wire_slot=28, typical_bytes=15, edge_capture=('country', 'client.geo.country_code'), individually_toggleable=True), high_scale=HighScale(hs_dimension_col='country', hs_dashboard_bucket_group=0), cloud=Cloud(summary=True, card_category='geo'), presentation=Presentation(dashboard_category='geo', filter_common=True, formatter='country'))),
    _to_catalog_entry(LogField(semantic=Semantic(code='city', label='City', group=Group.D, storage_kind=SqlType.VARCHAR, description='City name from Fastly geo-IP. Variable length.', required_by=('city_surges', 'city_error_spikes', 'city_latency_regressions', 'new_city_traffic')), capture=Capture(vcl='"city":"%{json.escape(if(req.http.x-fos-edge-data:city != "", req.http.x-fos-edge-data:city, client.geo.city))}V"', wire_slot=29, typical_bytes=18, edge_capture=('city', 'client.geo.city'), individually_toggleable=True), high_scale=HighScale(materialized_cf='LowCardinality(String)', hs_dimension_col='city', hs_extra_agg_dim=True, hs_dashboard_bucket_group=0), cloud=Cloud(summary=True, card_category='geo'), presentation=Presentation(dashboard_category='geo', filter_common=True, formatter='city'))),
    _to_catalog_entry(LogField(semantic=Semantic(code='region', label='Region', group=Group.D, storage_kind=SqlType.VARCHAR, description='ISO 3166-2 region/state/province code.'), capture=Capture(vcl='"region":"%{json.escape(if(req.http.x-fos-edge-data:region != "", req.http.x-fos-edge-data:region, if(client.geo.region == "?", "", client.geo.region)))}V"', wire_slot=30, typical_bytes=14, edge_capture=('region', 'client.geo.region'), individually_toggleable=True), high_scale=HighScale(materialized_cf='LowCardinality(String)', hs_dimension_col='region', hs_extra_agg_dim=True, hs_dashboard_bucket_group=1), cloud=Cloud(summary=True, card_category='geo'), presentation=Presentation(dashboard_category='geo', formatter='region'))),
    _to_catalog_entry(LogField(semantic=Semantic(code='lat', label='Latitude', group=Group.E, storage_kind=SqlType.FLOAT, description='Client latitude (-90 to 90). Null for unresolvable IPs.', required_by=('network_asn_health',)), capture=Capture(vcl='"lat":%{if(req.http.x-fos-edge-data:lat ~ "^-?[0-9]+(\\.[0-9]+)?$", req.http.x-fos-edge-data:lat, if(client.geo.country_code != "?", "" + client.geo.latitude, "null"))}V', wire_slot=31, typical_bytes=12, edge_capture=('lat', 'if(client.geo.country_code != "?", "" + client.geo.latitude, "")')), high_scale=HighScale(materialized_cf='String'), presentation=Presentation(formatter='number', precision=4))),
    _to_catalog_entry(LogField(semantic=Semantic(code='lon', label='Longitude', group=Group.E, storage_kind=SqlType.FLOAT, description='Client longitude (-180 to 180). Null for unresolvable IPs.', required_by=('network_asn_health',)), capture=Capture(vcl='"lon":%{if(req.http.x-fos-edge-data:lon ~ "^-?[0-9]+(\\.[0-9]+)?$", req.http.x-fos-edge-data:lon, if(client.geo.country_code != "?", "" + client.geo.longitude, "null"))}V', wire_slot=32, typical_bytes=13, edge_capture=('lon', 'if(client.geo.country_code != "?", "" + client.geo.longitude, "")')), high_scale=HighScale(materialized_cf='String'), presentation=Presentation(formatter='number', precision=4))),
    _to_catalog_entry(LogField(semantic=Semantic(code='metro', label='Metro Code', group=Group.E, storage_kind=SqlType.USMALLINT, description='US DMA metro area code (e.g. 501 = New York City). Empty for non-US.', required_by=('metro_delivery_degradation',)), capture=Capture(vcl='"metro":%{if(req.http.x-fos-edge-data:metro ~ "^[0-9]+$", req.http.x-fos-edge-data:metro, if(client.geo.metro_code > 0, "" + client.geo.metro_code, "null"))}V', wire_slot=33, typical_bytes=14, edge_capture=('metro', 'if(client.geo.metro_code > 0, "" + client.geo.metro_code, "")')), high_scale=HighScale(materialized_cf='LowCardinality(String)', hs_dimension_col='metro', hs_extra_agg_dim=True, hs_dashboard_bucket_group=1), cloud=Cloud(summary=True, card_category='geo'), presentation=Presentation(dashboard_category='geo'))),
    _to_catalog_entry(LogField(semantic=Semantic(code='asn', label='ASN', group=Group.F, storage_kind=SqlType.UINTEGER, description='Client Autonomous System Number (ISP identity). Enables ASN-level analysis.', required_by=('asn_concentration', 'asn_hosting_shift', 'new_asn_traffic', 'network_asn_health', 'region_latency')), capture=Capture(vcl='"asn":%{if(req.http.x-fos-edge-data:asn ~ "^[0-9]+$", req.http.x-fos-edge-data:asn, if(client.as.number > 0, "" + client.as.number, "null"))}V', wire_slot=34, typical_bytes=11, edge_capture=('asn', 'if(client.as.number > 0, "" + client.as.number, "")')), high_scale=HighScale(materialized_cf='LowCardinality(String)', hs_dimension_col='asn', hs_extra_agg_dim=True, hs_dashboard_bucket_group=1), cloud=Cloud(summary=True, card_category='request'), presentation=Presentation(dashboard_category='request', filter_common=True))),
    _to_catalog_entry(LogField(semantic=Semantic(code='tcp_rtt', label='TCP RTT (µs)', group=Group.F, storage_kind=SqlType.UINTEGER, description='TCP round-trip time in microseconds at the Fastly edge.', required_by=('network_asn_health',)), capture=Capture(vcl='"tcp_rtt":%{if(req.http.x-fos-edge-data:rtt ~ "^[0-9]+$", req.http.x-fos-edge-data:rtt, if(client.socket.tcpi_rtt > 0, "" + client.socket.tcpi_rtt, "null"))}V', wire_slot=35, typical_bytes=19, edge_capture=('rtt', 'if(client.socket.tcpi_rtt > 0, "" + client.socket.tcpi_rtt, "")')), high_scale=HighScale(materialized_cf='String'), presentation=Presentation(dashboard_category='network', formatter='number', unit='µs'))),
    _to_catalog_entry(LogField(semantic=Semantic(code='transport', label='Transport Protocol', group=Group.F, storage_kind=SqlType.VARCHAR, description="Transport protocol: 'tcp' or 'quic'. Low-cardinality; essentially free in Parquet.", required_by=('network_asn_health', 'http3_fallback')), capture=Capture(vcl='"transport":"%{json.escape(if(req.http.x-fos-edge-data:transport != "", req.http.x-fos-edge-data:transport, transport.type))}V"', wire_slot=36, typical_bytes=18, edge_capture=('transport', 'transport.type')), high_scale=HighScale(materialized_cf='LowCardinality(String)', hs_dimension_col='transport', hs_extra_agg_dim=True, hs_dashboard_bucket_group=1), cloud=Cloud(summary=True, card_category='network'), presentation=Presentation(dashboard_category='network'))),
    _to_catalog_entry(LogField(semantic=Semantic(code='ploss', label='Packet Loss', group=Group.G, storage_kind=SqlType.FLOAT, description='Packet loss fraction (0.0–1.0). Direct indicator of network congestion.', required_by=('network_asn_health',)), capture=Capture(vcl='"ploss":%{if(req.http.x-fos-edge-data:ploss ~ "^-?[0-9]+(\\.[0-9]+)?$", req.http.x-fos-edge-data:ploss, if(client.socket.ploss > 0, "" + client.socket.ploss, "null"))}V', wire_slot=37, typical_bytes=18, edge_capture=('ploss', 'if(client.socket.ploss > 0, "" + client.socket.ploss, "")')), high_scale=HighScale(materialized_cf='String'), presentation=Presentation(dashboard_category='network', formatter='percent', precision=4))),
    _to_catalog_entry(LogField(semantic=Semantic(code='rtt_min', label='Minimum RTT (µs)', group=Group.G, storage_kind=SqlType.UINTEGER, description='Minimum RTT seen on this TCP connection (geography baseline). Delta from tcp_rtt isolates congestion.', required_by=('network_asn_health',)), capture=Capture(vcl='"rtt_min":%{if(req.http.x-fos-edge-data:rtt_min ~ "^[0-9]+$", req.http.x-fos-edge-data:rtt_min, if(client.socket.tcpi_min_rtt > 0, "" + client.socket.tcpi_min_rtt, "null"))}V', wire_slot=38, typical_bytes=19, edge_capture=('rtt_min', 'if(client.socket.tcpi_min_rtt > 0, "" + client.socket.tcpi_min_rtt, "")')), high_scale=HighScale(materialized_cf='String'), presentation=Presentation(dashboard_category='network', formatter='number', unit='µs'))),
    _to_catalog_entry(LogField(semantic=Semantic(code='rtt_var', label='RTT Variance / Jitter (µs)', group=Group.G, storage_kind=SqlType.UINTEGER, description='RTT variance in microseconds. Jitter causes streaming buffer stalls more than raw latency.', required_by=('network_asn_health',)), capture=Capture(vcl='"rtt_var":%{if(req.http.x-fos-edge-data:rtt_var ~ "^[0-9]+$", req.http.x-fos-edge-data:rtt_var, if(client.socket.tcpi_rttvar > 0, "" + client.socket.tcpi_rttvar, "null"))}V', wire_slot=39, typical_bytes=18, edge_capture=('rtt_var', 'if(client.socket.tcpi_rttvar > 0, "" + client.socket.tcpi_rttvar, "")')), high_scale=HighScale(materialized_cf='String'), presentation=Presentation(dashboard_category='network', formatter='number', unit='µs'))),
    _to_catalog_entry(LogField(semantic=Semantic(code='retrans', label='TCP Retransmissions', group=Group.G, storage_kind=SqlType.UTINYINT, description='Retransmitted TCP packets since request start, measured at log time on the direct edge. Multiplexed request attribution is approximate.', required_by=('network_asn_health',)), capture=Capture(vcl='"retrans":%{if(fastly.ff.visits_this_service == 0, if(transport.type == "tcp" && client.socket.tcpi_delta_retrans >= 0, "" + client.socket.tcpi_delta_retrans, "null"), if(req.http.x-fos-edge-data:retrans ~ "^[0-9]+$", req.http.x-fos-edge-data:retrans, if(client.socket.tcpi_delta_retrans > 0, "" + client.socket.tcpi_delta_retrans, "null")))}V', wire_slot=40, typical_bytes=15, edge_capture=('retrans', 'if(client.socket.tcpi_delta_retrans > 0, "" + client.socket.tcpi_delta_retrans, "null")')), high_scale=HighScale(materialized_cf='String'), presentation=Presentation(dashboard_category='network', formatter='number'))),
    _to_catalog_entry(LogField(semantic=Semantic(code='bw', label='Bandwidth Estimate', group=Group.K, storage_kind=SqlType.UBIGINT, description="Fastly's estimated bandwidth for this connection (bytes/sec or bits/sec — see note). Only applicable for QUIC; TCP connections should use delivery_rate instead."), capture=Capture(vcl='"bw":%{if(req.http.x-fos-edge-data:bw ~ "^[0-9]+$", req.http.x-fos-edge-data:bw, if(transport.bw_estimate > 0, "" + transport.bw_estimate, "null"))}V', wire_slot=41, typical_bytes=17, edge_capture=('bw', 'if(transport.bw_estimate > 0, "" + transport.bw_estimate, "null")')), presentation=Presentation(dashboard_category='quic', formatter='bytes'))),
    _to_catalog_entry(LogField(semantic=Semantic(code='c_speed', label='Connection Speed Class', group=Group.G, storage_kind=SqlType.VARCHAR, description='Geo-IP speed classification: broadband, cable, dsl, mobile, satellite, dialup. Low-cardinality.', required_by=('network_asn_health', 'connection_type_mix')), capture=Capture(vcl='"c_speed":"%{json.escape(if(req.http.x-fos-edge-data:c_speed != "", req.http.x-fos-edge-data:c_speed, if(client.geo.conn_speed == "?", "", client.geo.conn_speed)))}V"', wire_slot=42, typical_bytes=14, edge_capture=('c_speed', vcl_encode_chain('client.geo.conn_speed', CONN_SPEED_ENCODE)), enum_encode=CONN_SPEED_ENCODE, enum_encode_table='CONN_SPEED_ENCODE'), high_scale=HighScale(materialized_cf='LowCardinality(String)', hs_dimension_col='c_speed', hs_extra_agg_dim=True, hs_dashboard_bucket_group=1), cloud=Cloud(summary=True, card_category='network'), presentation=Presentation(dashboard_category='network'))),
    _to_catalog_entry(LogField(semantic=Semantic(code='c_type', label='Connection Type', group=Group.G, storage_kind=SqlType.VARCHAR, description='Geo-IP connection type: residential, commercial, cellular, corporate. Low-cardinality.', required_by=('network_asn_health', 'connection_type_mix')), capture=Capture(vcl='"c_type":"%{json.escape(if(req.http.x-fos-edge-data:c_type != "", req.http.x-fos-edge-data:c_type, if(client.geo.conn_type == "?", "", client.geo.conn_type)))}V"', wire_slot=43, typical_bytes=27, edge_capture=('c_type', 'if(client.geo.conn_type == "?", "", client.geo.conn_type)')), high_scale=HighScale(materialized_cf='LowCardinality(String)', hs_dimension_col='c_type', hs_extra_agg_dim=True, hs_dashboard_bucket_group=1), cloud=Cloud(summary=True, card_category='network'), presentation=Presentation(dashboard_category='network'))),
    _to_catalog_entry(LogField(semantic=Semantic(code='delivery_rate', label='TCP Delivery Rate', group=Group.G, storage_kind=SqlType.UBIGINT, description='Actual TCP delivery rate in bytes/sec measured by the kernel. More reliable than bandwidth estimate for TCP connections.', required_by=('network_asn_health', 'metro_delivery_degradation')), capture=Capture(vcl='"delivery_rate":%{if(req.http.x-fos-edge-data:del_rate ~ "^[0-9]+$", req.http.x-fos-edge-data:del_rate, if(client.socket.tcpi_delivery_rate > 0, "" + client.socket.tcpi_delivery_rate, "null"))}V', wire_slot=44, typical_bytes=22, edge_capture=('del_rate', 'if(client.socket.tcpi_delivery_rate > 0, "" + client.socket.tcpi_delivery_rate, "null")')), high_scale=HighScale(materialized_cf='String'), presentation=Presentation(dashboard_category='network', formatter='bytes'))),
    _to_catalog_entry(LogField(semantic=Semantic(code='data_segs_out', label='TCP Data Segments Out', group=Group.G, storage_kind=SqlType.UINTEGER, description='Total TCP data segments sent on this connection. Enables retransmit ratio: retrans / data_segs_out.', required_by=('network_asn_health',)), capture=Capture(vcl='"data_segs_out":%{if(req.http.x-fos-edge-data:data_segs ~ "^[0-9]+$", req.http.x-fos-edge-data:data_segs, if(client.socket.tcpi_data_segs_out > 0, "" + client.socket.tcpi_data_segs_out, "null"))}V', wire_slot=45, typical_bytes=21, edge_capture=('data_segs', 'if(client.socket.tcpi_data_segs_out > 0, "" + client.socket.tcpi_data_segs_out, "null")')), presentation=Presentation(dashboard_category='network', formatter='number'))),
    _to_catalog_entry(LogField(semantic=Semantic(code='ja3', label='JA3 Fingerprint', group=Group.H, storage_kind=SqlType.VARCHAR, description='MD5 TLS client fingerprint. Older standard; widely supported. 41 bytes avg.', required_by=('botnet_grouping',)), capture=Capture(vcl='"ja3":"%{json.escape(if(req.http.x-fos-edge-data:ja3 != "", req.http.x-fos-edge-data:ja3, tls.client.ja3_md5))}V"', wire_slot=46, typical_bytes=41, edge_capture=('ja3', 'tls.client.ja3_md5'), individually_toggleable=True), high_scale=HighScale(materialized_cf='LowCardinality(String)', hs_dimension_col='ja3', hs_extra_agg_dim=True, hs_dashboard_bucket_group=1), cloud=Cloud(summary=True, ip_sketch=True, ip_sketch_order=4, card_category='security'), presentation=Presentation(dashboard_category='security', filter_common=True))),
    _to_catalog_entry(LogField(semantic=Semantic(code='ja4', label='JA4 Fingerprint', group=Group.H, storage_kind=SqlType.VARCHAR, description='Newer, richer TLS fingerprint standard. 43 bytes avg.', required_by=('botnet_grouping',)), capture=Capture(vcl='"ja4":"%{json.escape(if(req.http.x-fos-edge-data:ja4 != "", req.http.x-fos-edge-data:ja4, tls.client.ja4))}V"', wire_slot=47, typical_bytes=43, edge_capture=('ja4', 'tls.client.ja4'), individually_toggleable=True), high_scale=HighScale(materialized_cf='LowCardinality(String)', hs_dimension_col='ja4', hs_extra_agg_dim=True, hs_dashboard_bucket_group=2), cloud=Cloud(summary=True, ip_sketch=True, ip_sketch_order=3, card_category='security'), presentation=Presentation(dashboard_category='security', filter_common=True))),
    _to_catalog_entry(LogField(semantic=Semantic(code='tls_ciphers_sha', label='TLS Cipher Suite SHA', group=Group.H, storage_kind=SqlType.VARCHAR, description="SHA fingerprint of the client's offered cipher suite list. Evasion-resistant complement to JA3/JA4 for bot farm detection.", required_by=('cipher_spread',)), capture=Capture(vcl='"tls_ciphers_sha":"%{json.escape(if(req.http.x-fos-edge-data:tls_csha != "", req.http.x-fos-edge-data:tls_csha, tls.client.ciphers_list_sha))}V"', wire_slot=48, typical_bytes=48, edge_capture=('tls_csha', 'tls.client.ciphers_list_sha'), individually_toggleable=True), high_scale=HighScale(materialized_cf='LowCardinality(String)', hs_dimension_col='tls_ciphers_sha', hs_extra_agg_dim=True, hs_dashboard_bucket_group=1), cloud=Cloud(summary=True, ip_sketch=True, ip_sketch_order=0, card_category='security'), presentation=Presentation(dashboard_category='security', filter_common=True))),
    _to_catalog_entry(LogField(semantic=Semantic(code='p_type', label='Proxy Type', group=Group.I, storage_kind=SqlType.VARCHAR, description='Anonymizing proxy type: VPN, Tor, DCH (data center), etc.', required_by=('asn_hosting_shift', 'proxy_surge')), capture=Capture(vcl='"p_type":"%{json.escape(if(req.http.x-fos-edge-data:p_type != "", req.http.x-fos-edge-data:p_type, if(client.geo.proxy_type == "?", "", client.geo.proxy_type)))}V"', wire_slot=49, typical_bytes=10, edge_capture=('p_type', vcl_encode_chain('client.geo.proxy_type', PROXY_TYPE_ENCODE)), enum_encode=PROXY_TYPE_ENCODE, enum_encode_table='PROXY_TYPE_ENCODE'), high_scale=HighScale(materialized_cf='LowCardinality(String)', hs_dimension_col='p_type', hs_extra_agg_dim=True, hs_dashboard_bucket_group=2), cloud=Cloud(summary=True, card_category='security'), presentation=Presentation(dashboard_category='security', filter_common=True))),
    _to_catalog_entry(LogField(semantic=Semantic(code='p_desc', label='Proxy Description', group=Group.I, storage_kind=SqlType.VARCHAR, description='Anonymizing proxy provider name.', required_by=('proxy_surge',)), capture=Capture(vcl='"p_desc":"%{json.escape(if(req.http.x-fos-edge-data:p_desc != "", req.http.x-fos-edge-data:p_desc, if(client.geo.proxy_description == "?", "", client.geo.proxy_description)))}V"', wire_slot=50, typical_bytes=10, edge_capture=('p_desc', vcl_encode_chain('client.geo.proxy_description', PROXY_DESC_ENCODE)), enum_encode=PROXY_DESC_ENCODE, enum_encode_table='PROXY_DESC_ENCODE'), high_scale=HighScale(materialized_cf='LowCardinality(String)', hs_dimension_col='p_desc', hs_extra_agg_dim=True, hs_dashboard_bucket_group=2), cloud=Cloud(summary=True, card_category='security'), presentation=Presentation(dashboard_category='security', filter_common=True))),
    _to_catalog_entry(LogField(semantic=Semantic(code='waf', label='WAF Executed', group=Group.J, storage_kind=SqlType.BOOLEAN, description='Whether NGWAF inspected this request (waf.inspection.verdict or waf.executed is set). NGWAF runs only on cache misses and passes, so hits are false.', required_by=('waf_signal_spikes',)), capture=Capture(vcl='"waf":%{if(waf.inspection.verdict !~ "(?i)^(none)?$" || waf.executed || (req.http.x-sigsci-agentresponse && req.http.x-sigsci-agentresponse != ""), "1", "0")}V', wire_slot=51, typical_bytes=8), high_scale=HighScale(materialized_cf='LowCardinality(String)', hs_dimension_col='waf', hs_extra_agg_dim=True, hs_dashboard_bucket_group=2), cloud=Cloud(summary=True, card_category='security'), presentation=Presentation(dashboard_category='security', filter_common=True))),
    _to_catalog_entry(LogField(semantic=Semantic(code='waf_resp', label='WAF Agent Response', group=Group.J, storage_kind=SqlType.USMALLINT, description='NGWAF decision code: waf.inspection.agentresponse when set, else resp.status for a block verdict, else x-sigsci-agentresponse for VCL NGWAF, else 200 for allow; null when uninspected.', required_by=('waf_signal_spikes',)), capture=Capture(vcl='"waf_resp":%{if(waf.inspection.verdict !~ "(?i)^(none)?$" && waf.inspection.agentresponse > 0, std.itoa(waf.inspection.agentresponse), if(waf.inspection.verdict ~ "(?i)^block$", std.itoa(resp.status), if(req.http.x-sigsci-agentresponse && req.http.x-sigsci-agentresponse ~ "^[0-9]+$", req.http.x-sigsci-agentresponse, if(waf.inspection.verdict ~ "(?i)^allow$", "200", "null"))))}V', wire_slot=52, typical_bytes=16), high_scale=HighScale(materialized_cf='LowCardinality(String)', hs_dimension_col='waf_resp', hs_extra_agg_dim=True, hs_dashboard_bucket_group=2), cloud=Cloud(summary=True, card_category='security'), presentation=Presentation(dashboard_category='security', filter_common=True, formatter='status'))),
    _to_catalog_entry(LogField(semantic=Semantic(code='waf_ms', label='WAF Latency (ms)', group=Group.J, storage_kind=SqlType.UINTEGER, description='NGWAF inspection decision time in ms (waf.inspection.decision_ms or x-sigsci-decision-ms); null when uninspected.'), capture=Capture(vcl='"waf_ms":%{if(waf.inspection.verdict !~ "(?i)^(none)?$" && waf.inspection.decision_ms > 0, std.itoa(waf.inspection.decision_ms), if(req.http.x-sigsci-decision-ms && req.http.x-sigsci-decision-ms ~ "^[0-9]+$", req.http.x-sigsci-decision-ms, if(waf.inspection.verdict !~ "(?i)^(none)?$" && waf.inspection.decision_ms >= 0, std.itoa(waf.inspection.decision_ms), "null")))}V', wire_slot=53, typical_bytes=13), high_scale=HighScale(materialized_cf='String'), presentation=Presentation(filter_picker=False, formatter='number', unit='ms'))),
    _to_catalog_entry(LogField(semantic=Semantic(code='waf_sig', label='WAF Signal Tags', group=Group.J, storage_kind=SqlType.VARCHAR, description='NGWAF signal tags from waf.inspection.tags or x-sigsci-tags (e.g. SQLI, XSS, TRAVERSAL).', required_by=('waf_signal_spikes',)), capture=Capture(vcl='"waf_sig":"%{json.escape(if(waf.inspection.tags != "", waf.inspection.tags, if(req.http.x-sigsci-tags, req.http.x-sigsci-tags, "")))}V"', wire_slot=54, typical_bytes=13), high_scale=HighScale(materialized_cf='LowCardinality(String)', hs_dimension_col='waf_sig', hs_extra_agg_dim=True))),
    _to_catalog_entry(LogField(semantic=Semantic(code='waf_req_id', label='WAF Request ID', group=Group.J, storage_kind=SqlType.VARCHAR, description='NGWAF request correlation ID header, when the edge integration sets one.'), capture=Capture(vcl='"waf_req_id":"%{if(req.http.x-fastly-ngwaf:requestid != "", json.escape(req.http.x-fastly-ngwaf:requestid), if(req.http.x-sigsci-requestid != "", json.escape(req.http.x-sigsci-requestid), ""))}V"', vcl_format='"waf_req_id":"%{if(waf.inspection.request_id != "", json.escape(waf.inspection.request_id), if(req.http.x-fastly-ngwaf:requestid != "", json.escape(req.http.x-fastly-ngwaf:requestid), if(req.http.x-sigsci-requestid != "", json.escape(req.http.x-sigsci-requestid), "")))}V"', wire_slot=55, typical_bytes=16), high_scale=HighScale(hs_extra_agg_dim=True))),
    _to_catalog_entry(LogField(semantic=Semantic(code='q_rtt', label='QUIC Smoothed RTT (µs)', group=Group.K, storage_kind=SqlType.UINTEGER, description='QUIC smoothed RTT in microseconds. Null for TCP connections.'), capture=Capture(vcl='"q_rtt":%{if(req.http.x-fos-edge-data:q_rtt ~ "^[0-9]+$", req.http.x-fos-edge-data:q_rtt, if(transport.type == "quic", "" + quic.rtt.smoothed, "null"))}V', wire_slot=56, typical_bytes=19, edge_capture=('q_rtt', 'if(transport.type == "quic", "" + quic.rtt.smoothed, "null")')), presentation=Presentation(dashboard_category='quic', formatter='number', unit='µs'))),
    _to_catalog_entry(LogField(semantic=Semantic(code='q_rtt_var', label='QUIC RTT Variance (µs)', group=Group.K, storage_kind=SqlType.UINTEGER, description='QUIC RTT variance in microseconds. Null for TCP connections.'), capture=Capture(vcl='"q_rtt_var":%{if(req.http.x-fos-edge-data:q_rtt_var ~ "^[0-9]+$", req.http.x-fos-edge-data:q_rtt_var, if(transport.type == "quic", "" + quic.rtt.variance, "null"))}V', wire_slot=57, typical_bytes=19, edge_capture=('q_rtt_var', 'if(transport.type == "quic", "" + quic.rtt.variance, "null")')), presentation=Presentation(dashboard_category='quic', formatter='number', unit='µs'))),
    _to_catalog_entry(LogField(semantic=Semantic(code='q_lost', label='QUIC Packets Lost', group=Group.K, storage_kind=SqlType.UINTEGER, description='QUIC packets lost counter. Null for TCP connections.'), capture=Capture(vcl='"q_lost":%{if(req.http.x-fos-edge-data:q_lost ~ "^[0-9]+$", req.http.x-fos-edge-data:q_lost, if(transport.type == "quic", "" + quic.num_packets.lost, "null"))}V', wire_slot=58, typical_bytes=17, edge_capture=('q_lost', 'if(transport.type == "quic", "" + quic.num_packets.lost, "null")')), presentation=Presentation(dashboard_category='quic', formatter='number'))),
    _to_catalog_entry(LogField(semantic=Semantic(code='q_cwnd', label='QUIC Congestion Window', group=Group.K, storage_kind=SqlType.UINTEGER, description='QUIC congestion window size. Null for TCP connections.'), capture=Capture(vcl='"q_cwnd":%{if(req.http.x-fos-edge-data:q_cwnd ~ "^[0-9]+$", req.http.x-fos-edge-data:q_cwnd, if(transport.type == "quic", "" + quic.cc.cwnd, "null"))}V', wire_slot=59, typical_bytes=16, edge_capture=('q_cwnd', 'if(transport.type == "quic", "" + quic.cc.cwnd, "null")')), presentation=Presentation(dashboard_category='quic', formatter='number'))),
    _to_catalog_entry(LogField(semantic=Semantic(code='ottfb', label='Origin TTFB (µs)', group=Group.L, storage_kind=SqlType.UBIGINT, description='µs from fetch start to first byte of origin/shield response headers. Null on HITs.', query_type='DOUBLE', required_by=('origin_latency_spike', 'region_latency')), capture=Capture(vcl='"ottfb":%{if(req.http.x-of-ttfb ~ "^[0-9]+$", req.http.x-of-ttfb, "null")}V', wire_slot=60, typical_bytes=16, origin_timing_hook=True), high_scale=HighScale(materialized_cf='String'), presentation=Presentation(dashboard_category='origin', formatter='number', unit='µs'))),
    _to_catalog_entry(LogField(semantic=Semantic(code='ottlb', label='Origin TTLB (µs)', group=Group.L, storage_kind=SqlType.UBIGINT, description='µs from fetch start to full response body received. Null on HITs.', query_type='DOUBLE', required_by=('origin_latency_spike',)), capture=Capture(vcl='"ottlb":%{if(req.http.x-of-ttlb ~ "^[0-9]+$", req.http.x-of-ttlb, "null")}V', wire_slot=61, typical_bytes=16, origin_timing_hook=True), high_scale=HighScale(materialized_cf='String'), presentation=Presentation(dashboard_category='origin', formatter='number', unit='µs'))),
    _to_catalog_entry(LogField(semantic=Semantic(code='oconnect_ms', label='Origin Connect (ms)', group=Group.L, storage_kind=SqlType.UINTEGER, description='Milliseconds to establish the connection (TCP + TLS handshake) to origin/shield, from beresp.handshake_time_to_origin_ms. Distinct from ottfb (first byte). Null on HITs and on failed fetches that never connected — connection timeouts land in vcl_error, where beresp (and therefore the handshake timing) is unavailable.', required_by=('timeout_split',)), capture=Capture(vcl='"oconnect_ms":%{if(req.http.x-of-connect ~ "^[0-9]+$", req.http.x-of-connect, "null")}V', wire_slot=62, typical_bytes=16, origin_timing_hook=True), high_scale=HighScale(materialized_cf='String'), presentation=Presentation(formatter='number', unit='ms'))),
    _to_catalog_entry(LogField(semantic=Semantic(code='ost', label='Origin Status', group=Group.L, storage_kind=SqlType.USMALLINT, description='HTTP status returned by origin or shield. Null on HITs.', required_by=('origin_error_rate', 'origin_ip_failure')), capture=Capture(vcl='"ost":%{if(req.http.x-of-status ~ "^[0-9]+$", req.http.x-of-status, "null")}V', wire_slot=63, typical_bytes=10, origin_timing_hook=True), high_scale=HighScale(materialized_cf='LowCardinality(String)', hs_extra_agg_dim=True), cloud=Cloud(summary=True), presentation=Presentation(dashboard_category='origin', formatter='status'))),
    _to_catalog_entry(LogField(semantic=Semantic(code='obytes', label='Origin Bytes', group=Group.L, storage_kind=SqlType.UBIGINT, description="Bytes written in the response (resp.bytes_written). Null on HITs. Same variable as resp_bytes but null-on-HIT makes it queryable as 'total bytes fetched from origin'."), capture=Capture(vcl='"obytes":%{if(req.http.x-of-start ~ "^[0-9]+$", "" + resp.bytes_written, "null")}V', wire_slot=64, typical_bytes=15, origin_timing_hook=True), high_scale=HighScale(materialized_cf='String'), presentation=Presentation(dashboard_category='origin'))),
    _to_catalog_entry(LogField(semantic=Semantic(code='oip', label='Origin IP', group=Group.L, storage_kind=SqlType.VARCHAR, description='IP address of the backend server that handled the fetch. Null on HITs.', pii=True, pii_kind='ip', required_by=('origin_ip_failure',)), capture=Capture(vcl='"oip":"%{json.escape(if(req.http.x-of-oip, req.http.x-of-oip, ""))}V"', wire_slot=65, typical_bytes=15, origin_timing_hook=True), high_scale=HighScale(materialized_cf='LowCardinality(String)', hs_extra_agg_dim=True), cloud=Cloud(summary=True), presentation=Presentation(dashboard_category='origin'))),
    _to_catalog_entry(LogField(semantic=Semantic(code='oretries', label='Origin Retries', group=Group.L, storage_kind=SqlType.UTINYINT, description='Backend connection retry count before success or failure. Null on HITs.', required_by=('origin_retries',)), capture=Capture(vcl='"oretries":%{if(req.http.x-of-oretries ~ "^[0-9]+$", req.http.x-of-oretries, "null")}V', wire_slot=66, typical_bytes=13, origin_timing_hook=True), high_scale=HighScale(materialized_cf='LowCardinality(String)', hs_extra_agg_dim=True), presentation=Presentation(dashboard_category='origin', formatter='number'))),
    _to_catalog_entry(LogField(semantic=Semantic(code='rid', label='Request ID', group=Group.L, storage_kind=SqlType.VARCHAR, description='8-char random ID generated at this POP. Always set. Use with prid to correlate edge + shield log lines.'), capture=Capture(vcl='"rid":"%{req.http.x-req-id}V"', wire_slot=67, typical_bytes=16), high_scale=HighScale(materialized_cf='String', hs_extra_agg_dim=True))),
    _to_catalog_entry(LogField(semantic=Semantic(code='prid', label='Parent Request ID', group=Group.L, storage_kind=SqlType.VARCHAR, description="Edge POP's rid forwarded to the shield. Non-null only on shield log lines (edge=0, cache=MISS)."), capture=Capture(vcl='"prid":"%{json.escape(req.http.x-edge-req-id)}V"', wire_slot=68, typical_bytes=16, origin_timing_hook=True), high_scale=HighScale(materialized_cf='LowCardinality(String)', hs_extra_agg_dim=True))),
    _to_catalog_entry(LogField(semantic=Semantic(code='io_input_bytes', label='IO Input Bytes', group=Group.M, storage_kind=SqlType.UBIGINT, description='Original image size in bytes before IO processing, from Fastly-Io-Transform-Stats ifsz field.'), capture=Capture(vcl='"io_input_bytes":%{if(req.http.x-fos-io-ifsz ~ "^[0-9]+$", req.http.x-fos-io-ifsz, "null")}V', wire_slot=69, typical_bytes=20), presentation=Presentation(formatter='bytes'))),
    _to_catalog_entry(LogField(semantic=Semantic(code='io_output_bytes', label='IO Output Bytes', group=Group.M, storage_kind=SqlType.UBIGINT, description='Optimized image size in bytes after IO processing, from Fastly-Io-Transform-Stats ofsz field.'), capture=Capture(vcl='"io_output_bytes":%{if(req.http.x-fos-io-ofsz ~ "^[0-9]+$", req.http.x-fos-io-ofsz, "null")}V', wire_slot=70, typical_bytes=20), presentation=Presentation(formatter='bytes'))),
    _to_catalog_entry(LogField(semantic=Semantic(code='io_input_format', label='IO Input Format', group=Group.M, storage_kind=SqlType.VARCHAR, description='Original image format before IO processing, from Fastly-Io-Transform-Stats ifmt field.'), capture=Capture(vcl='"io_input_format":"%{json.escape(if(req.http.x-fos-io-ifmt != "", req.http.x-fos-io-ifmt, ""))}V"', wire_slot=71, typical_bytes=20), high_scale=HighScale(materialized_cf='LowCardinality(String)', hs_dimension_col='io_input_format', hs_extra_agg_dim=True, hs_dashboard_bucket_group=2), cloud=Cloud(summary=True, card_category='io'), presentation=Presentation(dashboard_category='io'))),
    _to_catalog_entry(LogField(semantic=Semantic(code='io_output_format', label='IO Output Format', group=Group.M, storage_kind=SqlType.VARCHAR, description='Output image format after IO processing, from Fastly-Io-Transform-Stats ofmt field.'), capture=Capture(vcl='"io_output_format":"%{json.escape(if(req.http.x-fos-io-ofmt != "", req.http.x-fos-io-ofmt, ""))}V"', wire_slot=72, typical_bytes=20), high_scale=HighScale(materialized_cf='LowCardinality(String)', hs_dimension_col='io_output_format', hs_extra_agg_dim=True, hs_dashboard_bucket_group=2), cloud=Cloud(summary=True, card_category='io'), presentation=Presentation(dashboard_category='io'))),
    _to_catalog_entry(LogField(semantic=Semantic(code='sample_prob', label='Sample Probability', group=Group.L, storage_kind=SqlType.FLOAT, description='Inverse-probability weight denominator recorded at log emission (1.0 for Tier-1 captures, 0.0-1.0 for Tier-2).'), capture=Capture(vcl='"sample_prob":%{if(req.http.x-fla-sample-prob ~ "^(0\\.[0-9]+|1(\\.0+)?)$", req.http.x-fla-sample-prob, "1.0")}V', wire_slot=73, typical_bytes=6, default_off=True), high_scale=HighScale(materialized_cf='String'))),
    _to_catalog_entry(LogField(semantic=Semantic(code='trace_id', label='W3C Trace ID', group=Group.L, storage_kind=SqlType.VARCHAR, description='W3C Trace Context trace ID (32 hex characters).'), capture=Capture(vcl='"trace_id":"%{json.escape(if(req.http.traceparent ~ \"^00-([0-9a-f]{32})-\", re.group.1, \"\"))}V"', wire_slot=74, typical_bytes=34, default_off=True), high_scale=HighScale(materialized_cf='String'))),
    _to_catalog_entry(LogField(semantic=Semantic(code='span_id', label='W3C Span ID', group=Group.L, storage_kind=SqlType.VARCHAR, description='W3C Trace Context span ID (16 hex characters).'), capture=Capture(vcl='"span_id":"%{json.escape(if(req.http.traceparent ~ \"^00-[0-9a-f]{32}-([0-9a-f]{16})-\", re.group.1, \"\"))}V"', wire_slot=75, typical_bytes=18, default_off=True), high_scale=HighScale(materialized_cf='String'))),
    _to_catalog_entry(LogField(semantic=Semantic(code='tls_cipher', label='TLS Client Cipher', group=Group.H, storage_kind=SqlType.VARCHAR, description='OpenSSL name of the cipher suite negotiated with the client on TLS connections (e.g. TLS_AES_128_GCM_SHA256). Empty on plaintext HTTP.'), capture=Capture(vcl='"tls_cipher":"%{json.escape(if(req.http.x-fos-edge-data:tls_cipher != "", req.http.x-fos-edge-data:tls_cipher, tls.client.cipher))}V"', wire_slot=76, typical_bytes=36, edge_capture=('tls_cipher', 'tls.client.cipher'), individually_toggleable=True, default_off=True), high_scale=HighScale(materialized_cf='LowCardinality(String)', hs_dimension_col='tls_cipher', hs_extra_agg_dim=True, hs_dashboard_bucket_group=1), cloud=Cloud(summary=True, ip_sketch=True, ip_sketch_order=1, card_category='security'), presentation=Presentation(dashboard_category='security', filter_common=True))),
    _to_catalog_entry(LogField(semantic=Semantic(code='content_type', label='Content Type', group=Group.B, storage_kind=SqlType.VARCHAR, description='Normalized response Content-Type category (html, json, js, css, image, video, font, xml, text, binary, other; empty when absent). Low-cardinality.'), capture=Capture(vcl='"content_type":"%{if(resp.http.Content-Type == "", "", if(resp.http.Content-Type ~ "(?i)^\\s*(text/html|application/xhtml)", "html", if(resp.http.Content-Type ~ "(?i)^\\s*(application/([a-z0-9.+-]+\\+)?json|text/json)", "json", if(resp.http.Content-Type ~ "(?i)^\\s*(text|application)/(x-)?(java|ecma)script", "js", if(resp.http.Content-Type ~ "(?i)^\\s*text/css", "css", if(resp.http.Content-Type ~ "(?i)^\\s*image/", "image", if(resp.http.Content-Type ~ "(?i)^\\s*video/", "video", if(resp.http.Content-Type ~ "(?i)^\\s*(font/|application/(font|x-font|vnd\\.ms-fontobject|([a-z0-9.+-]*-)?(woff2?|ttf|otf)))", "font", if(resp.http.Content-Type ~ "(?i)^\\s*(text/xml|application/([a-z0-9.+-]+\\+)?xml)", "xml", if(resp.http.Content-Type ~ "(?i)^\\s*text/", "text", if(resp.http.Content-Type ~ "(?i)^\\s*application/(octet-stream|pdf|zip|gzip|wasm)", "binary", "other")))))))))))}V"', wire_slot=77, typical_bytes=22, individually_toggleable=True, default_off=True), high_scale=HighScale(materialized_cf='LowCardinality(String)', hs_dimension_col='content_type', hs_extra_agg_dim=True, hs_dashboard_bucket_group=1), cloud=Cloud(summary=True, categorical_rollup="categorical_count_v1", card_category='cache'), presentation=Presentation(dashboard_category='cache'))),
    _to_catalog_entry(LogField(semantic=Semantic(code='fastly_error', label='Fastly Error Code', group=Group.C, storage_kind=SqlType.VARCHAR, description='Fastly VCL error code raised during the request (fastly.error); empty when no error occurred.', required_by=('fastly_error_spike',)), capture=Capture(vcl='"fastly_error":"%{json.escape(if(fastly.error, fastly.error, ""))}V"', wire_slot=78, typical_bytes=18, individually_toggleable=True, default_off=True), high_scale=HighScale(materialized_cf='LowCardinality(String)', hs_dimension_col='fastly_error', hs_extra_agg_dim=True, hs_dashboard_bucket_group=1), cloud=Cloud(summary=True, categorical_rollup="categorical_count_v1", card_category='edge'), presentation=Presentation(dashboard_category='edge'))),
    _to_catalog_entry(LogField(semantic=Semantic(code='resp_vary', label='Response Vary', group=Group.B, storage_kind=SqlType.VARCHAR, description='Normalized response Vary header (lowercased, trimmed around commas, capped at 64 chars); empty when absent.', required_by=('vary_fragmentation',)), capture=Capture(vcl='"resp_vary":"%{json.escape(substr(std.tolower(regsuball(regsub(regsub(resp.http.Vary, "^\\s+", ""), "\\s+$", ""), "\\s*,\\s*", ",")), 0, 64))}V"', wire_slot=79, typical_bytes=22, individually_toggleable=True, default_off=True), high_scale=HighScale(materialized_cf='LowCardinality(String)', hs_dimension_col='resp_vary', hs_extra_agg_dim=True, hs_dashboard_bucket_group=1), cloud=Cloud(summary=True, categorical_rollup="categorical_count_v1", card_category='cache'), presentation=Presentation(dashboard_category='cache'))),
    _to_catalog_entry(LogField(semantic=Semantic(code='cc_flags', label='Cache-Control Flags', group=Group.B, storage_kind=SqlType.VARCHAR, description='Compact response Cache-Control directive summary (no-store, private, public, no-cache, must-revalidate, immutable, swr); empty when absent.'), capture=Capture(vcl='"cc_flags":"%{json.escape(if(resp.http.Cache-Control == "", "", regsub(if(resp.http.Cache-Control ~ "(?i)(^|,|\\s)no-store(,|\\s|$)", ",no-store", "") + if(resp.http.Cache-Control ~ "(?i)(^|,|\\s)private(,|\\s|$)", ",private", "") + if(resp.http.Cache-Control ~ "(?i)(^|,|\\s)public(,|\\s|$)", ",public", "") + if(resp.http.Cache-Control ~ "(?i)(^|,|\\s)no-cache(,|\\s|=|$)", ",no-cache", "") + if(resp.http.Cache-Control ~ "(?i)(^|,|\\s)must-revalidate(,|\\s|$)", ",must-revalidate", "") + if(resp.http.Cache-Control ~ "(?i)(^|,|\\s)immutable(,|\\s|$)", ",immutable", "") + if(resp.http.Cache-Control ~ "(?i)(^|,|\\s)stale-while-revalidate(,|\\s|=|$)", ",swr", ""), "^,", "")))}V"', wire_slot=80, typical_bytes=24, individually_toggleable=True, default_off=True), high_scale=HighScale(materialized_cf='LowCardinality(String)', hs_dimension_col='cc_flags', hs_extra_agg_dim=True, hs_dashboard_bucket_group=1), cloud=Cloud(summary=True, categorical_rollup="categorical_count_v1", card_category='cache'), presentation=Presentation(dashboard_category='cache'))),
    _to_catalog_entry(LogField(semantic=Semantic(code='ddos_detected', label='DDoS Detected', group=Group.C, storage_kind=SqlType.BOOLEAN, description='True when Fastly DDoS detection flagged the request (fastly.ddos_detected).', required_by=('ddos_detection_events',)), capture=Capture(vcl='"ddos_detected":%{if(fastly.ddos_detected, "1", "0")}V', wire_slot=81, typical_bytes=18, individually_toggleable=True, default_off=True), high_scale=HighScale(materialized_cf='LowCardinality(String)', hs_dimension_col='ddos_detected', hs_extra_agg_dim=True, hs_dashboard_bucket_group=1), cloud=Cloud(summary=True, card_category='edge'), presentation=Presentation(dashboard_category='edge'))),
    _to_catalog_entry(LogField(semantic=Semantic(code='req_is_range', label='Range Request', group=Group.A, storage_kind=SqlType.BOOLEAN, description='True when the request included a non-empty Range header.'), capture=Capture(vcl='"req_is_range":%{if(req.http.Range != "", "1", "0")}V', wire_slot=82, typical_bytes=17, individually_toggleable=True, default_off=True), high_scale=HighScale(materialized_cf='LowCardinality(String)', hs_dimension_col='req_is_range', hs_extra_agg_dim=True, hs_dashboard_bucket_group=1), cloud=Cloud(summary=True, card_category='request'), presentation=Presentation(dashboard_category='request'))),
    _to_catalog_entry(LogField(semantic=Semantic(code='vcl_generation', label='VCL Generation', group=Group.C, storage_kind=SqlType.UINTEGER, description='Currently executing VCL purge generation number (req.vcl.generation); increments on purge-all.'), capture=Capture(vcl='"vcl_generation":%{if(req.vcl.generation > 0, std.itoa(req.vcl.generation), "0")}V', wire_slot=83, typical_bytes=20, individually_toggleable=True, default_off=True), high_scale=HighScale(materialized_cf='LowCardinality(String)', hs_dimension_col='vcl_generation', hs_extra_agg_dim=True, hs_dashboard_bucket_group=1), cloud=Cloud(summary=True, card_category='edge'), presentation=Presentation(dashboard_category='edge'))),
    _m("requests", "Requests", "Total number of requests.", "number", "BIGINT"),
    _m('hit_rate', 'Cache Hit Rate', 'Cache hits as a percentage of cache hits plus misses (Fastly hit_ratio). PASS, synthetic and error requests are excluded.', 'percent', 'DOUBLE', unit='%'),
    _m("5xx", "5xx Errors", "Number of requests with 5xx status codes.", "number", "BIGINT"),
    _m("4xx", "4xx Errors", "Number of requests with 4xx status codes.", "number", "BIGINT"),
    _m("p50_latency", "P50 Latency", "Median request processing time (milliseconds).", "number", "DOUBLE", unit="ms"),
    _m('p95_latency', 'P95 Latency', '95th percentile request processing time (milliseconds).', 'number', 'DOUBLE', unit='ms'),
    _m('p99_latency', 'P99 Latency', '99th percentile request processing time (milliseconds).', 'number', 'DOUBLE', unit='ms'),
    _m('throughput', 'Throughput', 'Estimated bandwidth delivered for cache hits (bytes/second).', 'bytes', 'DOUBLE', unit='B/s'),
    _m("req_size", "Request Size", "Median total request size (headers + body).", "bytes", "DOUBLE", unit="B"),
    _m("ttfb_ms", "TTFB", "Median time to first byte (milliseconds).", "number", "DOUBLE", unit="ms"),
    _v("_bot_name", "Fastly Bots", "Virtual field derived from User-Agent and IP to identify known bots.", materialized_cf="LowCardinality(String)", dashboard_category="security", required_fields=("ua",), requires_capability="fastly_bots_available", prereq_message="Requires User-Agent field to be enabled in Fastly logging.", filter_label="Bot"),
    _v("_ngwaf_bot_name", "NGWAF Verified Bots", "Virtual field enriched with NGWAF bot signal data.", dashboard_category="security", required_any_fields=("waf_sig", _CustomFieldRef("ngwaf_action"), "waf_req_id"), requires_capability="ngwaf_configured", prereq_message="Requires NGWAF fields to be enabled in Fastly logging.", filter_label="Fastly Verified Bot"),
    _v("waf_sig_ind", "NGWAF Signals", "Individual NGWAF signals extracted from the waf_sig list.", hs_dimension_col=True, cloud_summary=True, cloud_card_category="security", dashboard_category="security", csv_source_field="waf_sig", required_fields=("waf_sig",), requires_capability="ngwaf_configured", prereq_message="Requires NGWAF fields to be enabled in Fastly logging."),
    _v('edge_score_reason_ind', 'Score Reasons', "Individual scoring reasons extracted from the comma-separated edge_score_reason field (e.g. 'cookie-missing', 'impossibly-fast', 'robotic-consistency', 'rare-transition'). Lets the dashboard show top-N reason breakdowns and filter by a single reason even when one request triggers multiple.", cloud_summary=True, cloud_card_category="security", dashboard_category="security", csv_source_field="edge_score_reason", required_fields=("edge_score_reason",)),
    _to_catalog_entry(LogField(semantic=Semantic(code='_source_file', label='Source File', group=Group.INTERNAL, storage_kind=SqlType.VARCHAR, description='Original raw log file in Fastly Object Storage.'), capture=Capture(typical_bytes=60))),
])

GROUP_INFO: dict[str | None, dict[str, Any]] = {
    None: _g('Core Delivery', 'Always-on fields required for basic metrics: error rates, latency, hit rates, throughput.', locked=True),
    "A": _g('Request Identity', 'Host, URL, HTTP method/version, User-Agent, Referer, request body size, and response Content-Encoding.'),
    "B": _g("Cache Deep-Dive", "TTL, age, hit count, and content digest. Enable for cache pressure analysis."),
    "C": _g('Infrastructure', 'Edge PoP, backend, edge/shield flag, TTFB, TLS version, billing region, IPv6 flag, and connection request count.'),
    "D": _g("Geolocation — Basic", "Country, city, and region. Country alone enables the world map."),
    "E": _g('Geolocation — Precision', 'Latitude, longitude, and US metro code. Requires Basic Geolocation.', requires='D'),
    "F": _g("Network Quality — Core", "ASN (ISP identity), TCP RTT, and transport protocol."),
    "G": _g('Network Quality — Deep', 'Packet loss, RTT variance/jitter, retransmissions, TCP delivery rate, data segments, and connection type. Requires Network Core.', requires='F'),
    "H": _g('Security: TLS Fingerprinting', 'JA3, JA4, negotiated client cipher, and cipher suite fingerprints for TLS posture, botnet grouping, and scanner detection.'),
    "I": _g("Security: Proxy Detection", "Anonymizing proxy type and provider name (VPN, Tor, DCH)."),
    "J": _g('WAF / NGWAF', 'NGWAF fields from the vcl_log-only waf.inspection.* variables. Null/empty if NGWAF is not deployed on this service.', note='All fields are null/empty if NGWAF is not deployed on this service.', ngwaf_only=True),
    "K": _g('QUIC / HTTP3', 'QUIC-specific RTT, variance, packet loss, congestion window, and bandwidth estimate. All null for TCP connections.', note='All fields are null for TCP connections. Only useful if your service has meaningful HTTP/3 traffic.'),
    "L": _g('Origin Metrics', 'Origin/shield fetch timing, bytes, IP, and retries on cache misses and passes. VCL hooks applied automatically. ottfb/ottlb/oconnect_ms/ost/obytes/oip/oretries are null on HITs; rid is always set; prid set only on shield log lines.', note='Enabling this group deploys additional VCL timing snippets to your service automatically.', recommended_with=['C']),
    "M": _g('Image Optimizer Metrics', 'Per-request IO input/output sizes and formats from Fastly-Io-Transform-Stats. Enables actual compression ratio and format conversion analysis.', note='These fields require a dedicated VCL extraction snippet. Values are null for non-IO requests; ordinary field groups only change logging capture.', recommended_with=['A']),
    "METRICS": _g("Aggregate Metrics", "Computed aggregate metrics used for charts and dashboards.", locked=True),
    "VIRTUAL": _g('Virtual Fields', 'Derived or enriched fields that are not present in the raw logs but computed during analysis.', locked=True),
}

GROUP_DEPENDENCIES = {g: info["requires"] for g, info in GROUP_INFO.items() if info.get("requires")}
if "full" in PRESETS:
    PRESETS["full"]["groups"] = [
        gid for gid, info in GROUP_INFO.items()
        if isinstance(gid, str) and gid not in ("METRICS", "VIRTUAL", "INTERNAL") and not info.get("locked")
    ]

# fmt: on

# Opt-in field IDs: excluded from resolve_enabled_fields unless explicitly opted in via field_overrides.
DEFAULT_OFF_FIELD_IDS: frozenset[str] = frozenset(f["id"] for f in LOG_FIELD_CATALOG if f.get("default_off"))


def resolve_active_log_field_ids(lf_config: dict) -> list[str]:
    """Enabled catalog field ids in id order, then the enabled custom field names."""
    return sorted(resolve_enabled_fields(lf_config)) + [
        cf["name"] for cf in lf_config.get("custom_fields", []) if cf.get("enabled", True)
    ]


def resolve_enabled_fields(cfg: dict) -> set:
    """Expand group selections and per-field overrides into a flat set of enabled field IDs."""
    if cfg is None or ("groups" not in cfg and "preset" not in cfg):
        cfg = {**(cfg or {}), "groups": PRESETS["standard"]["groups"]}
    elif "groups" not in cfg and "preset" in cfg:
        preset_def = PRESETS.get(cfg["preset"], PRESETS["standard"])
        cfg = {
            **cfg,
            "groups": preset_def["groups"],
            "field_overrides": {**preset_def.get("field_overrides", {}), **cfg.get("field_overrides", {})},
        }
    enabled = {f["id"] for f in LOG_FIELD_CATALOG if f["group"] is None}
    enabled_groups = set(cfg.get("groups", []))
    changed = True
    while changed:
        changed = False
        for grp, required in GROUP_DEPENDENCIES.items():
            if grp in enabled_groups and required not in enabled_groups:
                enabled_groups.add(required)
                changed = True
    for field in LOG_FIELD_CATALOG:
        if field["group"] in enabled_groups and field["id"] not in DEFAULT_OFF_FIELD_IDS:
            enabled.add(field["id"])
    for field_id, on in cfg.get("field_overrides", {}).items():
        if field_id not in _BUILTIN_FIELD_NAMES:
            continue
        if on:
            enabled.add(field_id)
        else:
            enabled.discard(field_id)
    return enabled


def get_required_edge_headers(log_fields_config: dict) -> set:
    """Return the set of x-fos-edge-data keys required by the enabled log fields."""
    enabled = resolve_enabled_fields(log_fields_config)
    pattern = re.compile(r"req\.http\.x-fos-edge-data:([a-z0-9_]+)")
    required: set[str] = set()
    for field in LOG_FIELD_CATALOG:
        if field["id"] in enabled and field["vcl"]:
            required.update(pattern.findall(field["vcl"]))
    return required


def estimate_log_line_bytes(log_fields_config: dict) -> int:
    """Return the estimated average uncompressed log line size in bytes."""
    enabled = resolve_enabled_fields(log_fields_config)
    field_bytes = sum(f["typical_bytes"] for f in LOG_FIELD_CATALOG if f["id"] in enabled)
    custom_enabled = [cf for cf in log_fields_config.get("custom_fields", []) if cf.get("enabled", True)]
    field_bytes += sum(int(cf.get("bytes_estimate") or 0) for cf in custom_enabled)
    return 2 + (len(enabled) + len(custom_enabled)) * 5 + field_bytes


def check_log_line_budget(log_fields_config: dict) -> dict | None:
    """Return a warning dict when estimated log line approaches the Fastly 16 KiB cap, else None."""
    estimate = estimate_log_line_bytes(log_fields_config)
    base = {
        "estimate_bytes": estimate,
        "deliver_max_bytes": FASTLY_LOG_LINE_DELIVER_MAX,
        "safe_max_bytes": FASTLY_LOG_LINE_SAFE_MAX,
    }
    if estimate >= FASTLY_LOG_LINE_DELIVER_MAX:
        return {
            "code": "LOG_LINE_TOO_LARGE",
            "severity": "error",
            **base,
            "message": (
                f"Estimated log line is {estimate} bytes; Fastly Deliver services "
                f"silently truncate at {FASTLY_LOG_LINE_DELIVER_MAX} bytes (16 KiB). "
                "Disable some fields to avoid corrupt JSON in ingested logs."
            ),
        }
    if estimate >= FASTLY_LOG_LINE_SAFE_MAX:
        return {
            "code": "LOG_LINE_APPROACHING_LIMIT",
            "severity": "warn",
            **base,
            "message": (
                f"Estimated log line is {estimate} bytes; Fastly silently truncates "
                f"at {FASTLY_LOG_LINE_DELIVER_MAX} bytes (16 KiB). Per-request "
                "values (long URLs, fat headers) can push real lines past the cap. "
                "Consider trimming optional fields."
            ),
        }
    return None


def get_variable_limit_defaults() -> dict[str, int]:
    """Return default character/byte truncation caps keyed by catalog field ID."""
    return {str(f["id"]): int(f["default_limit"]) for f in LOG_FIELD_CATALOG if f.get("default_limit") is not None}


def get_edge_http_headers() -> dict[str, str]:
    """Return HTTP header names for edge-captured variable-limit fields."""
    return {str(f["id"]): str(f["edge_http_header"]) for f in LOG_FIELD_CATALOG if f.get("edge_http_header")}


def get_edge_capture_keys() -> dict[str, str]:
    """Return ``{field_id: x-fos-edge-data_key}`` derived from ``LOG_FIELD_CATALOG``."""
    return {str(f["id"]): str(f["edge_capture"][0]) for f in LOG_FIELD_CATALOG if f.get("edge_capture") is not None}


def get_origin_timing_field_ids() -> frozenset[str]:
    """Return catalog field IDs that rely on origin-fetch timing VCL hooks (`x-of-*`)."""
    return frozenset(str(f["id"]) for f in LOG_FIELD_CATALOG if f.get("origin_timing_hook"))


def get_vcl_enum_encoding_tables() -> tuple[dict[str, str], dict[str, dict[str, str]]]:
    """Return ``(enum_field_tables, enum_encodings)`` derived from ``LOG_FIELD_CATALOG``."""
    field_tables: dict[str, str] = {}
    encodings: dict[str, dict[str, str]] = {}
    for f in LOG_FIELD_CATALOG:
        raw_enc = f.get("enum_encode")
        if not isinstance(raw_enc, Mapping):
            continue
        fid = str(f["id"])
        table_name = str(f.get("enum_encode_table") or f"{fid.upper()}_ENCODE")
        field_tables[fid] = table_name
        encodings[table_name] = {str(k): str(v) for k, v in raw_enc.items()}
    return field_tables, encodings


def get_vcl_enum_decode_map() -> dict[str, dict[str, str]]:
    """Return inverse enum decode tables keyed by catalog field ID."""
    return {
        str(f["id"]): {code: name for name, code in f["enum_encode"].items()}
        for f in LOG_FIELD_CATALOG
        if isinstance(f.get("enum_encode"), Mapping)
    }


SLO_MV_SCHEMA_COLUMNS: tuple[tuple[str, str], ...] = (
    ("service_id", "LowCardinality(String)"),
    ("window_start", "DateTime('UTC')"),
    ("total_requests", "UInt64"),
    ("error_requests", "UInt64"),
)


_VARIABLE_FIELD_DEFAULTS = get_variable_limit_defaults()


def get_catalog_for_api(field_limits: dict[str, int] | None = None) -> list:
    """Return a simplified catalog suitable for the /api/log-fields/catalog endpoint."""
    result = []
    limits = field_limits or {}
    for f in LOG_FIELD_CATALOG:
        entry = {
            "id": f["id"],
            "group": f["group"],
            "label": f["label"],
            "description": f["description"],
            "sql_type": f["sql_type"],
            "typical_bytes": f["typical_bytes"],
            "required_by": f.get("required_by", []),
            "formatter": f.get("formatter"),
            "unit": f.get("unit"),
            "precision": f.get("precision"),
        }
        for opt_flag in ("individually_toggleable", "default_off"):
            if f.get(opt_flag):
                entry[opt_flag] = True
        if f.get("note"):
            entry["note"] = f["note"]
        if f["id"] in _VARIABLE_FIELD_DEFAULTS:
            entry["limit"] = limits.get(f["id"], _VARIABLE_FIELD_DEFAULTS[f["id"]])
            entry["has_limit"] = True
        result.append(entry)
    return result


def get_groups_for_api() -> list:
    """Return group metadata suitable for the /api/log-fields/catalog endpoint."""
    ordered_groups = [gid for gid in GROUP_INFO if gid != "VIRTUAL"]
    result = []
    for gid in ordered_groups:
        info = GROUP_INFO[gid]
        fields = [f for f in LOG_FIELD_CATALOG if f["group"] == gid]
        result.append(
            {
                "id": gid,
                "label": info["label"],
                "description": info["description"],
                "locked": info.get("locked", False),
                "requires": info.get("requires"),
                "note": info.get("note"),
                "recommended_with": info.get("recommended_with"),
                "total_bytes": sum(f["typical_bytes"] for f in fields),
                "default_bytes": sum(f["typical_bytes"] for f in fields if not f.get("default_off")),
                "fields": [f["id"] for f in fields],
                **({"ngwaf_only": True} if info.get("ngwaf_only") else {}),
            }
        )
    return result


def iter_logged_catalog_entries() -> list[dict[str, Any]]:
    """Return logged catalog entries ordered strictly by immutable ``wire_slot``."""
    return sorted(
        (f for f in LOG_FIELD_CATALOG if f["vcl"] is not None),
        key=lambda f: int(f["wire_slot"]),
    )


def get_edge_data_mapping() -> dict[str, str]:
    """Return ``{x-fos-edge-data_key: vcl_expr}`` derived from ``LOG_FIELD_CATALOG``."""
    mapping: dict[str, str] = {}
    for entry in LOG_FIELD_CATALOG:
        cap = entry.get("edge_capture")
        if cap is not None:
            key, expr = cap
            mapping[key] = expr
    return mapping


def get_materialized_catalog_cf_keys() -> frozenset[str]:
    """Return catalog field IDs backed by materialized ``_cf_*`` columns in ClickHouse."""
    return frozenset(entry["id"] for entry in LOG_FIELD_CATALOG if entry.get("materialized_cf"))


def get_materialized_cf_specs() -> dict[str, str]:
    """Return ``{field_id: clickhouse_type}`` for catalog fields with materialized ``_cf_*`` columns."""
    return {
        str(entry["id"]): str(entry["materialized_cf"])
        for entry in LOG_FIELD_CATALOG
        if isinstance(entry.get("materialized_cf"), str)
    }


_HS_FIELD_DIM_ORDER: dict[str, int] = {
    fid: idx
    for idx, fid in enumerate(
        (
            "url",
            "country",
            "ip",
            "asn",
            "host",
            "method",
            "status",
            "cache",
            "proto",
            "ua",
            "referer",
            "resp_header_content_encoding",
            "ttl",
            "age",
            "hits",
            "digest",
            "city",
            "region",
            "metro",
            "transport",
            "c_speed",
            "c_type",
            "pop",
            "backend",
            "edge",
            "server_region",
            "tls",
            "is_ipv6",
            "conn_requests",
            "waf",
            "waf_resp",
            "waf_ms",
            "waf_sig",
            "waf_sig_ind",
            "waf_req_id",
            "ost",
            "oip",
            "oretries",
            "rid",
            "prid",
            "p_type",
            "p_desc",
            "ja3",
            "ja4",
            "tls_ciphers_sha",
            "tls_cipher",
            "io_input_format",
            "io_output_format",
            "content_type",
            "fastly_error",
            "resp_vary",
            "cc_flags",
            "ddos_detected",
            "req_is_range",
            "vcl_generation",
        )
    )
}


def get_hs_field_dimensions() -> dict[str, str]:
    """Return ``{field_id: dimension_name}`` for High-Scale request dimension tables."""
    items = [
        (idx, str(entry["id"]), str(entry["hs_dimension_col"]))
        for idx, entry in enumerate(LOG_FIELD_CATALOG)
        if "hs_dimension_col" in entry
    ]
    items.sort(key=lambda item: (_HS_FIELD_DIM_ORDER.get(item[1], 1000 + item[0]), item[0]))
    return {fid: dim for _, fid, dim in items}


def get_hs_dimension_sources() -> dict[str, str]:
    """Return ``{dimension_name: source_field_id}`` for High-Scale request aggregate dimensions."""
    sources = {dim: fid for fid, dim in get_hs_field_dimensions().items()}
    for fid in get_hs_extra_agg_dimensions():
        sources.setdefault(fid, fid)
    return sources


def get_hs_extra_agg_dimensions() -> tuple[str, ...]:
    """Return ``custom_fields[...]`` dimension keys queried in ``aggregate_query``."""
    out: list[tuple[int, str]] = []
    seen: set[str] = set()
    for idx, entry in enumerate(LOG_FIELD_CATALOG):
        if entry["id"] in ("url", "country", "ip"):
            continue
        if "hs_dimension_col" in entry or entry.get("hs_extra_agg_dim"):
            fid = str(entry["id"])
            if fid not in seen:
                seen.add(fid)
                out.append((idx, fid))
    out.sort(key=lambda item: (_HS_FIELD_DIM_ORDER.get(item[1], 1000 + item[0]), item[0]))
    return tuple(fid for _, fid in out)


def get_hs_dashboard_bucket_groups() -> tuple[tuple[str, ...], ...]:
    """Return High-Scale dashboard chunking tuples grouped by ``hs_dashboard_bucket_group``."""
    buckets: dict[int, list[tuple[int, str]]] = {0: [], 1: [], 2: []}
    for idx, entry in enumerate(LOG_FIELD_CATALOG):
        grp = entry.get("hs_dashboard_bucket_group")
        if grp is not None:
            buckets.setdefault(int(grp), []).append((idx, str(entry["id"])))
    ordered: list[tuple[str, ...]] = []
    for grp_idx in sorted(buckets):
        items = sorted(buckets[grp_idx], key=lambda item: (_UI_CARD_ORDER.get(item[1], 1000 + item[0]), item[0]))
        ordered.append(tuple(fid for _, fid in items))
    return tuple(ordered)


def get_hs_dashboard_bucket_fields() -> tuple[str, ...]:
    """Return flat tuple of High-Scale dashboard aggregate bucket fields."""
    return tuple(fid for grp in get_hs_dashboard_bucket_groups() for fid in grp)


def _cloud_summary_plan() -> tuple[list[str], set[str]]:
    recipes: set[str] = set()
    for entry in LOG_FIELD_CATALOG:
        if "categorical_rollup" not in entry:
            continue
        slot = entry.get("wire_slot")
        if (
            entry["categorical_rollup"] != "categorical_count_v1"
            or entry.get("sql_type") != "VARCHAR"
            or _sql_type_to_duckdb(entry) != "VARCHAR"
            or type(slot) is not int
            or not 0 <= slot < 255
            or not entry.get("vcl")
        ):
            raise ValueError(f"{entry['id']}: unsupported categorical rollup or source coverage")
        recipes.add(str(entry["id"]))

    cloud_cards = [fid for cat in get_cloud_card_categories() for fid in cat["cardIds"]]
    extra_summary = [
        (idx, str(entry["id"]))
        for idx, entry in enumerate(LOG_FIELD_CATALOG)
        if (entry.get("cloud_summary") or entry["id"] in recipes) and not entry.get("cloud_card_category")
    ]
    extra_rank = {"oip": 0, "ost": 1}
    extra_summary.sort(key=lambda item: (extra_rank.get(item[1], 1000 + item[0]), item[1]))
    return cloud_cards + [fid for _, fid in extra_summary], recipes


def get_cloud_summary_fields() -> list[str]:
    """Return ordered field IDs for Cloud Rust ``summary::fields()``."""
    return _cloud_summary_plan()[0]


def get_cloud_summary_plan() -> dict[str, Any]:
    """Compile bounded categorical counts with capture (not value-validity) evidence."""
    fields, recipes = _cloud_summary_plan()
    return {
        "summary_fields": [field for field in fields if field not in recipes],
        "categorical_rollups": {
            field: {
                "version": 1,
                "kind": "categorical_count",
                "empty": "include",
                "nulls": "omit",
                "coverage": "all_source_markers_v1",
                "position": position,
            }
            for position, field in enumerate(fields)
            if field in recipes
        },
    }


_SYNTHETIC_CLOUD_IP_SKETCHES: tuple[tuple[int, str], ...] = ((2, "_ref_stem"),)


def get_cloud_ip_sketch_fields() -> list[str]:
    """Return ordered list of fields retaining per-value IP HLL sketches in Cloud summaries."""
    items: list[tuple[int, str]] = [
        (
            int(entry["cloud_ip_sketch_order"]) if entry.get("cloud_ip_sketch_order") is not None else 10 + i,
            str(entry["id"]),
        )
        for i, entry in enumerate(LOG_FIELD_CATALOG)
        if entry.get("cloud_ip_sketch")
    ]
    items.extend(_SYNTHETIC_CLOUD_IP_SKETCHES)
    items.sort(key=lambda pair: (pair[0], pair[1]))
    return [fid for _, fid in items]


def _categories_for_key(key: str) -> list[dict[str, Any]]:
    by_cat: dict[str, list[tuple[int, str]]] = {}
    for idx, entry in enumerate(LOG_FIELD_CATALOG):
        cat = entry.get(key)
        if key == "dashboard_category" and cat is None and entry.get("dashboard_cloud_only"):
            cat = entry.get("cloud_card_category")
        if cat is not None:
            if not isinstance(cat, str) or cat not in VALID_UI_CATEGORIES:
                raise ValueError(f"{entry['id']}: invalid {key}: {cat!r}")
            by_cat.setdefault(str(cat), []).append((idx, str(entry["id"])))
    result: list[dict[str, Any]] = []
    for cat_id, label, tint in _UI_CATEGORY_DEFS:
        items = by_cat.get(cat_id)
        if items:
            items.sort(key=lambda item: (_UI_CARD_ORDER.get(item[1], 1000 + item[0]), item[0]))
            result.append({"id": cat_id, "label": label, "cardIds": [fid for _, fid in items], "tint": dict(tint)})
    return result


def get_ui_card_categories() -> list[dict[str, Any]]:
    """Return UI dashboard card categories derived from ``LOG_FIELD_CATALOG``."""
    get_cloud_only_dashboard_card_ids()
    return _categories_for_key("dashboard_category")


def get_cloud_only_dashboard_card_ids() -> list[str]:
    """Return explicitly Cloud-only logged dashboard cards."""
    ids = []
    for entry in LOG_FIELD_CATALOG:
        cloud_only = entry.get("dashboard_cloud_only", False)
        if not isinstance(cloud_only, bool):
            raise ValueError(f"{entry['id']}: dashboard_cloud_only must be a boolean")
        if cloud_only:
            if (
                not entry.get("cloud_card_category")
                or not entry.get("vcl")
                or entry.get("group") in ("VIRTUAL", "METRICS", "INTERNAL", "custom")
            ):
                raise ValueError(f"{entry['id']}: dashboard_cloud_only requires a logged Cloud card")
            ids.append(str(entry["id"]))
    return ids


def get_cloud_card_categories() -> list[dict[str, Any]]:
    """Return Cloud v3 summary card categories derived from ``LOG_FIELD_CATALOG``."""
    return _categories_for_key("cloud_card_category")


def get_common_filter_field_ids() -> list[str]:
    """Return FilterBar quick-field IDs derived from ``LOG_FIELD_CATALOG``."""
    items = [(idx, str(entry["id"])) for idx, entry in enumerate(LOG_FIELD_CATALOG) if entry.get("filter_common")]
    items.sort(key=lambda item: (_COMMON_FILTER_ORDER.get(item[1], 1000 + item[0]), item[0]))
    return [fid for _, fid in items]


def get_excluded_filter_picker_field_ids() -> list[str]:
    """Return catalog field IDs intentionally omitted from the FilterBar field picker."""
    return sorted(str(entry["id"]) for entry in LOG_FIELD_CATALOG if entry.get("filter_picker") is False)


def _sql_type_to_duckdb(entry: Mapping[str, Any]) -> str:
    override = entry.get("cloud_duckdb_type")
    if override:
        return str(override)
    raw = str(entry.get("sql_type", "VARCHAR")).upper()
    if raw in ("TINYINT", "SMALLINT", "INTEGER", "BIGINT", "UTINYINT", "USMALLINT", "UINTEGER", "UBIGINT"):
        return "BIGINT"
    if raw in ("FLOAT", "DOUBLE"):
        return "DOUBLE"
    if raw == "BOOLEAN":
        return "BOOLEAN"
    return "VARCHAR"


def get_catalog_duckdb_types() -> dict[str, str]:
    """Return Cloud DuckDB column types keyed by catalog field ID (excluding synthetic/virtual/internal)."""
    out: dict[str, str] = {}
    for entry in LOG_FIELD_CATALOG:
        if entry.get("group") in ("METRICS", "VIRTUAL", "INTERNAL"):
            continue
        out[str(entry["id"])] = _sql_type_to_duckdb(entry)
    return out


_INT_SQL_TYPES = frozenset({"TINYINT", "SMALLINT", "INTEGER", "BIGINT", "UTINYINT", "USMALLINT", "UINTEGER", "UBIGINT"})
_NUMERIC_SQL_TYPES = _INT_SQL_TYPES | frozenset({"FLOAT", "DOUBLE"})


def get_boolean_field_ids() -> frozenset[str]:
    """Return catalog field IDs whose ``sql_type`` is ``BOOLEAN``."""
    return frozenset(
        str(entry["id"])
        for entry in LOG_FIELD_CATALOG
        if entry.get("group") not in ("METRICS", "VIRTUAL", "INTERNAL")
        and str(entry.get("sql_type", "")).upper() == "BOOLEAN"
    )


def get_rounded_int_field_ids() -> frozenset[str]:
    """Return catalog field IDs rounded to integer bucket labels during ingest/filtering."""
    return frozenset(str(entry["id"]) for entry in LOG_FIELD_CATALOG if entry.get("round_to_int"))


def get_int_card_field_ids() -> frozenset[str]:
    """Return discrete card field IDs shaped as integers (excluding bucketed ``conn_requests``)."""
    return frozenset(
        str(entry["id"])
        for entry in LOG_FIELD_CATALOG
        if entry.get("hs_dimension_col")
        and str(entry["id"]) != "conn_requests"
        and (str(entry.get("sql_type", "")).upper() in _INT_SQL_TYPES or bool(entry.get("round_to_int")))
    )


def _virtual_source_fields() -> dict[str, dict[str, Any]]:
    sources = {
        str(entry["id"]): entry
        for entry in LOG_FIELD_CATALOG
        if entry.get("vcl") is not None and entry.get("group") not in ("VIRTUAL", "METRICS", "INTERNAL")
    }
    sources.update(
        (str(entry["name"]), entry) for entry in get_system_feature_custom_fields() if entry.get("vcl_log_expression")
    )
    return sources


def _validate_virtual_csv_sources() -> None:
    sources = _virtual_source_fields()
    virtual_ids = {str(entry["id"]) for entry in LOG_FIELD_CATALOG if entry.get("group") == "VIRTUAL"}
    for entry in LOG_FIELD_CATALOG:
        if "csv_source_field" not in entry:
            continue
        source = entry["csv_source_field"]
        if (
            entry.get("group") != "VIRTUAL"
            or str(entry["id"]) in sources
            or not isinstance(source, str)
            or source in virtual_ids
            or source not in sources
        ):
            raise ValueError(f"CSV source {source!r} for {entry['id']!r} must be a directly logged field")
        if sources[source].get("sql_type") != "VARCHAR" or _sql_type_to_duckdb(sources[source]) != "VARCHAR":
            raise ValueError(f"CSV source {source!r} for {entry['id']!r} must be a Cloud string column")


def get_virtual_csv_columns() -> dict[str, str]:
    """Return mapping of comma-split virtual card IDs to their backing request field."""
    return {
        str(entry["id"]): str(entry["csv_source_field"]) for entry in LOG_FIELD_CATALOG if entry.get("csv_source_field")
    }


def get_virtual_field_prereqs() -> dict[str, dict[str, Any]]:
    """Return prerequisite field activation rules and metadata for ``VIRTUAL`` catalog cards."""
    catalog_ids = {str(entry["id"]) for entry in LOG_FIELD_CATALOG}
    logged = _virtual_source_fields()
    out: dict[str, dict[str, Any]] = {}
    for entry in LOG_FIELD_CATALOG:
        if entry.get("group") != "VIRTUAL":
            continue
        for key in ("required_by", "required_any_fields"):
            fields = entry.get(key, [])
            if not isinstance(fields, (list, tuple)):
                raise ValueError(f"{entry['id']}: {key} must be a list or tuple of field references")
            if key == "required_any_fields" and key in entry and not fields:
                raise ValueError(f"{entry['id']}: {key} must contain at least one field reference")
            for field in fields:
                if isinstance(field, _CustomFieldRef):
                    if field in catalog_ids or validate_custom_field_entry({"name": field}, []):
                        raise ValueError(f"{entry['id']}: invalid custom-field prerequisite {field!r}")
                elif not isinstance(field, str) or field not in logged:
                    raise ValueError(f"{entry['id']}: unknown or non-logged prerequisite {field!r}")
        req = [str(x) for x in entry.get("required_by", [])]
        source = entry.get("csv_source_field")
        if isinstance(source, str) and source and source not in req:
            req.append(source)
        req_any = [str(x) for x in entry.get("required_any_fields", [])]
        spec: dict[str, Any] = {}
        if req:
            spec["required_fields"] = req
        if req_any:
            spec["required_any_fields"] = req_any
        for key in ("requires_capability", "prereq_message", "filter_label"):
            val = entry.get(key)
            if isinstance(val, str) and val:
                spec[key] = val
        out[str(entry["id"])] = spec
    return out


def get_field_group_labels() -> dict[str, str]:
    """Return mapping of loggable group IDs (e.g. ``'A'``) to their display labels."""
    return {
        gid: str(info["label"])
        for gid, info in GROUP_INFO.items()
        if isinstance(gid, str) and gid not in ("METRICS", "VIRTUAL", "INTERNAL")
    }


def _load_catalogs_widgets() -> dict[str, Any]:
    import json
    from pathlib import Path

    catalogs_path = Path(__file__).resolve().parents[2] / "catalog_data" / "catalogs.json"
    data = json.loads(catalogs_path.read_text(encoding="utf-8"))
    widgets = data.get("widgets")
    if not isinstance(widgets, dict):
        raise ValueError("catalog_data/catalogs.json must contain a 'widgets' object")
    return widgets


def get_widget_prereqs(widgets: Mapping[str, Any] | None = None) -> dict[str, dict[str, Any]]:
    """Validate and return declarative widget prerequisites against ``LOG_FIELD_CATALOG``."""
    raw_widgets = _load_catalogs_widgets() if widgets is None else widgets
    if not isinstance(raw_widgets, Mapping):
        raise ValueError("widgets must be a mapping")
    logged = _virtual_source_fields()
    group_labels = get_field_group_labels()
    allowed_keys = {"required_fields", "required_any_fields", "prereq_message"}
    out: dict[str, dict[str, Any]] = {}
    for widget_id, spec in raw_widgets.items():
        if not isinstance(widget_id, str) or not widget_id:
            raise ValueError("widget id must be a non-empty string")
        if not isinstance(spec, Mapping):
            raise ValueError(f"{widget_id}: widget spec must be a mapping")
        invalid_keys = set(spec) - allowed_keys
        if invalid_keys:
            raise ValueError(f"{widget_id}: unsupported widget keys: {sorted(invalid_keys)}")
        req_fields = spec.get("required_fields", [])
        req_any_fields = spec.get("required_any_fields", [])
        for key, fields in (("required_fields", req_fields), ("required_any_fields", req_any_fields)):
            if not isinstance(fields, (list, tuple)):
                raise ValueError(f"{widget_id}: {key} must be a list or tuple of field references")
            if key in spec and not fields:
                raise ValueError(f"{widget_id}: {key} must contain at least one field reference")
            for field in fields:
                if not isinstance(field, str) or field not in logged:
                    raise ValueError(f"{widget_id}: unknown or non-logged prerequisite {field!r}")
        if not req_fields and not req_any_fields:
            raise ValueError(f"{widget_id}: widget must declare required_fields or required_any_fields")

        req_groups: list[str] = []
        for field in [*req_fields, *req_any_fields]:
            grp = logged[field].get("group")
            if isinstance(grp, str) and grp in group_labels and grp not in req_groups:
                req_groups.append(grp)

        entry: dict[str, Any] = {}
        if req_fields:
            entry["required_fields"] = [str(f) for f in req_fields]
        if req_any_fields:
            entry["required_any_fields"] = [str(f) for f in req_any_fields]
        if req_groups:
            entry["required_groups"] = req_groups
        custom_msg = spec.get("prereq_message")
        if isinstance(custom_msg, str) and custom_msg:
            entry["prereq_message"] = custom_msg
        elif req_groups:
            group_str = " and ".join(f"{group_labels[g]} (Group {g})" for g in req_groups)
            entry["prereq_message"] = f"Requires {group_str} fields to be enabled in Fastly logging."
        out[widget_id] = entry
    return out


SYSTEM_CUSTOM_FIELD_PREFIXES: tuple[str, ...] = ("cmcd_", "edge_")


def get_canonical_system_field_names() -> frozenset[str]:
    """Return the canonical system-managed custom field names."""
    return frozenset(_CANONICAL_SYSTEM_FIELD_SPECS)


def get_virtual_field_ids() -> list[str]:
    """Return ``VIRTUAL`` catalog field IDs in catalog order."""
    return [str(entry["id"]) for entry in LOG_FIELD_CATALOG if entry.get("group") == "VIRTUAL"]


def get_default_off_field_ids() -> list[str]:
    """Return logged catalog field IDs with ``default_off=True``."""
    return [str(entry["id"]) for entry in LOG_FIELD_CATALOG if entry.get("default_off")]


def get_top_n_dashboard_card_ids() -> list[str]:
    """Return UI Top-N card IDs: summarized Cloud card IDs plus virtual dashboard breakdown IDs."""
    cloud_ids = [fid for cat in get_cloud_card_categories() for fid in cat["cardIds"]]
    seen = set(cloud_ids)
    for fid in get_virtual_field_ids():
        if fid not in seen:
            seen.add(fid)
            cloud_ids.append(fid)
    return cloud_ids


_LEGACY_IP_PII_ALIASES = frozenset(
    {
        "client_ip",
        "c_ip",
        "ip_address",
        "remote_addr",
        "origin_ip",
        "xff",
        "x-forwarded-for",
        "x_forwarded_for",
        "true-client-ip",
        "true_client_ip",
        "fastly-client-ip",
        "fastly_client_ip",
    }
)
_LEGACY_SESSION_PII_FIELDS = frozenset(
    {
        "cookie_session",
        "cid",
        "client_id",
        "edge_sid",
        "sid",
        "session_id",
        "cmcd_sid",
        "cmcd_cid",
        "cmcd_session",
    }
)


def get_catalog_pii_field_ids(kind: str) -> frozenset[str]:
    """Return catalog field IDs declared with the given ``pii_kind`` (``'ip'`` or ``'session'``)."""
    return frozenset(str(entry["id"]).lower() for entry in LOG_FIELD_CATALOG if entry.get("pii_kind") == kind)


def get_ip_pii_fields() -> frozenset[str]:
    """Return canonical IP-family PII field names derived from catalog metadata + wire aliases."""
    return frozenset(get_catalog_pii_field_ids("ip") | _LEGACY_IP_PII_ALIASES)


def get_session_pii_fields() -> frozenset[str]:
    """Return canonical session-identifier PII field names."""
    return frozenset(get_catalog_pii_field_ids("session") | _LEGACY_SESSION_PII_FIELDS)


def get_numeric_query_columns() -> frozenset[str]:
    """Return numeric request/CMCD/scoring/telemetry column names for pipe query compilation."""
    cols = {
        str(entry["id"]).lower()
        for entry in LOG_FIELD_CATALOG
        if entry.get("group") not in ("METRICS", "VIRTUAL", "INTERNAL")
        and str(entry.get("sql_type", "")).upper() in _NUMERIC_SQL_TYPES
    }
    cols.update({"ts_ms", "metric_value", "error_line", "error_col"})
    for src in (_CMCD_CUSTOM_FIELDS, _RUM_CUSTOM_FIELDS, _SCORING_CUSTOM_FIELDS):
        for f in src:
            if str(f.get("sql_type", "")).upper() in _NUMERIC_SQL_TYPES:
                cols.add(str(f["name"]).lower())
    return frozenset(cols)


_BUILTIN_FIELD_NAMES = frozenset(f["id"] for f in LOG_FIELD_CATALOG)


def _parse_strict_custom_field_int(
    val: Any, *, field_name: str, min_val: int, max_val: int
) -> tuple[int | None, str | None]:
    """Parse an integer custom-field property, rejecting bool/float/non-int."""
    if isinstance(val, (bool, float)) or not isinstance(val, (int, str)):
        return None, f"'{field_name}' must be an integer"
    try:
        parsed = int(val.strip() if isinstance(val, str) else val)
    except (TypeError, ValueError):
        return None, f"'{field_name}' must be an integer"
    if not (min_val <= parsed <= max_val):
        return parsed, f"'{field_name}' must be between {min_val} and {max_val}"
    return parsed, None


def validate_custom_field(field: dict, existing_names: list[str]) -> list[str]:
    """Validate a custom field definition dict; returns list of error/WARN strings."""
    if not isinstance(field, dict):
        return ["Custom field must be an object"]
    errors: list[str] = []
    name = field.get("name", "")
    for key in ("name", "label", "vcl_log_expression", "sql_type", "value_type", "bytes_estimate"):
        if key not in field or field[key] is None:
            errors.append(f"Missing required field: '{key}'")
    if errors:
        return errors

    if not isinstance(name, str):
        errors.append("Field name must be lowercase alphanumeric + underscore, start with a letter, 1–48 chars")
    else:
        if not VALID_NAME_RE.fullmatch(name):
            errors.append("Field name must be lowercase alphanumeric + underscore, start with a letter, 1–48 chars")
        if name in _SQL_RESERVED:
            errors.append(f"'{name}' is a SQL reserved word and cannot be used as a field name")
        if name in _BUILTIN_FIELD_NAMES or name == "cookie_session":
            errors.append(f"'{name}' is already a built-in field name")
        if _is_system_field(name):
            errors.append(f"'{name}' is a system-managed field name")
        if name in existing_names:
            errors.append(f"A custom field named '{name}' already exists on this service")

    raw_label = field.get("label")
    if not isinstance(raw_label, str) or not (1 <= len(raw_label) <= 80):
        errors.append("'label' must be 1–80 characters")

    raw_desc = field.get("description")
    if raw_desc is None:
        raw_desc = ""
    if not isinstance(raw_desc, str):
        errors.append("'description' must be a string")
    elif len(raw_desc) > 500:
        errors.append("'description' must not exceed 500 characters")

    expr = field.get("vcl_log_expression")
    if not isinstance(expr, str):
        errors.append("'vcl_log_expression' must be a non-empty string")
    else:
        errors.extend(validate_vcl_log_expression(expr))

    valid_types = set(_SQL_TYPE_VALUE_TYPE_COMPAT)
    sql_type = field.get("sql_type")
    if not isinstance(sql_type, str) or sql_type not in valid_types:
        errors.append(f"'sql_type' must be one of: {', '.join(sorted(valid_types))}")

    all_value_types = {"string", "numeric", "boolean", "ip", "url"}
    value_type = field.get("value_type")
    if not isinstance(value_type, str) or value_type not in all_value_types:
        errors.append(f"'value_type' must be one of: {', '.join(sorted(all_value_types))}")

    if (
        isinstance(sql_type, str)
        and isinstance(value_type, str)
        and sql_type in _SQL_TYPE_VALUE_TYPE_COMPAT
        and value_type in all_value_types
    ):
        if value_type not in _SQL_TYPE_VALUE_TYPE_COMPAT[sql_type]:
            compat = ", ".join(sorted(_SQL_TYPE_VALUE_TYPE_COMPAT[sql_type]))
            errors.append(
                f"'value_type' '{value_type}' is not compatible with 'sql_type' '{sql_type}'. "
                f"Compatible value_types: {compat}"
            )

    bytes_est, bytes_err = _parse_strict_custom_field_int(
        field.get("bytes_estimate"), field_name="bytes_estimate", min_val=1, max_val=1024
    )
    if bytes_err:
        errors.append(bytes_err)

    if "byte_limit" in field and field["byte_limit"] is not None:
        _, bl_err = _parse_strict_custom_field_int(
            field["byte_limit"], field_name="byte_limit", min_val=1, max_val=FASTLY_LOG_LINE_DELIVER_MAX
        )
        if bl_err:
            errors.append(bl_err)

    raw_stage = field.get("collection_stage", "edge")
    stage = "edge" if raw_stage is None else raw_stage
    if not isinstance(stage, str) or stage not in ("edge", "origin"):
        errors.append(f"'collection_stage' must be 'edge' or 'origin' (got '{stage}')")

    if bytes_est is not None and isinstance(name, str):
        min_bytes = len(name) + 5
        if 1 <= bytes_est < min_bytes:
            errors.append(
                f"WARN: 'bytes_estimate' ({bytes_est}) is less than the field name overhead "
                f'({min_bytes} bytes for "{name}":). The estimate is likely too low.'
            )
    return errors


def get_system_feature_custom_fields() -> tuple[dict[str, Any], ...]:
    """Return canonical CMCD and session-scoring system custom field definitions."""
    return tuple(dict(cf) for cf in (*_CMCD_CUSTOM_FIELDS, *_SCORING_CUSTOM_FIELDS))


_validate_virtual_csv_sources()


_CANONICAL_SYSTEM_FIELD_SPECS: Mapping[str, tuple[str, str]] = MappingProxyType(
    {
        str(cf["name"]): (str(cf["collection_stage"]), str(cf["vcl_log_expression"]))
        for cf in (*_RUM_CUSTOM_FIELDS, *_SCORING_CUSTOM_FIELDS, *_CMCD_CUSTOM_FIELDS)
    }
)


def validate_custom_field_entry(
    field: dict[str, Any],
    existing_names: list[str],
    *,
    system_names: set[str] | frozenset[str] = frozenset(),
) -> list[str]:
    """Validate a full or partial custom-field entry in a ``log_fields`` payload."""
    if not isinstance(field, dict):
        return ["Custom field entry must be an object"]
    name = field.get("name")
    if not isinstance(name, str) or not name:
        return ["Missing required field: 'name'"]

    if name in system_names:
        errs: list[str] = []
        if name in existing_names:
            errs.append(f"A custom field named '{name}' already exists on this service")
        canonical_spec = _CANONICAL_SYSTEM_FIELD_SPECS.get(name)
        raw_stage = field.get("collection_stage")
        if raw_stage is not None:
            if not isinstance(raw_stage, str) or raw_stage not in ("edge", "origin", "deliver", "beacon"):
                errs.append(f"'collection_stage' must be a valid stage (got '{raw_stage}')")
            elif canonical_spec is not None and raw_stage != canonical_spec[0]:
                errs.append(
                    f"System custom field '{name}' must keep canonical collection_stage "
                    f"{canonical_spec[0]!r} (got {raw_stage!r})"
                )
        if "vcl_log_expression" in field:
            raw_expr = field["vcl_log_expression"]
            if not isinstance(raw_expr, str):
                errs.append("'vcl_log_expression' must be a non-empty string")
            else:
                errs.extend(validate_vcl_log_expression(raw_expr))
                if canonical_spec is not None and raw_expr != canonical_spec[1]:
                    errs.append(f"System custom field '{name}' must keep its canonical vcl_log_expression")
        for opt_str_key in ("label", "description", "sql_type", "value_type"):
            if field.get(opt_str_key) is not None and not isinstance(field[opt_str_key], str):
                errs.append(f"'{opt_str_key}' must be a string")
        if field.get("bytes_estimate") is not None:
            _, sys_be_err = _parse_strict_custom_field_int(
                field["bytes_estimate"], field_name="bytes_estimate", min_val=1, max_val=1024
            )
            if sys_be_err:
                errs.append(sys_be_err)
        if field.get("byte_limit") is not None:
            _, sys_bl_err = _parse_strict_custom_field_int(
                field["byte_limit"],
                field_name="byte_limit",
                min_val=1,
                max_val=FASTLY_LOG_LINE_DELIVER_MAX,
            )
            if sys_bl_err:
                errs.append(sys_bl_err)
        return errs

    full_keys = ("name", "label", "vcl_log_expression", "sql_type", "value_type", "bytes_estimate")
    if all(k in field and field[k] is not None for k in full_keys):
        return [err_txt for err_txt in validate_custom_field(field, existing_names) if not err_txt.startswith("WARN:")]

    errs = []
    if not VALID_NAME_RE.fullmatch(name):
        errs.append("Field name must be lowercase alphanumeric + underscore, start with a letter, 1–48 chars")
    if name in _SQL_RESERVED:
        errs.append(f"'{name}' is a SQL reserved word and cannot be used as a field name")
    if name in _BUILTIN_FIELD_NAMES or name == "cookie_session":
        errs.append(f"'{name}' is already a built-in field name")
    if _is_system_field(name):
        errs.append(f"'{name}' is a system-managed field name")
    if name in existing_names:
        errs.append(f"A custom field named '{name}' already exists on this service")

    raw_stage = field.get("collection_stage", "edge")
    stage = "edge" if raw_stage is None else raw_stage
    if not isinstance(stage, str) or stage not in ("edge", "origin"):
        errs.append(f"'collection_stage' must be 'edge' or 'origin' (got '{stage}')")

    if "label" in field and field["label"] is not None:
        if not isinstance(field["label"], str) or not (1 <= len(field["label"]) <= 80):
            errs.append("'label' must be 1–80 characters")

    if "description" in field and field["description"] is not None:
        if not isinstance(field["description"], str):
            errs.append("'description' must be a string")
        elif len(field["description"]) > 500:
            errs.append("'description' must not exceed 500 characters")

    valid_types = set(_SQL_TYPE_VALUE_TYPE_COMPAT)
    has_valid_sql_type = False
    if "sql_type" in field and field["sql_type"] is not None:
        if not isinstance(field["sql_type"], str) or field["sql_type"] not in valid_types:
            errs.append(f"'sql_type' must be one of: {', '.join(sorted(valid_types))}")
        else:
            has_valid_sql_type = True

    all_value_types = {"string", "numeric", "boolean", "ip", "url"}
    has_valid_value_type = False
    if "value_type" in field and field["value_type"] is not None:
        if not isinstance(field["value_type"], str) or field["value_type"] not in all_value_types:
            errs.append(f"'value_type' must be one of: {', '.join(sorted(all_value_types))}")
        else:
            has_valid_value_type = True

    if has_valid_sql_type and has_valid_value_type:
        if field["value_type"] not in _SQL_TYPE_VALUE_TYPE_COMPAT[field["sql_type"]]:
            compat = ", ".join(sorted(_SQL_TYPE_VALUE_TYPE_COMPAT[field["sql_type"]]))
            errs.append(
                f"'value_type' '{field['value_type']}' is not compatible with 'sql_type' '{field['sql_type']}'. "
                f"Compatible value_types: {compat}"
            )

    if "bytes_estimate" in field and field["bytes_estimate"] is not None:
        _, be_err = _parse_strict_custom_field_int(
            field["bytes_estimate"], field_name="bytes_estimate", min_val=1, max_val=1024
        )
        if be_err:
            errs.append(be_err)

    if "byte_limit" in field and field["byte_limit"] is not None:
        _, bl_err = _parse_strict_custom_field_int(
            field["byte_limit"], field_name="byte_limit", min_val=1, max_val=FASTLY_LOG_LINE_DELIVER_MAX
        )
        if bl_err:
            errs.append(bl_err)

    if "vcl_log_expression" in field:
        raw_expr = field["vcl_log_expression"]
        if not isinstance(raw_expr, str):
            errs.append("'vcl_log_expression' must be a non-empty string")
        else:
            errs.extend(validate_vcl_log_expression(raw_expr))
    return errs


def get_custom_fields_catalog_entries(log_fields_config: dict) -> list[dict]:
    """Return custom fields in the same shape as built-in catalog entries."""
    return [
        {
            "id": cf["name"],
            "label": cf["label"],
            "group": "custom",
            "sql_type": cf.get("sql_type", "VARCHAR"),
            "description": "" if cf.get("description") is None else cf.get("description", ""),
            "show_in_dashboard": cf.get("show_in_dashboard", False),
            "show_in_logs": cf.get("show_in_logs", True),
            "filterable": cf.get("filterable", True),
            "value_type": cf.get("value_type", "string"),
            "is_custom": True,
        }
        for cf in log_fields_config.get("custom_fields", [])
        if isinstance(cf, dict) and cf.get("enabled", True)
    ]


_DEFAULT_LF_CONFIG: dict = {"schema_version": 2, "custom_fields": []}
_VALUE_TYPE_TO_SQL_TYPE: dict[str, str] = {
    "integer": "BIGINT",
    "numeric": "BIGINT",
    "float": "DOUBLE",
    "number": "DOUBLE",
    "boolean": "BOOLEAN",
}


def get_lf_config(cfg: dict) -> dict:
    """Return the log_fields config from a service config dict, with a safe default."""
    lf = cfg.get("log_fields") or _DEFAULT_LF_CONFIG.copy()
    for cf in lf.get("custom_fields", []):
        if isinstance(cf, dict) and "sql_type" not in cf:
            cf["sql_type"] = _VALUE_TYPE_TO_SQL_TYPE.get(str(cf.get("value_type", "")).lower(), "VARCHAR")
    return lf


def _opt_str(v: object) -> str | None:
    return None if v is None else str(v)


def _opt_int(v: Any) -> int | None:
    if v is None:
        return None
    try:
        return int(v)
    except (TypeError, ValueError):  # pragma: no cover
        return None


def _field_from_dict(d: Mapping[str, Any]) -> LogField:
    code = str(d["id"])
    raw_group = d.get("group")
    vcl_raw = d.get("vcl")
    vcl: str | None = None if vcl_raw is None else str(vcl_raw)
    raw_edge_capture = d.get("edge_capture")
    edge_capture = (str(raw_edge_capture[0]), str(raw_edge_capture[1])) if raw_edge_capture is not None else None
    raw_hs_dim = d.get("hs_dimension_col")
    hs_dim = code if raw_hs_dim is True else _opt_str(raw_hs_dim) if raw_hs_dim else None
    raw_enum_encode = d.get("enum_encode")
    enum_encode = (
        MappingProxyType({str(k): str(v) for k, v in raw_enum_encode.items()})
        if isinstance(raw_enum_encode, Mapping)
        else None
    )
    pii_kind = _opt_str(d.get("pii_kind"))
    return LogField(
        semantic=Semantic(
            code=code,
            label=str(d.get("label", code)),
            group=Group.from_legacy(raw_group if raw_group is None else str(raw_group)),
            storage_kind=SqlType(str(d["sql_type"])),
            description=str(d.get("description", "")),
            query_type=_opt_str(d.get("cloud_duckdb_type")),
            pii=bool(d.get("pii", False)) or pii_kind is not None,
            pii_kind=pii_kind,
            required_by=tuple(str(x) for x in (d.get("required_by") or ())),
            required_any_fields=tuple(str(x) for x in (d.get("required_any_fields") or ())),
            requires_capability=_opt_str(d.get("requires_capability")),
            prereq_message=_opt_str(d.get("prereq_message")),
            csv_source_field=_opt_str(d.get("csv_source_field")),
            round_to_int=bool(d.get("round_to_int", False)),
        ),
        capture=Capture(
            vcl=vcl,
            vcl_format=_opt_str(getattr(d, "_vcl_format_override", None)),
            wire_slot=_opt_int(d.get("wire_slot")),
            typical_bytes=int(d.get("typical_bytes", 0) or 0),
            substr_cap=_detect_substr_cap(vcl),
            edge_capture=edge_capture,
            edge_http_header=_opt_str(d.get("edge_http_header")),
            default_limit=_opt_int(d.get("default_limit")),
            origin_timing_hook=bool(d.get("origin_timing_hook", False)),
            enum_encode=enum_encode,
            enum_encode_table=_opt_str(d.get("enum_encode_table")),
            individually_toggleable=bool(d.get("individually_toggleable", False)),
            default_off=bool(d.get("default_off", False)),
        ),
        high_scale=HighScale(
            materialized_cf=_opt_str(d.get("materialized_cf")),
            hs_dimension_col=hs_dim,
            hs_extra_agg_dim=bool(d.get("hs_extra_agg_dim", False)),
            hs_dashboard_bucket_group=_opt_int(d.get("hs_dashboard_bucket_group")),
        ),
        cloud=Cloud(
            summary=bool(d.get("cloud_summary", False)),
            categorical_rollup=_opt_str(d.get("categorical_rollup")),
            ip_sketch=bool(d.get("cloud_ip_sketch", False)),
            ip_sketch_order=_opt_int(d.get("cloud_ip_sketch_order")),
            card_category=_opt_str(d.get("cloud_card_category")),
            dashboard_cloud_only=bool(d.get("dashboard_cloud_only", False)),
        ),
        presentation=Presentation(
            dashboard_category=_opt_str(d.get("dashboard_category")),
            filter_common=bool(d.get("filter_common", False)),
            filter_label=_opt_str(d.get("filter_label")),
            formatter=_opt_str(d.get("formatter")),
            unit=_opt_str(d.get("unit")),
            precision=_opt_int(d.get("precision")),
            note=_opt_str(d.get("note")),
        ),
    )


_CATALOG = LOG_FIELD_CATALOG
_logged_wire_slots = [entry.get("wire_slot") for entry in _CATALOG if entry.get("vcl") is not None]
_valid_wire_slots = [s for s in _logged_wire_slots if isinstance(s, int) and not isinstance(s, bool) and s >= 0]
if len(_valid_wire_slots) != len(_logged_wire_slots) or sorted(_valid_wire_slots) != list(
    range(len(_valid_wire_slots))
):
    raise RuntimeError("logged catalog entries must carry unique contiguous wire_slot indices starting at 0")
REGISTRY: tuple[LogField, ...] = tuple(
    _field_from_dict(entry)
    for entry in sorted(
        _CATALOG,
        key=lambda e: (e.get("vcl") is None, int(e["wire_slot"]) if e.get("vcl") is not None else 0),
    )
)
BY_CODE: Mapping[str, LogField] = MappingProxyType({f.code: f for f in REGISTRY})
if len(BY_CODE) != len(REGISTRY):  # pragma: no cover
    raise RuntimeError("duplicate field codes in REGISTRY — check log_fields.py for collisions")


def _group_index() -> Mapping[Group, tuple[LogField, ...]]:
    bucket: dict[Group, list[LogField]] = {g: [] for g in Group}
    for f in REGISTRY:
        bucket[f.group].append(f)
    return MappingProxyType({g: tuple(items) for g, items in bucket.items()})


BY_GROUP: Mapping[Group, tuple[LogField, ...]] = _group_index()


def get(code: str) -> LogField:
    return BY_CODE[code]


def try_get(code: str) -> LogField | None:
    return BY_CODE.get(code)


def in_group(group: Group) -> tuple[LogField, ...]:
    return BY_GROUP[group]


def derived() -> tuple[LogField, ...]:
    return tuple(f for f in REGISTRY if f.is_derived)


def _is_system_field(field_name: str) -> bool:
    if not isinstance(field_name, str):
        return False
    return field_name in _CANONICAL_SYSTEM_FIELD_SPECS or any(
        field_name.startswith(prefix) for prefix in SYSTEM_CUSTOM_FIELD_PREFIXES
    )


def _filter_user_custom_fields(custom_fields: list[dict]) -> list[dict]:
    return [f for f in custom_fields if isinstance(f, dict) and not _is_system_field(f.get("name", ""))]
