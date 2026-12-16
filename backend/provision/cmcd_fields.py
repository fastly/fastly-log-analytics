"""CMCD custom field definitions and VCL extraction snippet generators."""

from __future__ import annotations

from datetime import UTC, datetime
from typing import Any

from backend.config import is_cmcd_enabled, is_rum_enabled, is_scoring_enabled
from backend.core.system_custom_fields import _CMCD_CUSTOM_FIELDS

_CMCD_FIELD_NAMES = {cf["name"] for cf in _CMCD_CUSTOM_FIELDS}


def get_cmcd_fields(enabled: bool) -> list[dict]:
    """Return CMCD custom fields if enabled, else empty list."""
    if enabled:
        return [dict(cf) for cf in _CMCD_CUSTOM_FIELDS]
    return []


def reconcile_cmcd_custom_fields(custom_fields: list[dict] | None, *, enabled: bool) -> list[dict]:
    """Return ``custom_fields`` with the canonical CMCD fields applied or stripped."""
    kept = [cf for cf in (custom_fields or []) if cf.get("name") not in _CMCD_FIELD_NAMES]
    return kept + get_cmcd_fields(enabled)


def _remove_cmcd_custom_fields(cfg: dict) -> None:
    lf_dict = cfg.get("log_fields") or {}
    cfs = lf_dict.get("custom_fields")
    if cfs:
        lf_dict["custom_fields"] = [cf for cf in cfs if cf.get("name") not in _CMCD_FIELD_NAMES]


CMCD_SNIPPET_NAME = "CMCD Extraction"


def _bool_v1(padded_source: str, key: str) -> str:
    """v1 bare-key-presence: match ``,key,`` against a pre-padded source var."""
    return f'if({padded_source} ~ ",{key},", "1", "")'


def _bool_v2(source: str, key: str) -> str:
    """v2 RFC 8941 boolean: ``subfield()`` returns ``?1``."""
    return f'if(subfield({source}, "{key}", ",") == "?1", "1", "")'


def _cmcd_field_assignments_vcl(
    obj_src: str, req_src: str, sess_src: str, status_src: str, su_expr: str, bs_expr: str
) -> str:
    return f"""\
  # CMCD-Object fields
  set req.http.x-cmcd:br = subfield({obj_src}, "br", ",");
  set req.http.x-cmcd:d = subfield({obj_src}, "d", ",");
  set req.http.x-cmcd:ot = subfield({obj_src}, "ot", ",");
  set req.http.x-cmcd:tb = subfield({obj_src}, "tb", ",");

  # CMCD-Request fields
  set req.http.x-cmcd:bl = subfield({req_src}, "bl", ",");
  set req.http.x-cmcd:dl = subfield({req_src}, "dl", ",");
  set req.http.x-cmcd:mtp = subfield({req_src}, "mtp", ",");
  set req.http.x-cmcd:su = {su_expr};

  # CMCD-Session fields — strip quotes from string values.
  set req.http.x-cmcd:sid = regsuball(subfield({sess_src}, "sid", ","), {{"^"|"$"}}, "");
  set req.http.x-cmcd:cid = regsuball(subfield({sess_src}, "cid", ","), {{"^"|"$"}}, "");
  set req.http.x-cmcd:sf = subfield({sess_src}, "sf", ",");
  set req.http.x-cmcd:st = subfield({sess_src}, "st", ",");

  # CMCD-Status fields
  set req.http.x-cmcd:bs = {bs_expr};
  set req.http.x-cmcd:rtp = subfield({status_src}, "rtp", ",");"""


def _header_mode_vcl(version: int) -> str:
    bf = _bool_v1 if version == 1 else _bool_v2
    tag = f"v{version}"
    if version == 1:
        su = bf("var.cmcd_req_pad", "su")
        bs = bf("var.cmcd_status_pad", "bs")
        pad_decl = """\

  # Pad header values with commas for bare-key boolean matching.
  declare local var.cmcd_req_pad STRING;
  set var.cmcd_req_pad = "," req.http.CMCD-Request ",";
  declare local var.cmcd_status_pad STRING;
  set var.cmcd_status_pad = "," req.http.CMCD-Status ",";
"""
    else:
        su = bf("req.http.CMCD-Request", "su")
        bs = bf("req.http.CMCD-Status", "bs")
        pad_decl = ""
    assignments = _cmcd_field_assignments_vcl(
        "req.http.CMCD-Object", "req.http.CMCD-Request", "req.http.CMCD-Session", "req.http.CMCD-Status", su, bs
    )
    return f"""\
# CMCD {tag} header-mode extraction.
if (req.http.CMCD-Object != "" || req.http.CMCD-Request != "" || req.http.CMCD-Session != "" || req.http.CMCD-Status != "") {{
{pad_decl}
{assignments}

  # Strip CMCD headers before forwarding to origin.
  unset req.http.CMCD-Object;
  unset req.http.CMCD-Request;
  unset req.http.CMCD-Session;
  unset req.http.CMCD-Status;
}}"""


def _query_string_mode_vcl(version: int) -> str:
    bf = _bool_v1 if version == 1 else _bool_v2
    tag = f"v{version}"
    if version == 1:
        su = bf("var.cmcd_pad", "su")
        bs = bf("var.cmcd_pad", "bs")
    else:
        su = bf("var.cmcd", "su")
        bs = bf("var.cmcd", "bs")
    pad_block = (
        """
  declare local var.cmcd_pad STRING;
  set var.cmcd_pad = "," var.cmcd ",";
"""
        if version == 1
        else ""
    )
    assignments = _cmcd_field_assignments_vcl("var.cmcd", "var.cmcd", "var.cmcd", "var.cmcd", su, bs)
    return f"""\
# CMCD {tag} query-string-mode extraction.
declare local var.cmcd STRING;
set var.cmcd = urldecode(querystring.get(req.url, "CMCD"));

if (var.cmcd != "") {{
{pad_block}
{assignments}

  # Strip CMCD from URL to prevent cache key pollution.
  set req.url = querystring.filter(req.url, "CMCD");
}}"""


def generate_cmcd_vcl(mode: str = "query_string", version: int = 1) -> dict[str, str]:
    """Return ``{CMCD_SNIPPET_NAME: vcl_body}`` for the configured mode + version."""
    if version not in (1, 2):
        raise ValueError(f"Unknown CMCD version: {version!r} (expected 1 or 2)")
    if mode == "headers":
        body = _header_mode_vcl(version)
    elif mode == "query_string":
        body = _query_string_mode_vcl(version)
    else:
        raise ValueError(f"Unknown CMCD mode: {mode!r} (expected 'headers' or 'query_string')")
    return {CMCD_SNIPPET_NAME: body}


def cmcd_snippet_names() -> list[str]:
    """Names of the CMCD snippets we install."""
    return [CMCD_SNIPPET_NAME]


def system_feature_flags(cfg: dict[str, Any]) -> tuple[bool, bool]:
    """Return ``(scoring_enabled, cmcd_enabled)`` for a service config."""
    return is_scoring_enabled(cfg), is_cmcd_enabled(cfg)


def apply_cmcd_settings(cfg: dict, enabled: bool | None, mode: str | None, version: int | None) -> None:
    if enabled is None and mode is None and version is None:
        return
    was_enabled = is_cmcd_enabled(cfg)
    cmcd = dict(cfg.get("cmcd") or {})
    cmcd["enabled"] = was_enabled if enabled is None else bool(enabled)
    cmcd["mode"] = mode or cmcd.get("mode") or cfg.get("cmcd_mode") or "query_string"
    cmcd["version"] = int(version) if version is not None else cmcd.get("version", cfg.get("cmcd_version", 1))
    if cmcd["enabled"] and not was_enabled:
        cmcd["enabled_at"] = datetime.now(UTC).isoformat(timespec="seconds")
    elif not cmcd["enabled"]:
        cmcd.pop("enabled_at", None)
    cfg["cmcd"] = cmcd
    for key in ("cmcd_enabled", "cmcd_mode", "cmcd_version"):
        cfg.pop(key, None)


def reconcile_system_custom_fields(
    custom_fields: list[dict] | None,
    *,
    scoring_enabled: bool,
    cmcd_enabled: bool,
    rum_enabled: bool | None = None,
) -> list[dict]:
    """Return ``custom_fields`` with system-managed entries re-asserted."""
    from backend.core.system_custom_fields import (
        _RUM_CUSTOM_FIELDS,
        _RUM_FIELD_NAMES,
        _SCORING_CUSTOM_FIELDS,
        _SCORING_FIELD_NAMES,
    )

    incoming = custom_fields or []
    out = [cf for cf in incoming if cf.get("name") not in _SCORING_FIELD_NAMES]
    if scoring_enabled:
        out.extend(dict(cf) for cf in _SCORING_CUSTOM_FIELDS)
    out = reconcile_cmcd_custom_fields(out, enabled=cmcd_enabled)
    if rum_enabled is not None and any(isinstance(cf, dict) and cf.get("name") in _RUM_FIELD_NAMES for cf in out):
        if not rum_enabled:
            out = [cf for cf in out if not (isinstance(cf, dict) and cf.get("name") in _RUM_FIELD_NAMES)]
        else:
            rum_by_name = {cf["name"]: cf for cf in _RUM_CUSTOM_FIELDS}
            canonicalized: list[dict] = []
            for cf in out:
                if isinstance(cf, dict) and cf.get("name") in rum_by_name:
                    canon_rum = dict(rum_by_name[cf["name"]])
                    if "enabled" in cf and isinstance(cf["enabled"], bool):
                        canon_rum["enabled"] = cf["enabled"]
                    canonicalized.append(canon_rum)
                else:
                    canonicalized.append(cf)
            out = canonicalized
    return out


def reconcile_cfg_system_custom_fields(cfg: dict[str, Any]) -> list[dict]:
    """Re-assert system fields on ``cfg['log_fields']['custom_fields']`` in place."""
    from backend.core.log_fields import format_hash
    from backend.provision.feature_fields import claim_feature_fields

    scoring_enabled, cmcd_enabled = system_feature_flags(cfg)
    lf_dict = cfg.get("log_fields")
    if not isinstance(lf_dict, dict):
        lf_dict = {"schema_version": 2, "custom_fields": []}
        cfg["log_fields"] = lf_dict
    rum_enabled = is_rum_enabled(cfg)
    reconciled = reconcile_system_custom_fields(
        lf_dict.get("custom_fields"),
        scoring_enabled=scoring_enabled,
        cmcd_enabled=cmcd_enabled,
        rum_enabled=rum_enabled,
    )
    lf_dict["custom_fields"] = reconciled
    if not rum_enabled or not claim_feature_fields(cfg, "rum"):
        lf_dict["format_hash"] = format_hash(lf_dict)
    return reconciled
