import datetime
import os
import re
import shutil
import socket
import ssl
import urllib.parse
from typing import Any

from backend.core import log_fields as fc
from backend.core import log_fields as lf
from backend.core import vcl_generator as vcl_utils
from backend.core.fastly.client import (
    _FARO_VERSION_RE,
    _RUM_PATH_PREDICATE,
    FASTLY_LOG_FIELDS,
    RUM_ASSET_FETCH_NAME,
    RUM_DELIVER_SET_COOKIE_NAME,
    RUM_FARO_FETCH_NAME,
    RUM_RECV_NAME,
    RUM_SIGV4_SIGN_NAME,
    RUM_SNIPPET_NAMES,
    SHIELD_MAP,
    _assert_faro_version_safe,
    fastly,
    generate_rum_asset_fetch_vcl,
    generate_rum_recv_parts,
    generate_rum_vcl,
    get_active_version,
    get_generated_vcl,
    is_mock_mode,
    list_log_endpoints,
    load_vcl,
    parse_period,
    region_endpoint,
    render_vcl_sigv4_signing_block,
    validate_rum_custom_condition,
    vcl_has_rate_limiting,
)
from backend.provision.cli import BOLD, VclBuilder, _c, draft_version, fail, info, ok, warn

__all__ = [
    "FASTLY_LOG_FIELDS",
    "RUM_ASSET_FETCH_NAME",
    "RUM_DELIVER_SET_COOKIE_NAME",
    "RUM_FARO_FETCH_NAME",
    "RUM_RECV_NAME",
    "RUM_SIGV4_SIGN_NAME",
    "SHIELD_MAP",
    "_assert_faro_version_safe",
    "_FARO_VERSION_RE",
    "_RUM_PATH_PREDICATE",
    "generate_rum_asset_fetch_vcl",
    "generate_rum_recv_parts",
    "generate_rum_vcl",
    "is_mock_mode",
    "load_vcl",
    "parse_period",
    "region_endpoint",
    "render_vcl_sigv4_signing_block",
    "validate_rum_custom_condition",
    "vcl_has_rate_limiting",
]

EDGE_DATA_MAPPING = fc.get_edge_data_mapping()

_SCRUB_HEADERS = (
    "x-is-cluster-fetch",
    "x-fos-edge-data",
    "x-fos-origin-data",
    "x-of-start",
    "x-of-ttfb",
    "x-of-ttlb",
    "x-of-connect",
    "x-of-ost",
    "x-of-oip",
    "x-of-oretries",
    "x-of-status",
    "x-edge-req-id",
    "x-fos-io-ifsz",
    "x-fos-io-ofsz",
    "x-fos-io-ifmt",
    "x-fos-io-ofmt",
    "X-Edge-Scoring-Pass",
    "x-edge-score",
    "X-Edge-Score",
    "X-Edge-Score-Reason",
    "X-Edge-Score-Enforce",
    "X-Edge-Sid",
    "X-Edge-Score-Set-Cookie",
    "X-Edge-Prev-Anchor",
    "x-sigsci-skip-inspection-once",
    "x-req-id",
    "x-skip-rum-logging",
    "X-FOS-Request",
    "x-fla-log",
)


def _resolve_enabled_custom_fields(log_fields_config: dict | None) -> list[dict]:
    return sorted(
        [cf for cf in (log_fields_config or {}).get("custom_fields", []) if cf.get("enabled", True)],
        key=lambda x: x["name"],
    )


def get_scrub_vcl_statements(log_fields_config: dict | None) -> list[str]:
    """Generate pure VCL statements to strip client-supplied internal headers."""
    lines = [f"unset req.http.{h};" for h in _SCRUB_HEADERS]
    for cf in _resolve_enabled_custom_fields(log_fields_config):
        name = cf["name"]
        for prefix in ("x-fos-edge-data", "x-fos-origin-data", "x-edge-score"):
            lines.append(f"unset req.http.{prefix}:{name};")
    return lines


def _group_capture_enabled(enabled_fields: set[str] | frozenset[str], group: str) -> bool:
    if group == "L":
        return bool(lf.get_origin_timing_field_ids() & set(enabled_fields))
    return any(entry["group"] == group and entry["id"] in enabled_fields for entry in lf.LOG_FIELD_CATALOG)


def get_capture_vcl_statements(
    log_fields_config: dict | None,
    enabled_fields: set[str] | frozenset[str] | None = None,
) -> list[str]:
    """Generate pure VCL statements to capture standard and custom edge fields."""
    log_fields_config = log_fields_config or {}
    from backend.core.log_fields import get_required_edge_headers

    required = set(get_required_edge_headers(log_fields_config)) - {"ip"}
    if enabled_fields is None:
        enabled_fields = lf.resolve_enabled_fields(log_fields_config)
    group_l = _group_capture_enabled(enabled_fields, "L")
    raw_limits = log_fields_config.get("field_limits")
    if raw_limits is not None and not isinstance(raw_limits, dict):
        raise ValueError("field_limits must be a dict")
    limits = raw_limits or {}
    custom_edge = [
        cf for cf in _resolve_enabled_custom_fields(log_fields_config) if cf.get("collection_stage", "edge") == "edge"
    ]

    lines = [
        "if (req.http.Fastly-Client-IP) {",
        "  set req.http.x-fos-edge-data:ip = req.http.Fastly-Client-IP;",
        "} else {",
        "  set req.http.x-fos-edge-data:ip = client.ip;",
        "}",
    ]
    edge_capture_keys = lf.get_edge_capture_keys()
    edge_headers = lf.get_edge_http_headers()
    variable_limits = lf.get_variable_limit_defaults()
    edge_limit_fields = {
        edge_capture_keys.get(fid, fid): (fid, default_lim)
        for fid, default_lim in variable_limits.items()
        if fid in edge_headers
    }
    for key in sorted(required):
        if key in EDGE_DATA_MAPPING:
            expr = EDGE_DATA_MAPPING[key]
            if key in edge_limit_fields:
                fid, default_lim = edge_limit_fields[key]
                raw_limit = limits.get(fid, default_lim)
                if raw_limit is None:
                    raw_limit = default_lim
                if isinstance(raw_limit, bool):
                    raise ValueError(f"field_limits[{fid!r}] must be an integer, got bool")
                try:
                    limit = int(raw_limit)
                except (TypeError, ValueError) as exc:
                    raise ValueError(f"field_limits[{fid!r}] must be an integer, got {raw_limit!r}") from exc
                expr = f"substr({expr}, 0, {limit})"
            lines.append(f"set req.http.x-fos-edge-data:{key} = {expr};")

    for cf in custom_edge:
        lines.append(f"set req.http.x-fos-edge-data:{cf['name']} = {cf['vcl_log_expression']};")

    # The request ID is also wanted on its own: RUM turns on `rid` without the rest of group L.
    if group_l or "rid" in enabled_fields:
        lines.append("set req.http.x-req-id = randomstr(8);")

    return lines


def generate_capture_vcl(
    log_fields_config: dict | None,
    scoring_enabled: bool = False,
    rum_enabled: bool = False,
    scoring_exclude_url_regex: str | None = None,
    cmcd_enabled: bool = False,
    cmcd_mode: str = "query_string",
    cmcd_version: int = 1,
) -> dict[str, str]:
    """Return dict of VCL snippets keyed by subroutine name."""
    # Imported here because compute/cloud/tools/generator_fixtures.py execs this function without module imports.
    from backend.core.cache_state import VCL_ORIGIN_FETCHED_REGEX

    log_fields_config = log_fields_config or {}
    raw_required = lf.get_required_edge_headers(log_fields_config)
    enabled_fields = lf.resolve_enabled_fields(log_fields_config)
    group_l = _group_capture_enabled(enabled_fields, "L")
    group_m = _group_capture_enabled(enabled_fields, "M")

    enabled_custom = _resolve_enabled_custom_fields(log_fields_config)
    custom_origin = [cf for cf in enabled_custom if cf.get("collection_stage", "edge") == "origin"]
    custom_deliver = [cf for cf in enabled_custom if cf.get("collection_stage", "edge") == "deliver"]

    edge_detect = "fastly.ff.visits_this_service == 0"
    scrub_guard = f"req.restarts == 0 && {edge_detect}"

    scrub_lines = [
        "# [security] strip client-supplied internal-routing headers",
        f"if ({scrub_guard}) {{",
    ]
    for statement in get_scrub_vcl_statements(log_fields_config):
        scrub_lines.append(f"  {statement}")

    if rum_enabled:
        scrub_lines.append("  # Mint a per-request ID for RUM beacons on fresh requests")
        scrub_lines.append("  set req.http.x-rum-req-id = randomstr(12);")

    # CMCD extraction MUST precede capture statements so x-cmcd:<key> is populated before copy.
    if cmcd_enabled:
        from backend.provision.orchestrator import generate_cmcd_vcl

        cmcd_body = next(iter(generate_cmcd_vcl(mode=cmcd_mode, version=cmcd_version).values()))
        cmcd_lines = ["  # Section 3: CMCD Extraction (vcl_recv) — must precede field capture"]
        for line in cmcd_body.splitlines():
            if line.strip():
                cmcd_lines.append(f"  {line}")
            elif cmcd_lines and cmcd_lines[-1] != "":
                cmcd_lines.append("")
        if cmcd_lines and cmcd_lines[-1] == "":
            cmcd_lines.pop()
        scrub_lines.extend(cmcd_lines)

    if rum_enabled:
        rum_extraction, _ = generate_rum_recv_parts()
        scrub_lines.append("  # Section 5: RUM field extraction (vcl_recv)")
        scrub_lines.append('  if (req.url.path == "/rum-beacon") {')
        for line in rum_extraction.splitlines():
            scrub_lines.append(f"    {line}")
        scrub_lines.append("  }")

    traceparent_enabled = bool({"trace_id", "span_id"} & enabled_fields)
    traceparent_vcl = vcl_utils.generate_traceparent_vcl() if traceparent_enabled else None

    if traceparent_vcl is not None:
        scrub_lines.extend(f"  {line}" for line in traceparent_vcl["recv"].splitlines() if line.strip())

    for statement in get_capture_vcl_statements(log_fields_config, enabled_fields=enabled_fields):
        scrub_lines.append(f"  {statement}")

    if rum_enabled:
        _, rum_response = generate_rum_recv_parts()
        scrub_lines.append("  # Section 5: RUM (vcl_recv)")
        scrub_lines.append('  if (req.url.path == "/rum-beacon") {')
        for line in rum_response.splitlines():
            scrub_lines.append(f"    {line}")
        scrub_lines.append("  }")

    if scoring_enabled:
        from backend.core.vcl_generator import validate_url_exclusion_regex
        from backend.provision.session_scoring_orchestrator import (
            SCORING_BACKEND_VCL_NAME,
            _assert_vcl_string_safe,
            resolve_exclude_url_regex,
        )

        if scoring_exclude_url_regex is not None:
            validate_url_exclusion_regex(scoring_exclude_url_regex)
        effective_regex = resolve_exclude_url_regex(scoring_exclude_url_regex)
        _assert_vcl_string_safe(effective_regex, field="scoring_exclude_url_regex", allow_backslash=True)
        scrub_lines.extend(
            [
                "  # Section 4: Session Scoring (vcl_recv)",
                "  # Session Scoring: route the first-pass dynamic request to the scorer.",
                "  # Edge-only — fastly.ff.visits_this_service == 0 is true only at the true",
                "  # edge; at a shield POP it is > 0, so the shield skips this block and the",
                "  # real-origin pass is served from the shield normally. Unforgeable, so a",
                "  # client cannot fake having already transited our edge.",
                "  #",
                "  # DDoS bypass (fastly.ddos_detected): when Fastly's L7 DDoS detection",
                "  # flags this request, do NOT route to Compute. Two reasons:",
                "  #   1. Cost ceiling — under attack, Compute invocations scale linearly",
                "  #      with attack volume. Skipping flagged requests caps the blast",
                "  #      radius while NGWAF / Fastly's mitigation handles the actual block.",
                "  #   2. Signal quality — the scorer's L2 transition matrix learns from",
                "  #      benign traffic shapes; feeding attack traffic in pollutes the",
                "  #      matrix even though those scores wouldn't be acted on.",
                "  # See: https://www.fastly.com/documentation/reference/vcl/variables/miscellaneous/fastly-ddos-detected/",
                f'  if (req.method != "OPTIONS" && req.method != "HEAD" && req.http.X-Edge-Scoring-Pass != "1" && !fastly.ddos_detected && std.tolower(req.url) !~ "{effective_regex}") {{',
                f"    set req.backend = {SCORING_BACKEND_VCL_NAME};",
                "    # Skip NGWAF inspection on the scoring sub-fetch ONLY. The scorer is",
                "    # payload-agnostic — it strips the query string and scores the path — so",
                "    # inspecting this preflight hop is pure cost, and worse: NGWAF 406s attack",
                "    # URLs here, turning every blocked request into a scorer fail-open",
                "    # (compute-unavailable-406) even though the scorer never sees the payload.",
                "    # NGWAF's edge_security (vcl_miss/pass, priority 150) reads this on bereq",
                "    # AFTER our Session Scoring - Pass (priority 100), skips inspection, and",
                "    # self-unsets its bereq copy. The real-origin pass after the restart stays",
                "    # fully inspected — the persisted req.http copy is unset on the restart",
                "    # path below.",
                '    set req.http.x-sigsci-skip-inspection-once = "true";',
                '    set req.http.X-Edge-Scoring-Pass = "1";',
                "    # Stamp the round-trip start (µs since request receipt) so pass-1 deliver",
                "    # can compute edge-observed scorer latency (edge_score_rtt_us). Mirrors",
                "    # the x-of-start TTFB/TTLB idiom in fastly_api.generate_capture_vcl —",
                "    # that timer deliberately SKIPS the scoring sub-fetch, so this stamp is",
                "    # the only place the scorer leg is timed.",
                "    set req.http.x-edge-score-t0 = time.elapsed.usec;",
                "    # PASS — skip cache for the scoring sub-fetch. On the post-restart",
                "    # pass the scoring snippet doesn't re-fire because X-Edge-Scoring-Pass",
                "    # got unset in pass-1 deliver and req.restarts is now 1.",
                "    return(pass);",
                "  }",
            ]
        )

    scrub_lines.append("}")
    recv_vcl = VclBuilder.join_lines(scrub_lines)

    base_unset_lines = [
        "if (req.backend.is_origin) {",
        "  unset bereq.http.x-fos-edge-data;",
        "  unset bereq.http.x-fla-log;",
    ]
    if scoring_enabled:
        base_unset_lines.extend(["  unset bereq.http.x-edge-score;", "  unset bereq.http.X-Edge-Scoring-Pass;"])
    base_unset_lines.append("}")
    base_unset = VclBuilder.join_lines(base_unset_lines) + "\n"

    def _group_l_timing(label: str) -> str:
        return (
            f"\n# [group-L] Record timing start for {label} fetch\n"
            'if (req.http.X-Edge-Scoring-Pass != "1") {\n'
            "set req.http.x-of-start = time.elapsed.usec;\n"
            "unset bereq.http.x-of-start;\n"
            'set bereq.http.x-is-cluster-fetch = "1";\n'
            "if (req.http.x-edge-req-id) {\n"
            "  set bereq.http.x-edge-req-id = req.http.x-edge-req-id;\n"
            "} else if (req.http.x-req-id) {\n"
            "  set bereq.http.x-edge-req-id = req.http.x-req-id;\n"
            "}\n"
            "unset bereq.http.x-req-id;\n}\n"
        )

    miss_vcl = base_unset + _group_l_timing("origin") if group_l else base_unset
    pass_vcl = base_unset + _group_l_timing("PASS") if group_l else base_unset
    if traceparent_vcl is not None:
        miss_vcl = miss_vcl + "\n" + traceparent_vcl["miss"]
        pass_vcl = pass_vcl + "\n" + traceparent_vcl["pass"]
    snippets: dict[str, str] = {"recv": recv_vcl, "miss": miss_vcl, "pass": pass_vcl}

    if "ip" in raw_required:
        snippets["recv_reset"] = (
            "# [security] Drop a client-supplied Fastly-Client-IP at the true edge so a\n"
            "# spoofed value cannot poison the captured client IP. Operator VCL running\n"
            "# after this (priority above -100, before the priority-1 capture) may set\n"
            "# the real source IP; the ip capture falls back to client.ip otherwise.\n"
            f"if ({scrub_guard}) {{\n"
            "  unset req.http.Fastly-Client-IP;\n"
            "}"
        )

    if group_l or custom_origin:
        fetch_lines = []
        if group_l:
            fetch_lines.append(
                "# [group-L] Record TTFB and capture origin metadata\n"
                'if (req.http.X-Edge-Scoring-Pass != "1" && req.http.x-of-start != "") {\n'
                "  declare local var.fetch_ttfb INTEGER;\n"
                "  set var.fetch_ttfb = std.atoi(time.elapsed.usec);\n"
                "  set var.fetch_ttfb -= std.atoi(req.http.x-of-start);\n"
                "  set req.http.x-of-ttfb = var.fetch_ttfb;\n"
                "  set req.http.x-of-connect  = beresp.handshake_time_to_origin_ms;\n"
                "  set req.http.x-of-status   = beresp.status;\n"
                "  set req.http.x-of-oip      = beresp.backend.ip;\n"
                "  set req.http.x-of-oretries = req.restarts;\n"
                "}"
            )
        if custom_origin:
            fetch_lines.append("# --- Custom Origin Fields Start ---")
            fetch_lines.append("if (req.backend.is_origin) {")
            for cf in custom_origin:
                fetch_lines.append(f"  set beresp.http.x-fos-origin-data:{cf['name']} = {cf['vcl_log_expression']};")
            fetch_lines.append("}")
            fetch_lines.append("# --- Custom Origin Fields End ---")
        snippets["fetch"] = VclBuilder.join_lines(fetch_lines)

    if group_l:
        snippets["error"] = VclBuilder.join_lines(
            [
                "# [group-L] Capture timing for failed origin fetches\n"
                'if (req.http.X-Edge-Scoring-Pass != "1" && req.http.x-of-start != "") {\n'
                "  declare local var.error_ttfb INTEGER;\n"
                "  set var.error_ttfb = std.atoi(time.elapsed.usec);\n"
                "  set var.error_ttfb -= std.atoi(req.http.x-of-start);\n"
                "  set req.http.x-of-ttfb = var.error_ttfb;\n"
                "  set req.http.x-of-status   = obj.status;\n"
                "  set req.http.x-of-oip      = req.backend.ip;\n"
                "  set req.http.x-of-oretries = req.restarts;\n"
                "}"
            ]
        )

    if group_l or group_m or custom_origin or custom_deliver:
        deliver_lines = []
        if group_l:
            _l_hdrs = (
                ("x-of-ttfb", "resp.http.x-of-ttfb"),
                ("x-of-ttlb", "resp.http.x-of-ttlb"),
                ("x-of-connect", "resp.http.x-of-connect"),
                ("x-of-status", "resp.http.x-of-status"),
                ("x-of-oip", "resp.http.x-of-oip"),
                ("x-of-oretries", "req.restarts"),
            )
            _l_promote = "\n".join(
                f'if (req.http.{h} == "" && resp.http.{h} != "") {{ set req.http.{h} = {src}; }}' for h, src in _l_hdrs
            )
            _l_unset = "\n".join(f"  unset resp.http.{h};" for h, _ in _l_hdrs)
            _l_forward = "\n".join(
                f'  if (req.http.{h} != "") {{ set resp.http.{h} = req.http.{h}; }}' for h, _ in _l_hdrs
            )
            deliver_lines.append(
                "# [group-L] Record TTLB, capture bytes, strip all internal headers\n"
                'if (req.http.X-Edge-Scoring-Pass != "1" && req.http.x-of-start != "") {\n'
                "  declare local var.ttlb INTEGER;\n"
                "  set var.ttlb = std.atoi(time.elapsed.usec);\n"
                "  set var.ttlb -= std.atoi(req.http.x-of-start);\n"
                "  set req.http.x-of-ttlb = var.ttlb;\n"
                "}\n"
                "unset resp.http.x-of-start;\n"
                "\n"
                "# Promote upstream metrics to req so this node can log them if it didn't generate its own\n"
                f"{_l_promote}\n"
                "\n"
                'if (req.http.x-is-cluster-fetch != "1") {\n'
                "  # Returning to client: strip internal metrics from response\n"
                f"{_l_unset}\n"
                "} else {\n"
                "  # Returning to internal cluster node: ensure metrics are attached to response\n"
                f"{_l_forward}\n"
                "}\n"
                "unset resp.http.x-edge-req-id;"
            )

        if group_m:
            _m_stats = (("ifsz", "[0-9]+"), ("ofsz", "[0-9]+"), ("ifmt", "[a-zA-Z0-9]+"), ("ofmt", "[a-zA-Z0-9]+"))
            _m_hdrs = tuple(f"x-fos-io-{s}" for s, _ in _m_stats)
            _m_promote = "\n".join(
                f'if ((!req.http.{h} || req.http.{h} == "") && resp.http.{h} != "") {{ set req.http.{h} = resp.http.{h}; }}'
                for h in _m_hdrs
            )
            _m_extract = "\n".join(
                f'  if (resp.http.Fastly-Io-Transform-Stats ~ "{s}=") {{\n'
                f'    set req.http.x-fos-io-{s} = regsub(resp.http.Fastly-Io-Transform-Stats, ".*{s}=({pat}).*", "\\1");\n'
                "  }"
                for s, pat in _m_stats
            )
            _m_unset = "\n".join(f"  unset resp.http.{h};" for h in _m_hdrs)
            _m_forward = "\n".join(
                f'  if (req.http.{h} != "") {{ set resp.http.{h} = req.http.{h}; }}' for h in _m_hdrs
            )
            deliver_lines.append(
                "# [group-M] Extract IO metrics from Fastly-Io-Transform-Stats\n"
                f"{_m_promote}\n"
                'if (!req.http.x-fos-edge-data:io && resp.http.Fastly-Io-Transform-Stats != "") {\n'
                f"{_m_extract}\n"
                '  if ((!req.http.x-fos-io-ifmt || req.http.x-fos-io-ifmt == "") && resp.http.Fastly-Io-Transform-Stats ~ "dc_fmt=") {\n'
                '    set req.http.x-fos-io-ifmt = regsub(resp.http.Fastly-Io-Transform-Stats, ".*dc_fmt=([a-z0-9]+).*", "\\1");\n'
                "  }\n"
                "}\n"
                'if ((!req.http.x-fos-io-ifmt || req.http.x-fos-io-ifmt == "") && resp.http.Fastly-Io-Info ~ "ifmt=") {\n'
                '  set req.http.x-fos-io-ifmt = regsub(resp.http.Fastly-Io-Info, ".*ifmt=([a-zA-Z0-9]+).*", "\\1");\n'
                "}\n"
                'if (req.http.x-is-cluster-fetch != "1") {\n'
                f"{_m_unset}\n"
                "} else {\n"
                f"{_m_forward}\n"
                "}"
            )

        if custom_origin:
            deliver_lines.append("# --- Custom Origin Fields Start ---")
            for cf in custom_origin:
                name = cf["name"]
                deliver_lines.append(f'if (resp.http.x-fos-origin-data:{name} != "") {{')
                if cf.get("origin_log_frequency", "all") == "miss_pass":
                    deliver_lines.append(f'  if (fastly_info.state ~ "{VCL_ORIGIN_FETCHED_REGEX}") {{')
                    deliver_lines.append(
                        f"    set req.http.x-fos-origin-data:{name} = resp.http.x-fos-origin-data:{name};"
                    )
                    deliver_lines.append("  }")
                else:
                    deliver_lines.append(
                        f"  set req.http.x-fos-origin-data:{name} = resp.http.x-fos-origin-data:{name};"
                    )
                deliver_lines.append("}")
                deliver_lines.append('if (req.http.x-is-cluster-fetch != "1") {')
                deliver_lines.append(f"  unset resp.http.x-fos-origin-data:{name};")
                deliver_lines.append("}")
            deliver_lines.append("# --- Custom Origin Fields End ---")

        if custom_deliver:
            deliver_lines.append("# --- Custom Deliver Fields Start ---")
            for cf in custom_deliver:
                name = cf["name"]
                deliver_lines.append(f'if ({cf["vcl_log_expression"]} != "") {{')
                deliver_lines.append(f"  set req.http.x-fos-edge-data:{name} = {cf['vcl_log_expression']};")
                deliver_lines.append("}")
            deliver_lines.append("# --- Custom Deliver Fields End ---")

        snippets["deliver"] = VclBuilder.join_lines(deliver_lines)

    log_lines = [
        f"set req.http.x-fla-log:{subfield} = {expr};"
        for field_id, subfield, expr in lf.LOG_PACKED_HEADERS
        if field_id in enabled_fields
    ]
    if log_lines:
        snippets["log"] = VclBuilder.join_lines(log_lines)

    return snippets


def load_log_format(log_fields_config: dict = None) -> str:
    """Return the log format as a single-line string, defaulting to standard groups when unset."""
    return lf.generate_log_format(log_fields_config or {})


FASTLY_LOG_FORMAT_SAFE_MAX = int(os.environ.get("FASTLY_LOG_FORMAT_SAFE_MAX") or "12000")


def validate_log_format(log_fields_config: dict = None) -> list[str]:
    """Validate the generated log format and VCL snippets for syntax errors."""
    try:
        raw = load_log_format(log_fields_config)
    except Exception as e:
        return [f"Could not generate log format: {e}"]

    if len(raw) > FASTLY_LOG_FORMAT_SAFE_MAX:
        custom_fields = (log_fields_config or {}).get("custom_fields", [])
        custom_chars = sum(
            len(cf.get("vcl_log_expression", "")) + len(cf.get("name", "")) + 5
            for cf in custom_fields
            if cf.get("enabled", True)
        )
        builtin_chars = len(raw) - custom_chars
        return [
            f"LOG_FORMAT_TOO_LONG: Log format is {len(raw)} chars; "
            f"Fastly's limit is ~16384 (safe max: {FASTLY_LOG_FORMAT_SAFE_MAX}). "
            f"Remove fields or shorten VCL expressions. "
            f"(Built-in fields: ~{builtin_chars} chars, Custom fields: ~{custom_chars} chars)"
        ]

    if shutil.which("falco"):
        valid, message = vcl_utils.lint_log_format(raw, generate_capture_vcl(log_fields_config))
        return [] if valid else [message]

    return _validate_log_format_regex(raw)


def _validate_log_format_regex(raw: str) -> list[str]:
    """Regex-based fallback log format checks."""
    errors = []
    for expr in re.findall(r"%\{(.*?)\}V", raw, re.DOTALL):
        bare_cond = re.search(r"\bif\s*\(\s*[><=!]", expr)
        if bare_cond:
            snippet = expr.strip()[:80].replace("\n", " ")
            op = bare_cond.group().split("(", 1)[1].strip()
            errors.append(
                f"VCL syntax error — if() condition missing left-hand side "
                f"(if({op}...) — did you forget the variable name?) "
                f"in: %{{{snippet}}}V"
            )

        for m in re.finditer(r"\bif\s*\(", expr):
            depth, closed = 0, False
            for ch in expr[m.start() :]:
                if ch == "(":
                    depth += 1
                elif ch == ")":
                    depth -= 1
                    if depth == 0:
                        closed = True
                        break
            if not closed:
                snippet = expr.strip()[:80].replace("\n", " ")
                errors.append(f"VCL syntax error — unclosed if() parenthesis in: %{{{snippet}}}V")
                break
    return errors


_FIX_UNSENT_BODY_DRAIN_RE = re.compile(r"fix_unsent_body_drain\s+true\b")
_NO_BODY_IF_BEREQ_GET_OR_HEAD_RE = re.compile(r"no_body_if_bereq_is_get_or_head\s+true\b")


def _fetch_active_generated_vcl(service_id: str, token: str) -> str | None:
    if not service_id:
        return None
    try:
        active_ver = get_active_version(service_id, token)
        if active_ver is None:
            return None
        return get_generated_vcl(service_id, active_ver, token) or None
    except Exception:  # noqa: BLE001
        return None


def account_has_rate_limiting(token: str, *service_ids: str) -> bool | None:
    """Proactively detect whether the Fastly account has edge rate limiting."""
    for service_id in service_ids:
        content = _fetch_active_generated_vcl(service_id, token)
        if content:
            return vcl_has_rate_limiting(content)
    return None


def service_has_scoring_pragmas(service_id: str, token: str) -> bool | None:
    """Detect whether ``service_id`` has both preflight body preservation pragmas enabled."""
    if not service_id or not token:
        return None
    content = _fetch_active_generated_vcl(service_id, token)
    if not content:
        return None
    return bool(_FIX_UNSENT_BODY_DRAIN_RE.search(content) and _NO_BODY_IF_BEREQ_GET_OR_HEAD_RE.search(content))


def ensure_cdn_service(
    cfg: dict, fos_access_key: str, fos_secret_key: str, token: str, status_cb=None, on_created=None
) -> dict:
    """Create and activate the CDN VCL service fronting FOS via declarative reconciler."""
    from backend import config as _svcconfig
    from backend.provision.declarative.reconciler import reconcile_cdn_service_state

    logging_service_id = cfg.get("logging_service_id") or cfg.get("service_id")
    if not logging_service_id:
        raise ValueError("logging_service_id or service_id must be provided in config.")

    def _merge_inputs(disk_cfg: dict) -> None:
        disk_cfg.update(cfg)
        disk_cfg["fos_access_key_id"] = fos_access_key
        disk_cfg["fos_secret_access_key"] = fos_secret_key

    with _svcconfig.config_lock(logging_service_id):
        if _svcconfig.mutate_config(logging_service_id, _merge_inputs) is None:
            new_cfg: dict = {}
            _merge_inputs(new_cfg)
            _svcconfig.save_config(logging_service_id, new_cfg)

    def _read_cdn_sid() -> tuple[dict, str]:
        updated = _svcconfig.load_config(logging_service_id) or {}
        return updated, updated.get("fos_proxy", {}).get("service_id") or updated.get("cdn_service_id", "")

    creation_notified = False

    def _created(service_id: str) -> None:
        nonlocal creation_notified
        if on_created and not creation_notified:
            creation_notified = True
            on_created(service_id)

    reconciliation = reconcile_cdn_service_state(
        logging_service_id=logging_service_id,
        token=token,
        status_cb=status_cb,
        activate=True,
        on_created=_created if on_created else None,
    )

    updated_cfg, cdn_sid = _read_cdn_sid()
    if cdn_sid and reconciliation.created:
        _created(cdn_sid)

    return {
        "id": cdn_sid,
        "name": updated_cfg.get("cdn_service_name") or f"Log Analysis CDN Service for {logging_service_id}",
        "cdn_url": (updated_cfg.get("fos_proxy") or {}).get("domain") or updated_cfg.get("cdn_url", ""),
        "rate_limiting": account_has_rate_limiting(token, logging_service_id),
        "created": reconciliation.created,
    }


def redeploy_cdn_vcl(cdn_service_id: str, token: str, rate_limiting: bool = True, status_cb=None):
    """Clone active version and redeploy the main VCL snippet via declarative reconciler."""
    from backend import config as _svcconfig
    from backend.config import list_configs
    from backend.provision.declarative.reconciler import reconcile_cdn_service_state

    logging_service_id = next(
        (
            c["service_id"]
            for c in list_configs()
            if c.get("cdn_service_id") == cdn_service_id
            or (c.get("fos_proxy") or {}).get("service_id") == cdn_service_id
        ),
        None,
    )
    if not logging_service_id:
        raise ValueError(f"Could not map cdn_service_id '{cdn_service_id}' to a configured logging_service_id.")

    if (
        _svcconfig.mutate_config(
            logging_service_id,
            lambda cfg: cfg.setdefault("fos_proxy", {}).__setitem__("rate_limiting_enabled", rate_limiting),
        )
        is None
    ):
        raise FileNotFoundError(f"Service config for {logging_service_id} not found")

    result = reconcile_cdn_service_state(
        logging_service_id=logging_service_id, token=token, status_cb=status_cb, activate=True
    )
    return result.activated_version


def delete_fastly_service(service_id: str, *, token: str, status_cb=None, request=None) -> bool:
    """Deactivate and delete a Fastly service; False when it was already gone.

    ``fastly`` already retries transient failures. A deactivate that still fails is only warned
    about: Fastly refuses to delete a service with an active version and says so, and a deactivate
    that timed out after succeeding must not block the delete. Any delete failure but 404 raises.
    """
    request = request or fastly
    try:
        for v in request("GET", f"/service/{service_id}/version", token=token) or []:
            if v.get("active"):
                if status_cb:
                    status_cb(f"⏳ Deactivating version {v['number']} of {service_id}...")
                request("PUT", f"/service/{service_id}/version/{v['number']}/deactivate", token=token)
    except RuntimeError as exc:
        if "404" in str(exc):
            return False
        warn(f"Failed to deactivate {service_id} (trying delete anyway): {exc}")
    try:
        request("DELETE", f"/service/{service_id}", token=token, expect_empty=True)
    except RuntimeError as exc:
        if "404" in str(exc):
            return False
        raise
    return True


def delete_cdn_service(service_id: str, name: str, token: str, status_cb=None):
    """Delete the analytics-owned log-fronting CDN VCL service."""
    label = f"{name} ({service_id})"
    info(f"Deleting analytics-owned log-fronting CDN service {_c(BOLD, label)}…")
    if status_cb:
        status_cb(f"⏳ Deleting analytics-owned CDN service {label} (not your origin service)...")
    if delete_fastly_service(service_id, token=token, status_cb=status_cb):
        ok(f"Analytics-owned CDN service {label} deleted")
        if status_cb:
            status_cb(f"✅ Analytics-owned CDN service {service_id} deleted.")
    else:
        ok(f"Analytics-owned CDN service {service_id} already deleted")


def _log_sampling_edge_clause(scoring_enabled: bool) -> str:
    """Edge-hop predicate for the 'Log Sampling' response_condition."""
    return "fastly.ff.visits_this_service == 0"


_CAPTURE_SNIPPET_PREFIX = "Fastly Log Analytics"


def remove_logging_endpoint(
    service_id: str,
    endpoint_name: str,
    token: str,
    status_cb=None,
    *,
    remove_logging: bool = True,
    remove_rum: bool = True,
):
    """Safely remove the logging endpoint + all analytics-owned VCL from the active version."""
    from backend.provision.declarative.reconciler import MANAGED_BACKEND_NAMES, MANAGED_DICTIONARY_NAMES
    from backend.provision.orchestrator import cmcd_snippet_names
    from backend.provision.session_scoring_orchestrator import scoring_snippet_names

    info(f"Checking active version of service {_c(BOLD, service_id)}…")
    if status_cb:
        status_cb(f"🔍 Checking active version of service {service_id}...")
    active_ver = get_active_version(service_id, token)
    if active_ver is None:
        warn(f"Service {service_id} has no active version — skipping.")
        return
    ok(f"Active version: {active_ver}")

    existing = list_log_endpoints(service_id, active_ver, token)
    eps_list = []
    if remove_logging:
        eps_list.extend(["Fastly Log Analytics", "Fastly Object Storage Logs", endpoint_name])
    if remove_rum:
        eps_list.extend(["Fastly RUM Logs", "Fastly RUM Object Storage Logs"])

    endpoints_to_delete = [ep for ep in dict.fromkeys(eps_list) if ep in existing]
    if not endpoints_to_delete:
        ok(f"No matching logging endpoints found on version {active_ver} — checking snippets anyway")

    info(f"Cloning version {active_ver} → new draft…")
    ts = datetime.datetime.now(datetime.UTC).strftime("%Y-%m-%d %H:%M:%S UTC")

    def _log_failure(exc: Exception) -> None:
        fail(str(exc))
        info(f"Rolling back — re-activating version {active_ver}...")

    with draft_version(
        service_id,
        token,
        base_version=active_ver,
        call=fastly,
        comment=f"Deactivating Fastly Object Storage logging at {ts}",
        comment_before_activate=True,
        status_cb=info,
        validate_msg="Validating draft version…",
        activate_msg="Activating version {ver}…",
        on_failure=_log_failure,
    ) as new_ver:
        ok(f"Draft version: {new_ver}")

        def _delete_draft_resource(res_path: str, name: str) -> bool:
            encoded = urllib.parse.quote(name, safe="")
            try:
                fastly(
                    "DELETE",
                    f"/service/{service_id}/version/{new_ver}/{res_path}/{encoded}",
                    token=token,
                    expect_empty=True,
                )
                return True
            except RuntimeError as exc:
                if "404" not in str(exc):
                    raise exc
                return False

        for ep in endpoints_to_delete:
            info(f"Removing '{_c(BOLD, ep)}' from draft…")
            if _delete_draft_resource("logging/fos", ep):
                ok(f"Logging endpoint '{ep}' removed from draft")

        info("Removing VCL snippets…")
        owned_exact: set[str] = set()
        if remove_logging:
            owned_exact.add("Fastly Log Analysis Reset Client IP")
            owned_exact.update(scoring_snippet_names())
            owned_exact.update(cmcd_snippet_names())
        if remove_rum:
            owned_exact.update(RUM_SNIPPET_NAMES)

        removed_names: list[str] = []
        try:
            present = fastly("GET", f"/service/{service_id}/version/{new_ver}/snippet", token=token)
        except Exception as e:
            warn(f"Could not list snippets on draft {new_ver}: {e}")
            present = []

        for snip in present:
            s_name = snip.get("name") or ""
            if not ((remove_logging and s_name.startswith(_CAPTURE_SNIPPET_PREFIX)) or s_name in owned_exact):
                continue
            info(f"Removing snippet '{_c(BOLD, s_name)}' from draft…")
            if _delete_draft_resource("snippet", s_name):
                removed_names.append(s_name)

        ok(f"VCL snippets removed from draft ({len(removed_names)}): {', '.join(removed_names) or 'none matched'}")
        leftovers = [
            s.get("name")
            for s in present
            if (s.get("name") or "").startswith(_CAPTURE_SNIPPET_PREFIX) and s.get("name") not in removed_names
        ]
        if leftovers:
            warn(f"Capture snippets still on draft {new_ver} after removal: {leftovers}")
        elif not removed_names and present:
            warn(
                f"No analytics-owned snippets matched on draft {new_ver}. "
                f"Snippets present: {[s.get('name') for s in present]} — "
                "if any of those are ours, teardown left VCL behind."
            )

        managed_cond_names = {"Log Sampling", "log_analytics_condition", "rum_log_condition"}
        for res_path, plural, label, allowed_names in (
            ("backend", "backends", "backend", MANAGED_BACKEND_NAMES),
            ("dictionary", "dictionaries", "dictionary", MANAGED_DICTIONARY_NAMES),
            ("condition", "conditions", "condition", managed_cond_names),
        ):
            try:
                for item in fastly("GET", f"/service/{service_id}/version/{new_ver}/{res_path}", token=token):
                    item_name = item.get("name")
                    if item_name in allowed_names:
                        info(f"Removing managed {label} '{item_name}' from draft…")
                        encoded_name = urllib.parse.quote(item_name, safe="")
                        fastly(
                            "DELETE",
                            f"/service/{service_id}/version/{new_ver}/{res_path}/{encoded_name}",
                            token=token,
                            expect_empty=True,
                        )
                        ok(f"Managed {label} '{item_name}' removed from draft")
            except Exception as e:
                warn(f"Failed to check/remove {plural}: {e}")

    ok(f"Version {new_ver} is now active")


def update_logging_endpoint(cfg: dict, token: str):
    """Safely update the log configuration of an existing FOS endpoint using the transactional reconciler."""
    service_id = cfg["logging_service_id"]
    endpoint_name = cfg.get("endpoint_name") or (cfg.get("provisioning") or {}).get(
        "endpoint_name", "Fastly Object Storage Logs"
    )
    sample_rate, ipw_sampling, edge_only, period, path = (
        cfg.get("sample_rate"),
        cfg.get("ipw_sampling"),
        cfg.get("edge_only"),
        cfg.get("log_period"),
        cfg.get("fos_path"),
    )
    if period is not None:
        if isinstance(period, bool) or not (1 <= int(period) <= 3600):
            raise ValueError("Rotation period must be between 1 and 3600 seconds")
    custom_condition_req = (
        cfg["custom_condition"]
        if "custom_condition" in cfg
        else (cfg.get("provisioning") or {}).get("custom_condition")
        if isinstance(cfg.get("provisioning"), dict) and "custom_condition" in cfg["provisioning"]
        else None
    )
    if custom_condition_req is not None:
        from backend.core.catalog import validate_vcl_custom_condition

        cond_err = validate_vcl_custom_condition(custom_condition_req, field_name="custom_condition")
        if cond_err:
            raise ValueError(cond_err)
    if isinstance(cfg.get("log_fields"), dict):
        from backend.core.catalog import _is_system_field, validate_vcl_log_expression

        for cf in cfg["log_fields"].get("custom_fields") or []:
            if isinstance(cf, dict) and not _is_system_field(str(cf.get("name", ""))):
                expr_errs = validate_vcl_log_expression(
                    str(cf.get("vcl_log_expression") or ""),
                    field_name=f"custom_fields[{cf.get('name', '?')}].vcl_log_expression",
                )
                if expr_errs:
                    raise ValueError("; ".join(expr_errs))
    total_steps = 5
    yield {"type": "progress", "current": 0, "total": total_steps}

    from backend import config as _svcconfig
    from backend.provision.cmcd_fields import apply_cmcd_settings, reconcile_cfg_system_custom_fields

    try:
        service_cfg = _svcconfig.load_config(service_id)
    except Exception as e:
        raise RuntimeError(f"Service config for {service_id} not found: {e}")
    if service_cfg is None:
        raise RuntimeError(f"Service config for {service_id} is empty or None")

    detected_rl: bool | None = None
    try:
        detected_rl = account_has_rate_limiting(token, service_id)
    except Exception:
        detected_rl = None

    cmcd_enabled_req, cmcd_mode_req, cmcd_version_req = (
        cfg.get("cmcd_enabled"),
        cfg.get("cmcd_mode"),
        cfg.get("cmcd_version"),
    )

    def _apply_requested_changes(target: dict) -> None:
        apply_cmcd_settings(target, cmcd_enabled_req, cmcd_mode_req, cmcd_version_req)
        prov = target.setdefault("provisioning", {})
        if sample_rate is not None:
            prov["sample_rate"] = int(sample_rate)
        if ipw_sampling is not None:
            prov["ipw_sampling"] = bool(ipw_sampling)
        if edge_only is not None:
            prov["edge_only"] = bool(edge_only)
        if period is not None:
            target["log_period"] = int(period)
            target["fos_prefix"] = ""
            if "cron_sync" in prov and isinstance(prov["cron_sync"], dict):
                if int(period) < 60:
                    prov["cron_sync"]["interval_seconds"] = int(period)
                    prov["cron_sync"].pop("interval_mins", None)
                else:
                    prov["cron_sync"]["interval_mins"] = max(1, int(period) // 60)
                    prov["cron_sync"].pop("interval_seconds", None)
        if endpoint_name is not None:
            prov["endpoint_name"] = endpoint_name
        if custom_condition_req is not None:
            prov["custom_condition"] = str(custom_condition_req).strip()
        if cfg.get("log_fields") is not None:
            incoming_lf = dict(cfg["log_fields"])
            existing_lf = target.get("log_fields") or {}
            if "pii_query_params" in existing_lf:
                incoming_lf.setdefault("pii_query_params", existing_lf["pii_query_params"])
            if not incoming_lf.get("custom_fields"):
                existing_custom = existing_lf.get("custom_fields")
                if existing_custom:
                    incoming_lf["custom_fields"] = list(existing_custom)
            target["log_fields"] = incoming_lf
        if detected_rl is not None:
            prov["rate_limiting"] = detected_rl

        reconcile_cfg_system_custom_fields(target)
        if path is not None:
            target["fos_path"] = path

    current_rl = (service_cfg.get("provisioning") or {}).get("rate_limiting")
    if detected_rl is not None and current_rl != detected_rl:
        msg = (
            "ℹ️ Edge rate limiting is now available on this account — redeploy the CDN service to enable it."
            if detected_rl
            else "ℹ️ Edge rate limiting is not available on this account."
        )
        yield {"type": "status", "message": msg}

    yield {"type": "progress", "current": 1, "total": total_steps}

    from backend.provision.cli import run_with_events
    from backend.provision.declarative.reconciler import transactional_vcl_reconcile

    yield {"type": "status", "message": f"🔍 Starting declarative reconciliation for service {service_id}..."}
    try:
        result = yield from run_with_events(
            transactional_vcl_reconcile,
            service_id,
            token,
            _apply_requested_changes,
            prefer_deployed_snapshot=True,
            dry_run=False,
            activate=True,
        )
        if result.error:
            raise RuntimeError(result.error)

        yield {"type": "progress", "current": 5, "total": total_steps}
        yield {
            "type": "done",
            "message": f"Service updated successfully to version {result.activated_version}.",
            "version": result.activated_version,
            "changed": bool(result.changes_applied),
        }
    except Exception as err:
        raise RuntimeError(f"Declarative reconciliation failed: {err}")


_CDN_RECV_SWR_SNIPPET_NAME = "cdn-swr-shield-disable"
_CDN_RECV_SWR_SNIPPET = """\
  if (fastly.ff.visits_this_service > 1) {
    set req.max_stale_while_revalidate = 0s;
  }"""

_CDN_FETCH_GENERATION_SNIPPET_NAME = "cdn-race-condition-generation"
_CDN_FETCH_GENERATION_SNIPPET = """\
  if (req.backend.is_origin) {
    set beresp.http.X-Shield-Generation = req.vcl.generation;
  } else {
    declare local var.local INTEGER;
    set var.local = std.atoi(req.vcl.generation);
    if (std.atoi(beresp.http.X-Shield-Generation) < var.local) {
      set beresp.ttl = 1s;
    }
    set beresp.http.X-Edge-Generation = req.vcl.generation;
  }"""

_CDN_NO_CACHE_404_SNIPPET_NAME = "cdn-no-cache-404"
_CDN_NO_CACHE_404_SNIPPET = """\
  if ((req.method == "GET" || req.method == "HEAD") && beresp.status == 404) {
    set beresp.cacheable = false;
    set beresp.ttl = 0s;
    set beresp.stale_while_revalidate = 0s;
    set beresp.stale_if_error = 0s;
  }"""

_CDN_STREAMING_BYPASS_SNIPPET_NAME = "cdn-streaming-bypass"
_CDN_STREAMING_BYPASS_SNIPPET = """\
  # [streaming] Bypass compression and enable streaming for Server-Sent Events (SSE)
  if (beresp.http.Content-Type ~ "^text/event-stream" || req.url ~ "stream") {
    set beresp.do_stream = true;
    set beresp.gzip = false;
    set beresp.brotli = false;
    set beresp.ttl = 0s;
    set beresp.cacheable = false;
  }"""

_CDN_SNIPPETS = [
    (_CDN_STREAMING_BYPASS_SNIPPET_NAME, "fetch", _CDN_STREAMING_BYPASS_SNIPPET, 5),
    (_CDN_RECV_SWR_SNIPPET_NAME, "recv", _CDN_RECV_SWR_SNIPPET, 10),
    (_CDN_FETCH_GENERATION_SNIPPET_NAME, "fetch", _CDN_FETCH_GENERATION_SNIPPET, 20),
    (_CDN_NO_CACHE_404_SNIPPET_NAME, "fetch", _CDN_NO_CACHE_404_SNIPPET, 30),
]


def _fastly_api_request(method: str, path: str, *, token: str, json_data: Any = None, step: str = "") -> Any:
    try:
        return fastly(method, path, body=json_data, token=token)
    except RuntimeError as exc:
        raise RuntimeError(f"Fastly API error during {step}: {exc}") from exc


_REMOTE_FRONTEND_FREETLS_RECV_SNIPPET_NAME = "freetls_redirect_recv"
_REMOTE_FRONTEND_FREETLS_RECV_SNIPPET = r"""if (req.restarts == 0 && fastly.ff.visits_this_service == 0) {
  unset req.http.X-Freetls-Location;
  if (
    req.url ~ "^/" &&
    req.url.path !~ "^/_(tick|flush|clock)$" &&
    tls.client.servername ~ "(?i)^([^.]+)\.global\.ssl\.fastly\.net$"
  ) {
    set req.http.X-Freetls-Location = "https://" re.group.1 ".freetls.fastly.net/" regsub(req.url, "^[/\\\\]+", "");
    error 809 "Redirect to freetls";
  }
}
"""

_REMOTE_FRONTEND_FREETLS_ERROR_SNIPPET_NAME = "freetls_redirect_error"
_REMOTE_FRONTEND_FREETLS_ERROR_SNIPPET = """\
if (obj.status == 809) {
  if (req.method == "GET" || req.method == "HEAD") {
    set obj.status = 301;
    set obj.response = "Moved Permanently";
  } else {
    set obj.status = 308;
    set obj.response = "Permanent Redirect";
  }
  set obj.http.Location = req.http.X-Freetls-Location;
  unset req.http.X-Freetls-Location;
  synthetic {""};
  return(deliver);
}
"""

_REMOTE_FRONTEND_DELIVER_SNIPPET_NAME = "fla_remote_frontend_strip_headers"
_REMOTE_FRONTEND_DELIVER_SNIPPET = """\
unset resp.http.X-Service-Id;
unset resp.http.X-FOS-Bucket;
unset resp.http.X-FOS-Bucket-Name;
unset resp.http.X-Upstream-Host;
unset resp.http.X-Backend-Host;
unset resp.http.X-Edgecompute-Host;
unset resp.http.Server;
unset resp.http.X-Powered-By;
"""

_REMOTE_FRONTEND_FETCH_SNIPPET_NAME = "fla_remote_frontend_stream_and_compress"
_REMOTE_FRONTEND_FETCH_SNIPPET = """\
if (beresp.http.Content-Type ~ "^(?i)text/event-stream") {
  set beresp.do_stream = true;
  set beresp.gzip = false;
  set beresp.brotli = false;
} else if (beresp.status == 200 || beresp.status == 206) {
  if (
    !beresp.http.Content-Encoding &&
    req.url.ext !~ "(?i)^(parquet|gz|zst|br|bf|zip|wasm|woff2?|png|jpe?g|gif|webp|avif|ico|mp4|m4s|ts|cmfv)$" &&
    beresp.http.Content-Type ~ "^(?i)(text/(html|css|plain|javascript|xml|csv|tab-separated-values)|application/(json|javascript|x-javascript|xml)|image/svg\\+xml)(;|$)"
  ) {
    set beresp.gzip = true;
    if (beresp.http.Vary) {
      if (beresp.http.Vary !~ "(?i)\\bAccept-Encoding\\b") {
        set beresp.http.Vary = beresp.http.Vary ", Accept-Encoding";
      }
    } else {
      set beresp.http.Vary = "Accept-Encoding";
    }
  } else if (!beresp.do_esi && !beresp.gzip && !beresp.brotli) {
    set beresp.do_stream = true;
  }
}
"""


def probe_origin_tls(address: str, cert_host: str, *, port: int = 443, timeout: float = 5.0) -> tuple[bool, str]:
    """Whether ``address:port`` completes a TLS handshake with a certificate valid for ``cert_host``."""
    context = ssl.create_default_context()
    try:
        with socket.create_connection((address, port), timeout=timeout) as sock:
            with context.wrap_socket(sock, server_hostname=cert_host):
                return True, f"certificate verified for {cert_host} on port {port}"
    except (OSError, ssl.SSLError) as exc:
        return False, f"no verified TLS on {address}:{port} for {cert_host}: {exc}"


def deploy_remote_frontend(
    service_name: str,
    domain_name: str,
    origin_host: str,
    origin_port: int,
    use_ssl: bool,
    token: str,
    override_host: str | None = None,
) -> dict[str, Any]:
    """Deploy a remote frontend service to Fastly."""
    from backend.provision.opaque_names import (
        MAX_COLLISION_ATTEMPTS,
        fastly_service_domain_for_host,
        generate_opaque_cdn_prefix,
        is_domain_collision_error,
        public_host_for_domain,
    )

    cleaned_domain = (domain_name or "").strip()
    system_generated_domain = not cleaned_domain
    effective_domain = (
        f"{generate_opaque_cdn_prefix()}.global.ssl.fastly.net"
        if system_generated_domain
        else fastly_service_domain_for_host(cleaned_domain)
    )

    service_data = _fastly_api_request(
        "POST", "/service", token=token, json_data={"name": service_name, "type": "vcl"}, step="Create Service"
    )
    service_id = service_data.get("id")
    if not service_id:
        raise RuntimeError("Failed to retrieve service ID from response during Create Service")

    version_data = _fastly_api_request(
        "POST", f"/service/{service_id}/version", token=token, step="Verify Draft Version"
    )
    version = version_data.get("number")
    if version is None:
        raise RuntimeError("Failed to retrieve version number from response during Verify Draft Version")

    attempts = MAX_COLLISION_ATTEMPTS if system_generated_domain else 1
    for attempt in range(1, attempts + 1):
        try:
            _fastly_api_request(
                "POST",
                f"/service/{service_id}/version/{version}/domain",
                token=token,
                json_data={"name": effective_domain},
                step="Attach Domain",
            )
            break
        except RuntimeError as exc:
            if system_generated_domain and attempt < attempts and is_domain_collision_error(exc):
                effective_domain = f"{generate_opaque_cdn_prefix()}.global.ssl.fastly.net"
                continue
            raise

    backend_payload: dict[str, Any] = {
        "name": "gce_vm_origin",
        "address": origin_host,
        "port": origin_port,
        "use_ssl": use_ssl,
        "ssl_check_cert": True,
    }
    if override_host:
        backend_payload["override_host"] = override_host
    if use_ssl:
        sni_host = override_host or origin_host
        backend_payload["ssl_sni_hostname"] = sni_host
        backend_payload["ssl_cert_hostname"] = sni_host
    _fastly_api_request(
        "POST",
        f"/service/{service_id}/version/{version}/backend",
        token=token,
        json_data=backend_payload,
        step="Attach Backend Origin",
    )
    _fastly_api_request(
        "POST",
        f"/service/{service_id}/version/{version}/snippet",
        token=token,
        json_data={
            "name": _REMOTE_FRONTEND_DELIVER_SNIPPET_NAME,
            "type": "deliver",
            "dynamic": 0,
            "priority": 100,
            "content": _REMOTE_FRONTEND_DELIVER_SNIPPET,
        },
        step="Attach Security Snippet",
    )
    _fastly_api_request(
        "POST",
        f"/service/{service_id}/version/{version}/snippet",
        token=token,
        json_data={
            "name": _REMOTE_FRONTEND_FETCH_SNIPPET_NAME,
            "type": "fetch",
            "dynamic": 0,
            "priority": 100,
            "content": _REMOTE_FRONTEND_FETCH_SNIPPET,
        },
        step="Attach Performance Snippet",
    )
    _fastly_api_request(
        "POST",
        f"/service/{service_id}/version/{version}/snippet",
        token=token,
        json_data={
            "name": _REMOTE_FRONTEND_FREETLS_RECV_SNIPPET_NAME,
            "type": "recv",
            "dynamic": 0,
            "priority": 5,
            "content": _REMOTE_FRONTEND_FREETLS_RECV_SNIPPET,
        },
        step="Attach Freetls Redirect Recv Snippet",
    )
    _fastly_api_request(
        "POST",
        f"/service/{service_id}/version/{version}/snippet",
        token=token,
        json_data={
            "name": _REMOTE_FRONTEND_FREETLS_ERROR_SNIPPET_NAME,
            "type": "error",
            "dynamic": 0,
            "priority": 5,
            "content": _REMOTE_FRONTEND_FREETLS_ERROR_SNIPPET,
        },
        step="Attach Freetls Redirect Error Snippet",
    )
    _fastly_api_request(
        "PUT", f"/service/{service_id}/version/{version}/activate", token=token, step="Activate Version"
    )

    return {
        "service_id": service_id,
        "version": version,
        "domain_name": public_host_for_domain(effective_domain),
        "origin_host": origin_host,
    }


def delete_remote_frontend(remote_service_id: str, token: str) -> None:
    """Deactivate and delete the remote frontend service on Fastly."""
    delete_fastly_service(remote_service_id, token=token)
