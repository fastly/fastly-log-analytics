"""VCL log format generation, safety validation, falco linting, and Fastly token auth."""

from __future__ import annotations

import hashlib
import importlib
import json
import os
import re
import shutil
import subprocess
import tempfile
from collections.abc import Callable
from dataclasses import dataclass
from typing import Any

import structlog
from fastapi import HTTPException

from backend.core.catalog import (
    _NUMERIC_FIELD_MAX_LEN,
    FASTLY_LOG_LINE_DELIVER_MAX,
    LOG_FIELD_CATALOG,
    get_edge_capture_keys,
    get_edge_http_headers,
    get_variable_limit_defaults,
    iter_logged_catalog_entries,
    resolve_enabled_fields,
)
from backend.core.catalog import (
    check_vcl_quotes_and_parens as check_vcl_quotes_and_parens,
)
from backend.core.catalog import (
    validate_vcl_custom_condition as validate_vcl_custom_condition,
)
from backend.core.catalog import (
    validate_vcl_log_expression as validate_vcl_log_expression,
)
from backend.core.fastly.client import fastly

logger = structlog.get_logger(__name__)


def validate_pii_query_params(rules: object) -> dict[str, str]:
    if not isinstance(rules, dict):
        raise VclSafetyError("pii_query_params must be a dict")
    for name, action in rules.items():
        if not isinstance(name, str) or not re.fullmatch(r"[A-Za-z0-9_.-]+", name):
            raise VclSafetyError(f"Unsafe query param name in pii_query_params: {name!r}")
        if not isinstance(action, str) or action not in ("scrub", "hmac"):
            raise VclSafetyError("pii_query_params actions must be 'scrub' or 'hmac'")
    return dict(rules)


IPW_TIER1_VCL_CONDITION = (
    '(resp.status >= 400 || (req.http.X-SigSci-Tags && req.http.X-SigSci-Tags != "") || time.elapsed.msec >= 1000)'
)


def ipw_sample_prob_vcl(sample_rate: int) -> str:
    """Log expression recording 1.0 for Tier-1 captures and sample_rate/100 for Tier-2."""
    prob = f"{sample_rate / 100:.2f}"
    return (
        '"sample_prob":%{if(req.http.x-fla-sample-prob ~ "^(0\\\\.[0-9]+|1(\\\\.0+)?)$", '
        f'req.http.x-fla-sample-prob, if({IPW_TIER1_VCL_CONDITION}, "1.0", "{prob}")'
        ")}V"
    )


def generate_log_format(log_fields_config: dict) -> str:
    """Build a compact single-line JSON VCL log format string with aggregate-budget clamping (F013)."""
    pii_rules = validate_pii_query_params(log_fields_config.get("pii_query_params", {}))
    enabled = set(resolve_enabled_fields(log_fields_config))
    raw_sr = log_fields_config.get("sample_rate", 100)
    sample_rate = int(raw_sr) if raw_sr is not None else 100
    use_ipw = bool(log_fields_config.get("ipw_sampling")) and 1 <= sample_rate < 100
    if use_ipw:
        enabled.add("sample_prob")
    limits = log_fields_config.get("field_limits") or {}
    custom_fields = [cf for cf in log_fields_config.get("custom_fields", []) if cf.get("enabled", True)]

    variable_limits = get_variable_limit_defaults()
    edge_headers = get_edge_http_headers()
    capture_keys = get_edge_capture_keys()
    budget = FASTLY_LOG_LINE_DELIVER_MAX - (2 + len(enabled) * 5 + len(custom_fields) * 5)
    for field in LOG_FIELD_CATALOG:
        if field["id"] in enabled and field["id"] not in variable_limits:
            budget -= int(field.get("typical_bytes", 0) or 0)

    parts = []
    for field in iter_logged_catalog_entries():
        if field["id"] not in enabled:
            continue
        fid = field["id"]
        vcl = ipw_sample_prob_vcl(sample_rate) if fid == "sample_prob" and use_ipw else field["vcl"]
        if fid not in variable_limits:
            parts.append(vcl)
            continue
        lim = max(0, min(int(limits.get(fid, variable_limits[fid])), budget))
        # Presence of a wire key proves capture, even if its actual value was empty.
        if lim < 6:
            continue
        budget -= lim
        if fid == "url":
            url_expr = "req.url"

            if pii_rules:
                scrub_params = [p for p, a in pii_rules.items() if a == "scrub"]
                if scrub_params:
                    params_str = " + querystring.filtersep() + ".join(f'"{p}"' for p in scrub_params)
                    url_expr = f"querystring.filter({url_expr}, {params_str})"

                hmac_params = [p for p, a in pii_rules.items() if a == "hmac"]
                if hmac_params:
                    for p in hmac_params:
                        escaped_p = re.escape(p).replace("\\", "\\\\")
                        url_expr = f'regsuball({url_expr}, "({escaped_p}=)[^&]+", "\\1REDACTED")'

            vcl = vcl.replace("substr(req.url, 0, 2000)", f"substr({url_expr}, 0, {lim // 6})")
        elif fid in edge_headers:
            hdr = edge_headers[fid]
            cap_key = capture_keys.get(fid, fid)
            vcl = (
                f'"{fid}":"%{{json.escape(substr(if(req.http.x-fos-edge-data:{cap_key} != "",'
                f' req.http.x-fos-edge-data:{cap_key}, req.http.{hdr}), 0, {lim // 6}))}}V"'
            )
        else:
            vcl = vcl.replace(f", 0, {variable_limits[fid]})", f", 0, {lim // 6})")
        parts.append(vcl)

    sorted_cfs = sorted(custom_fields, key=lambda x: x["name"])
    custom_reqs: list[tuple[int, int, str]] = []
    for idx, cf in enumerate(sorted_cfs):
        name = cf["name"]
        value_type = cf.get("value_type", "string")
        raw_est = cf.get("bytes_estimate")
        estimate = int(raw_est) if raw_est not in (None, "") else 0
        default_limit = min(max(estimate * 4, 40), 2000) if estimate else 2000
        req_limit = int(cf.get("byte_limit") or limits.get(name) or default_limit)
        if value_type in ("numeric", "boolean"):
            req_limit = min(req_limit, _NUMERIC_FIELD_MAX_LEN)
        custom_reqs.append((idx, req_limit, name))

    allocated_limits: dict[int, int] = {}
    for idx, req_limit, _ in sorted(custom_reqs, key=lambda item: (item[1], item[2], item[0])):
        cf_limit = max(0, min(req_limit, budget))
        budget -= cf_limit
        allocated_limits[idx] = cf_limit

    for idx, cf in enumerate(sorted_cfs):
        name = cf["name"]
        stage = cf.get("collection_stage", "edge")
        value_type = cf.get("value_type", "string")
        cf_limit = allocated_limits[idx]
        if cf_limit < (1 if value_type in ("numeric", "boolean") else 6):
            continue

        expr = f"req.http.x-fos-origin-data:{name}" if stage == "origin" else f"req.http.x-fos-edge-data:{name}"
        if stage == "deliver":
            expr = cf.get("vcl_log_expression") or expr
        if value_type in ("numeric", "boolean"):
            guard = ""
            if stage == "deliver":
                guard = "fastly.ff.visits_this_service == 0 && "
                expr = f'substr("" + {expr}, 0)'
            if value_type == "boolean":
                vcl_macro = (
                    f'if({guard}{expr} ~ "(?i)^(1|true)$", "1", if({guard}{expr} ~ "(?i)^(0|false)$", "0", "null"))'
                )
            else:
                # Keep zero fractions outside the capture so JSON never rounds a BIGINT through a float.
                integral = (cf.get("sql_type") or cf.get("duckdb_type")) in ("INTEGER", "BIGINT")
                if integral and cf_limit == _NUMERIC_FIELD_MAX_LEN:
                    pattern = r"^(-?(0|[1-9][0-9]\{0,18\}))([.]0+)?$"
                    vcl_macro = f'if({guard}{expr} ~ "{pattern}", re.group.1, "null")'
                else:
                    pattern = "^(-?(0|[1-9][0-9]*))([.]0+)?$" if integral else "^(-?(0|[1-9][0-9]*)([.][0-9]+)?)$"
                    vcl_macro = (
                        f'if({guard}{expr} ~ "{pattern}" && std.strlen(re.group.1) <= {cf_limit}, re.group.1, "null")'
                    )
            parts.append(f'"{name}":%{{{vcl_macro}}}V')
        elif stage == "deliver":
            vcl_macro = f'json.escape(if(fastly.ff.visits_this_service == 0, substr({expr}, 0, {cf_limit // 6}), ""))'
            parts.append(f'"{name}":"%{{{vcl_macro}}}V"')
        else:
            parts.append(f'"{name}":"%{{json.escape(substr({expr}, 0, {cf_limit // 6}))}}V"')

    return re.sub(r"\s+", " ", "{" + ",".join(parts) + "}").strip()


def format_hash(log_fields_config: dict) -> str:
    """Return a SHA256 fingerprint of the generated log format for drift detection."""
    return "sha256:" + hashlib.sha256(generate_log_format(log_fields_config).encode()).hexdigest()


class VclSafetyError(ValueError):
    """Raised when a value can't be safely embedded in generated VCL.

    Subclasses :class:`ValueError` so existing ``except ValueError``
    handlers at legacy call sites keep catching it.
    """


_FORBIDDEN_STRICT = re.compile(r'["\\\x00-\x1f\x7f-\x9f\u2028\u2029]')
_FORBIDDEN_ALLOW_BACKSLASH = re.compile(r'["\x00-\x1f\x7f-\x9f\u2028\u2029]')
_FORBIDDEN_QUOTED_SEQ = re.compile(r"\$\{|%\{|%00|%u0000|%u\{0+\}", re.IGNORECASE)


def validate_quoted_literal(value: str, *, allow_backslash: bool = False, field: str = "value") -> str:
    """Validate a value destined for a VCL double-quoted string literal."""
    if not isinstance(value, str):
        raise VclSafetyError(f"{field} must be a string, got {type(value).__name__}")
    pattern = _FORBIDDEN_ALLOW_BACKSLASH if allow_backslash else _FORBIDDEN_STRICT
    m = pattern.search(value)
    if m is not None:
        raise VclSafetyError(
            f"{field} contains a character unsafe to embed in a VCL string literal at offset "
            f"{m.start()} ({value[m.start()]!r}); refusing to generate VCL "
            "(values are validated upstream + Fastly /validate-gated, so this "
            "indicates a caller that bypassed those checks)."
        )
    seq_m = _FORBIDDEN_QUOTED_SEQ.search(value)
    if seq_m is not None:
        raise VclSafetyError(
            f"{field} contains a sequence unsafe to embed in a VCL/Terraform string literal at offset "
            f"{seq_m.start()} ({seq_m.group(0)!r}); refusing to generate VCL."
        )
    return value


def validate_log_format_macro(macro: str) -> str:
    """Validate the inline-VCL payload of a Fastly ``%{...}V`` log macro."""
    if ";" in macro or "/*" in macro or "//" in macro or re.search(r"(?<!\\)[{}]", macro):
        raise VclSafetyError("VCL macro contains invalid characters (;, /*, //, unescaped {, unescaped })")
    return macro


@dataclass
class LintResult:
    """Outcome of running falco on a VCL document."""

    ok: bool
    errors: list[str]
    warnings: list[str]
    skipped: bool = False
    skipped_reason: str = ""


def _parse_falco_output(returncode: int, out: str, err: str) -> tuple[list[str], list[str], int | None]:
    out = out.strip()
    err = err.strip()
    combined = "\n".join(filter(None, [out, err]))

    errors: list[str] = []
    warnings: list[str] = []

    summary_re = re.compile(r"(\d+)\s+errors?\s*,\s*(\d+)\s+warnings?")
    summary_match = None
    for line in combined.splitlines():
        if "errors" in line and "warnings" in line and summary_re.search(line):
            summary_match = summary_re.search(line)
            continue
        stripped = line.strip()
        if not stripped:
            continue
        if "[ERROR]" in stripped or "🔥 [ERROR]" in stripped:
            errors.append(stripped)
        elif "[WARNING]" in stripped or "❗ [WARNING]" in stripped:
            warnings.append(stripped)
        elif "[INFO]" in stripped or "🔈 [INFO]" in stripped:
            warnings.append(stripped)

    summary_errors = int(summary_match.group(1)) if summary_match else None
    return errors, warnings, summary_errors


def lint_document(
    vcl_text: str,
    *,
    falco_bin: str | None = None,
    snippet_name: str = "vcl_document",
    timeout: int = 10,
    verbose: bool = True,
) -> LintResult:
    """Run ``falco lint`` over a COMPLETE VCL document."""
    if falco_bin is None:
        falco_bin = shutil.which("falco")
    if falco_bin is None:
        logger.warning(
            "[vcl_safety] falco binary not on PATH; static analysis skipped for %s "
            "(production should install falco via the backend Dockerfile)",
            snippet_name,
        )
        return LintResult(ok=True, errors=[], warnings=[], skipped=True, skipped_reason="falco binary not found")

    try:
        returncode, out, err = _run_falco_lint(falco_bin, vcl_text, timeout=timeout, verbose=verbose)
    except subprocess.TimeoutExpired:
        return LintResult(
            ok=False,
            errors=[f"falco lint timed out after {timeout}s for {snippet_name!r}"],
            warnings=[],
        )

    errors, warnings, summary_errors = _parse_falco_output(returncode, out, err)
    ok = summary_errors == 0 if summary_errors is not None else (returncode == 0 and not errors)

    if summary_errors and summary_errors > 0 and not errors:
        errors.append(
            f"falco reported {summary_errors} error(s) but no parseable diagnostics; stdout={out.strip()[:200]!r}"
        )

    return LintResult(ok=ok, errors=errors, warnings=warnings)


def _run_falco_lint(
    falco_bin: str,
    vcl_text: str,
    *,
    timeout: int,
    verbose: bool,
    redact_path_to: str | None = None,
) -> tuple[int, str, str]:
    argv = [falco_bin]
    if verbose:
        argv.append("-v")
    argv.extend(["lint", ""])

    with tempfile.NamedTemporaryFile(mode="w", suffix=".vcl", delete=False, encoding="utf-8") as tmp:
        tmp.write(vcl_text)
        tmp_path = tmp.name

    try:
        argv[-1] = tmp_path
        res = subprocess.run(argv, capture_output=True, text=True, timeout=timeout, check=False)
        stdout = res.stdout or ""
        stderr = res.stderr or ""
        if redact_path_to is not None:
            stdout = stdout.replace(tmp_path, redact_path_to)
            stderr = stderr.replace(tmp_path, redact_path_to)
        return res.returncode, stdout, stderr
    finally:
        try:
            os.remove(tmp_path)
        except OSError:
            pass


def log_format_to_vcl_log(raw: str) -> str:
    """Convert a Fastly log format template string to a VCL log concatenation."""
    parts = re.split(r"%\{(.*?)\}V", raw, flags=re.DOTALL)
    vcl_parts = []
    for i, part in enumerate(parts):
        if i % 2 == 0:
            part = part.replace("\\{", "{").replace("\\}", "}")
            if part:
                if '"}' in part:
                    part = part.replace('"}', '"} + {"}')
                vcl_parts.append(f'{{"{part}"}}')
        else:
            validate_log_format_macro(part)
            var = part.replace("\\{", "{").replace("\\}", "}").strip().replace('\\"', '"')
            vcl_parts.append(var)

    return " + ".join(vcl_parts)


def lint_log_format(format_str: str, snippets: dict[str, str] | None = None) -> tuple[bool, str]:
    """Validate a log format string for JSON structure and VCL syntax."""
    if not format_str or not format_str.strip():
        return False, "Format is empty"

    if "\n" in format_str or "\r" in format_str:
        return False, "Format contains newlines. It must be a single-line string."

    unescaped_str = format_str.replace("\\{", "{").replace("\\}", "}")

    test_str = re.sub(r'"%\{.*?\}V"', '"vcl_macro"', unescaped_str)
    test_str = re.sub(r'"%\{.*?\}t"', '"time_macro"', test_str)
    test_str = re.sub(r"%\{.*?\}V", '"vcl_macro"', test_str)
    test_str = re.sub(r"%\{.*?\}t", '"time_macro"', test_str)

    try:
        data = json.loads(test_str)
        if not isinstance(data, dict):
            return False, "Format must be a JSON object"
        if "timestamp" not in data:
            return False, "Missing required field: 'timestamp'"
    except json.JSONDecodeError as e:
        return False, f"Invalid JSON structure: {str(e)}"

    falco_bin = shutil.which("falco")
    if not falco_bin:
        return True, "Valid JSON (falco linter not found in PATH for VCL validation)"

    try:
        log_body = log_format_to_vcl_log(format_str)
    except ValueError as e:
        return False, f"VCL Error: {str(e)}"

    snip = snippets or {}

    vcl_src = (
        f"sub vcl_recv    {{\n  #FASTLY recv\n{snip.get('recv_reset', '')}\n{snip.get('recv', '')}\n}}\n"
        f"sub vcl_hash    {{\n  #FASTLY hash\n{snip.get('hash', '')}\n}}\n"
        f"sub vcl_hit     {{\n  #FASTLY hit\n{snip.get('hit', '')}\n}}\n"
        f"sub vcl_miss    {{\n  #FASTLY miss\n{snip.get('miss', '')}\n}}\n"
        f"sub vcl_pass    {{\n  #FASTLY pass\n{snip.get('pass', '')}\n}}\n"
        f"sub vcl_fetch   {{\n  #FASTLY fetch\n{snip.get('fetch', '')}\n}}\n"
        f"sub vcl_error   {{\n  #FASTLY error\n{snip.get('error', '')}\n}}\n"
        f"sub vcl_deliver {{\n  #FASTLY deliver\n{snip.get('deliver', '')}\n}}\n"
        f"sub vcl_log     {{\n  #FASTLY log\n{snip.get('log', '')}\n  log {log_body};\n}}\n"
    )

    try:
        returncode, stdout, stderr = _run_falco_lint(
            falco_bin, vcl_src, timeout=15, verbose=False, redact_path_to="vcl-config"
        )
    except subprocess.TimeoutExpired:
        return True, "Valid JSON (falco validation timed out)"
    except Exception as e:
        return True, f"Valid JSON (VCL validation skipped: {str(e)})"

    if returncode != 0:
        msg = (stdout or "") + "\n" + (stderr or "")
        errors = []
        for raw_line in msg.split("\n"):
            line = raw_line.strip()
            if not line or line.startswith("#"):
                continue
            if "[ERROR]" in line or "ERROR:" in line or "💥" in line:
                errors.append(line)

        if errors:
            return False, "VCL Error: " + errors[0]

        return False, "VCL Error: falco rejected the VCL (exit status nonzero)"

    return True, "Valid VCL configuration"


MAX_REGEX_BYTES = 2048


class RegexValidationError(ValueError):
    """Raised when an operator-supplied URL exclusion regex fails policy."""

    def __init__(self, reason: str, message: str) -> None:
        super().__init__(message)
        self.reason = reason
        self.message = message


def validate_url_exclusion_regex(value: str) -> str:
    """Cheap input policing on a user-typed regex before VCL interpolation."""
    if not isinstance(value, str):
        raise RegexValidationError("type", f"regex must be a string, got {type(value).__name__}")
    for ch in value:
        cp = ord(ch)
        if ch in ("\n", "\r", "\u2028", "\u2029") or cp < 32 or 0x7F <= cp <= 0x9F:
            raise RegexValidationError(
                "disallowed_char",
                f"regex contains disallowed character (codepoint U+{cp:04X}): "
                "double-quotes and control characters are not permitted because they "
                "would break the surrounding VCL string literal",
            )
    cleaned = value.strip()
    if not cleaned:
        return ""
    if len(cleaned.encode("utf-8")) > MAX_REGEX_BYTES:
        raise RegexValidationError(
            "too_long",
            f"regex exceeds {MAX_REGEX_BYTES}-byte limit (got {len(cleaned.encode('utf-8'))})",
        )
    try:
        validate_quoted_literal(cleaned, allow_backslash=True, field="regex")
    except VclSafetyError as exc:
        m = _FORBIDDEN_ALLOW_BACKSLASH.search(cleaned)
        if m is not None:
            ch = m.group(0)
            raise RegexValidationError(
                "disallowed_char",
                f"regex contains disallowed character (codepoint U+{ord(ch):04X}): "
                "double-quotes and control characters are not permitted because they "
                "would break the surrounding VCL string literal",
            ) from exc
        raise RegexValidationError(
            "disallowed_char",
            f"regex contains disallowed VCL/template sequence: {exc}",
        ) from exc
    try:
        parsed_regex = re.compile(cleaned)
    except re.error as exc:
        raise RegexValidationError(
            "invalid_regex", f"regex failed to compile: {exc.msg} at position {exc.pos}"
        ) from exc
    _reject_redos_pattern(parsed_regex.pattern)
    return cleaned


def _char_spec_for_category(cat: Any, sre_const: Any) -> frozenset[int] | None:
    if cat == sre_const.CATEGORY_DIGIT:
        return frozenset(range(ord("0"), ord("9") + 1))
    if cat == sre_const.CATEGORY_WORD:
        return frozenset(
            {ord("_"), *range(ord("0"), ord("9") + 1), *range(ord("A"), ord("Z") + 1), *range(ord("a"), ord("z") + 1)}
        )
    if cat == sre_const.CATEGORY_SPACE:
        return frozenset({9, 10, 11, 12, 13, 32})
    return None


def _can_match_empty(nodes: Any, sre_const: Any) -> bool:
    for op, av in nodes:
        if op in (sre_const.AT, sre_const.ASSERT, sre_const.ASSERT_NOT):
            continue
        if op in (sre_const.MAX_REPEAT, sre_const.MIN_REPEAT, sre_const.POSSESSIVE_REPEAT):
            min_c, _max_c, sub = av
            if min_c == 0 or _can_match_empty(sub, sre_const):
                continue
            return False
        if op == sre_const.SUBPATTERN:
            if _can_match_empty(av[-1], sre_const):
                continue
            return False
        if op == sre_const.ATOMIC_GROUP:
            if _can_match_empty(av, sre_const):
                continue
            return False
        if op == sre_const.BRANCH:
            if any(_can_match_empty(b, sre_const) for b in av[1]):
                continue
            return False
        if op == sre_const.GROUPREF_EXISTS:
            yes_sub = av[1]
            no_sub = av[2]
            if _can_match_empty(yes_sub, sre_const) or (no_sub is not None and _can_match_empty(no_sub, sre_const)):
                continue
            return False
        return False
    return True


def _atom_first_chars(op: Any, av: Any, sre_const: Any) -> tuple[frozenset[int] | None, bool]:
    """Return ``(first_char_ordinals_or_None_for_any, is_zero_width_or_nullable)``."""
    if op in (sre_const.AT, sre_const.ASSERT, sre_const.ASSERT_NOT):
        return frozenset(), True
    if op == sre_const.LITERAL:
        return frozenset({av}), False
    if op in (sre_const.ANY, sre_const.NOT_LITERAL, sre_const.GROUPREF):
        return None, False
    if op == sre_const.CATEGORY:
        return _char_spec_for_category(av, sre_const), False
    if op == sre_const.IN:
        chars: set[int] = set()
        for item_op, item_av in av:
            if item_op == sre_const.NEGATE:
                return None, False
            if item_op == sre_const.LITERAL:
                chars.add(item_av)
            elif item_op == sre_const.RANGE:
                lo, hi = item_av
                if hi - lo > 256:
                    return None, False
                chars.update(range(lo, hi + 1))
            elif item_op == sre_const.CATEGORY:
                cat_chars = _char_spec_for_category(item_av, sre_const)
                if cat_chars is None:
                    return None, False
                chars.update(cat_chars)
            else:
                return None, False
        return frozenset(chars), False
    if op in (sre_const.MAX_REPEAT, sre_const.MIN_REPEAT, sre_const.POSSESSIVE_REPEAT):
        min_c, _max_c, sub = av
        sub_chars, sub_nullable = _first_chars_of_seq(sub, sre_const)
        return sub_chars, (min_c == 0 or sub_nullable)
    if op == sre_const.SUBPATTERN:
        return _first_chars_of_seq(av[-1], sre_const)
    if op == sre_const.ATOMIC_GROUP:
        return _first_chars_of_seq(av, sre_const)
    if op == sre_const.BRANCH:
        union_chars: set[int] = set()
        nullable = False
        is_any = False
        for branch in av[1]:
            b_chars, b_null = _first_chars_of_seq(branch, sre_const)
            nullable = nullable or b_null
            if b_chars is None:
                is_any = True
            else:
                union_chars.update(b_chars)
        return (None if is_any else frozenset(union_chars)), nullable
    if op == sre_const.GROUPREF_EXISTS:
        yes_chars, yes_null = _first_chars_of_seq(av[1], sre_const)
        if av[2] is None:
            return yes_chars, True
        no_chars, no_null = _first_chars_of_seq(av[2], sre_const)
        if yes_chars is None or no_chars is None:
            return None, (yes_null or no_null)
        return (yes_chars | no_chars), (yes_null or no_null)
    return None, False


def _first_chars_of_seq(nodes: Any, sre_const: Any) -> tuple[frozenset[int] | None, bool]:
    chars: set[int] = set()
    is_any = False
    for op, av in nodes:
        node_chars, node_nullable = _atom_first_chars(op, av, sre_const)
        if node_chars is None:
            is_any = True
        else:
            chars.update(node_chars)
        if not node_nullable:
            return (None if is_any else frozenset(chars)), False
    return (None if is_any else frozenset(chars)), True


def _branches_share_first_char(branches: Any, sre_const: Any) -> bool:
    seen_any = False
    seen_chars: set[int] = set()
    for branch in branches:
        b_chars, _ = _first_chars_of_seq(branch, sre_const)
        if b_chars is None:
            if seen_any or seen_chars:
                return True
            seen_any = True
        else:
            if seen_any or (seen_chars & b_chars):
                return True
            seen_chars.update(b_chars)
    return False


def _chars_overlap(a: frozenset[int] | None, b: frozenset[int] | None) -> bool:
    if a is None or b is None:
        return True
    return bool(a & b)


def _has_nested_or_ambiguous_repetition(nodes: Any, in_repeat: bool = False) -> bool:
    sre_const: Any = importlib.import_module("re._constants")

    node_list = list(nodes)
    chained_overlapping_unbounded = 0
    repeat_ops = (sre_const.MAX_REPEAT, sre_const.MIN_REPEAT, sre_const.POSSESSIVE_REPEAT)
    for idx, (op, av) in enumerate(node_list):
        if op in repeat_ops:
            min_c, max_c, sub = av
            is_unbounded = max_c is sre_const.MAXREPEAT
            repeats_multiple = is_unbounded or (isinstance(max_c, int) and max_c > 1)
            if in_repeat and (repeats_multiple or min_c == 0 or _can_match_empty(sub, sre_const)):
                return True
            if is_unbounded and idx + 1 < len(node_list):
                repeat_chars, _ = _first_chars_of_seq(sub, sre_const)
                tail_chars, _ = _first_chars_of_seq(node_list[idx + 1 :], sre_const)
                if tail_chars != frozenset() and _chars_overlap(repeat_chars, tail_chars):
                    chained_overlapping_unbounded += 1
                    if chained_overlapping_unbounded >= 3:
                        return True
            if _has_nested_or_ambiguous_repetition(sub, in_repeat=in_repeat or repeats_multiple):
                return True
        elif op == sre_const.SUBPATTERN:
            if _has_nested_or_ambiguous_repetition(av[-1], in_repeat=in_repeat):
                return True
        elif op == sre_const.ATOMIC_GROUP:
            if _has_nested_or_ambiguous_repetition(av, in_repeat=in_repeat):
                return True
        elif op in (sre_const.ASSERT, sre_const.ASSERT_NOT):
            if _has_nested_or_ambiguous_repetition(av[1], in_repeat=in_repeat):
                return True
        elif op == sre_const.GROUPREF_EXISTS:
            if _has_nested_or_ambiguous_repetition(av[1], in_repeat=in_repeat):
                return True
            if av[2] is not None and _has_nested_or_ambiguous_repetition(av[2], in_repeat=in_repeat):
                return True
        elif op == sre_const.GROUPREF:
            if in_repeat:
                return True
        elif op == sre_const.BRANCH:
            branches = av[1]
            if in_repeat:
                if any(_can_match_empty(b, sre_const) for b in branches):
                    return True
                if _branches_share_first_char(branches, sre_const):
                    return True
            if any(_has_nested_or_ambiguous_repetition(b, in_repeat=in_repeat) for b in branches):
                return True
    return False


def _strip_group_prefix(inner: str) -> str:
    if not inner.startswith("?"):
        return inner
    if inner.startswith(("?<=", "?<!")):
        return inner[3:]
    if inner.startswith(("?:", "?=", "?!", "?>")):
        return inner[2:]
    if inner.startswith("?P<"):
        end = inner.find(">")
        return inner[end + 1 :] if end != -1 else inner
    return inner


def _has_quantifier_multiple(pattern: str, idx: int) -> bool:
    if idx >= len(pattern):
        return False
    ch = pattern[idx]
    if ch in ("*", "+"):
        return True
    if ch == "{":
        close = pattern.find("}", idx + 1)
        if close != -1:
            body = pattern[idx + 1 : close]
            if "," in body:
                hi = body.split(",", 1)[1].strip()
                return hi == "" or (hi.isdigit() and int(hi) > 1)
            if body.strip().isdigit():
                return int(body.strip()) > 1
    return False


def _has_unfolded_overlapping_group_branches(pattern: str, sre_const: Any, sre_parse: Any) -> bool:
    stack: list[list[int]] = []
    i = 0
    in_char_class = False
    while i < len(pattern):
        ch = pattern[i]
        if ch == "\\":
            i += 2
            continue
        if in_char_class:
            if ch == "]":
                in_char_class = False
            i += 1
            continue
        if ch == "[":
            in_char_class = True
            i += 1
            if i < len(pattern) and pattern[i] == "^":
                i += 1
            if i < len(pattern) and pattern[i] == "]":
                i += 1
            continue
        if ch == "(":
            stack.append([i + 1])
        elif ch == "|" and stack:
            stack[-1].append(i)
        elif ch == ")" and stack:
            splits = stack.pop()
            start = splits[0]
            if len(splits) > 1 and _has_quantifier_multiple(pattern, i + 1):
                raw_inner = pattern[start:i]
                stripped = _strip_group_prefix(raw_inner)
                shift = len(raw_inner) - len(stripped)
                first_start = start + shift
                if first_start <= splits[1]:
                    cut_points = [first_start, *splits[1:], i]
                    raw_branches = [
                        pattern[cut_points[k] + (1 if k > 0 else 0) : cut_points[k + 1]]
                        for k in range(len(cut_points) - 1)
                    ]
                    try:
                        parsed_branches = [sre_parse.parse(b) for b in raw_branches]
                    except re.error:
                        parsed_branches = []
                    if parsed_branches and (
                        any(_can_match_empty(b, sre_const) for b in parsed_branches)
                        or _branches_share_first_char(parsed_branches, sre_const)
                    ):
                        return True
        i += 1
    return False


def _reject_redos_pattern(pattern: str) -> None:
    sre_const: Any = importlib.import_module("re._constants")
    sre_parse: Any = importlib.import_module("re._parser")

    try:
        parsed = sre_parse.parse(pattern)
    except re.error as exc:
        raise RegexValidationError("invalid_regex", f"regex failed to parse: {exc.msg} at position {exc.pos}") from exc
    if _has_nested_or_ambiguous_repetition(parsed) or _has_unfolded_overlapping_group_branches(
        pattern, sre_const, sre_parse
    ):
        raise RegexValidationError(
            "redos",
            "regex contains nested repetition quantifiers that risk catastrophic backtracking",
        )


def _falco_binary() -> str | None:
    return shutil.which("falco")


def lint_vcl(
    snippet: str,
    *,
    snippet_name: str = "scoring_snippet",
    wrap_subroutine: str | None = "vcl_recv",
) -> LintResult:
    """Run ``falco lint`` over a VCL snippet body."""
    falco_bin = _falco_binary()
    if falco_bin is None:
        logger.warning(
            "[vcl_validator] falco binary not on PATH; static analysis skipped for %s "
            "(production should install falco via the backend Dockerfile)",
            snippet_name,
        )
        return LintResult(ok=True, errors=[], warnings=[], skipped=True, skipped_reason="falco binary not found")

    if wrap_subroutine:
        stage = wrap_subroutine.removeprefix("vcl_") if wrap_subroutine.startswith("vcl_") else wrap_subroutine
        full_vcl = (
            "backend F_origin_0 {\n"
            '  .host = "example.com";\n'
            '  .port = "80";\n'
            "}\n"
            "backend F_session_scorer {\n"
            '  .host = "scorer.edgecompute.app";\n'
            '  .port = "443";\n'
            "}\n\n"
            f"sub {wrap_subroutine} {{\n"
            f"  #FASTLY {stage}\n"
            "  declare local var.fastly_req_do_shield BOOL;\n"
            f"{snippet}\n"
            '  if (req.http.X-Lint-Sentinel == "lint-only-never-fires") {\n'
            "    set req.backend = F_origin_0;\n"
            "    set req.backend = F_session_scorer;\n"
            "    set var.fastly_req_do_shield = false;\n"
            "  }\n"
            "}\n"
        )
    else:
        full_vcl = snippet

    return lint_document(full_vcl, falco_bin=falco_bin, snippet_name=snippet_name, timeout=10, verbose=True)


def validate_recv_exclusion_regex_with_lint(
    user_regex: str,
    *,
    build_full_snippet: Callable[[str], str],
    require_falco: bool = True,
) -> tuple[str, LintResult]:
    """One-call validation: input policy → assemble snippet → falco lint."""
    cleaned = validate_url_exclusion_regex(user_regex)
    full_snippet = build_full_snippet(cleaned)
    lint = lint_vcl(full_snippet, snippet_name="scoring_recv")
    if lint.skipped and require_falco:
        raise RegexValidationError(
            "falco_unavailable",
            f"VCL static-analysis tool unavailable: {lint.skipped_reason}. Refusing to ship unchecked VCL.",
        )
    if not lint.ok:
        joined = "\n".join(lint.errors[:5])
        raise RegexValidationError("vcl_lint", f"falco lint failed:\n{joined}")
    return cleaned, lint


_DESTRUCTIVE_SCOPE = "global"


def _parse_scopes(raw: Any) -> list[str]:
    if raw is None:
        return []
    if isinstance(raw, list):
        return [str(s).strip() for s in raw if s]
    if isinstance(raw, str):
        return [s for s in raw.split() if s]
    return []


def _auth_err(code: str, msg: str) -> HTTPException:
    return HTTPException(status_code=401, detail={"error": code, "message": msg})


def validate_destructive_token(token: str, *, service_id: str) -> dict[str, Any]:
    """Validate that ``token`` is allowed to perform destructive ops on ``service_id``."""
    token = (token or "").strip()
    if not token:
        raise _auth_err(
            "token_required",
            "A Fastly API token with the 'global' scope is required for destructive operations. Server-stored credentials are not accepted here.",
        )

    try:
        token_data = fastly("GET", "/tokens/self", token=token)
    except Exception as e:
        logger.warning("[fastly-auth] /tokens/self call failed: %s", e)
        raise _auth_err("token_validation_failed", "Could not validate token with Fastly.")

    if not isinstance(token_data, dict):
        logger.warning("[fastly-auth] /tokens/self returned non-dict: %r", type(token_data))
        raise _auth_err("token_validation_failed", "Unexpected token response shape.")

    scopes = _parse_scopes(token_data.get("scope"))
    if _DESTRUCTIVE_SCOPE not in scopes:
        logger.warning(
            "[fastly-auth] token (id=%s, user=%s) missing 'global' scope; got=%r",
            token_data.get("id"),
            token_data.get("user_id") or "(automation)",
            scopes,
        )
        raise _auth_err(
            "insufficient_scope",
            "Token does not have the 'global' scope required for destructive operations. Use a Fastly token with full 'global' permissions, not 'global:read', 'purge_select', or 'purge_all'.",
        )

    bound_services = token_data.get("services")
    if isinstance(bound_services, list) and bound_services and service_id not in bound_services:
        logger.warning(
            "[fastly-auth] token (id=%s) bound to %d services but not target service_id=%s",
            token_data.get("id"),
            len(bound_services),
            service_id,
        )
        raise _auth_err(
            "service_not_authorized",
            "Token is bound to a service list that does not include the target service. Use a token with global access or with this service in its allow-list.",
        )

    token_customer = (token_data.get("customer_id") or "").strip()
    try:
        service_data = fastly("GET", f"/service/{service_id}", token=token)
    except Exception as e:
        logger.warning("[fastly-auth] /service/%s call failed during tenant verification: %s", service_id, e)
        raise _auth_err("tenant_verification_failed", "Could not verify token tenant against target service.")

    service_customer = (service_data.get("customer_id") or "").strip() if isinstance(service_data, dict) else ""
    if not token_customer or not service_customer or token_customer != service_customer:
        logger.warning(
            "[fastly-auth] tenant mismatch: token customer=%r vs service customer=%r (token id=%s, service=%s)",
            token_customer or "(missing)",
            service_customer or "(missing)",
            token_data.get("id"),
            service_id,
        )
        raise _auth_err(
            "tenant_mismatch",
            "The supplied token is not authorized for the target service's tenant. Use a token issued under the same Fastly account that owns this service.",
        )

    logger.info(
        "[fastly-auth] destructive op authorized: token id=%s user=%s service=%s",
        token_data.get("id"),
        token_data.get("user_id") or "(automation)",
        service_id,
    )
    return token_data


def generate_traceparent_vcl() -> dict[str, str]:
    """Generate W3C traceparent logic for High-Scale."""
    return {
        "recv": """  # W3C traceparent
  if (req.http.traceparent !~ "^00-[0-9a-f]{32}-[0-9a-f]{16}-[0-9a-f]{2}$" || req.http.traceparent ~ "^00-0{32}-" || req.http.traceparent ~ "-0{16}-") {
    set req.http.traceparent = "00-" + randomstr(32, "0123456789abcdef") + "-" + randomstr(16, "0123456789abcdef") + "-01";
  }""",
        "miss": """  # Propagate W3C traceparent\n  set bereq.http.traceparent = req.http.traceparent;""",
        "pass": """  # Propagate W3C traceparent\n  set bereq.http.traceparent = req.http.traceparent;""",
    }
