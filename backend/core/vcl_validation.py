"""Validators for custom-field VCL log expressions and boolean conditions."""

from __future__ import annotations

import re

_VCL_CONTROL_CHAR_RE = re.compile(r"[\x00-\x09\x0b\x0c\x0e-\x1f\x7f\x85\u2028\u2029]")
_VCL_RTIME_BOUNDARY = r"(?<=\dms)|(?<=\d\.ms)|(?<=\d[smhdwy])|(?<=\d\.[smhdwy])"
_VCL_FN_BOUNDARY = rf"(?:(?<![a-zA-Z0-9_.])(?<![a-zA-Z0-9_]-)|{_VCL_RTIME_BOUNDARY})"
_VCL_ID_BOUNDARY = rf"(?:(?<![a-zA-Z0-9_])|{_VCL_RTIME_BOUNDARY})"
_VCL_TABLE_LOOKUP_RE = re.compile(
    rf"{_VCL_FN_BOUNDARY}(table\s*\.\s*(?:lookup\w*|contains))\b",
    re.IGNORECASE,
)
_VCL_FORBIDDEN_HEADER_COOKIE_FN_RE = re.compile(
    rf"{_VCL_FN_BOUNDARY}"
    r"(header\s*\.\s*(?:filter_except|filter|get|set|unset)"
    r"|setcookie\s*\.\s*[a-zA-Z_]\w*)\b",
    re.IGNORECASE,
)
_FORBIDDEN_VCL_IDENTIFIERS_RE = re.compile(
    r"("
    rf"{_VCL_ID_BOUNDARY}(?:fos_credentials|session_scoring_secrets|cdn_auth|auth_fail_rc|auth_fail_pb"
    r"|fla_fos_credentials|fla_fos_buckets|fla_front_auth|fastly-key|authorization)\b"
    r"|x-edge-scorer-auth"
    r"|x-fastly-key"
    r"|x-fla-(?!sample-prob(?![\w-])|log:(?:wr|wm|rt)(?![\w-]))"
    r"|(?:req|bereq|resp|beresp|obj)\.http\.(?:cookie|set-cookie)(?=\b|:)"
    r")",
    re.IGNORECASE,
)
_FORBIDDEN_VCL_CONDITION_IDENTIFIERS_RE = re.compile(
    r"("
    rf"{_VCL_ID_BOUNDARY}(?:fos_credentials|session_scoring_secrets|cdn_auth|auth_fail_rc|auth_fail_pb"
    r"|fla_fos_credentials|fla_fos_buckets|fla_front_auth|fastly-key|authorization)\b"
    r"|x-edge-scorer-auth"
    r"|x-fastly-key"
    r"|x-fla-(?!sample-prob(?![\w-]))"
    r"|(?:req|bereq|resp|beresp|obj)\.http\.cookie(?=\b|:)"
    r"|(?:resp|beresp|obj)\.http\.set-cookie(?=\b|:)"
    r")",
    re.IGNORECASE,
)
_VCL_HEX_DIGITS = frozenset("0123456789abcdefABCDEF")

_VCL_PCT_ESCAPE_ERR = "must not contain percent-encoded hex escapes in VCL string literals"
_VCL_BS_QUOTE_ERR = 'Backslash-escaped quotes (\\") are not permitted inside VCL string literals'
_VCL_DEFERRED_QUOTE_ERRS = (_VCL_PCT_ESCAPE_ERR, _VCL_BS_QUOTE_ERR)


def check_vcl_quotes_and_parens(expr: str) -> str | None:
    """Verify balanced Fastly VCL double quotes, balanced parens outside quotes, and no bare backslashes."""
    in_quotes = False
    prev_backslash_in_quotes = False
    has_pct_escape = False
    has_backslash_quote = False
    paren_depth = 0
    for idx, ch in enumerate(expr):
        if ch == '"':
            if in_quotes and prev_backslash_in_quotes:
                has_backslash_quote = True
            in_quotes = not in_quotes
            prev_backslash_in_quotes = False
        elif in_quotes:
            if ch == "%" and idx + 2 < len(expr):
                c1, c2 = expr[idx + 1], expr[idx + 2]
                if (c1 in _VCL_HEX_DIGITS and c2 in _VCL_HEX_DIGITS) or (
                    c1 in ("u", "U") and (c2 == "{" or c2 in _VCL_HEX_DIGITS)
                ):
                    has_pct_escape = True
            prev_backslash_in_quotes = ch == "\\"
        else:
            if ch == "\\":
                if expr.endswith("\\"):
                    return "must not end with a trailing backslash"
                return "must not contain backslashes outside double quotes"
            if ch == "(":
                paren_depth += 1
            elif ch == ")":
                paren_depth -= 1
                if paren_depth < 0:
                    return "contains unbalanced parentheses"
    if expr.endswith("\\"):
        return "must not end with a trailing backslash"
    if in_quotes:
        return "contains unbalanced double quotes"
    if paren_depth != 0:
        return "contains unbalanced parentheses"
    if has_backslash_quote:
        return _VCL_BS_QUOTE_ERR
    if has_pct_escape:
        return _VCL_PCT_ESCAPE_ERR
    return None


def validate_vcl_log_expression(expr: str, *, field_name: str = "vcl_log_expression") -> list[str]:
    """Validate a custom-field VCL log expression against syntax breakout and secret exfiltration."""
    if not isinstance(expr, str) or not expr.strip():
        return [f"'{field_name}' must not be empty"]
    errors: list[str] = []
    if len(expr) > 512:
        errors.append(f"'{field_name}' must be ≤ 512 characters (got {len(expr)})")
    if "\n" in expr:
        errors.append(f"'{field_name}' must not contain raw newlines")
    if ";" in expr:
        errors.append(f"'{field_name}' must not contain semicolons (;)")
    if "//" in expr or "/*" in expr or "*/" in expr or "#" in expr:
        errors.append(f"'{field_name}' must not contain VCL comments (//, /*, */, or #)")
    if "\r" in expr or "\x00" in expr or _VCL_CONTROL_CHAR_RE.search(expr):
        errors.append(f"'{field_name}' must not contain carriage returns, NUL, or control characters")
    if "${" in expr or "%{" in expr or "}V" in expr or "{" in expr or "}" in expr:
        errors.append(f"'{field_name}' must not contain braces or template markers ({{, }}, }}V, ${{, %{{)")
    if "'" in expr:
        errors.append(f"'{field_name}' must use double quotes, not single quotes")
    quote_paren_err = check_vcl_quotes_and_parens(expr)
    if quote_paren_err:
        errors.append(f"'{field_name}' {quote_paren_err}")
    if _VCL_TABLE_LOOKUP_RE.search(expr):
        errors.append(f"'{field_name}' must not call table.lookup(...)")
    if m := _VCL_FORBIDDEN_HEADER_COOKIE_FN_RE.search(expr):
        errors.append(f"'{field_name}' must not call '{m.group(1)}(...)'")
    if m := _FORBIDDEN_VCL_IDENTIFIERS_RE.search(expr):
        errors.append(f"'{field_name}' must not reference sensitive dictionary or header '{m.group(1)}'")
    return errors


def validate_vcl_custom_condition(condition: str | None, *, field_name: str = "custom_condition") -> str | None:
    """Validate a VCL boolean condition embedded inside ``if (<condition>)``."""
    if condition is None:
        return None
    if not isinstance(condition, str):
        return f"'{field_name}' must be a string"
    if "\n" in condition or "\r" in condition or "\x00" in condition or _VCL_CONTROL_CHAR_RE.search(condition):
        return f"'{field_name}' must be a single-line VCL boolean expression without control characters"
    raw = condition.strip()
    if not raw:
        return None
    if len(raw) > 2048:
        return f"'{field_name}' exceeds maximum length of 2048 characters"
    if ";" in raw:
        return f"'{field_name}' must not contain semicolons (;)"
    if "${" in raw or "%{" in raw or "}V" in raw or "{" in raw or "}" in raw:
        return f"'{field_name}' must not contain braces or template markers ({{, }}, }}V, ${{, %{{)"
    if "'" in raw:
        return f"'{field_name}' must use double quotes, not single quotes"
    if "//" in raw or "/*" in raw or "*/" in raw or "#" in raw:
        return f"'{field_name}' must not contain VCL comments (//, /*, */, or #)"
    quote_paren_err = check_vcl_quotes_and_parens(raw)
    if quote_paren_err and quote_paren_err not in _VCL_DEFERRED_QUOTE_ERRS:
        return f"'{field_name}' {quote_paren_err}"
    if _VCL_TABLE_LOOKUP_RE.search(raw):
        return f"'{field_name}' must not call table.lookup(...)"
    if m := _VCL_FORBIDDEN_HEADER_COOKIE_FN_RE.search(raw):
        return f"'{field_name}' must not call '{m.group(1)}(...)'"
    if quote_paren_err:
        return f"'{field_name}' {quote_paren_err}"
    if m := _FORBIDDEN_VCL_CONDITION_IDENTIFIERS_RE.search(raw):
        return f"'{field_name}' must not reference sensitive dictionary or header '{m.group(1)}'"
    return None
