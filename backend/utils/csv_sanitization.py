"""CSV output sanitization."""

from __future__ import annotations

import re
from typing import Any

_CLEAN_SIGNED_DECIMAL_RE = re.compile(r"^[+-]?(?:\d+(?:\.\d*)?|\.\d+)$", re.ASCII)
_CSV_DIRECT_DANGEROUS_LEAD = ("=", "+", "-", "@", "|", "%", "\t", "\r", "\n")
_CSV_FORMULA_TRIGGERS = ("=", "+", "-", "@", "|", "%")
_CSV_CONTROL_AND_ZERO_WIDTH = "".join(chr(c) for c in range(0x20)) + "\x7f\x85\ufeff\u200b\u200c\u200d\u2060"


def sanitize_csv_cell(val: Any) -> Any:
    """Prefix spreadsheet formula triggers so Excel/Sheets treat them as literal text."""
    if not isinstance(val, str) or not val:
        return val
    if val[0] in _CSV_DIRECT_DANGEROUS_LEAD:
        if _CLEAN_SIGNED_DECIMAL_RE.fullmatch(val):
            return val
        return f"'{val}"
    stripped = val
    while stripped:
        nxt = stripped.lstrip().lstrip(_CSV_CONTROL_AND_ZERO_WIDTH)
        if nxt == stripped:
            break
        stripped = nxt
    if stripped and stripped[0] in _CSV_FORMULA_TRIGGERS:
        return f"'{val}"
    return val
