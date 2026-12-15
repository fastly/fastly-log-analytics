"""Syntax rule for a public DNS hostname that the app may contact or provision."""

from __future__ import annotations

import ipaddress
import re

_PUBLIC_DOMAIN_RE = re.compile(
    r"^(?=.{1,253}$)(?:[a-z0-9](?:[a-z0-9-]{0,61}[a-z0-9])?\.)+(?:[a-z]{2,63}|xn--[a-z0-9-]{2,59})$"
)
_INTERNAL_DOMAIN_SUFFIXES = (
    ".local",
    ".localhost",
    ".localdomain",
    ".internal",
    ".cluster.local",
    ".svc",
    ".home.arpa",
    ".corp",
    ".lan",
)


def validate_public_domain_syntax(raw_domain: str) -> tuple[str, str | None]:
    """Normalize ``raw_domain`` and reject IP literals, single-label hosts, and internal suffixes."""
    if any(ord(ch) < 32 or ord(ch) == 127 for ch in raw_domain):
        return "", "Invalid custom domain. Must be a valid public hostname."
    clean = raw_domain.strip().rstrip(".").lower()
    if not clean:
        return (
            clean,
            "Invalid custom domain. Must be non-empty, contain at least one dot, and consist only of letters, digits, hyphens, and dots.",
        )
    unbracketed = clean[1:-1] if clean.startswith("[") and clean.endswith("]") else clean
    try:
        ipaddress.ip_address(unbracketed)
        return clean, "Domain must be a public hostname (IP address literals are not allowed)"
    except ValueError:
        pass
    if clean in {"localhost", "metadata"} or clean.endswith(_INTERNAL_DOMAIN_SUFFIXES):
        return clean, "Domain must be a public hostname (internal domains are not allowed)"
    if not _PUBLIC_DOMAIN_RE.fullmatch(clean):
        return (
            clean,
            "Invalid custom domain. Must be non-empty, contain at least one dot, and consist only of letters, digits, hyphens, and dots.",
        )
    return clean, None
