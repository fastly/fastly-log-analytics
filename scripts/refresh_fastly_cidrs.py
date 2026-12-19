#!/usr/bin/env python3
"""Refresh the Fastly edge CIDR list inside the repo-root Caddyfile.

Fastly periodically adds new edge POPs. The Caddyfile's ``@from_fastly_v4``
matcher gates the ``X-Forwarded-For`` rewrite on the TCP peer falling inside
Fastly's published v4 ranges, so a stale list silently classifies traffic
from new POPs as direct (untrusted) until somebody refreshes the CIDRs and
reloads Caddy.

Usage:

* **Manual one-shot:** ``uv run python scripts/refresh_fastly_cidrs.py``
  fetches the current list, rewrites the matcher block in-place, and writes
  the file. Run from the repo root.
* **CI check:** ``uv run python scripts/refresh_fastly_cidrs.py --check``
  exits 1 if the Caddyfile would change. Wire into a weekly cron / GitHub
  Action so a stale list shows up as a failed job instead of a silent
  security gap.
* **Preview:** ``--dry-run`` prints a unified diff and exits 0 without
  touching the file.

Both the ``@from_fastly_v4`` and ``@from_fastly_v6`` blocks are rewritten, and
the Helm ``public-gateway.yaml`` ``@from_fastly_edge`` block is refreshed with
the combined v4 and v6 list.

This script is intentionally stdlib + httpx; it does not pull in the
backend package so it can run in a thin tooling venv.
"""

from __future__ import annotations

import argparse
import difflib
import re
import sys
from pathlib import Path

import httpx

FASTLY_PUBLIC_IP_LIST = "https://api.fastly.com/public-ip-list"

# Matches the entire ``@from_fastly_v4 { remote_ip ... }`` block. The
# remote_ip line is what we rewrite; the surrounding braces + matcher name
# are preserved verbatim so the rest of the Caddyfile stays byte-for-byte
# identical.
#
# Group 1 captures the leading indentation + ``remote_ip`` token so we
# preserve tabs vs spaces exactly as authored.
MATCHER_BLOCK_RE = re.compile(
    r"(@from_fastly_v4\s*\{\s*\n)"
    r"(\s*remote_ip)[^\n]*\n"
    r"(\s*\}\s*\n)",
)

V6_MATCHER_BLOCK_RE = re.compile(
    r"(@from_fastly_v6\s*\{\s*\n)"
    r"(\s*remote_ip)[^\n]*\n"
    r"(\s*\}\s*\n)",
)

GATEWAY_MATCHER_BLOCK_RE = re.compile(
    r"(@from_fastly_edge\s*\{\s*\n)"
    r"(\s*client_ip)[^\n]*\n"
    r"(\s*\}\s*\n)",
)


def fetch_fastly_cidr_lists(client: httpx.Client | None = None) -> tuple[list[str], list[str]]:
    """Fetch and return sorted (v4, v6) Fastly edge CIDR lists."""
    owns_client = client is None
    active_client = httpx.Client(timeout=10.0) if client is None else client
    try:
        resp = active_client.get(FASTLY_PUBLIC_IP_LIST)
        resp.raise_for_status()
        payload = resp.json()
    finally:
        if owns_client:
            active_client.close()

    addresses = payload.get("addresses") or []
    if not addresses:
        raise RuntimeError(
            "Fastly public-ip-list returned no v4 addresses — refusing to "
            "overwrite the Caddyfile with an empty allow-list."
        )
    v6_addresses = sorted(payload.get("ipv6_addresses") or [])
    return sort_cidrs(addresses), v6_addresses


def fetch_fastly_cidrs(client: httpx.Client | None = None) -> list[str]:
    """Fetch and return the current Fastly v4 edge CIDR list, sorted.

    Sorting is by (first-octet, network-size) so the output is stable across
    runs — Fastly's API returns the list in insertion order, which would
    cause spurious diffs on every refresh.
    """
    return fetch_fastly_cidr_lists(client=client)[0]


def sort_cidrs(cidrs: list[str]) -> list[str]:
    """Stable sort that mirrors how a human would read the list."""

    def key(cidr: str) -> tuple[tuple[int, ...], int]:
        addr, _, prefix = cidr.partition("/")
        octets = tuple(int(o) for o in addr.split("."))
        return (octets, int(prefix) if prefix else 32)

    return sorted(cidrs, key=key)


def rewrite_caddyfile(original: str, cidrs: list[str], v6_cidrs: list[str] | None = None) -> str:
    """Return ``original`` with ``@from_fastly_v4`` (and optional ``@from_fastly_v6``) refreshed.

    Raises ``RuntimeError`` if the matcher block isn't present — failing
    loud is better than silently no-op'ing if somebody renames the matcher.
    """
    match = MATCHER_BLOCK_RE.search(original)
    if not match:
        raise RuntimeError(
            "Could not locate the @from_fastly_v4 { remote_ip ... } block in "
            "the Caddyfile. Did the matcher name change?"
        )

    opening = match.group(1)
    indent_prefix = match.group(2)  # e.g. "\t\tremote_ip" — preserves tabs
    closing = match.group(3)
    replacement = f"{opening}{indent_prefix} {' '.join(cidrs)}\n{closing}"
    updated = original[: match.start()] + replacement + original[match.end() :]
    if v6_cidrs:
        v6_match = V6_MATCHER_BLOCK_RE.search(updated)
        if v6_match:
            v6_rep = f"{v6_match.group(1)}{v6_match.group(2)} {' '.join(v6_cidrs)}\n{v6_match.group(3)}"
            updated = updated[: v6_match.start()] + v6_rep + updated[v6_match.end() :]
    return updated


def rewrite_public_gateway_yaml(original: str, v4_cidrs: list[str], v6_cidrs: list[str]) -> str:
    """Return ``original`` with the ``@from_fastly_edge`` client_ip line refreshed."""
    match = GATEWAY_MATCHER_BLOCK_RE.search(original)
    if not match:
        raise RuntimeError("Could not locate the @from_fastly_edge { client_ip ... } block in public-gateway.yaml.")
    all_cidrs = [*v4_cidrs, *v6_cidrs]
    replacement = f"{match.group(1)}{match.group(2)} {' '.join(all_cidrs)}\n{match.group(3)}"
    return original[: match.start()] + replacement + original[match.end() :]


def _diff(before: str, after: str, path: str) -> str:
    return "".join(
        difflib.unified_diff(
            before.splitlines(keepends=True),
            after.splitlines(keepends=True),
            fromfile=f"{path} (current)",
            tofile=f"{path} (refreshed)",
        )
    )


def main(argv: list[str] | None = None) -> int:
    default_caddyfile = Path(__file__).resolve().parent.parent / "Caddyfile"
    default_gateway = (
        Path(__file__).resolve().parent.parent / "deploy/chart/fastly-log-analytics/templates/public-gateway.yaml"
    )
    parser = argparse.ArgumentParser(description=__doc__.splitlines()[0] if __doc__ else None)
    parser.add_argument(
        "--caddyfile",
        type=Path,
        default=default_caddyfile,
        help="Path to the Caddyfile (defaults to repo-root Caddyfile).",
    )
    parser.add_argument(
        "--gateway-template",
        type=Path,
        default=None,
        help="Optional path to Helm public-gateway.yaml (defaults to chart template when --caddyfile is default).",
    )
    parser.add_argument(
        "--dry-run",
        action="store_true",
        help="Print a unified diff and exit 0 without writing.",
    )
    parser.add_argument(
        "--check",
        action="store_true",
        help="Exit 1 if any target file would change. For CI use.",
    )
    args = parser.parse_args(argv)

    caddyfile_path: Path = args.caddyfile
    gateway_path: Path | None = args.gateway_template
    if gateway_path is None and caddyfile_path == default_caddyfile and default_gateway.is_file():
        gateway_path = default_gateway

    v4_cidrs, v6_cidrs = fetch_fastly_cidr_lists()
    targets: list[tuple[Path, str, str]] = []
    caddy_original = caddyfile_path.read_text()
    targets.append((caddyfile_path, caddy_original, rewrite_caddyfile(caddy_original, v4_cidrs, v6_cidrs)))
    if gateway_path is not None:
        gw_original = gateway_path.read_text()
        targets.append((gateway_path, gw_original, rewrite_public_gateway_yaml(gw_original, v4_cidrs, v6_cidrs)))

    changed = [(p, old, new) for p, old, new in targets if new != old]
    if not changed:
        print(f"No changes — edge lists already match {len(v4_cidrs)} Fastly v4 CIDRs.")
        return 0

    diff = "".join(_diff(old, new, str(p)) for p, old, new in changed)
    if args.dry_run:
        print(diff)
        return 0

    if args.check:
        print(diff)
        print("Fastly edge CIDR config is stale — run without --check to refresh.", file=sys.stderr)
        return 1

    for path, _, updated in changed:
        path.write_text(updated)
    print(f"Refreshed {', '.join(str(p) for p, _, _ in changed)} with {len(v4_cidrs)} Fastly v4 CIDRs.")
    return 0


if __name__ == "__main__":
    sys.exit(main())
