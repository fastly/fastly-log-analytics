"""Verify that every named security-invariant test in scripts/security_invariants.json exists.

Replaces the coarse ``@pytest.mark.security_regression`` count floor with an exact
manifest gate covering:
- main pytest node IDs (collected via ``pytest --collect-only`` with ``--ignore=tests/e2e_security``)
- ``tests/e2e_security`` node IDs (collected separately because standard pytest ignores that tree)
- Cloud Rust ``#[test]`` / ``#[tokio::test]`` function names (matched exactly in source files,
  ignoring comments and non-test helper functions)
"""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
import sys
from collections.abc import Callable
from pathlib import Path
from typing import Any

_DEFAULT_ROOT = Path(__file__).resolve().parents[1]
_DEFAULT_MANIFEST = _DEFAULT_ROOT / "scripts" / "security_invariants.json"
_ALLOWED_FAMILY_KEYS = frozenset({"description", "pytest", "e2e_security", "rust"})
_REQUIRED_FAMILIES = frozenset(
    {
        "auth_and_sessions",
        "mtls_admin_gateway",
        "analyst_no_pii_and_masking",
        "vcl_validation_vectors",
        "url_scrub_redaction",
        "deletion_and_disposable_guards",
    }
)
_RUST_TEST_ATTR_RE = re.compile(r"^#\[\s*(?:tokio::)?test(?:\s*\([^)]*\))?\s*\]$")
_RUST_FN_RE = re.compile(r"^(?:pub(?:\([^)]*\))?\s+)?(?:async\s+)?fn\s+([A-Za-z0-9_]+)\s*(?:<|\()")
_RUST_RAW_STRING_RE = re.compile(r"""b?r(#*)\"""")

Collector = Callable[[Path, list[str], bool], set[str]]


def _resolve_within_root(root: Path, rel_path: str) -> Path | None:
    root_resolved = root.resolve()
    candidate = (root_resolved / rel_path).resolve()
    if not candidate.is_relative_to(root_resolved):
        return None
    return candidate


def _load_manifest(manifest_path: Path) -> tuple[dict[str, dict[str, Any]], list[str]]:
    errors: list[str] = []
    try:
        raw = json.loads(manifest_path.read_text(encoding="utf-8"))
    except (OSError, json.JSONDecodeError) as exc:
        return {}, [f"Manifest could not be loaded ({manifest_path}): {exc}"]

    if not isinstance(raw, dict) or raw.get("version") != 1:
        return {}, [f"Manifest must be a JSON object with version=1: {manifest_path}"]

    invariants = raw.get("invariants")
    if not isinstance(invariants, dict) or not invariants:
        return {}, ["Manifest 'invariants' must be a non-empty object"]

    missing_families = sorted(_REQUIRED_FAMILIES - set(invariants))
    if missing_families:
        errors.append(f"Manifest is missing required invariant family(ies): {', '.join(missing_families)}")

    seen_pytest: set[str] = set()
    seen_e2e: set[str] = set()
    seen_rust: set[tuple[str, str]] = set()
    parsed: dict[str, dict[str, Any]] = {}

    for family, entry in invariants.items():
        if not isinstance(family, str) or not family.strip():
            errors.append(f"Invalid invariant family name: {family!r}")
            continue
        if not isinstance(entry, dict):
            errors.append(f"[{family}] entry must be an object")
            continue
        unknown = sorted(set(entry) - _ALLOWED_FAMILY_KEYS)
        if unknown:
            errors.append(f"[{family}] contains unknown key(s): {', '.join(unknown)}")

        pytest_ids = entry.get("pytest", [])
        e2e_ids = entry.get("e2e_security", [])
        rust_items = entry.get("rust", [])
        if not isinstance(pytest_ids, list) or not isinstance(e2e_ids, list) or not isinstance(rust_items, list):
            errors.append(f"[{family}] 'pytest', 'e2e_security', and 'rust' must be lists")
            continue
        if not pytest_ids and not e2e_ids and not rust_items:
            errors.append(f"[{family}] must declare at least one invariant test")
            continue

        for node_id in pytest_ids:
            if not isinstance(node_id, str) or "::" not in node_id or node_id.startswith("tests/e2e_security/"):
                errors.append(f"[{family}] invalid pytest node ID: {node_id!r}")
            elif node_id in seen_pytest:
                errors.append(f"[{family}] duplicate pytest node ID: {node_id}")
            else:
                seen_pytest.add(node_id)

        for node_id in e2e_ids:
            if not isinstance(node_id, str) or "::" not in node_id or not node_id.startswith("tests/e2e_security/"):
                errors.append(f"[{family}] invalid e2e_security node ID: {node_id!r}")
            elif node_id in seen_e2e:
                errors.append(f"[{family}] duplicate e2e_security node ID: {node_id}")
            else:
                seen_e2e.add(node_id)

        for item in rust_items:
            if (
                not isinstance(item, dict)
                or set(item) != {"file", "test"}
                or not isinstance(item["file"], str)
                or not item["file"].endswith(".rs")
                or not isinstance(item["test"], str)
                or not item["test"].strip()
            ):
                errors.append(f"[{family}] invalid rust test entry: {item!r}")
                continue
            key = (item["file"], item["test"])
            if key in seen_rust:
                errors.append(f"[{family}] duplicate rust test entry: {item['file']}::{item['test']}")
            else:
                seen_rust.add(key)

        parsed[family] = {"pytest": pytest_ids, "e2e_security": e2e_ids, "rust": rust_items}

    return parsed, errors


def _strip_rust_comments(source: str) -> str:
    """Replace Rust line and nested block comments with spaces, preserving newlines."""
    out: list[str] = []
    i = 0
    n = len(source)
    block_depth = 0
    in_string = False
    raw_hashes: int | None = None

    while i < n:
        ch = source[i]
        nxt = source[i + 1] if i + 1 < n else ""

        if block_depth > 0:
            if ch == "/" and nxt == "*":
                block_depth += 1
                out.append("  ")
                i += 2
            elif ch == "*" and nxt == "/":
                block_depth -= 1
                out.append("  ")
                i += 2
            elif ch == "\n":
                out.append("\n")
                i += 1
            else:
                out.append(" ")
                i += 1
            continue

        if raw_hashes is not None:
            if ch == '"' and source[i + 1 : i + 1 + raw_hashes] == "#" * raw_hashes:
                out.append('"' + "#" * raw_hashes)
                i += 1 + raw_hashes
                raw_hashes = None
            else:
                out.append(ch)
                i += 1
            continue

        if in_string:
            out.append(ch)
            if ch == "\\" and i + 1 < n:
                out.append(nxt)
                i += 2
            elif ch == '"':
                in_string = False
                i += 1
            else:
                i += 1
            continue

        if ch == "/" and nxt == "/":
            while i < n and source[i] != "\n":
                out.append(" ")
                i += 1
            continue

        if ch == "/" and nxt == "*":
            block_depth = 1
            out.append("  ")
            i += 2
            continue

        raw_match = _RUST_RAW_STRING_RE.match(source, i)
        if raw_match is not None:
            token = raw_match.group(0)
            out.append(token)
            i = raw_match.end()
            raw_hashes = len(raw_match.group(1))
            continue

        if ch == '"':
            in_string = True
            out.append(ch)
            i += 1
            continue

        out.append(ch)
        i += 1

    return "".join(out)


def extract_rust_test_names(source: str) -> set[str]:
    """Return exact names of Rust functions preceded by ``#[test]`` or ``#[tokio::test]``."""
    cleaned = _strip_rust_comments(source)
    found: set[str] = set()
    saw_test_attr = False
    multiline_attr_depth = 0

    for raw_line in cleaned.splitlines():
        line = raw_line.strip()
        if not line:
            continue

        if multiline_attr_depth > 0:
            multiline_attr_depth += line.count("[") - line.count("]")
            if multiline_attr_depth < 0:
                multiline_attr_depth = 0
                saw_test_attr = False
            continue

        if line.startswith("#["):
            if _RUST_TEST_ATTR_RE.match(line):
                saw_test_attr = True
            else:
                balance = line.count("[") - line.count("]")
                if balance > 0:
                    multiline_attr_depth = balance
            continue

        fn_match = _RUST_FN_RE.match(line)
        if fn_match is not None:
            if saw_test_attr:
                found.add(fn_match.group(1))
            saw_test_attr = False
            continue

        saw_test_attr = False

    return found


def collect_pytest_node_ids(root: Path, files: list[str], ignore_e2e_security: bool) -> set[str]:
    """Collect exact pytest node IDs for ``files`` using ``--collect-only -q``."""
    if not files:
        return set()
    cmd = [
        sys.executable,
        "-m",
        "pytest",
        "-o",
        "addopts=--strict-markers",
        "-p",
        "no:randomly",
        "--collect-only",
        "-q",
    ]
    if ignore_e2e_security:
        cmd.append("--ignore=tests/e2e_security")
    cmd.extend(files)
    env = os.environ.copy()
    env.pop("FLA_REQUIRE_GATES", None)
    proc = subprocess.run(cmd, cwd=root, env=env, capture_output=True, text=True, check=False)
    if proc.returncode != 0:
        detail = (proc.stderr or proc.stdout).strip()
        raise RuntimeError(f"pytest collection failed (exit {proc.returncode}):\n{detail}")

    node_ids: set[str] = set()
    for line in proc.stdout.splitlines():
        stripped = line.strip()
        if not stripped:
            continue
        if stripped.startswith("="):
            break
        if "::" in stripped:
            node_ids.add(stripped)
    return node_ids


def _verify_pytest_section(
    *,
    root: Path,
    families: dict[str, dict[str, Any]],
    section: str,
    ignore_e2e_security: bool,
    collector: Collector,
) -> tuple[int, list[str]]:
    entries: list[tuple[str, str]] = [
        (family, node_id) for family, data in families.items() for node_id in data[section]
    ]
    if not entries:
        return 0, []

    existing_files: list[str] = []
    missing_file_set: set[str] = set()
    for rel_file in sorted({node_id.split("::", 1)[0] for _, node_id in entries}):
        resolved = _resolve_within_root(root, rel_file)
        if resolved is None or not resolved.is_file():
            missing_file_set.add(rel_file)
        else:
            existing_files.append(rel_file)

    collected = collector(root, existing_files, ignore_e2e_security) if existing_files else set()
    errors: list[str] = []
    for family, node_id in entries:
        rel_file = node_id.split("::", 1)[0]
        if rel_file in missing_file_set:
            errors.append(f"[{family}] missing {section} test file for invariant: {node_id}")
        elif node_id not in collected:
            errors.append(f"[{family}] missing {section} invariant node ID: {node_id}")
    return len(entries), errors


def _verify_rust_section(root: Path, families: dict[str, dict[str, Any]]) -> tuple[int, list[str]]:
    entries: list[tuple[str, str, str]] = [
        (family, item["file"], item["test"]) for family, data in families.items() for item in data["rust"]
    ]
    if not entries:
        return 0, []

    cache: dict[str, set[str] | None] = {}
    errors: list[str] = []
    for family, rel_file, test_name in entries:
        if rel_file not in cache:
            resolved = _resolve_within_root(root, rel_file)
            if resolved is None or not resolved.is_file():
                cache[rel_file] = None
            else:
                cache[rel_file] = extract_rust_test_names(resolved.read_text(encoding="utf-8"))
        names = cache[rel_file]
        if names is None:
            errors.append(f"[{family}] missing rust test file for invariant: {rel_file}::{test_name}")
        elif test_name not in names:
            errors.append(f"[{family}] missing rust #[test] invariant: {rel_file}::{test_name}")
    return len(entries), errors


def verify_manifest(
    manifest_path: Path = _DEFAULT_MANIFEST,
    *,
    root: Path = _DEFAULT_ROOT,
    collector: Collector = collect_pytest_node_ids,
) -> tuple[dict[str, int], list[str]]:
    families, errors = _load_manifest(manifest_path)
    counts = {"families": len(families), "pytest": 0, "e2e_security": 0, "rust": 0}
    if errors:
        return counts, errors

    try:
        counts["pytest"], pytest_errors = _verify_pytest_section(
            root=root,
            families=families,
            section="pytest",
            ignore_e2e_security=True,
            collector=collector,
        )
        counts["e2e_security"], e2e_errors = _verify_pytest_section(
            root=root,
            families=families,
            section="e2e_security",
            ignore_e2e_security=False,
            collector=collector,
        )
    except RuntimeError as exc:
        return counts, [str(exc)]

    counts["rust"], rust_errors = _verify_rust_section(root, families)
    errors.extend(pytest_errors)
    errors.extend(e2e_errors)
    errors.extend(rust_errors)
    return counts, errors


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--manifest",
        type=Path,
        default=_DEFAULT_MANIFEST,
        help="Path to security_invariants.json manifest",
    )
    parser.add_argument(
        "--root",
        type=Path,
        default=_DEFAULT_ROOT,
        help="Repository root containing tests/ and compute/cloud/",
    )
    args = parser.parse_args(argv)
    counts, errors = verify_manifest(args.manifest.resolve(), root=args.root.resolve())
    if errors:
        for error in errors:
            print(f"ERROR: {error}", file=sys.stderr)
        print(
            f"Security-invariants manifest gate FAILED: {len(errors)} error(s)",
            file=sys.stderr,
        )
        return 1
    total = counts["pytest"] + counts["e2e_security"] + counts["rust"]
    print(
        "Security-invariants manifest gate OK: "
        f"{counts['families']} families, {total} invariants "
        f"({counts['pytest']} pytest, {counts['e2e_security']} e2e_security, {counts['rust']} rust)"
    )
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
