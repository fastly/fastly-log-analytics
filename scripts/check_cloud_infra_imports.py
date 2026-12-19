"""AST boundary guard for non-test Python modules under ``compute/cloud/infra/``.

Excludes ``test_*.py`` because tests (such as ``test_provision.py``) intentionally
import ``psycopg`` / ``psycopg_pool`` and reference ``is_mock_mode`` /
``mock_response`` to assert those paths are never called.
"""

from __future__ import annotations

import argparse
import ast
from pathlib import Path

ALLOWED_BACKEND_IMPORTS: dict[str, frozenset[str] | None] = {
    "backend.core.fastly.client": frozenset({"API_BASE", "SHIELD_MAP", "region_endpoint", "vcl_has_rate_limiting"}),
    "backend.core.retry": frozenset({"retry_call"}),
    "backend.provision.cli": None,
    "backend.provision.stores": None,
    "backend.provision.wasm_deploy": None,
}

FORBIDDEN_IMPORT_PREFIXES: tuple[str, ...] = (
    "backend.routers",
    "backend.high_scale",
    "backend.core.metadata",
    "backend.core.clickhouse",
    "backend.cron",
    "psycopg",
    "psycopg_pool",
    "clickhouse_connect",
)

FORBIDDEN_FASTLY_CLIENT_NAMES: frozenset[str] = frozenset({"fastly", "FastlyClient", "is_mock_mode", "mock_response"})

FORBIDDEN_RUNTIME_REFS: frozenset[str] = frozenset({"is_mock_mode", "mock_response"})


def _matches_prefix(module: str, prefix: str) -> bool:
    return module == prefix or module.startswith(f"{prefix}.")


def _forbidden_prefix(module: str) -> str | None:
    for prefix in FORBIDDEN_IMPORT_PREFIXES:
        if _matches_prefix(module, prefix):
            return prefix
    return None


def _is_checked_target(module: str) -> bool:
    return _matches_prefix(module, "backend") or _forbidden_prefix(module) is not None


def _check_module_import(module: str) -> str | None:
    if not _is_checked_target(module):
        return None
    forbidden = _forbidden_prefix(module)
    if forbidden is not None:
        return f"forbidden import '{module}' (matches '{forbidden}')"
    if module in ALLOWED_BACKEND_IMPORTS:
        if ALLOWED_BACKEND_IMPORTS[module] is not None:
            return f"module import '{module}' is not allowed; import only allowlisted symbols"
        return None
    return f"backend import '{module}' is not in ALLOWED_BACKEND_IMPORTS"


def _check_import_from(module: str, name: str) -> str | None:
    if name == "*":
        if _is_checked_target(module):
            return f"wildcard import from '{module}' is not allowed"
        return None

    qualified = f"{module}.{name}"
    if module == "backend.core.fastly.client" and name in FORBIDDEN_FASTLY_CLIENT_NAMES:
        return f"forbidden import '{name}' from 'backend.core.fastly.client'"

    forbidden = _forbidden_prefix(qualified) or _forbidden_prefix(module)
    if forbidden is not None:
        return f"forbidden import '{qualified}' (matches '{forbidden}')"

    if not _is_checked_target(module) and not _is_checked_target(qualified):
        return None

    if module in ALLOWED_BACKEND_IMPORTS:
        allowed_names = ALLOWED_BACKEND_IMPORTS[module]
        if allowed_names is None or name in allowed_names:
            return None
        return f"symbol '{name}' from '{module}' is not in ALLOWED_BACKEND_IMPORTS"

    if qualified in ALLOWED_BACKEND_IMPORTS:
        if ALLOWED_BACKEND_IMPORTS[qualified] is not None:
            return f"module import '{qualified}' is not allowed; import only allowlisted symbols"
        return None

    return f"backend import '{qualified}' is not in ALLOWED_BACKEND_IMPORTS"


def _dynamic_import_target(node: ast.Call) -> str | None:
    func = node.func
    is_dynamic = (isinstance(func, ast.Name) and func.id in {"__import__", "import_module"}) or (
        isinstance(func, ast.Attribute) and func.attr == "import_module"
    )
    if not is_dynamic or not node.args:
        return None
    first = node.args[0]
    if isinstance(first, ast.Constant) and isinstance(first.value, str):
        return first.value
    return None


def scan_file(path: Path, *, root: Path) -> list[str]:
    rel = path.relative_to(root).as_posix()
    try:
        source = path.read_text(encoding="utf-8")
        tree = ast.parse(source, filename=str(path))
    except SyntaxError as exc:
        return [f"{rel}:{exc.lineno or 1}: syntax error while parsing: {exc.msg}"]

    violations: list[str] = []
    for node in ast.walk(tree):
        if isinstance(node, ast.Import):
            for alias in node.names:
                reason = _check_module_import(alias.name)
                if reason is not None:
                    violations.append(f"{rel}:{node.lineno}: {reason}")
        elif isinstance(node, ast.ImportFrom):
            if node.level > 0 or not node.module:
                continue
            for alias in node.names:
                reason = _check_import_from(node.module, alias.name)
                if reason is not None:
                    violations.append(f"{rel}:{node.lineno}: {reason}")
        elif isinstance(node, ast.Call):
            target = _dynamic_import_target(node)
            if target is not None:
                reason = _check_module_import(target)
                if reason is not None:
                    violations.append(f"{rel}:{node.lineno}: dynamic {reason}")
        elif isinstance(node, ast.Name) and node.id in FORBIDDEN_RUNTIME_REFS:
            violations.append(f"{rel}:{node.lineno}: forbidden reference '{node.id}'")
        elif isinstance(node, ast.Attribute) and node.attr in FORBIDDEN_RUNTIME_REFS:
            violations.append(f"{rel}:{node.lineno}: forbidden reference '{node.attr}'")
    return violations


def scan_cloud_infra(root: Path) -> list[str]:
    infra_dir = root / "compute" / "cloud" / "infra"
    if not infra_dir.is_dir():
        return [f"{infra_dir}: directory not found"]
    violations: list[str] = []
    for path in sorted(infra_dir.rglob("*.py")):
        if path.name.startswith("test_"):
            continue
        violations.extend(scan_file(path, root=root))
    return violations


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--root",
        type=Path,
        default=Path(__file__).resolve().parents[1],
        help="Repository root containing compute/cloud/infra/",
    )
    args = parser.parse_args(argv)
    violations = scan_cloud_infra(args.root.resolve())
    for item in violations:
        print(item)
    if violations:
        print(f"Cloud infra import check failed: {len(violations)} violation(s)")
        return 1
    print("Cloud infra import check passed (test_*.py excluded)")
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
