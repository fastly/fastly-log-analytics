"""Scan tracked/untracked workspace files for accidental exposure of `.env` or optional state-directory secret values."""

from __future__ import annotations

import argparse
import json
import os
import re
import subprocess
from pathlib import Path

SENSITIVE = re.compile(r"token|secret|password|(?:^|_)key(?:$|_)|(?:^|_)ak$|(?:^|_)sk$", re.IGNORECASE)


def credential_values(
    environment: Path,
    state: Path | None = None,
    *,
    extra_states: list[Path] | None = None,
) -> set[bytes]:
    values: set[bytes] = set()

    def collect(value: object, key: str = "") -> None:
        if isinstance(value, dict):
            for name, child in value.items():
                collect(child, str(name))
        elif isinstance(value, list):
            for child in value:
                collect(child, key)
        elif isinstance(value, str) and SENSITIVE.search(key):
            values.add(value.encode())

    collect(dict(os.environ))
    paths = [environment]
    state_dirs = ([state] if state is not None else []) + list(extra_states or [])
    for state_dir in state_dirs:
        if state_dir.is_dir():
            paths.extend(path for path in state_dir.rglob("*") if path.is_file())
    for path in paths:
        if not path.is_file():
            continue
        if path.suffix == ".json":
            collect(json.loads(path.read_text()))
        elif path.suffix == ".env" or path == environment:
            for line in path.read_text().splitlines():
                name, separator, value = line.removeprefix("export ").partition("=")
                if separator and not name.lstrip().startswith("#"):
                    collect(value.strip().strip("\"'"), name)
        elif SENSITIVE.search(path.name):
            raw_value = path.read_bytes().strip()
            values.add(raw_value)
            if b":" in raw_value:
                values.add(raw_value.split(b":", 1)[1].strip())
    return {value for value in values if len(value) >= 12}


def find_exposures(paths: list[Path], credentials: set[bytes]) -> list[Path]:
    return [path for path in paths if path.is_file() and any(value in path.read_bytes() for value in credentials)]


def main(argv: list[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__)
    parser.add_argument(
        "--state-dir",
        action="append",
        type=Path,
        default=[],
        help="Optional operator state directory whose credential files should also be scanned",
    )
    args = parser.parse_args(argv)

    resolved = Path(__file__).resolve()
    root = (
        resolved.parents[3]
        if len(resolved.parents) >= 3 and resolved.parents[2].name == "compute"
        else resolved.parents[1]
    )
    if (root / "backend").is_dir() or (root / "pyproject.toml").is_file():
        scan_targets: list[str] = []
    elif (root / "compute/cloud").is_dir():
        scan_targets = ["compute/cloud"]
    else:
        scan_targets = ["app"]
    files = subprocess.check_output(
        ["git", "ls-files", "-z", "--cached", "--others", "--exclude-standard", *scan_targets],
        cwd=root,
    )
    paths = [root / os.fsdecode(name) for name in files.split(b"\0") if name]
    exposed = find_exposures(paths, credential_values(root / ".env", extra_states=args.state_dir))
    for path in exposed:
        print(f"credential-value exposure: {path.relative_to(root)}")
    print(f"Credential scan: {len(paths)} files, {len(exposed)} exposures")
    return int(bool(exposed))


if __name__ == "__main__":
    raise SystemExit(main())
