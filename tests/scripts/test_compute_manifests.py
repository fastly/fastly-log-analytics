import tomllib
from pathlib import Path

COMPUTE = Path(__file__).resolve().parents[2] / "compute"
FASTLY_PACKAGES = sorted(p.parent for p in COMPUTE.glob("*/fastly.toml"))


def test_every_fastly_package_is_found() -> None:
    assert {p.name for p in FASTLY_PACKAGES} >= {"cloud", "scorer"}


def test_fastly_packages_declare_a_literal_workspace_version() -> None:
    # `fastly compute build` reads Cargo.toml itself and rejects `version.workspace = true`.
    workspace = tomllib.loads((COMPUTE / "Cargo.toml").read_text())["workspace"]["package"]["version"]
    for package in FASTLY_PACKAGES:
        version = tomllib.loads((package / "Cargo.toml").read_text())["package"]["version"]
        assert version == workspace, package.name
