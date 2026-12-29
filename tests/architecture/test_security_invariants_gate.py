from __future__ import annotations

import copy
import json
import subprocess
import sys
from pathlib import Path

import pytest

from scripts import check_security_invariants as gate

# Keep subprocess `pytest --collect-only` calls serialized on one xdist worker so parallel workers do not starve CPU.
pytestmark = [pytest.mark.xdist_group("security_invariants_gate"), pytest.mark.timeout(120)]

REPO_ROOT = Path(__file__).resolve().parents[2]
MANIFEST_PATH = REPO_ROOT / "scripts" / "security_invariants.json"
SCRIPT_PATH = REPO_ROOT / "scripts" / "check_security_invariants.py"


def _load_real_manifest() -> dict:
    return json.loads(MANIFEST_PATH.read_text(encoding="utf-8"))


def _minimal_manifest(*, family: str, section: str, node_id: str) -> dict:
    real = _load_real_manifest()["invariants"]
    invariants: dict[str, dict] = {}
    for name, entry in real.items():
        if name == family:
            invariants[name] = {section: [node_id]}
        elif entry.get("rust"):
            invariants[name] = {"rust": [entry["rust"][0]]}
        else:
            # Keep non-mutated families valid via a tiny single-file pytest entry only if no rust entry exists.
            first_key = "pytest" if entry.get("pytest") else "e2e_security"
            invariants[name] = {first_key: [entry[first_key][0]]}
    return {"version": 1, "invariants": invariants}


def _write_manifest(tmp_path: Path, data: dict) -> Path:
    path = tmp_path / "security_invariants.json"
    path.write_text(json.dumps(data, indent=2), encoding="utf-8")
    return path


def _run_cli(manifest_path: Path, root: Path = REPO_ROOT) -> subprocess.CompletedProcess[str]:
    return subprocess.run(
        [sys.executable, str(SCRIPT_PATH), "--manifest", str(manifest_path), "--root", str(root)],
        capture_output=True,
        text=True,
        check=False,
    )


@pytest.mark.timeout(120)
def test_real_security_invariants_manifest_passes() -> None:
    res = _run_cli(MANIFEST_PATH)
    assert res.returncode == 0, res.stderr
    assert "Security-invariants manifest gate OK:" in res.stdout
    assert "6 families" in res.stdout


def test_gate_fails_closed_on_missing_or_substring_pytest_node_id(tmp_path: Path) -> None:
    # Replace an exact node ID with a prefix that would falsely match under substring checks.
    bad_id = "tests/core/test_vcl_traceparent_pii.py::test_pii_scrub"
    data = _load_real_manifest()
    data["invariants"]["url_scrub_redaction"]["pytest"] = [bad_id]
    manifest = _write_manifest(tmp_path, data)

    _, errors = gate.verify_manifest(
        manifest,
        root=REPO_ROOT,
        collector=lambda _root, files, ignore_e2e: (
            {
                node_id
                for family in _load_real_manifest()["invariants"].values()
                for node_id in family["pytest" if ignore_e2e else "e2e_security"]
            }
            if files
            else set()
        ),
    )
    assert any(bad_id in err for err in errors), errors

    minimal_manifest = _write_manifest(
        tmp_path,
        _minimal_manifest(family="url_scrub_redaction", section="pytest", node_id=bad_id),
    )
    res = _run_cli(minimal_manifest)
    assert res.returncode == 1
    assert bad_id in res.stderr


def test_gate_fails_closed_on_missing_e2e_security_node_id(tmp_path: Path) -> None:
    bad_id = "tests/e2e_security/test_tier1_authorized_contracts.py::test_f1_mtls_renamed"
    minimal_manifest = _write_manifest(
        tmp_path,
        _minimal_manifest(family="mtls_admin_gateway", section="e2e_security", node_id=bad_id),
    )

    res = _run_cli(minimal_manifest)
    assert res.returncode == 1
    assert bad_id in res.stderr


def test_gate_fails_closed_on_missing_or_non_test_rust_function(tmp_path: Path) -> None:
    rust_file = tmp_path / "compute" / "cloud" / "src" / "sample.rs"
    rust_file.parent.mkdir(parents=True)
    rust_file.write_text(
        """
        fn helper_not_a_test() {}

        // #[test]
        fn commented_out_test() {}

        /*
        #[test]
        fn block_commented_test() {}
        */

        #[test]
        #[should_panic]
        fn real_test_fn() {
            let _marker = "/*";
        }

        #[tokio::test]
        async fn real_async_test_fn() {}
        """,
        encoding="utf-8",
    )
    extracted = gate.extract_rust_test_names(rust_file.read_text(encoding="utf-8"))
    assert extracted == {"real_test_fn", "real_async_test_fn"}

    manifest_data = copy.deepcopy(_load_real_manifest())
    manifest_data["invariants"]["url_scrub_redaction"]["rust"] = [
        {"file": "compute/cloud/src/logging/mod.rs", "test": "url_scrub_joins_params_with_filtersep_renamed"}
    ]
    manifest = _write_manifest(tmp_path, manifest_data)
    _, errors = gate.verify_manifest(
        manifest,
        root=REPO_ROOT,
        collector=lambda _root, _files, ignore_e2e: {
            node_id
            for family in _load_real_manifest()["invariants"].values()
            for node_id in family["pytest" if ignore_e2e else "e2e_security"]
        },
    )
    assert any("url_scrub_joins_params_with_filtersep_renamed" in err for err in errors), errors


@pytest.mark.parametrize(
    "missing_family",
    ["auth_and_sessions", "mtls_admin_gateway", "url_scrub_redaction"],
)
def test_gate_rejects_deleted_invariant_family(tmp_path: Path, missing_family: str) -> None:
    data = _load_real_manifest()
    del data["invariants"][missing_family]
    manifest = _write_manifest(tmp_path, data)
    _, errors = gate.verify_manifest(manifest, root=REPO_ROOT)
    assert any(missing_family in err for err in errors), errors
