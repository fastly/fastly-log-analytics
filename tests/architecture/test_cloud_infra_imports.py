from __future__ import annotations

from pathlib import Path

import pytest

from scripts import check_cloud_infra_imports as guard

pytestmark = pytest.mark.no_postgres

_REPO_ROOT = Path(__file__).resolve().parents[2]


def _write_infra_file(root: Path, name: str, source: str) -> Path:
    path = root / "compute" / "cloud" / "infra" / name
    path.parent.mkdir(parents=True, exist_ok=True)
    path.write_text(source, encoding="utf-8")
    return path


def test_repo_cloud_infra_passes_import_guard() -> None:
    assert guard.scan_cloud_infra(_REPO_ROOT) == []
    assert guard.main([]) == 0


def test_allowlisted_backend_imports_pass(tmp_path: Path) -> None:
    _write_infra_file(
        tmp_path,
        "provision.py",
        "\n".join(
            [
                "from backend.core.fastly.client import API_BASE, SHIELD_MAP, region_endpoint, vcl_has_rate_limiting",
                "from backend.core.retry import retry_call",
                "from backend.provision import cli as _cli",
                "from backend.provision import stores as _stores",
                "from backend.provision import wasm_deploy as _wasm_deploy",
                "from backend.provision.cli import ok",
                "import backend.provision.stores",
                "import httpx",
            ]
        ),
    )
    assert guard.scan_cloud_infra(tmp_path) == []


@pytest.mark.parametrize(
    "statement",
    [
        "import backend.routers",
        "from backend.routers.admin import health",
        "import backend.high_scale",
        "from backend.high_scale.query import execute",
        "import backend.core.metadata",
        "from backend.core.metadata.pg_pool import get_pool",
        "import backend.core.clickhouse",
        "from backend.core.clickhouse.client import query",
        "import backend.cron",
        "from backend.cron.scheduler import Scheduler",
        "import psycopg",
        "from psycopg import connect",
        "import psycopg_pool",
        "from psycopg_pool import ConnectionPool",
        "import clickhouse_connect",
        "from clickhouse_connect import get_client",
        "import backend.config",
        "from backend.utils.terraform_gen import generate_cloud_terraform",
        "import backend.core.fastly.client",
        "from backend.core.fastly import client",
        "from backend.core.fastly.client import *",
        "from backend.core.fastly.client import fastly",
        "from backend.core.fastly.client import fastly as f",
        "from backend.core.fastly.client import FastlyClient",
        "from backend.core.fastly.client import is_mock_mode",
        "from backend.core.fastly.client import mock_response",
        "from backend.core.fastly.client import parse_period",
        "import backend.core.retry",
        "from backend.core import retry",
        "from backend.core.retry import other_helper",
        "from backend.core.retry import *",
        "from backend.provision import orchestrator",
        "import importlib\nimportlib.import_module('psycopg')",
        "__import__('backend.routers.admin')",
    ],
)
def test_disallowed_imports_fail(tmp_path: Path, statement: str) -> None:
    _write_infra_file(tmp_path, "provision.py", statement)
    violations = guard.scan_cloud_infra(tmp_path)
    assert len(violations) == 1, violations
    assert violations[0].startswith("compute/cloud/infra/provision.py:")


@pytest.mark.parametrize(
    "snippet",
    [
        "is_mock_mode()",
        "mock_response('/service')",
        "client.is_mock_mode()",
        "client.mock_response('/service')",
    ],
)
def test_mock_mode_and_mock_response_refs_fail_in_provision(tmp_path: Path, snippet: str) -> None:
    _write_infra_file(tmp_path, "provision.py", snippet)
    violations = guard.scan_cloud_infra(tmp_path)
    assert len(violations) == 1, violations
    assert "forbidden reference" in violations[0]


def test_test_files_are_excluded_from_scan(tmp_path: Path) -> None:
    _write_infra_file(tmp_path, "provision.py", "from backend.core.retry import retry_call\n")
    _write_infra_file(
        tmp_path,
        "test_provision.py",
        "\n".join(
            [
                "import psycopg",
                "import psycopg_pool",
                "from backend.core.fastly import client",
                "assert client.is_mock_mode() is True",
                "client.mock_response('/service')",
            ]
        ),
    )
    assert guard.scan_cloud_infra(tmp_path) == []


def test_cli_returns_nonzero_and_prints_location_on_violation(
    tmp_path: Path,
    capsys: pytest.CaptureFixture[str],
) -> None:
    _write_infra_file(tmp_path, "provision.py", "x = 1\nimport psycopg\n")
    rc = guard.main(["--root", str(tmp_path)])
    captured = capsys.readouterr()
    assert rc == 1
    assert "compute/cloud/infra/provision.py:2:" in captured.out
