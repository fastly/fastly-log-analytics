from __future__ import annotations

import os
import subprocess
import sys
from pathlib import Path

import pytest

pytestmark = pytest.mark.no_postgres


@pytest.mark.parametrize("required", [False, True])
def test_missing_falco_is_optional_unless_required(tmp_path: Path, required: bool) -> None:
    root = Path(__file__).resolve().parents[2]
    env = dict(os.environ)
    if required:
        env["FALCO_REQUIRED"] = "1"
    else:
        env.pop("FALCO_REQUIRED", None)
    # The inner run checks that a missing falco skips; CI's skip policy must not turn that into a failure.
    env.pop("FLA_FAIL_ON_SKIP", None)
    script = """
import shutil
import sys
import pytest
original = shutil.which
shutil.which = lambda name, *args, **kwargs: None if name == "falco" else original(name, *args, **kwargs)
raise SystemExit(pytest.main([
    "-q", "-rs", "-x", "-n", "0", "--no-cov", "--basetemp=" + sys.argv[1],
    "tests/core/test_retrans_capture.py",
]))
"""
    result = subprocess.run(
        [sys.executable, "-c", script, str(tmp_path / "inner")],
        cwd=root,
        env=env,
        capture_output=True,
        text=True,
        timeout=30,
    )
    assert result.returncode == (1 if required else 0), result.stdout + result.stderr
    assert ("falco is required to exercise" if required else "falco is not installed") in result.stdout
