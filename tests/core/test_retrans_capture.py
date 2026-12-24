from __future__ import annotations

import os
import re
import shutil
import subprocess
from pathlib import Path

import pytest

from backend.core.catalog import LOG_FIELD_CATALOG
from backend.provision.fastly_api import generate_capture_vcl

pytestmark = [
    pytest.mark.no_postgres,
    pytest.mark.skipif(
        shutil.which("falco") is None and os.environ.get("FALCO_REQUIRED") != "1",
        reason="falco is not installed",
    ),
]


@pytest.mark.parametrize(
    ("transport", "counter", "header", "visits", "expected"),
    [
        ("tcp", 0, "", 0, "0"),
        ("tcp", 2, "", 0, "2"),
        ("quic", 0, "", 0, "null"),
        ("quic", 2, "2", 0, "null"),
        ("tcp", -1, "", 0, "null"),
        ("tcp", 2, "0", 0, "2"),
        ("tcp", 0, "null", 0, "0"),
        ("tcp", 9, "2", 1, "2"),
        ("tcp", 0, "null", 1, "null"),
        ("tcp", 2, "null", 1, "2"),
    ],
)
def test_retrans_logs_the_current_tcp_counter_including_zero(
    tmp_path: Path, transport: str, counter: int, header: str, visits: int, expected: str
) -> None:
    falco = shutil.which("falco")
    assert falco is not None, "falco is required to exercise the canonical capture expression"
    field = next(field for field in LOG_FIELD_CATALOG if field["id"] == "retrans")
    expression = re.fullmatch(r'"retrans":%\{(.*)\}V', field["vcl"])
    assert expression is not None
    rendered = expression[1]
    if visits:
        # Older Falco hardcodes visits_this_service in log scope despite injected overrides.
        rendered = rendered.replace("fastly.ff.visits_this_service", "std.atoi(req.http.Test-Visits)")
    config = {
        "groups": ["G"],
        "field_overrides": {field["id"]: field["id"] == "retrans" for field in LOG_FIELD_CATALOG},
    }
    capture = generate_capture_vcl(config)
    recv = capture["recv"]
    log_vcl = capture["log"]
    if visits:
        # Older Falco hardcodes visits_this_service in log scope despite injected overrides.
        log_vcl = log_vcl.replace("fastly.ff.visits_this_service", "std.atoi(req.http.Test-Visits)")
    main = tmp_path / "main.vcl"
    main.write_text(f"sub vcl_recv {{\n{recv}\n}}\nsub vcl_log {{\n{log_vcl}\n}}\n")
    (tmp_path / "retrans.test.vcl").write_text(
        f"""// @scope: log
sub test_retrans {{
    testing.inject_variable("transport.type", "{transport}");
    testing.inject_variable("fastly.ff.visits_this_service", 0);
    testing.inject_variable("client.socket.tcpi_delta_retrans", 0);
    testing.call_subroutine("vcl_recv");
    assert.equal(req.http.x-fos-edge-data:retrans, "null");
    testing.inject_variable("client.socket.tcpi_delta_retrans", {counter});
    set req.http.x-fos-edge-data:retrans = "{header}";
    set req.http.Test-Visits = "{visits}";
    testing.call_subroutine("vcl_log");
    assert.equal({rendered}, "{expected}");
}}
"""
    )
    result = subprocess.run([falco, "test", str(main)], cwd=tmp_path, capture_output=True, text=True, timeout=20)
    assert result.returncode == 0, result.stdout + result.stderr
