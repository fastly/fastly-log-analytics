from __future__ import annotations

import os
import re
from pathlib import Path

_CHART_VALUES = Path(__file__).resolve().parents[2] / "deploy" / "chart" / "clickhouse" / "values.yaml"
_CHART_IMAGE_RE = re.compile(r'^image:\n  repository: (\S+)\n  tag: "([^"]+)"$', re.MULTILINE)


def chart_clickhouse_image() -> str:
    match = _CHART_IMAGE_RE.search(_CHART_VALUES.read_text(encoding="utf-8"))
    if match is None:
        raise RuntimeError(f"No ClickHouse server image in {_CHART_VALUES}")
    return f"{match.group(1)}:{match.group(2)}"


CLICKHOUSE_TEST_IMAGE = os.getenv("RUM_CLICKHOUSE_TEST_IMAGE") or chart_clickhouse_image()
