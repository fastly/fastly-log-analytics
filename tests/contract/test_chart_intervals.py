"""Every chart interval the frontend sends is one the backend buckets, with the same length."""

from __future__ import annotations

import re
from pathlib import Path

from backend.repositories.utils.response_shaping.time_buckets import CHART_INTERVAL_SECONDS

TS_TABLE = Path(__file__).resolve().parents[2] / "frontend" / "lib" / "chart-intervals.ts"


def _ts_intervals() -> dict[str, int]:
    body = re.search(r"const SECONDS = \{(?P<body>.*?)\} as const;", TS_TABLE.read_text(encoding="utf-8"), re.S)
    assert body, f"SECONDS table not found in {TS_TABLE}"
    return {name: int(seconds) for name, seconds in re.findall(r'"([^"]+)":\s*(\d+)', body["body"])}


def test_frontend_chart_intervals_are_backend_intervals() -> None:
    ts = _ts_intervals()
    assert ts
    assert {name: CHART_INTERVAL_SECONDS.get(name) for name in ts} == ts
