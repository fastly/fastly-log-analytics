"""Idempotent helper to drop retired synchronous ClickHouse materialized views.

Dry run by default: inspects ``system.tables`` and prints which target views are present.
``--apply`` executes ``DROP VIEW IF EXISTS`` for each present allowlisted view and verifies
none remain.

    uv run python -m backend.high_scale.mv_offload           # dry run
    uv run python -m backend.high_scale.mv_offload --apply
"""

from __future__ import annotations

import argparse
import sys
from collections.abc import Callable, Mapping, Sequence
from dataclasses import dataclass
from typing import Any, Protocol

OFFLOAD_MATERIALIZED_VIEWS: tuple[str, ...] = (
    "request_insight_hourly_v2_mv",
    "slo_burn_5m_mv",
    "slo_burn_hourly_mv",
)
_OFFLOAD_SET = frozenset(OFFLOAD_MATERIALIZED_VIEWS)


class _Client(Protocol):
    def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]: ...


@dataclass(frozen=True)
class MvOffloadResult:
    present: tuple[str, ...]
    dropped: tuple[str, ...]
    remaining: tuple[str, ...]
    applied: bool


def _list_present_mvs(client: _Client) -> tuple[str, ...]:
    names_sql = ", ".join(f"'{name}'" for name in OFFLOAD_MATERIALIZED_VIEWS)
    rows = (
        client.execute(
            "SELECT name FROM system.tables "
            "WHERE database = currentDatabase() "
            "AND engine = 'MaterializedView' "
            f"AND name IN ({names_sql}) "
            "ORDER BY name"
        )
        or []
    )
    found: set[str] = set()
    for row in rows:
        name = str(row.get("name") or "") if isinstance(row, Mapping) else str(row[0] or "")
        if name in _OFFLOAD_SET:
            found.add(name)
    return tuple(sorted(found))


def run_mv_offload(
    client: _Client,
    *,
    apply: bool = False,
    emit: Callable[[str], object] = lambda line: sys.stdout.write(line + "\n"),
) -> MvOffloadResult:
    present = _list_present_mvs(client)
    if not present:
        emit("no target materialized views present")
        return MvOffloadResult(present=(), dropped=(), remaining=(), applied=apply)
    if not apply:
        for name in present:
            emit(f"would drop MaterializedView {name} (dry run; add --apply)")
        return MvOffloadResult(present=present, dropped=(), remaining=present, applied=False)
    for name in present:
        client.execute(f"DROP VIEW IF EXISTS {name}")
        emit(f"dropped MaterializedView {name}")
    remaining = _list_present_mvs(client)
    dropped = tuple(name for name in present if name not in remaining)
    return MvOffloadResult(present=present, dropped=dropped, remaining=remaining, applied=True)


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--apply", action="store_true", help="drop present views (default: dry run)")
    args = parser.parse_args(argv)
    from backend.core.clickhouse import get_clickhouse_client

    client: Any = get_clickhouse_client()
    if client is None:
        sys.stderr.write("ClickHouse is not configured\n")
        return 2
    result = run_mv_offload(client, apply=args.apply)
    if args.apply and result.remaining:
        sys.stderr.write(f"materialized views still present after drop: {', '.join(result.remaining)}\n")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
