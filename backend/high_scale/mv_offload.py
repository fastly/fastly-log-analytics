"""Idempotent helper to drop retired synchronous ClickHouse materialized views and align marker schema.

Dry run by default: inspects ``system.tables`` and ``system.columns`` and prints what would change.
``--apply`` executes ``DROP VIEW IF EXISTS`` for each present allowlisted view, ensures
``request_insight_hourly_v2_repair_marker.built_at`` exists, and verifies the resulting state.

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
REPAIR_MARKER_TABLE = "request_insight_hourly_v2_repair_marker"
REPAIR_MARKER_BUILT_AT_COLUMN = "built_at"
REPAIR_MARKER_BUILT_AT_DDL = (
    f"ALTER TABLE {REPAIR_MARKER_TABLE} ADD COLUMN IF NOT EXISTS {REPAIR_MARKER_BUILT_AT_COLUMN} UInt64 DEFAULT 0"
)


class _Client(Protocol):
    def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]: ...


@dataclass(frozen=True)
class MvOffloadResult:
    present: tuple[str, ...]
    dropped: tuple[str, ...]
    remaining: tuple[str, ...]
    applied: bool
    repair_marker_built_at_added: bool = False
    repair_marker_built_at_missing: bool = False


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


def _repair_marker_built_at_state(client: _Client) -> tuple[bool, bool]:
    rows = (
        client.execute(
            "SELECT 'table' AS kind FROM system.tables "
            "WHERE database = currentDatabase() "
            f"AND name = '{REPAIR_MARKER_TABLE}' "
            "UNION ALL "
            "SELECT 'column' AS kind FROM system.columns "
            "WHERE database = currentDatabase() "
            f"AND table = '{REPAIR_MARKER_TABLE}' "
            f"AND name = '{REPAIR_MARKER_BUILT_AT_COLUMN}'"
        )
        or []
    )
    kinds = {str(row.get("kind") or "") if isinstance(row, Mapping) else str(row[0] or "") for row in rows}
    return ("table" in kinds, "column" in kinds)


def ensure_repair_marker_built_at_column(
    client: _Client,
    *,
    apply: bool = False,
    emit: Callable[[str], object] = lambda line: sys.stdout.write(line + "\n"),
) -> tuple[bool, bool]:
    """Ensure ``built_at UInt64 DEFAULT 0`` exists on ``request_insight_hourly_v2_repair_marker``."""
    table_present, column_present = _repair_marker_built_at_state(client)
    if not table_present or column_present:
        return (False, False)
    if not apply:
        emit(
            f"would add column {REPAIR_MARKER_BUILT_AT_COLUMN} UInt64 DEFAULT 0 to {REPAIR_MARKER_TABLE} "
            "(dry run; add --apply)"
        )
        return (False, True)
    client.execute(REPAIR_MARKER_BUILT_AT_DDL)
    emit(f"ensured column {REPAIR_MARKER_BUILT_AT_COLUMN} on {REPAIR_MARKER_TABLE}")
    table_after, column_after = _repair_marker_built_at_state(client)
    still_missing = table_after and not column_after
    return (column_after, still_missing)


def run_mv_offload(
    client: _Client,
    *,
    apply: bool = False,
    emit: Callable[[str], object] = lambda line: sys.stdout.write(line + "\n"),
) -> MvOffloadResult:
    present = _list_present_mvs(client)
    dropped: tuple[str, ...] = ()
    remaining: tuple[str, ...] = present
    if not present:
        emit("no target materialized views present")
    elif not apply:
        for name in present:
            emit(f"would drop MaterializedView {name} (dry run; add --apply)")
    else:
        for name in present:
            client.execute(f"DROP VIEW IF EXISTS {name}")
            emit(f"dropped MaterializedView {name}")
        remaining = _list_present_mvs(client)
        dropped = tuple(name for name in present if name not in remaining)
    col_added, col_missing = ensure_repair_marker_built_at_column(client, apply=apply, emit=emit)
    return MvOffloadResult(
        present=present,
        dropped=dropped,
        remaining=remaining,
        applied=apply,
        repair_marker_built_at_added=col_added,
        repair_marker_built_at_missing=col_missing,
    )


def main(argv: Sequence[str] | None = None) -> int:
    parser = argparse.ArgumentParser(description=__doc__, formatter_class=argparse.RawDescriptionHelpFormatter)
    parser.add_argument("--apply", action="store_true", help="apply changes (default: dry run)")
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
    if args.apply and result.repair_marker_built_at_missing:
        sys.stderr.write(f"column {REPAIR_MARKER_BUILT_AT_COLUMN} still missing on {REPAIR_MARKER_TABLE}\n")
        return 1
    return 0


if __name__ == "__main__":
    raise SystemExit(main())
