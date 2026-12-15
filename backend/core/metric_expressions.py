"""Canonical SQL fragment builders and metric SQL expressions."""

from __future__ import annotations

from collections.abc import Collection


def coalesce(expr: str, default: str) -> str:
    return f"COALESCE({expr}, {default})"


def sum_or_zero(expr: str, *, zero: str = "0", where: str | None = None) -> str:
    agg = f"SUM({expr})" if where is None else f"SUM({expr}) FILTER (WHERE {where})"
    return coalesce(agg, zero)


def column_or_default(actual_cols: Collection[str], col: str, default: str, *, cast: str | None = None) -> str:
    if col not in actual_cols:
        return default
    ref = f'"{col}"' if cast is None else f'CAST("{col}" AS {cast})'
    return coalesce(ref, default)


def origin_latency_us(
    actual_cols: Collection[str] | str,
    cols_set: Collection[str] | None = None,
    table_alias: str | None = None,
    *,
    absent: str | None = "NULL",
) -> str | None:
    if isinstance(actual_cols, str) and cols_set is not None:
        col_name = actual_cols
        prefix = f"{table_alias}." if table_alias else ""
        has_us = col_name in cols_set
        has_ms = f"{col_name}_ms" in cols_set
        if has_us and has_ms:
            return f'COALESCE({prefix}"{col_name}", {prefix}"{col_name}_ms" * 1000.0)'
        if has_ms:
            return f'({prefix}"{col_name}_ms" * 1000.0)'
        if has_us:
            return f'{prefix}"{col_name}"'
        if col_name == "ottfb" and "ttfb" in cols_set:
            return f'({prefix}"ttfb" * 1000000.0)'
        return absent

    has_ottfb, has_ttfb = "ottfb" in actual_cols, "ttfb" in actual_cols
    if has_ottfb and has_ttfb:
        return 'COALESCE("ottfb", "ttfb" * 1000000.0)'
    if has_ottfb:
        return '"ottfb"'
    if has_ttfb:
        return '"ttfb" * 1000000.0'
    return absent
