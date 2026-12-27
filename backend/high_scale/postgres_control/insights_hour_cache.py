"""Durable PostgreSQL backing for finished-hour High-Scale insights history entries."""

from __future__ import annotations

import json
import logging
from collections.abc import Mapping, Sequence
from datetime import UTC, datetime
from typing import Any

from backend.core.metadata.base import get_pg_pool, is_postgres

logger = logging.getLogger("backend.high_scale.postgres_control.insights_hour_cache")

_POOL_TIMEOUT_SECONDS = 2.0

_SELECT_SQL = (
    "SELECT hour_epoch, empty, row_count, batch_checksum, earliest, hour_total, "
    "min_sample_prob, invalid_status, captured, insight_mask, requests, minute_slices, coverage_shapes_sig "
    "FROM high_scale_insights_hour_history "
    "WHERE service_id = %s AND del_gen = %s AND table_name = %s AND hour_epoch = ANY(%s)"
)

_UPSERT_SQL = (
    "INSERT INTO high_scale_insights_hour_history ("
    "service_id, del_gen, table_name, hour_epoch, empty, row_count, batch_checksum, "
    "earliest, hour_total, min_sample_prob, invalid_status, captured, insight_mask, "
    "requests, updated_at"
    ") VALUES ("
    "%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, clock_timestamp()"
    ") "
    "ON CONFLICT (service_id, del_gen, table_name, hour_epoch) DO UPDATE SET "
    "empty = EXCLUDED.empty, "
    "row_count = EXCLUDED.row_count, "
    "batch_checksum = EXCLUDED.batch_checksum, "
    "earliest = EXCLUDED.earliest, "
    "hour_total = EXCLUDED.hour_total, "
    "min_sample_prob = EXCLUDED.min_sample_prob, "
    "invalid_status = EXCLUDED.invalid_status, "
    "captured = EXCLUDED.captured, "
    "insight_mask = EXCLUDED.insight_mask, "
    "requests = EXCLUDED.requests, "
    "coverage_shapes_sig = CASE "
    "WHEN high_scale_insights_hour_history.empty = EXCLUDED.empty "
    "AND high_scale_insights_hour_history.requests = EXCLUDED.requests "
    "AND high_scale_insights_hour_history.row_count IS NOT DISTINCT FROM EXCLUDED.row_count "
    "AND high_scale_insights_hour_history.batch_checksum IS NOT DISTINCT FROM EXCLUDED.batch_checksum "
    "THEN high_scale_insights_hour_history.coverage_shapes_sig "
    "ELSE NULL "
    "END, "
    "minute_slices = CASE "
    "WHEN high_scale_insights_hour_history.empty = EXCLUDED.empty "
    "AND high_scale_insights_hour_history.requests = EXCLUDED.requests "
    "AND high_scale_insights_hour_history.row_count IS NOT DISTINCT FROM EXCLUDED.row_count "
    "AND high_scale_insights_hour_history.batch_checksum IS NOT DISTINCT FROM EXCLUDED.batch_checksum "
    "THEN high_scale_insights_hour_history.minute_slices "
    "ELSE NULL "
    "END, "
    "updated_at = clock_timestamp()"
)


_UPDATE_COVERAGE_SHAPES_SIG_SQL = (
    "UPDATE high_scale_insights_hour_history "
    "SET coverage_shapes_sig = %s, updated_at = clock_timestamp() "
    "WHERE service_id = %s AND del_gen = %s AND table_name = %s AND hour_epoch = %s "
    "AND NOT empty AND row_count = %s AND batch_checksum = %s"
)

_UPDATE_MINUTE_SLICES_SQL = (
    "UPDATE high_scale_insights_hour_history "
    "SET minute_slices = %s::jsonb, updated_at = clock_timestamp() "
    "WHERE service_id = %s AND del_gen = %s AND table_name = %s AND hour_epoch = %s "
    "AND NOT empty AND requests = %s AND row_count = %s AND batch_checksum = %s"
)

_DELETE_SERVICE_SQL = "DELETE FROM high_scale_insights_hour_history WHERE service_id = %s"
_DELETE_ALL_SQL = "DELETE FROM high_scale_insights_hour_history"


def _col(row: Mapping[str, Any] | Sequence[Any], key: str, index: int) -> Any:
    return row[key] if isinstance(row, Mapping) else row[index]


def _parse_utc_dt(value: Any) -> datetime | None:
    if isinstance(value, datetime):
        return value.replace(tzinfo=UTC) if value.tzinfo is None else value.astimezone(UTC)
    if isinstance(value, str) and value.strip():
        try:
            dt = datetime.fromisoformat(value.strip().replace("Z", "+00:00"))
        except ValueError:
            return None
        return dt.replace(tzinfo=UTC) if dt.tzinfo is None else dt.astimezone(UTC)
    return None


def _short_err(exc: Exception) -> str:
    msg = str(exc).splitlines()
    return msg[0][:200] if msg else ""


def load_insights_hour_history(
    service_id: str,
    del_gen: int,
    table_name: str,
    hours: Sequence[int],
) -> dict[int, dict[str, Any]]:
    """Load persisted hour-history rows keyed by UTC hour epoch; returns {} when PG is unset or fails."""
    hour_list = [int(h) for h in hours]
    if not hour_list or not is_postgres():
        return {}
    try:
        with get_pg_pool().connection(timeout=_POOL_TIMEOUT_SECONDS) as conn:
            rows = conn.execute(_SELECT_SQL, (service_id, int(del_gen), table_name, hour_list)).fetchall()
    except Exception as exc:
        logger.warning(
            "insights hour-history pg read failed service_id=%s del_gen=%s table=%s hours=%d err_type=%s err=%s",
            service_id,
            del_gen,
            table_name,
            len(hour_list),
            type(exc).__name__,
            _short_err(exc),
        )
        return {}
    loaded: dict[int, dict[str, Any]] = {}
    for row in rows:
        hour_epoch = int(_col(row, "hour_epoch", 0))
        empty = bool(_col(row, "empty", 1))
        requests = int(_col(row, "requests", 10))
        if empty:
            loaded[hour_epoch] = {"empty": True, "requests": requests}
            continue
        raw_checksum = _col(row, "batch_checksum", 3)
        raw_prob = _col(row, "min_sample_prob", 6)
        raw_invalid = _col(row, "invalid_status", 7)
        raw_slices = row.get("minute_slices") if isinstance(row, Mapping) else (row[11] if len(row) > 11 else None)
        if isinstance(raw_slices, str) and raw_slices.strip():
            try:
                raw_slices = json.loads(raw_slices)
            except ValueError:
                raw_slices = None
        entry: dict[str, Any] = {
            "empty": False,
            "row_count": int(_col(row, "row_count", 2) or 0),
            "batch_checksum": str(raw_checksum) if raw_checksum is not None else "0",
            "earliest": _parse_utc_dt(_col(row, "earliest", 4)),
            "hour_total": float(_col(row, "hour_total", 5) or 0.0),
            "min_sample_prob": float(raw_prob) if raw_prob is not None else 1.0,
            "invalid_status": int(raw_invalid) if raw_invalid is not None else None,
            "captured": int(_col(row, "captured", 8) or 0),
            "insight_mask": int(_col(row, "insight_mask", 9) or 0),
            "requests": requests,
        }
        if isinstance(raw_slices, list):
            entry["minute_slices"] = raw_slices
        raw_sig = row.get("coverage_shapes_sig") if isinstance(row, Mapping) else (row[12] if len(row) > 12 else None)
        if isinstance(raw_sig, str) and raw_sig:
            entry["coverage_shapes_sig"] = raw_sig
        loaded[hour_epoch] = entry
    return loaded


def store_insights_hour_history(
    service_id: str,
    del_gen: int,
    table_name: str,
    entries: Mapping[int, Mapping[str, Any]],
) -> None:
    """Best-effort upsert of finished hour-history entries; logs and returns on PG failure."""
    if not entries or not is_postgres():
        return
    params: list[tuple[Any, ...]] = []
    slice_params: list[tuple[Any, ...]] = []
    for hour_epoch, entry in sorted(entries.items()):
        requests = int(entry["requests"])
        empty = bool(entry.get("empty"))
        if empty:
            params.append(
                (
                    service_id,
                    int(del_gen),
                    table_name,
                    int(hour_epoch),
                    True,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    None,
                    requests,
                )
            )
            continue
        raw_checksum = entry.get("batch_checksum")
        raw_prob = entry.get("min_sample_prob")
        raw_invalid = entry.get("invalid_status")
        row_count = int(entry.get("row_count") or 0)
        batch_checksum = str(raw_checksum) if raw_checksum is not None else "0"
        params.append(
            (
                service_id,
                int(del_gen),
                table_name,
                int(hour_epoch),
                False,
                row_count,
                batch_checksum,
                _parse_utc_dt(entry.get("earliest")),
                float(entry.get("hour_total") or 0.0),
                float(raw_prob) if raw_prob is not None else 1.0,
                int(raw_invalid) if raw_invalid is not None else None,
                int(entry.get("captured") or 0),
                int(entry.get("insight_mask") or 0),
                requests,
            )
        )
        raw_slices = entry.get("minute_slices")
        if isinstance(raw_slices, list) and raw_slices:
            slice_params.append(
                (
                    json.dumps(raw_slices),
                    service_id,
                    int(del_gen),
                    table_name,
                    int(hour_epoch),
                    requests,
                    row_count,
                    batch_checksum,
                )
            )
    try:
        with get_pg_pool().connection(timeout=_POOL_TIMEOUT_SECONDS) as conn:
            with conn.transaction(), conn.cursor() as cur:
                cur.executemany(_UPSERT_SQL, params)
                if slice_params:
                    cur.executemany(_UPDATE_MINUTE_SLICES_SQL, slice_params)
    except Exception as exc:
        logger.warning(
            "insights hour-history pg write failed service_id=%s del_gen=%s table=%s hours=%d err_type=%s err=%s",
            service_id,
            del_gen,
            table_name,
            len(params),
            type(exc).__name__,
            _short_err(exc),
        )


def delete_insights_hour_history(service_id: str) -> int:
    """Best-effort delete of persisted hour-history rows for one service (or all when empty)."""
    if not is_postgres():
        return 0
    try:
        with get_pg_pool().connection(timeout=_POOL_TIMEOUT_SECONDS) as conn:
            if service_id:
                cur = conn.execute(_DELETE_SERVICE_SQL, (service_id,))
            else:
                cur = conn.execute(_DELETE_ALL_SQL)
            return max(int(cur.rowcount or 0), 0)
    except Exception as exc:
        logger.warning(
            "insights hour-history pg delete failed service_id=%s err_type=%s err=%s",
            service_id,
            type(exc).__name__,
            _short_err(exc),
        )
        return 0


def store_coverage_shapes_sig(
    service_id: str,
    del_gen: int,
    table_name: str,
    hour_epoch: int,
    row_count: int,
    batch_checksum: str,
    sig: str | None,
) -> None:
    if not is_postgres():
        return
    try:
        with get_pg_pool().connection(timeout=_POOL_TIMEOUT_SECONDS) as conn:
            with conn.transaction(), conn.cursor() as cur:
                cur.execute(
                    _UPDATE_COVERAGE_SHAPES_SIG_SQL,
                    (sig, service_id, int(del_gen), table_name, int(hour_epoch), row_count, batch_checksum),
                )
    except Exception as exc:
        logger.warning(
            "coverage_shapes_sig pg write failed service_id=%s hour_epoch=%s err_type=%s err=%s",
            service_id,
            hour_epoch,
            type(exc).__name__,
            _short_err(exc),
        )
