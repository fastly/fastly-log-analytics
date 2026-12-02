"""Alert-rule CRUD against the Postgres metadata store."""

from __future__ import annotations

import json
import uuid
from typing import Annotated, Any

from fastapi import HTTPException
from pydantic import BaseModel, BeforeValidator, ConfigDict, Field

from backend.core.metadata.admin_state import _JsonList, _JsonOptList
from backend.core.metadata.pg_pool import get_con

_ALERT_COLUMNS = (
    "id, service_id, name, category, metric, evaluation_type, operator, threshold, "
    "window_min, comparison_period_min, status_codes, webhook_url, enabled, "
    "is_alerting, last_triggered_at, last_evaluated_at, created_at, evaluation_scope, "
    "channels_json, zscore_threshold, baseline_period_days, alert_type, config_json"
)


def _coerce_json_opt_dict(v: Any) -> dict[str, Any] | None:
    if v is None or v == "":
        return None
    if isinstance(v, (str, bytes)):
        parsed = json.loads(v)
        return parsed if isinstance(parsed, dict) else None
    return dict(v) if isinstance(v, dict) else None


_JsonOptDict = Annotated[dict[str, Any] | None, BeforeValidator(_coerce_json_opt_dict)]


class _AlertRowModel(BaseModel):
    model_config = ConfigDict(extra="ignore", populate_by_name=True)

    id: Any = None
    service_id: Any = None
    name: Any = None
    category: Any = None
    metric: Any = None
    evaluation_type: Any = None
    operator: Any = None
    threshold: Any = None
    window_min: Any = None
    comparison_period_min: Any = None
    status_codes: _JsonOptList = None
    webhook_url: Any = None
    enabled: bool = False
    is_alerting: bool = False
    last_triggered_at: Any = None
    last_evaluated_at: Any = None
    created_at: Any = None
    evaluation_scope: Annotated[str, BeforeValidator(lambda v: str(v) if v else "all")] = "all"
    channels: _JsonList = Field(default_factory=list, validation_alias="channels_json")
    zscore_threshold: Any = None
    baseline_period_days: Any = None
    alert_type: Annotated[str, BeforeValidator(lambda v: str(v) if v else "standard")] = "standard"
    config: _JsonOptDict = Field(default=None, validation_alias="config_json")


def _row_to_alert(r: Any) -> dict:
    return _AlertRowModel.model_validate(dict(r)).model_dump()


def _select_alerts_query(where: str = "", *, limit: bool = False) -> str:
    suffix = " LIMIT ?" if limit else ""
    return f"SELECT {_ALERT_COLUMNS} FROM alerts{where} ORDER BY created_at DESC{suffix}"


def list_alerts(service_id: str, filter_service_id: str | None = None) -> list[dict]:
    """Return all alerts, optionally filtered by service_id."""
    con = get_con(service_id)
    where = " WHERE service_id = ?" if filter_service_id else ""
    params: list = [filter_service_id] if filter_service_id else []
    rows = con.execute(_select_alerts_query(where), params).fetchall()
    return [_row_to_alert(r) for r in rows]


def list_alerts_cross_service(service_ids: list[str], limit: int = 500) -> list[dict]:
    """Return the globally-newest ``limit`` alerts across all given services,
    sorted by ``created_at DESC``.
    """
    if not service_ids:
        return []

    con = get_con(service_ids[0])
    placeholders = ", ".join("?" for _ in service_ids)
    query = _select_alerts_query(f" WHERE service_id IN ({placeholders})", limit=True)
    rows = con.execute(query, [*service_ids, limit]).fetchall()
    return [_row_to_alert(r) for r in rows]


def count_alerts(service_id: str) -> int:
    """Return total number of alerts (enabled + disabled) for a service."""
    con = get_con(service_id)
    row = con.execute("SELECT count(*) AS n FROM alerts WHERE service_id = ?", (service_id,)).fetchone()
    return int(row["n"]) if row else 0


def save_alert(service_id: str, alert) -> dict:
    """Insert or update an alert. Returns {id, status}."""
    con = get_con(service_id)
    alert_id = alert.id or str(uuid.uuid4())
    existing = con.execute("SELECT service_id FROM alerts WHERE id = ?", (alert_id,)).fetchone()
    if existing is not None and str(existing["service_id"]) != str(service_id):
        raise HTTPException(
            status_code=409,
            detail={"error": "conflict", "message": "Alert ID belongs to another service."},
        )
    alert_type = getattr(alert, "alert_type", None) or "standard"
    config = getattr(alert, "config", None)
    config_json = json.dumps(config) if isinstance(config, dict) else None
    metric = alert.metric or ("5xx_rate" if alert_type == "slo_burn" else "requests")
    operator = alert.operator or ">"
    threshold = float(alert.threshold) if alert.threshold is not None else 0.0
    window_min = float(alert.window_min) if alert.window_min is not None else 5.0
    con.execute(
        """
        INSERT INTO alerts (id, service_id, name, category, metric, evaluation_type,
            operator, threshold, window_min, comparison_period_min, status_codes,
            webhook_url, enabled, evaluation_scope, channels_json, zscore_threshold,
            baseline_period_days, alert_type, config_json)
        VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
        ON CONFLICT(id) DO UPDATE SET
            name = excluded.name,
            category = excluded.category,
            metric = excluded.metric,
            evaluation_type = excluded.evaluation_type,
            operator = excluded.operator,
            threshold = excluded.threshold,
            window_min = excluded.window_min,
            comparison_period_min = excluded.comparison_period_min,
            status_codes = excluded.status_codes,
            webhook_url = excluded.webhook_url,
            enabled = excluded.enabled,
            evaluation_scope = excluded.evaluation_scope,
            channels_json = excluded.channels_json,
            zscore_threshold = excluded.zscore_threshold,
            baseline_period_days = excluded.baseline_period_days,
            alert_type = excluded.alert_type,
            config_json = excluded.config_json
        """,
        (
            alert_id,
            service_id,
            alert.name,
            alert.category,
            metric,
            alert.evaluation_type,
            operator,
            threshold,
            window_min,
            alert.comparison_period_min,
            json.dumps(alert.status_codes) if alert.status_codes else None,
            alert.webhook_url,
            1 if alert.enabled else 0,
            alert.evaluation_scope,
            json.dumps([c if isinstance(c, dict) else c.model_dump() for c in alert.channels])
            if alert.channels
            else "[]",
            alert.zscore_threshold,
            alert.baseline_period_days,
            alert_type,
            config_json,
        ),
    )
    con.commit()
    return {"id": alert_id, "status": "success"}


def _mutate_alert_for_service(service_id: str, alert_id: str, sql: str, params: tuple[Any, ...]) -> str | None:
    con = get_con(service_id)
    row = con.execute(
        "SELECT service_id FROM alerts WHERE id = ? AND service_id = ?", (alert_id, service_id)
    ).fetchone()
    con.execute(sql, params)
    con.commit()
    return row["service_id"] if row else None


def toggle_alert(service_id: str, alert_id: str, enabled: bool) -> dict:
    found_svc = _mutate_alert_for_service(
        service_id,
        alert_id,
        "UPDATE alerts SET enabled = ? WHERE id = ? AND service_id = ?",
        (1 if enabled else 0, alert_id, service_id),
    )
    return {"id": alert_id, "status": "success", "service_id": found_svc}


def delete_alert(service_id: str, alert_id: str) -> dict:
    found_svc = _mutate_alert_for_service(
        service_id,
        alert_id,
        "DELETE FROM alerts WHERE id = ? AND service_id = ?",
        (alert_id, service_id),
    )
    return {"status": "success", "service_id": found_svc}


def update_alert_evaluation_state(
    service_id: str,
    alert_id: str,
    *,
    is_alerting: bool,
    evaluated_at: str | None = None,
    triggered_ts: str | None = None,
) -> None:
    from datetime import UTC, datetime

    con = get_con(service_id)
    eval_ts = evaluated_at or datetime.now(UTC).isoformat()
    if is_alerting:
        trig_ts = triggered_ts or eval_ts
        con.execute(
            "UPDATE alerts SET is_alerting = 1, last_triggered_at = ?, last_evaluated_at = ? "
            "WHERE id = ? AND service_id = ?",
            (trig_ts, eval_ts, alert_id, service_id),
        )
    else:
        con.execute(
            "UPDATE alerts SET is_alerting = 0, last_evaluated_at = ? WHERE id = ? AND service_id = ?",
            (eval_ts, alert_id, service_id),
        )
    con.commit()


def update_alert_last_triggered(service_id: str, alert_id: str, triggered_ts: str | None = None) -> None:
    update_alert_evaluation_state(
        service_id,
        alert_id,
        is_alerting=True,
        triggered_ts=triggered_ts,
    )
