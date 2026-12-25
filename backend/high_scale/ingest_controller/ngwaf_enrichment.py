"""NGWAF bot lookup, marking, and event enrichment for high-scale request ingest and replay."""

from __future__ import annotations

import json
import logging
from collections.abc import Iterable, Sequence
from typing import Any

logger = logging.getLogger("backend.high_scale.ingest_controller")

_NGWAF_ENRICHMENT_KEY = "_ngwaf_enrichment"


def _lookup_high_scale_ngwaf_bots_by_ids(waf_req_ids: Iterable[str]) -> dict[str, tuple[Any, Any, Any]]:
    ids = {str(w) for w in waf_req_ids if w}
    if not ids:
        return {}
    try:
        from backend.core.metadata import base as pg_connection

        pconn = pg_connection.get_pg_readonly_connection()
        try:
            placeholders = ",".join("%s" for _ in ids)
            cur = pconn.execute(
                f"SELECT waf_req_id, bot_name, category, wellknown_bot_name FROM ngwaf_bots WHERE waf_req_id IN ({placeholders})",
                list(ids),
            )
            rows = cur.fetchall()
        finally:
            pconn.close()
        return {
            (r["waf_req_id"] if isinstance(r, dict) else r[0]): (
                r["bot_name"] if isinstance(r, dict) else r[1],
                r["category"] if isinstance(r, dict) else r[2],
                r["wellknown_bot_name"] if isinstance(r, dict) else r[3],
            )
            for r in rows
        }
    except Exception:
        logger.warning("high-scale NGWAF bot enrichment failed", exc_info=True)
        return {}


def _lookup_high_scale_ngwaf_bots(events: Sequence[dict[str, Any]]) -> dict[str, tuple[Any, Any, Any]]:
    return _lookup_high_scale_ngwaf_bots_by_ids(str(e.get("waf_req_id")) for e in events if e.get("waf_req_id"))


def _apply_ngwaf_bot(event: dict[str, Any], name: Any, cat: Any, wk: Any) -> None:
    event["_ngwaf_bot_name"] = event["ngwaf_bot"] = name
    event["_ngwaf_bot_category"] = cat
    event["_ngwaf_wellknown_bot_name"] = wk
    event["ngwaf_bot_verification_state"] = "verified"
    if cat:
        event["ngwaf_bot_category"] = cat
    if wk:
        event["ngwaf_wellknown_bot"] = wk


def _apply_high_scale_ngwaf_bots(events: Sequence[dict[str, Any]], bot_map: dict[str, tuple[Any, Any, Any]]) -> None:
    if not bot_map:
        return
    for e in events:
        wid = str(e.get("waf_req_id")) if e.get("waf_req_id") else None
        if wid and wid in bot_map:
            _apply_ngwaf_bot(e, *bot_map[wid])


def _mark_ngwaf_enrichment(archive_rows: Sequence[dict[str, Any]], bot_map: dict[str, tuple[Any, Any, Any]]) -> None:
    """Record the bot lookup result in the archive so a publication retry reproduces the same enriched rows."""
    for row in archive_rows:
        if row.get("_record_kind") == "event" and row.get("waf_req_id"):
            bot = bot_map.get(str(row["waf_req_id"]))
            row[_NGWAF_ENRICHMENT_KEY] = json.dumps(list(bot) if bot is not None else [], separators=(",", ":"))


def _enrich_high_scale_ngwaf_bots(events: tuple[dict[str, Any], ...]) -> None:
    _apply_high_scale_ngwaf_bots(events, _lookup_high_scale_ngwaf_bots(events))
