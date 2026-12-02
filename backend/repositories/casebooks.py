"""Postgres persistence repository for incident casebooks."""

from __future__ import annotations

from typing import Any

from backend.core.metadata import pg_pool
from backend.models.common import Casebook


def _row_to_casebook(row: Any) -> Casebook:
    return Casebook(
        id=row[0],
        service_id=row[1],
        title=row[2],
        summary=row[3],
        status=row[4],
        pinned_charts=row[5],
        bubbleup_diffs=row[6],
        patterns=row[7],
        sample_req_ids=row[8],
        hypotheses=row[9],
        unknowns=row[10],
        confidence=row[11],
        coverage=row[12],
        limitation=row[13],
        created_by=row[14],
        created_at=row[15],
        updated_at=row[16],
    )


def list_casebooks(service_id: str) -> list[Casebook]:
    with pg_pool.get_con(service_id) as con:
        rows = con.execute(
            """
            SELECT id, service_id, title, summary, status, pinned_charts, bubbleup_diffs,
                   patterns, sample_req_ids, hypotheses, unknowns, confidence, coverage,
                   limitation, created_by, created_at, updated_at
            FROM incident_casebooks
            WHERE service_id = ?
            ORDER BY updated_at DESC, created_at DESC, id DESC
            """,
            [service_id],
        ).fetchall()
        return [_row_to_casebook(r) for r in rows]


def get_casebook(service_id: str, casebook_id: str) -> Casebook | None:
    with pg_pool.get_con(service_id) as con:
        rows = con.execute(
            """
            SELECT id, service_id, title, summary, status, pinned_charts, bubbleup_diffs,
                   patterns, sample_req_ids, hypotheses, unknowns, confidence, coverage,
                   limitation, created_by, created_at, updated_at
            FROM incident_casebooks
            WHERE id = ? AND service_id = ?
            """,
            [casebook_id, service_id],
        ).fetchall()
        return _row_to_casebook(rows[0]) if rows else None


def insert_casebook(cb: Casebook) -> Casebook:
    with pg_pool.get_con(cb.service_id) as con:
        con.execute(
            """
            INSERT INTO incident_casebooks (
                id, service_id, title, summary, status, pinned_charts, bubbleup_diffs,
                patterns, sample_req_ids, hypotheses, unknowns, confidence, coverage,
                limitation, created_by, created_at, updated_at
            ) VALUES (?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?, ?)
            """,
            [
                cb.id,
                cb.service_id,
                cb.title,
                cb.summary,
                cb.status,
                cb.pinned_charts,
                cb.bubbleup_diffs,
                cb.patterns,
                cb.sample_req_ids,
                cb.hypotheses,
                cb.unknowns,
                cb.confidence,
                cb.coverage,
                cb.limitation,
                cb.created_by,
                cb.created_at,
                cb.updated_at,
            ],
        )
        con.commit()
    return cb


def update_casebook_fields(
    service_id: str,
    casebook_id: str,
    field_updates: dict[str, Any],
    updated_at: float,
) -> Casebook | None:
    allowed = (
        "title",
        "summary",
        "status",
        "pinned_charts",
        "bubbleup_diffs",
        "patterns",
        "sample_req_ids",
        "hypotheses",
        "unknowns",
        "confidence",
        "coverage",
        "limitation",
    )
    updates: list[str] = []
    params: list[Any] = []
    for field in allowed:
        if field in field_updates:
            updates.append(f"{field} = ?")
            params.append(field_updates[field])

    with pg_pool.get_con(service_id) as con:
        row = con.execute(
            "SELECT id FROM incident_casebooks WHERE id = ? AND service_id = ?",
            [casebook_id, service_id],
        ).fetchone()
        if not row:
            return None
        if updates:
            updates.append("updated_at = ?")
            params.append(updated_at)
            params.extend([casebook_id, service_id])
            con.execute(
                f"UPDATE incident_casebooks SET {', '.join(updates)} WHERE id = ? AND service_id = ?",
                params,
            )
            con.commit()
    return get_casebook(service_id, casebook_id)


def delete_casebook_row(service_id: str, casebook_id: str) -> bool:
    with pg_pool.get_con(service_id) as con:
        row = con.execute(
            "SELECT id FROM incident_casebooks WHERE id = ? AND service_id = ?",
            [casebook_id, service_id],
        ).fetchone()
        if not row:
            return False
        con.execute(
            "DELETE FROM incident_casebooks WHERE id = ? AND service_id = ?",
            [casebook_id, service_id],
        )
        con.commit()
        return True
