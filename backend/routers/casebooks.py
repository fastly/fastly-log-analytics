import json
import time
import uuid
from typing import Any

from fastapi import APIRouter, Depends, HTTPException, Request

from backend.core.request_context import RequestContext, build_request_context, require_admin
from backend.core.share_db import apply_pii_policy, is_saved_view_pii_key, mask_ip_values, scrub_ip_text
from backend.models.common import DEFAULT_ERROR_RESPONSES, Casebook, CasebookCreate, CasebookUpdate, OkResponse
from backend.repositories import casebooks as repo
from backend.utils.auth import mask_ips_for
from backend.utils.router_utils import make_error

router = APIRouter(prefix="/api/casebooks", tags=["casebooks"], responses=DEFAULT_ERROR_RESPONSES)

_CASEBOOK_EXTRA_PII_KEYS: frozenset[str] = frozenset(
    {
        "ip",
        "client_ip",
        "c_ip",
        "oip",
        "origin_ip",
        "xff",
        "x_forwarded_for",
        "edge_sid",
        "cookie_session",
        "cid",
        "client_id",
        "session_id",
        "sid",
        "cmcd_sid",
        "cmcd_cid",
    }
)


def _scrub_casebook_value(obj: Any) -> Any:
    if isinstance(obj, dict):
        out: dict[str, Any] = {}
        for k, v in obj.items():
            kl = str(k).strip().lower()
            if kl in _CASEBOOK_EXTRA_PII_KEYS or is_saved_view_pii_key(str(k)):
                out[k] = "[REDACTED_PII]"
            else:
                out[k] = _scrub_casebook_value(v)
        return apply_pii_policy(out, {"mask_ips": True})
    if isinstance(obj, list):
        return [_scrub_casebook_value(item) for item in obj]
    if isinstance(obj, str):
        return scrub_ip_text(obj)
    return obj


def _scrub_json_or_text(raw: str) -> str:
    if not raw:
        return raw
    try:
        parsed = json.loads(raw)
    except (ValueError, TypeError):
        return scrub_ip_text(raw)
    scrubbed = mask_ip_values(_scrub_casebook_value(parsed))
    return scrub_ip_text(json.dumps(scrubbed, separators=(",", ":")))


def _mask_casebook(cb: Casebook) -> Casebook:
    return cb.model_copy(
        update={
            "title": scrub_ip_text(cb.title),
            "summary": scrub_ip_text(cb.summary),
            "pinned_charts": _scrub_json_or_text(cb.pinned_charts),
            "bubbleup_diffs": _scrub_json_or_text(cb.bubbleup_diffs),
            "patterns": _scrub_json_or_text(cb.patterns),
            "sample_req_ids": _scrub_json_or_text(cb.sample_req_ids),
            "hypotheses": _scrub_json_or_text(cb.hypotheses),
            "unknowns": _scrub_json_or_text(cb.unknowns),
            "coverage": scrub_ip_text(cb.coverage),
            "limitation": scrub_ip_text(cb.limitation),
        }
    )


def _require_casebook_admin(request: Request, ctx: RequestContext) -> None:
    if ctx.analyst_session is not None:
        raise HTTPException(
            status_code=403,
            detail=make_error("role_not_authorized", "Analyst sessions cannot modify casebooks"),
        )
    require_admin(request)


@router.get("", response_model=list[Casebook])
def list_casebooks(
    ctx: RequestContext = Depends(build_request_context),
):
    is_masked = mask_ips_for(ctx.analyst_session)
    out = repo.list_casebooks(ctx.service_id)
    return [_mask_casebook(cb) for cb in out] if is_masked else out


@router.post("", response_model=Casebook)
def create_casebook(
    req: CasebookCreate,
    request: Request,
    ctx: RequestContext = Depends(build_request_context),
):
    _require_casebook_admin(request, ctx)
    if req.service_id != ctx.service_id:
        raise HTTPException(
            status_code=400,
            detail=make_error("service_id_mismatch", "Casebook service_id does not match active service"),
        )

    new_id = str(uuid.uuid4())
    now = time.time()

    cb = Casebook(
        id=new_id,
        service_id=ctx.service_id,
        title=req.title,
        summary=req.summary,
        status=req.status,
        pinned_charts=req.pinned_charts,
        bubbleup_diffs=req.bubbleup_diffs,
        patterns=req.patterns,
        sample_req_ids=req.sample_req_ids,
        hypotheses=req.hypotheses,
        unknowns=req.unknowns,
        confidence=req.confidence,
        coverage=req.coverage,
        limitation=req.limitation,
        created_by="admin",
        created_at=now,
        updated_at=now,
    )
    return repo.insert_casebook(cb)


@router.get("/{casebook_id}", response_model=Casebook)
def get_casebook(
    casebook_id: str,
    ctx: RequestContext = Depends(build_request_context),
):
    is_masked = mask_ips_for(ctx.analyst_session)
    cb = repo.get_casebook(ctx.service_id, casebook_id)
    if cb is None:
        raise HTTPException(status_code=404, detail=make_error("not_found", "Casebook not found"))
    return _mask_casebook(cb) if is_masked else cb


@router.patch("/{casebook_id}", response_model=Casebook)
def update_casebook(
    casebook_id: str,
    req: CasebookUpdate,
    request: Request,
    ctx: RequestContext = Depends(build_request_context),
):
    _require_casebook_admin(request, ctx)

    field_updates: dict[str, object] = {}
    for field in (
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
    ):
        val = getattr(req, field)
        if val is not None:
            field_updates[field] = val

    cb = repo.update_casebook_fields(ctx.service_id, casebook_id, field_updates, time.time())
    if cb is None:
        raise HTTPException(status_code=404, detail=make_error("not_found", "Casebook not found"))
    return cb


@router.delete("/{casebook_id}", response_model=OkResponse)
def delete_casebook(
    casebook_id: str,
    request: Request,
    ctx: RequestContext = Depends(build_request_context),
):
    _require_casebook_admin(request, ctx)
    if not repo.delete_casebook_row(ctx.service_id, casebook_id):
        raise HTTPException(status_code=404, detail=make_error("not_found", "Casebook not found"))
    return OkResponse()
