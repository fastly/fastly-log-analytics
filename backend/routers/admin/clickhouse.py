"""ClickHouse replay admin endpoints."""

from __future__ import annotations

from typing import Any, Literal

import structlog
from fastapi import Depends, HTTPException, Query, Response
from fastapi.responses import JSONResponse

from backend import config
from backend.core import metadata
from backend.core.clickhouse import (
    CLICKHOUSE_SCHEMA_VERSION,
    FosArtifacts,
    PgManifest,
    full_rebuild,
    get_clickhouse_client,
    replay_unpublished,
    target_identity,
)
from backend.core.request_context import require_admin
from backend.high_scale.insights.rollup_migration import (
    durable_migration_status_snapshot as migration_status_snapshot,
)
from backend.models.admin import (
    ClickHouseReplayErrorResponse,
    ClickHouseReplayRequest,
    ClickHouseReplayResponse,
    ClickHouseStatusResponse,
)
from backend.models.common import ErrorDetail
from backend.utils.router_utils import load_service_config_or_503, make_error, require_service_id

from ._router import router

_struct_logger = structlog.get_logger(__name__)


@router.get(
    "/admin/clickhouse/status",
    response_model=ClickHouseStatusResponse,
    responses={503: {"model": ClickHouseStatusResponse}},
    dependencies=[Depends(require_admin)],
)
def api_clickhouse_status(
    response: Response,
    service_id: str | None = Query(default=None, max_length=128),
) -> Any:
    service_id = require_service_id(service_id)
    load_service_config_or_503(service_id)
    try:
        client = get_clickhouse_client()
        if client is None:
            return ClickHouseStatusResponse.with_telemetry(service_id=service_id, enabled=False, health="disabled")
        client.health()
        status = PgManifest(bounded=True).admin_status(service_id, target_identity(client))
        if status["schema_version"] != CLICKHOUSE_SCHEMA_VERSION:
            response.status_code = 503
            return ClickHouseStatusResponse.with_telemetry(
                service_id=service_id, enabled=True, health="unavailable", **status
            )
        return ClickHouseStatusResponse.with_telemetry(
            service_id=service_id,
            enabled=True,
            health="ok",
            insights_rollup_migration=migration_status_snapshot(service_id),
            **status,
        )
    except Exception as exc:
        _struct_logger.warning("clickhouse.admin_status", outcome="unavailable", error_kind=type(exc).__name__)
        response.status_code = 503
        return ClickHouseStatusResponse.with_telemetry(service_id=service_id, enabled=True, health="unavailable")


@router.post(
    "/admin/clickhouse/replay",
    response_model=ClickHouseReplayResponse,
    responses={503: {"model": ClickHouseReplayErrorResponse}},
    dependencies=[Depends(require_admin)],
)
def api_clickhouse_replay(req: ClickHouseReplayRequest) -> Any:
    cfg = load_service_config_or_503(req.service_id)
    if req.limit > 100:
        raise HTTPException(422, detail=make_error("invalid_replay_limit", "HTTP replay limit must be 1..100"))
    try:
        client = get_clickhouse_client()
        if client is None:
            raise HTTPException(409, detail=make_error("clickhouse_disabled", "ClickHouse prototype disabled"))
        store = PgManifest(bounded=True)
        target = target_identity(client)
        try:
            preview = store.replay_preview(
                req.service_id, dataset_id=req.dataset_id, generation=req.generation, target=target, limit=req.limit
            )
        except LookupError:
            raise HTTPException(
                404, detail=make_error("replay_not_found", "Replay reference not found for service")
            ) from None
        except ValueError:
            raise HTTPException(
                409,
                detail=make_error("replay_ineligible", "Replay reference expired, incompatible, or exceeds HTTP cap"),
            ) from None
        operation: Literal["rebuild", "resume"] = "rebuild" if req.dataset_id else "resume"
        reply = ClickHouseReplayResponse(
            service_id=req.service_id,
            dry_run=req.dry_run,
            operation=operation,
            generation=req.generation,
            limit=req.limit,
            **preview,
        )
        if req.dry_run:
            return reply
        objects = FosArtifacts(config.config_to_source(cfg))
        metadata.record_audit(
            req.service_id,
            event_type="clickhouse_replay",
            details={"action": operation, "phase": "requested", "limit": req.limit},
        )
        try:
            if req.dataset_id:
                result = full_rebuild(
                    req.service_id, req.dataset_id, loader=objects.load, limit=req.limit, store=store, client=client
                )
            else:
                if req.generation is None:
                    raise RuntimeError("req.generation is unexpectedly None")
                result = replay_unpublished(
                    req.service_id,
                    generation=req.generation,
                    loader=objects.load,
                    limit=req.limit,
                    store=store,
                    client=client,
                )
        except Exception:
            metadata.record_audit(
                req.service_id,
                event_type="clickhouse_replay",
                details={"action": operation, "phase": "failed", "limit": req.limit},
            )
            raise
        metadata.record_audit(
            req.service_id,
            event_type="clickhouse_replay",
            details={
                "action": operation,
                "phase": "completed",
                "attempted": result.attempted,
                "published": result.published,
                "activated": result.activated,
            },
        )
        reply.generation = result.generation
        reply.attempted = result.attempted
        reply.published = result.published
        reply.activated = result.activated
        return reply
    except HTTPException:
        raise
    except Exception as exc:
        _struct_logger.warning("clickhouse.admin_replay", outcome="unavailable", error_kind=type(exc).__name__)
        error = ClickHouseReplayErrorResponse(
            detail=ErrorDetail.model_validate(
                make_error("replay_unavailable", "ClickHouse replay unavailable; inspect status before retrying")
            )
        )
        return JSONResponse(status_code=503, content=error.model_dump(by_alias=True))
