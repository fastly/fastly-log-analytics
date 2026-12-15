from fastapi import APIRouter, HTTPException, Request

from backend.mcp.server import handle_mcp_request
from backend.models.common import DEFAULT_ERROR_RESPONSES
from backend.models.common.mcp import McpJsonRpcRequest, McpJsonRpcResponse
from backend.utils.auth import analyst_allowed_services, mask_ips_for
from backend.utils.router_utils import make_error

router = APIRouter(responses=DEFAULT_ERROR_RESPONSES)


@router.post("/api/mcp", response_model=McpJsonRpcResponse)
def mcp_endpoint(req: McpJsonRpcRequest, request: Request) -> McpJsonRpcResponse:
    try:
        analyst_session = getattr(request.state, "analyst_session", None)
        is_admin = analyst_session is None
        mask_ips = mask_ips_for(analyst_session)
        allowed_services = analyst_allowed_services(request)
        response = handle_mcp_request(
            req,
            mask_ips=mask_ips,
            allowed_services=allowed_services,
            is_admin=is_admin,
            analyst_session=analyst_session,
        )
        return response
    except Exception:
        raise HTTPException(status_code=500, detail=make_error("internal_error", "Internal server error"))
