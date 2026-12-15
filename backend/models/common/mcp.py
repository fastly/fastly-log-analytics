from typing import Any, Literal

from pydantic import BaseModel


class McpError(BaseModel):
    code: int
    message: str
    data: Any | None = None


class McpJsonRpcRequest(BaseModel):
    jsonrpc: Literal["2.0"] = "2.0"
    method: str
    params: dict[str, Any] | None = None
    id: str | int | None = None


class McpJsonRpcResponse(BaseModel):
    jsonrpc: Literal["2.0"] = "2.0"
    result: Any | None = None
    error: McpError | None = None
    id: str | int | None = None


class McpToolInfo(BaseModel):
    name: str
    description: str
    inputSchema: dict[str, Any]
    readOnlyHint: bool = True
    destructiveHint: bool = False
