"""Pure Fastly Object Storage (FOS) access-key CRUD without CLI styling."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

from backend.core.fastly.client import fastly


def find_fos_key(description: str, token: str, *, call: Callable[..., Any] = fastly) -> dict | None:
    try:
        resp = call("GET", "/resources/object-storage/access-keys", token=token)
        for key in resp.get("data", []):
            if key.get("description") == description:
                return key
    except RuntimeError:
        pass
    return None


def ensure_fos_access_key(
    description: str,
    state: dict,
    token: str,
    *,
    permission: str = "read-write-objects",
    buckets: list[str] | None = None,
    call: Callable[..., Any] = fastly,
    find_fn: Callable[[str, str], dict | None] | None = None,
    on_phase: Callable[[str, str], None] | None = None,
) -> dict[str, Any]:
    """Create an FOS access key and return ``{id, access_key, secret_key}``."""
    lookup = find_fn or (lambda desc, tok: find_fos_key(desc, tok, call=call))
    existing = lookup(description, token)
    if existing:
        if description.startswith("fos-log-analysis-"):
            if on_phase is not None:
                on_phase("recreating", description)
            call(
                "DELETE",
                f"/resources/object-storage/access-keys/{existing['access_key']}",
                token=token,
                expect_empty=True,
            )
        else:
            raise RuntimeError("FOS access key exists and is not managed by this tool.")
    if on_phase is not None:
        on_phase("creating", permission)
    payload: dict[str, Any] = {"permission": permission, "description": description}
    if buckets:
        payload["buckets"] = buckets
    key = call("POST", "/resources/object-storage/access-keys", payload, token=token)
    if on_phase is not None:
        on_phase("created", key["access_key"])
    return {"id": key["access_key"], "access_key": key["access_key"], "secret_key": key["secret_key"]}
