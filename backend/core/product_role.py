"""Canonical product roles shared by High-Scale request, session, and wire models."""

from __future__ import annotations

from enum import StrEnum
from typing import Any


class ProductRole(StrEnum):
    ADMIN = "admin"
    ANALYST = "analyst"
    ANALYST_MASKED = "analyst_masked"


INVITABLE_PRODUCT_ROLES = frozenset({ProductRole.ANALYST, ProductRole.ANALYST_MASKED})


def legacy_analyst_role(pii_policy: object) -> ProductRole:
    if pii_policy is None:
        return ProductRole.ANALYST
    if not isinstance(pii_policy, dict) or not isinstance(pii_policy.get("mask_ips", False), bool):
        raise ValueError("legacy pii_policy.mask_ips must be a boolean")
    return ProductRole.ANALYST_MASKED if pii_policy.get("mask_ips") else ProductRole.ANALYST


def parse_invitable_role(role: object, *, pii_policy: object = None) -> ProductRole:
    if role is None:
        return legacy_analyst_role(pii_policy)
    if not isinstance(role, str):
        raise ValueError(f"unknown product role: {role!r}")
    try:
        parsed = ProductRole(role)
    except ValueError as exc:
        raise ValueError(f"unknown product role: {role!r}") from exc
    if parsed not in INVITABLE_PRODUCT_ROLES:
        raise ValueError("admin product role is local/gateway authenticated and cannot be invited")
    return parsed


def role_masks_pii(role: object, *, pii_policy: object = None) -> bool:
    if role is None:
        return bool(pii_policy.get("mask_ips")) if isinstance(pii_policy, dict) else False
    if not isinstance(role, str):
        return True
    try:
        return ProductRole(role) is ProductRole.ANALYST_MASKED
    except ValueError:
        return True


def compatibility_pii_policy(role: ProductRole | str) -> dict[str, Any]:
    return {"mask_ips": ProductRole(role) is ProductRole.ANALYST_MASKED}
