"""Runtime hooks decoupling provisioning from cron and high-scale layers."""

from __future__ import annotations

from collections.abc import Callable
from typing import Any

SchedulerReloader = Callable[[], None]
PostProvisionHook = Callable[[str, dict[str, Any], dict[str, Any]], None]

_scheduler_reloader: SchedulerReloader | None = None
_post_provision_hook: PostProvisionHook | None = None


def register_scheduler_reloader(fn: SchedulerReloader | None) -> None:
    global _scheduler_reloader
    _scheduler_reloader = fn


def reload_scheduler() -> None:
    if _scheduler_reloader is not None:
        _scheduler_reloader()


def register_post_provision_hook(fn: PostProvisionHook | None) -> None:
    global _post_provision_hook
    _post_provision_hook = fn


def run_post_provision_hook(service_id: str, source: dict[str, Any], state: dict[str, Any]) -> None:
    if _post_provision_hook is not None:
        _post_provision_hook(service_id, source, state)
