"""Names the ClickHouse workload a query runs in, so the server can favour pages over ingest and background jobs.

The class comes only from an explicit ``workload_scope`` around the calling code. A query with no scope runs in its
client's default, so a page is never classed by what another thread is doing.
"""

from __future__ import annotations

from collections.abc import Iterator
from contextlib import contextmanager
from contextvars import ContextVar

PAGE_WORKLOAD = "fla_page"
INGEST_WORKLOAD = "fla_ingest"
BACKGROUND_WORKLOAD = "fla_background"

_WORKLOAD: ContextVar[str | None] = ContextVar("clickhouse_workload", default=None)


def current_workload() -> str | None:
    return _WORKLOAD.get()


@contextmanager
def workload_scope(name: str | None) -> Iterator[None]:
    """Run the enclosed queries in ``name``, or in their client's default when None."""
    token = _WORKLOAD.set(name)
    try:
        yield
    finally:
        _WORKLOAD.reset(token)
