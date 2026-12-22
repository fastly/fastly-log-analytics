"""Usage-ledger metering for console ``archive_logs`` queries, whose Object Storage requests ClickHouse makes itself."""

from __future__ import annotations

import logging
from typing import Any
from uuid import uuid4

from backend import config as svcconfig
from backend.core import metadata as metadata_db
from backend.utils.telemetry import get_process_context

logger = logging.getLogger(__name__)

# query_log is per ClickHouse node, so a lookup answered by another replica than the query's finds nothing.
_S3_REQUESTS_SQL = (
    "SELECT count() AS queries, "
    "sum(ProfileEvents['S3HeadObject']) AS head_objects, "
    "sum(ProfileEvents['S3GetObject']) AS get_objects, "
    "sum(ProfileEvents['S3ListObjects']) AS list_objects "
    "FROM system.query_log "
    "WHERE event_date >= yesterday() AND log_comment = {log_comment:String} AND type != 'QueryStart'"
)
_LEDGER_METHODS = (("head_objects", "HEAD_OBJECT"), ("get_objects", "GET_OBJECT"), ("list_objects", "LIST_OBJECTS_V2"))


def archive_query_tag() -> str | None:
    """A ``log_comment`` that ties ClickHouse's S3 requests to one console query; None when usage is not logged."""
    return f"fla-archive-{uuid4().hex}" if svcconfig.is_usage_logging_enabled() else None


def record_archive_query_requests(client: Any, service_id: str, tag: str, url: str) -> None:
    """Record one ledger row for every S3 request ClickHouse made for the queries tagged ``tag``."""
    try:
        client.execute("SYSTEM FLUSH LOGS query_log")
        rows = client.execute(_S3_REQUESTS_SQL, {"log_comment": tag})
        row = rows[0] if rows else {}
        if not int(row.get("queries") or 0):
            logger.warning("[usage] archive query %s is not in system.query_log; its requests are not recorded", tag)
            return
        calls = [
            {"method": method, "path": url, "service": "FOS", "status": "OK", "caller": "clickhouse.archive"}
            for column, method in _LEDGER_METHODS
            for _ in range(int(row.get(column) or 0))
        ]
        metadata_db.log_usage_calls(service_id, calls, process_context=get_process_context())
    except Exception as e:
        logger.warning("[usage] archive query requests were not recorded: %s", e)
