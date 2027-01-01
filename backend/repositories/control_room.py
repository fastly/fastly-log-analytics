"""Control Room repository: ClickHouse queries."""

from __future__ import annotations

from typing import Any

RECENT_HIGH_SCALE_ERRORS = """
SELECT
    toString(event_id) AS event_id,
    event_timestamp AS timestamp,
    toInt32OrZero(custom_fields['status']) AS status,
    url,
    custom_fields['pop'] AS pop,
    client_ip
FROM request_facts
PREWHERE service_id = {service_id:String}
  AND event_timestamp >= now() - INTERVAL 15 MINUTE
  AND publication_state = 'visible'
WHERE toInt32OrZero(custom_fields['status']) BETWEEN 400 AND 599
ORDER BY event_timestamp DESC, event_id DESC
LIMIT 20
"""

HIGH_SCALE_CORRELATE_TOP_VALUES = """
SELECT
    toString({dim_expr}) AS value,
    count() AS aggregate_count
FROM request_facts
WHERE service_id={service_id:String}
  AND event_timestamp >= {start:DateTime64(3)}
  AND event_timestamp <= {end:DateTime64(3)}
  AND toInt32OrZero(custom_fields['status']) BETWEEN 400 AND 599
  AND {fence}
GROUP BY value
HAVING value != ''
ORDER BY aggregate_count DESC, value ASC
LIMIT {limit:UInt32}
"""

HIGH_SCALE_CORRELATE_CSV_TOP_VALUES = """
SELECT
    trimBoth(arrayJoin(splitByChar(',', toString({dim_expr})))) AS value,
    count() AS aggregate_count
FROM request_facts
WHERE service_id={service_id:String}
  AND event_timestamp >= {start:DateTime64(3)}
  AND event_timestamp <= {end:DateTime64(3)}
  AND toInt32OrZero(custom_fields['status']) BETWEEN 400 AND 599
  AND {fence}
GROUP BY value
HAVING value != ''
ORDER BY aggregate_count DESC, value ASC
LIMIT {limit:UInt32}
"""


def recent_high_scale_errors_sql(table: str | None = None) -> str:
    """Return the last-15-minute 4xx/5xx query for ``table`` (defaults to active request read table)."""
    from backend.core.clickhouse.constants import (
        REQUEST_FACTS_V2_CLIENT_IP_SQL,
        REQUEST_FACTS_V2_TABLE,
        request_facts_read_table,
        visible_publication_fence_sql,
    )

    target = request_facts_read_table() if table is None else table
    if target != REQUEST_FACTS_V2_TABLE:
        return RECENT_HIGH_SCALE_ERRORS
    fence = visible_publication_fence_sql("request", table=target)
    return (
        "\nSELECT\n"
        "    toString(event_id) AS event_id,\n"
        "    event_timestamp AS timestamp,\n"
        "    status,\n"
        "    url,\n"
        "    pop,\n"
        f"    {REQUEST_FACTS_V2_CLIENT_IP_SQL} AS client_ip\n"
        "FROM (\n"
        "    SELECT\n"
        "        event_id,\n"
        "        event_timestamp,\n"
        "        ifNull(toInt32(`_cf_status`), 0) AS status,\n"
        "        url,\n"
        "        custom_fields['pop'] AS pop,\n"
        "        client_ip\n"
        f"    FROM {target}\n"
        "    PREWHERE service_id = {service_id:String}\n"
        "      AND event_timestamp >= now() - INTERVAL 15 MINUTE\n"
        "    WHERE ifNull(toInt32(`_cf_status`), 0) BETWEEN 400 AND 599\n"
        f"      AND {fence}\n"
        "    ORDER BY event_timestamp DESC, event_id DESC\n"
        "    LIMIT 20\n"
        ")\n"
        "ORDER BY event_timestamp DESC, event_id DESC\n"
    )


def high_scale_correlate_top_values_sql(*, csv: bool = False, table: str | None = None) -> str:
    """Return the correlate top-values SQL template for ``table`` (defaults to active request read table)."""
    from backend.core.clickhouse.constants import REQUEST_FACTS_V2_TABLE, request_facts_read_table

    target = request_facts_read_table() if table is None else table
    if target != REQUEST_FACTS_V2_TABLE:
        return HIGH_SCALE_CORRELATE_CSV_TOP_VALUES if csv else HIGH_SCALE_CORRELATE_TOP_VALUES
    val_expr = "trimBoth(arrayJoin(splitByChar(',', toString({dim_expr}))))" if csv else "toString({dim_expr})"
    return (
        "\nSELECT\n"
        f"    {val_expr} AS value,\n"
        "    count() AS aggregate_count\n"
        f"FROM {target}\n"
        "WHERE service_id={service_id:String}\n"
        "  AND event_timestamp >= {start:DateTime64(3)}\n"
        "  AND event_timestamp <= {end:DateTime64(3)}\n"
        "  AND ifNull(toInt32(`_cf_status`), 0) BETWEEN 400 AND 599\n"
        "  AND {fence}\n"
        "GROUP BY value\n"
        "HAVING value != ''\n"
        "ORDER BY aggregate_count DESC, value ASC\n"
        "LIMIT {limit:UInt32}\n"
    )


def recent_high_scale_error_events(client: Any, service_id: str) -> list[dict[str, Any]]:
    """Last-15-minute 4xx/5xx events (max 20, newest first) for a ClickHouse service."""
    from backend.utils.date_utils import safe_iso

    rows = client.execute(recent_high_scale_errors_sql(), {"service_id": service_id})
    return [
        {
            "event_id": str(row["event_id"]),
            "timestamp": safe_iso(row["timestamp"]),
            "status": int(row["status"]),
            "url": str(row.get("url") or ""),
            "pop": str(row.get("pop") or ""),
            "client_ip": str(row.get("client_ip") or ""),
        }
        for row in rows
    ]
