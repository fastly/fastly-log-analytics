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


def recent_high_scale_error_events(client: Any, service_id: str) -> list[dict[str, Any]]:
    """Last-15-minute 4xx/5xx events (max 20, newest first) for a ClickHouse service."""
    from backend.utils.date_utils import safe_iso

    rows = client.execute(RECENT_HIGH_SCALE_ERRORS, {"service_id": service_id})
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
