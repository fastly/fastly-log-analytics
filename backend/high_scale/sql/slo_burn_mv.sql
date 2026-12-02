CREATE TABLE IF NOT EXISTS slo_burn_5m
(
    service_id LowCardinality(String),
    window_start DateTime('UTC'),
    total_requests UInt64,
    error_requests UInt64
)
ENGINE = ReplicatedSummingMergeTree('/clickhouse/tables/{shard}/slo_burn_5m', '{replica}')
PARTITION BY toYYYYMMDD(window_start)
ORDER BY (service_id, window_start)
TTL window_start + INTERVAL 30 DAY;

CREATE MATERIALIZED VIEW IF NOT EXISTS slo_burn_5m_mv
TO slo_burn_5m
AS SELECT
    service_id,
    toStartOfFiveMinutes(event_timestamp) AS window_start,
    toUInt64(count()) AS total_requests,
    toUInt64(countIf(toInt32OrZero(custom_fields['status']) >= 500)) AS error_requests
FROM request_facts
WHERE publication_state = 'visible'
GROUP BY service_id, window_start;

CREATE TABLE IF NOT EXISTS slo_burn_hourly
(
    service_id LowCardinality(String),
    window_start DateTime('UTC'),
    total_requests UInt64,
    error_requests UInt64
)
ENGINE = ReplicatedSummingMergeTree('/clickhouse/tables/{shard}/slo_burn_hourly', '{replica}')
PARTITION BY toYYYYMMDD(window_start)
ORDER BY (service_id, window_start)
TTL window_start + INTERVAL 30 DAY;

CREATE MATERIALIZED VIEW IF NOT EXISTS slo_burn_hourly_mv
TO slo_burn_hourly
AS SELECT
    service_id,
    toStartOfHour(event_timestamp) AS window_start,
    toUInt64(count()) AS total_requests,
    toUInt64(countIf(toInt32OrZero(custom_fields['status']) >= 500)) AS error_requests
FROM request_facts
WHERE publication_state = 'visible'
GROUP BY service_id, window_start;
