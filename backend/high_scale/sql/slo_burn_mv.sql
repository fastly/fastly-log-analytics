-- Retained for auxiliary-table schema and console compatibility; synchronous MVs
-- were removed so ingest no longer pays per-chunk view overhead. SLO burn alerts
-- and previews read request_aggregates / request_aggregates_v2 directly.
CREATE TABLE IF NOT EXISTS slo_burn_5m
(
    service_id LowCardinality(String),
    window_start DateTime('UTC'),
    batch_id UUID,
    total_requests UInt64,
    error_requests UInt64
)
ENGINE = ReplicatedSummingMergeTree('/clickhouse/tables/{shard}/slo_burn_5m', '{replica}')
PARTITION BY toYYYYMMDD(window_start)
ORDER BY (service_id, window_start, batch_id)
TTL window_start + INTERVAL 30 DAY
SETTINGS ttl_only_drop_parts = 1;

CREATE TABLE IF NOT EXISTS slo_burn_hourly
(
    service_id LowCardinality(String),
    window_start DateTime('UTC'),
    batch_id UUID,
    total_requests UInt64,
    error_requests UInt64
)
ENGINE = ReplicatedSummingMergeTree('/clickhouse/tables/{shard}/slo_burn_hourly', '{replica}')
PARTITION BY toYYYYMMDD(window_start)
ORDER BY (service_id, window_start, batch_id)
TTL window_start + INTERVAL 30 DAY
SETTINGS ttl_only_drop_parts = 1;
