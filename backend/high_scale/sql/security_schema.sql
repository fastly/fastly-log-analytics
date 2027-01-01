CREATE TABLE IF NOT EXISTS security_minute_dimensions
(
    service_id LowCardinality(String),
    bucket_start DateTime('UTC'),
    dimension LowCardinality(String),
    value String,
    requests UInt64,
    wellknown_bot_name String,
    bot_category String,
    verified_count UInt64,
    impersonator_count UInt64,
    unverified_count UInt64,
    batch_id UUID,
    publication_state Enum8('pending' = 1, 'visible' = 2),
    w_requests Float64 DEFAULT 0,
    w_verified_count Float64 DEFAULT 0,
    w_impersonator_count Float64 DEFAULT 0,
    w_unverified_count Float64 DEFAULT 0
)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/security_minute_dimensions', '{replica}')
PARTITION BY toYYYYMMDD(bucket_start)
ORDER BY (service_id, bucket_start, dimension, value, batch_id)
TTL bucket_start + INTERVAL 30 DAY
SETTINGS ttl_only_drop_parts = 1,
         merge_selector_base = 8;
