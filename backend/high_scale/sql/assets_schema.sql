CREATE TABLE IF NOT EXISTS assets_minute_dims
(
    service_id LowCardinality(String),
    bucket_start DateTime('UTC'),
    asset_type LowCardinality(String),
    cache_status LowCardinality(String),
    content_encoding_norm LowCardinality(String),
    is_compressed UInt8,
    is_compressible UInt8,
    requests UInt64,
    bytes UInt64,
    missing_ttl UInt64,
    missing_encoding UInt64,
    capture_v1 UInt32 DEFAULT 0,
    semantic_version UInt8 DEFAULT 1,
    batch_id UUID,
    publication_state Enum8('pending' = 1, 'visible' = 2),
    w_requests Float64 DEFAULT 0,
    w_bytes Float64 DEFAULT 0,
    w_missing_ttl Float64 DEFAULT 0,
    w_missing_encoding Float64 DEFAULT 0,
    INDEX idx_batch_id batch_id TYPE bloom_filter(0.01) GRANULARITY 4
)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/assets_minute_dims', '{replica}')
PARTITION BY toYYYYMMDD(bucket_start)
ORDER BY (service_id, bucket_start, asset_type, cache_status, content_encoding_norm, is_compressed, is_compressible, batch_id)
TTL bucket_start + INTERVAL 30 DAY
SETTINGS ttl_only_drop_parts = 1,
         merge_selector_base = 8;

CREATE TABLE IF NOT EXISTS assets_minute_hotspots
(
    service_id LowCardinality(String),
    bucket_start DateTime('UTC'),
    kind Enum8('large' = 1, 'low_ttl' = 2),
    url String CODEC(ZSTD(1)),
    status Int32,
    asset_type LowCardinality(String),
    requests UInt64,
    bytes UInt64,
    ttl_sum Float64,
    ttl_count UInt64,
    semantic_version UInt8 DEFAULT 1,
    batch_id UUID,
    publication_state Enum8('pending' = 1, 'visible' = 2),
    w_requests Float64 DEFAULT 0,
    w_bytes Float64 DEFAULT 0,
    w_ttl_sum Float64 DEFAULT 0,
    w_ttl_count Float64 DEFAULT 0,
    INDEX idx_batch_id batch_id TYPE bloom_filter(0.01) GRANULARITY 4
)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/assets_minute_hotspots', '{replica}')
PARTITION BY toYYYYMMDD(bucket_start)
ORDER BY (service_id, kind, bucket_start, url, status, asset_type, batch_id)
TTL bucket_start + INTERVAL 30 DAY
SETTINGS ttl_only_drop_parts = 1,
         merge_selector_base = 8;
