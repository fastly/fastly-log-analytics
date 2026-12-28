CREATE TABLE IF NOT EXISTS performance_minute_dimensions
(
    service_id LowCardinality(String),
    bucket_start DateTime('UTC'),
    dimension LowCardinality(String),
    value String CODEC(ZSTD(1)),
    requests UInt64,
    latency_count UInt64,
    latency_sum_ms Nullable(Float64),
    latency_p50_ms Nullable(Float64),
    latency_p95_ms Nullable(Float64),
    latency_p99_ms Nullable(Float64),
    latency_min_us Nullable(Float64),
    latency_max_us Nullable(Float64),
    latency_sk_v Array(Float64) CODEC(ZSTD(1)),
    latency_sk_w Array(UInt32) CODEC(ZSTD(1)),
    semantic_version UInt8 DEFAULT 1,
    batch_id UUID,
    publication_state Enum8('pending' = 1, 'visible' = 2),
    w_requests Float64 DEFAULT 0,
    w_latency_count Float64 DEFAULT 0,
    w_latency_sum_ms Nullable(Float64) DEFAULT NULL,
    latency_sk_wf Array(Float64) DEFAULT [] CODEC(ZSTD(1))
)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/performance_minute_dimensions', '{replica}')
PARTITION BY toYYYYMMDD(bucket_start)
ORDER BY (service_id, bucket_start, dimension, value, batch_id)
TTL bucket_start + INTERVAL 30 DAY
SETTINGS ttl_only_drop_parts = 1;

CREATE TABLE IF NOT EXISTS performance_minute_dimensions_v2
(
    service_id LowCardinality(String),
    bucket_start DateTime('UTC'),
    dimension LowCardinality(String),
    value String CODEC(ZSTD(1)),
    requests UInt64,
    latency_count UInt64,
    latency_sum_ms Nullable(Float64),
    latency_p50_ms Nullable(Float64),
    latency_p95_ms Nullable(Float64),
    latency_p99_ms Nullable(Float64),
    latency_min_us Nullable(Float64),
    latency_max_us Nullable(Float64),
    latency_sk_v Array(Float64) CODEC(ZSTD(1)),
    latency_sk_w Array(UInt32) CODEC(ZSTD(1)),
    semantic_version UInt8 DEFAULT 1,
    batch_id UUID,
    publication_state Enum8('pending' = 1, 'visible' = 2),
    w_requests Float64 DEFAULT 0,
    w_latency_count Float64 DEFAULT 0,
    w_latency_sum_ms Nullable(Float64) DEFAULT NULL,
    latency_sk_wf Array(Float64) DEFAULT [] CODEC(ZSTD(1)),
    INDEX idx_batch_id batch_id TYPE bloom_filter(0.01) GRANULARITY 1
)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/performance_minute_dimensions_v2', '{replica}')
PARTITION BY toYYYYMMDD(bucket_start)
ORDER BY (service_id, dimension, bucket_start, value, batch_id)
TTL bucket_start + INTERVAL 30 DAY
SETTINGS ttl_only_drop_parts = 1,
         merge_selector_base = 8;

CREATE TABLE IF NOT EXISTS performance_minute_summary
(
    service_id LowCardinality(String),
    bucket_start DateTime('UTC'),
    component_count UInt64,
    edge_processing_sum_ms Float64,
    origin_wait_sum_ms Float64,
    origin_download_sum_ms Float64,
    client_download_sum_ms Float64,
    batch_id UUID,
    publication_state Enum8('pending' = 1, 'visible' = 2),
    first_byte_count UInt64 DEFAULT 0,
    last_byte_count UInt64 DEFAULT 0,
    semantic_version UInt8 DEFAULT 1,
    ttl_lt_60s UInt64 DEFAULT 0,
    ttl_1m_1h UInt64 DEFAULT 0,
    ttl_1h_1d UInt64 DEFAULT 0,
    ttl_gt_1d UInt64 DEFAULT 0,
    ttl_semantic_version UInt8 DEFAULT 0,
    w_component_count Float64 DEFAULT 0,
    w_first_byte_count Float64 DEFAULT 0,
    w_last_byte_count Float64 DEFAULT 0,
    w_edge_processing_sum_ms Float64 DEFAULT 0,
    w_origin_wait_sum_ms Float64 DEFAULT 0,
    w_origin_download_sum_ms Float64 DEFAULT 0,
    w_client_download_sum_ms Float64 DEFAULT 0,
    w_ttl_lt_60s Float64 DEFAULT 0,
    w_ttl_1m_1h Float64 DEFAULT 0,
    w_ttl_1h_1d Float64 DEFAULT 0,
    w_ttl_gt_1d Float64 DEFAULT 0
)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/performance_minute_summary', '{replica}')
PARTITION BY toYYYYMMDD(bucket_start)
ORDER BY (service_id, bucket_start, batch_id)
TTL bucket_start + INTERVAL 30 DAY
SETTINGS ttl_only_drop_parts = 1;

CREATE TABLE IF NOT EXISTS performance_scatter_samples
(
    service_id LowCardinality(String),
    bucket_start DateTime('UTC'),
    sample_key UInt64,
    origin_ms Float64,
    edge_ms Float64,
    cache LowCardinality(String),
    semantic_version UInt8 DEFAULT 1,
    batch_id UUID,
    publication_state Enum8('pending' = 1, 'visible' = 2)
)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/performance_scatter_samples', '{replica}')
PARTITION BY toYYYYMMDD(bucket_start)
ORDER BY (service_id, bucket_start, sample_key, batch_id)
TTL bucket_start + INTERVAL 30 DAY
SETTINGS ttl_only_drop_parts = 1;
