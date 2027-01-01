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
    latency_sk_wf Array(Float64) DEFAULT [] CODEC(ZSTD(1)),
    INDEX idx_batch_id batch_id TYPE bloom_filter(0.01) GRANULARITY 4
)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/performance_minute_dimensions', '{replica}')
PARTITION BY toYYYYMMDD(bucket_start)
ORDER BY (service_id, bucket_start, dimension, value, batch_id)
TTL bucket_start + INTERVAL 30 DAY
SETTINGS ttl_only_drop_parts = 1,
         merge_selector_base = 8;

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
    INDEX idx_batch_id batch_id TYPE bloom_filter(0.01) GRANULARITY 4
)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/performance_minute_dimensions_v2', '{replica}')
PARTITION BY toYYYYMMDD(bucket_start)
ORDER BY (service_id, dimension, bucket_start, value, batch_id)
TTL bucket_start + INTERVAL 30 DAY
SETTINGS ttl_only_drop_parts = 1,
         min_bytes_for_wide_part = 67108864,
         merge_selector_base = 8;

-- Batch-free hourly rollup populated by rebuilding settled v2/v3 hours from visible
-- performance_minute_dimensions(_v2) rows. generation isolates concurrent/repeated rebuilds
-- atomically via performance_hourly_dimensions_v1_marker, while
-- performance_hourly_dimensions_v1_dirty routes modified hours back to minute rows until rebuilt.
CREATE TABLE IF NOT EXISTS performance_hourly_dimensions_v1
(
    service_id LowCardinality(String),
    bucket_start DateTime('UTC') CODEC(Delta, ZSTD(1)),
    dimension LowCardinality(String),
    value String CODEC(ZSTD(1)),
    generation UInt64,
    requests Float64,
    latency_count Float64,
    latency_sum_ms Nullable(Float64),
    raw_latency_count UInt64,
    raw_sk_w_sum UInt64,
    latency_min_us Nullable(Float64),
    latency_max_us Nullable(Float64),
    latency_p50_ms Nullable(Float64),
    latency_p95_ms Nullable(Float64),
    latency_p99_ms Nullable(Float64),
    p50_lb_us Nullable(Float64),
    p50_ub_us Nullable(Float64),
    p95_lb_us Nullable(Float64),
    p95_ub_us Nullable(Float64),
    p99_lb_us Nullable(Float64),
    p99_ub_us Nullable(Float64),
    latency_sk_v Array(Float64) DEFAULT [] CODEC(ZSTD(1)),
    latency_sk_wf Array(Float64) DEFAULT [] CODEC(ZSTD(1))
)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/performance_hourly_dimensions_v1', '{replica}')
PARTITION BY toYYYYMM(bucket_start)
ORDER BY (service_id, dimension, bucket_start, generation, value)
TTL bucket_start + INTERVAL 90 DAY;

CREATE TABLE IF NOT EXISTS performance_hourly_dimensions_v1_marker
(
    service_id LowCardinality(String),
    bucket_start DateTime('UTC'),
    generation UInt64,
    source_digest String,
    source_rows UInt64,
    source_requests UInt64,
    built_at UInt64,
    source_w_requests Float64 DEFAULT 0
)
ENGINE = ReplicatedReplacingMergeTree(generation)
('/clickhouse/tables/{shard}/performance_hourly_dimensions_v1_marker', '{replica}')
ORDER BY (service_id, bucket_start)
TTL bucket_start + INTERVAL 90 DAY;

CREATE TABLE IF NOT EXISTS performance_hourly_dimensions_v1_dirty
(
    service_id LowCardinality(String),
    bucket_start DateTime('UTC'),
    dirty_at UInt64
)
ENGINE = ReplicatedReplacingMergeTree(dirty_at)
('/clickhouse/tables/{shard}/performance_hourly_dimensions_v1_dirty', '{replica}')
ORDER BY (service_id, bucket_start)
TTL bucket_start + INTERVAL 35 DAY;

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
    w_ttl_gt_1d Float64 DEFAULT 0,
    INDEX idx_batch_id batch_id TYPE bloom_filter(0.01) GRANULARITY 4
)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/performance_minute_summary', '{replica}')
PARTITION BY toYYYYMMDD(bucket_start)
ORDER BY (service_id, bucket_start, batch_id)
TTL bucket_start + INTERVAL 30 DAY
SETTINGS ttl_only_drop_parts = 1,
         min_bytes_for_wide_part = 67108864,
         merge_selector_base = 8;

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
    publication_state Enum8('pending' = 1, 'visible' = 2),
    INDEX idx_batch_id batch_id TYPE bloom_filter(0.01) GRANULARITY 4
)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/performance_scatter_samples', '{replica}')
PARTITION BY toYYYYMMDD(bucket_start)
ORDER BY (service_id, bucket_start, sample_key, batch_id)
TTL bucket_start + INTERVAL 30 DAY
SETTINGS ttl_only_drop_parts = 1,
         merge_selector_base = 8;
