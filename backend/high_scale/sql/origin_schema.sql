CREATE TABLE IF NOT EXISTS origin_minute_summary
(
    service_id LowCardinality(String),
    bucket_start DateTime('UTC'),
    requests UInt64,
    misses UInt64,
    passes UInt64,
    origin_5xx UInt64,
    status_count UInt64,
    origin_bytes UInt64,
    latency_count UInt64,
    ttlb_count UInt64,
    overhead_count UInt64,
    origin_bytes_count UInt64,
    latency_p50_us Nullable(Float64),
    latency_p75_us Nullable(Float64),
    latency_p95_us Nullable(Float64),
    latency_p99_us Nullable(Float64),
    ttlb_p50_us Nullable(Float64),
    ttlb_p95_us Nullable(Float64),
    cdn_overhead_p50_us Nullable(Float64),
    origin_bytes_p50 Nullable(Float64),
    latency_sk_v Array(Float64),
    latency_sk_w Array(UInt32),
    ttlb_sk_v Array(Float64),
    ttlb_sk_w Array(UInt32),
    overhead_sk_v Array(Float64),
    overhead_sk_w Array(UInt32),
    origin_bytes_sk_v Array(Float64),
    origin_bytes_sk_w Array(UInt32),
    batch_id UUID,
    publication_state Enum8('pending' = 1, 'visible' = 2),
    capture_v1 UInt32 DEFAULT 0,
    semantic_version UInt8 DEFAULT 1,
    w_requests Float64 DEFAULT 0,
    w_misses Float64 DEFAULT 0,
    w_passes Float64 DEFAULT 0,
    w_origin_5xx Float64 DEFAULT 0,
    w_status_count Float64 DEFAULT 0,
    w_origin_bytes Float64 DEFAULT 0,
    w_latency_count Float64 DEFAULT 0,
    w_ttlb_count Float64 DEFAULT 0,
    w_overhead_count Float64 DEFAULT 0,
    w_origin_bytes_count Float64 DEFAULT 0,
    latency_sk_wf Array(Float64) DEFAULT [] CODEC(ZSTD(1)),
    ttlb_sk_wf Array(Float64) DEFAULT [] CODEC(ZSTD(1)),
    overhead_sk_wf Array(Float64) DEFAULT [] CODEC(ZSTD(1)),
    origin_bytes_sk_wf Array(Float64) DEFAULT [] CODEC(ZSTD(1)),
    INDEX idx_batch_id batch_id TYPE bloom_filter(0.01) GRANULARITY 4
)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/origin_minute_summary', '{replica}')
PARTITION BY toYYYYMMDD(bucket_start)
ORDER BY (service_id, bucket_start, batch_id)
TTL bucket_start + INTERVAL 30 DAY
SETTINGS ttl_only_drop_parts = 1,
         min_bytes_for_wide_part = 67108864,
         merge_selector_base = 8;

CREATE TABLE IF NOT EXISTS origin_minute_dimensions
(
    service_id LowCardinality(String),
    bucket_start DateTime('UTC'),
    dimension LowCardinality(String),
    value String,
    requests UInt64,
    origin_5xx UInt64,
    origin_bytes UInt64,
    latency_count UInt64,
    latency_p50_us Nullable(Float64),
    latency_p95_us Nullable(Float64),
    latency_p99_us Nullable(Float64),
    latency_sk_v Array(Float64) CODEC(ZSTD(1)),
    latency_sk_w Array(UInt32) CODEC(ZSTD(1)),
    batch_id UUID,
    publication_state Enum8('pending' = 1, 'visible' = 2),
    capture_v1 UInt32 DEFAULT 0,
    semantic_version UInt8 DEFAULT 1,
    w_requests Float64 DEFAULT 0,
    w_origin_5xx Float64 DEFAULT 0,
    w_origin_bytes Float64 DEFAULT 0,
    w_latency_count Float64 DEFAULT 0,
    latency_sk_wf Array(Float64) DEFAULT [] CODEC(ZSTD(1)),
    INDEX idx_batch_id batch_id TYPE bloom_filter(0.01) GRANULARITY 4
)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/origin_minute_dimensions', '{replica}')
PARTITION BY toYYYYMMDD(bucket_start)
ORDER BY (service_id, bucket_start, dimension, value, batch_id)
TTL bucket_start + INTERVAL 30 DAY
SETTINGS ttl_only_drop_parts = 1,
         min_bytes_for_wide_part = 67108864,
         merge_selector_base = 8;

-- Batch-free hourly rollup populated by rebuilding settled v2/v3 hours from visible
-- origin_minute_dimensions rows. generation isolates concurrent/repeated rebuilds
-- atomically via origin_hourly_dimensions_v1_marker, while
-- origin_hourly_dimensions_v1_dirty routes modified hours back to minute rows until rebuilt.
CREATE TABLE IF NOT EXISTS origin_hourly_dimensions_v1
(
    service_id LowCardinality(String),
    bucket_start DateTime('UTC') CODEC(Delta, ZSTD(1)),
    dimension LowCardinality(String),
    value String CODEC(ZSTD(1)),
    generation UInt64,
    capture_v1 UInt32 DEFAULT 0,
    requests Float64,
    origin_5xx Float64,
    origin_bytes Float64,
    latency_count Float64,
    latency_sk_v Array(Float64) DEFAULT [] CODEC(ZSTD(1)),
    latency_sk_wf Array(Float64) DEFAULT [] CODEC(ZSTD(1))
)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/origin_hourly_dimensions_v1', '{replica}')
PARTITION BY toYYYYMM(bucket_start)
ORDER BY (service_id, dimension, bucket_start, generation, value)
TTL bucket_start + INTERVAL 90 DAY;

CREATE TABLE IF NOT EXISTS origin_hourly_dimensions_v1_marker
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
('/clickhouse/tables/{shard}/origin_hourly_dimensions_v1_marker', '{replica}')
ORDER BY (service_id, bucket_start)
TTL bucket_start + INTERVAL 90 DAY;

CREATE TABLE IF NOT EXISTS origin_hourly_dimensions_v1_dirty
(
    service_id LowCardinality(String),
    bucket_start DateTime('UTC'),
    dirty_at UInt64
)
ENGINE = ReplicatedReplacingMergeTree(dirty_at)
('/clickhouse/tables/{shard}/origin_hourly_dimensions_v1_dirty', '{replica}')
ORDER BY (service_id, bucket_start)
TTL bucket_start + INTERVAL 35 DAY;
