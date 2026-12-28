CREATE TABLE IF NOT EXISTS network_minute_dimensions
(
    service_id LowCardinality(String),
    bucket_start DateTime('UTC') CODEC(Delta, ZSTD(1)),
    dimension LowCardinality(String),
    value String CODEC(ZSTD(1)),
    c_speed LowCardinality(String),
    requests UInt64,
    errors UInt64,
    tcp_rtt_count UInt64,
    tcp_rtt_sum Nullable(Float64),
    tcp_rtt_p50_us Nullable(Float64),
    tcp_rtt_p95_us Nullable(Float64),
    tcp_rtt_p99_us Nullable(Float64),
    ploss_sum Nullable(Float64),
    ploss_count UInt64,
    ttfb_p50_us Nullable(Float64),
    ttfb_p95_us Nullable(Float64),
    batch_id UUID,
    publication_state Enum8('pending' = 1, 'visible' = 2),
    bytes UInt64 DEFAULT 0,
    cache_hits UInt64 DEFAULT 0,
    cache_cacheable UInt64 DEFAULT 0,
    delivery_rate_sum Float64 DEFAULT 0,
    delivery_rate_count UInt64 DEFAULT 0,
    non_tq_count UInt64 DEFAULT 0,
    retrans_pos_count UInt64 DEFAULT 0,
    retrans_unverified_count UInt64 DEFAULT 0,
    tcp_count UInt64 DEFAULT 0,
    lat Nullable(Float64) DEFAULT NULL,
    lon Nullable(Float64) DEFAULT NULL,
    ttfb_count UInt64 DEFAULT 0,
    tcp_rtt_sk_v Array(Float64) DEFAULT [] CODEC(ZSTD(1)),
    tcp_rtt_sk_w Array(UInt32) DEFAULT [] CODEC(ZSTD(1)),
    ttfb_sk_v Array(Float64) DEFAULT [] CODEC(ZSTD(1)),
    ttfb_sk_w Array(UInt32) DEFAULT [] CODEC(ZSTD(1)),
    rtt_min_sk_v Array(Float64) DEFAULT [] CODEC(ZSTD(1)),
    rtt_min_sk_w Array(UInt32) DEFAULT [] CODEC(ZSTD(1)),
    rtt_cong_sk_v Array(Float64) DEFAULT [] CODEC(ZSTD(1)),
    rtt_cong_sk_w Array(UInt32) DEFAULT [] CODEC(ZSTD(1)),
    rtt_var_sk_v Array(Float64) DEFAULT [] CODEC(ZSTD(1)),
    rtt_var_sk_w Array(UInt32) DEFAULT [] CODEC(ZSTD(1)),
    throughput_sk_v Array(Float64) DEFAULT [] CODEC(ZSTD(1)),
    throughput_sk_w Array(UInt32) DEFAULT [] CODEC(ZSTD(1)),
    semantic_version UInt8 DEFAULT 1,
    w_requests Float64 DEFAULT 0,
    w_errors Float64 DEFAULT 0,
    w_tcp_rtt_count Float64 DEFAULT 0,
    w_ploss_count Float64 DEFAULT 0,
    w_bytes Float64 DEFAULT 0,
    w_cache_hits Float64 DEFAULT 0,
    w_cache_cacheable Float64 DEFAULT 0,
    w_delivery_rate_sum Float64 DEFAULT 0,
    w_delivery_rate_count Float64 DEFAULT 0,
    w_non_tq_count Float64 DEFAULT 0,
    w_retrans_pos_count Float64 DEFAULT 0,
    w_retrans_unverified_count Float64 DEFAULT 0,
    w_tcp_count Float64 DEFAULT 0,
    w_ttfb_count Float64 DEFAULT 0,
    w_tcp_rtt_sum Nullable(Float64) DEFAULT NULL,
    w_ploss_sum Nullable(Float64) DEFAULT NULL,
    tcp_rtt_sk_wf Array(Float64) DEFAULT [] CODEC(ZSTD(1)),
    ttfb_sk_wf Array(Float64) DEFAULT [] CODEC(ZSTD(1)),
    rtt_min_sk_wf Array(Float64) DEFAULT [] CODEC(ZSTD(1)),
    rtt_cong_sk_wf Array(Float64) DEFAULT [] CODEC(ZSTD(1)),
    rtt_var_sk_wf Array(Float64) DEFAULT [] CODEC(ZSTD(1)),
    throughput_sk_wf Array(Float64) DEFAULT [] CODEC(ZSTD(1)),
    INDEX idx_batch_id batch_id TYPE bloom_filter(0.01) GRANULARITY 1,
    PROJECTION by_dim
    (
        SELECT *
        ORDER BY (service_id, dimension, bucket_start, value, c_speed, batch_id)
    )
)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/network_minute_dimensions', '{replica}')
PARTITION BY toYYYYMMDD(bucket_start)
ORDER BY (service_id, bucket_start, dimension, value, c_speed, batch_id)
TTL bucket_start + INTERVAL 30 DAY
SETTINGS ttl_only_drop_parts = 1,
         merge_selector_base = 8;

-- Batch-free hourly rollup populated by rebuilding settled v2/v3 hours from visible
-- network_minute_dimensions rows. generation isolates concurrent/repeated rebuilds atomically
-- via network_hourly_dimensions_v1_marker, while network_hourly_dimensions_v1_dirty routes
-- modified hours back to network_minute_dimensions until rebuilt. All additive counters and
-- sketch weights are materialized as resolved Float64 values across mixed sem_ver 2/3 batches.
CREATE TABLE IF NOT EXISTS network_hourly_dimensions_v1
(
    service_id LowCardinality(String),
    bucket_start DateTime('UTC') CODEC(Delta, ZSTD(1)),
    dimension LowCardinality(String),
    value String CODEC(ZSTD(1)),
    c_speed LowCardinality(String),
    generation UInt64 CODEC(ZSTD(1)),
    requests Float64,
    errors Float64,
    tcp_rtt_count Float64,
    tcp_rtt_sum Nullable(Float64),
    ploss_sum Nullable(Float64),
    ploss_count Float64,
    bytes Float64,
    cache_hits Float64,
    cache_cacheable Float64,
    delivery_rate_sum Float64,
    delivery_rate_count Float64,
    non_tq_count Float64,
    retrans_pos_count Float64,
    retrans_unverified_count Float64,
    tcp_count Float64,
    ttfb_count Float64,
    lat Nullable(Float64) DEFAULT NULL,
    lon Nullable(Float64) DEFAULT NULL,
    tcp_rtt_sk_v Array(Float64) DEFAULT [] CODEC(ZSTD(1)),
    tcp_rtt_sk_wf Array(Float64) DEFAULT [] CODEC(ZSTD(1)),
    ttfb_sk_v Array(Float64) DEFAULT [] CODEC(ZSTD(1)),
    ttfb_sk_wf Array(Float64) DEFAULT [] CODEC(ZSTD(1)),
    rtt_min_sk_v Array(Float64) DEFAULT [] CODEC(ZSTD(1)),
    rtt_min_sk_wf Array(Float64) DEFAULT [] CODEC(ZSTD(1)),
    rtt_cong_sk_v Array(Float64) DEFAULT [] CODEC(ZSTD(1)),
    rtt_cong_sk_wf Array(Float64) DEFAULT [] CODEC(ZSTD(1)),
    rtt_var_sk_v Array(Float64) DEFAULT [] CODEC(ZSTD(1)),
    rtt_var_sk_wf Array(Float64) DEFAULT [] CODEC(ZSTD(1)),
    throughput_sk_v Array(Float64) DEFAULT [] CODEC(ZSTD(1)),
    throughput_sk_wf Array(Float64) DEFAULT [] CODEC(ZSTD(1))
)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/network_hourly_dimensions_v1', '{replica}')
PARTITION BY toYYYYMM(bucket_start)
ORDER BY (service_id, dimension, bucket_start, generation, value, c_speed)
TTL bucket_start + INTERVAL 90 DAY;

CREATE TABLE IF NOT EXISTS network_hourly_dimensions_v1_marker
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
('/clickhouse/tables/{shard}/network_hourly_dimensions_v1_marker', '{replica}')
ORDER BY (service_id, bucket_start)
TTL bucket_start + INTERVAL 90 DAY;

CREATE TABLE IF NOT EXISTS network_hourly_dimensions_v1_dirty
(
    service_id LowCardinality(String),
    bucket_start DateTime('UTC'),
    dirty_at UInt64
)
ENGINE = ReplicatedReplacingMergeTree(dirty_at)
('/clickhouse/tables/{shard}/network_hourly_dimensions_v1_dirty', '{replica}')
ORDER BY (service_id, bucket_start)
TTL bucket_start + INTERVAL 35 DAY;
