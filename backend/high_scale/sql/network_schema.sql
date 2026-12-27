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
SETTINGS ttl_only_drop_parts = 1;

ALTER TABLE network_minute_dimensions ADD PROJECTION IF NOT EXISTS by_dim
(
    SELECT *
    ORDER BY (service_id, dimension, bucket_start, value, c_speed, batch_id)
);
