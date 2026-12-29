-- 30-minute session gap buckets for unfiltered High-Scale session pagination.
CREATE TABLE IF NOT EXISTS session_gap_buckets
(
    service_id LowCardinality(String),
    gap_bucket DateTime('UTC') CODEC(Delta, ZSTD(1)),
    has_ip UInt8,
    client_ip IPv6 CODEC(ZSTD(1)),
    ja4 String CODEC(ZSTD(1)),
    batch_id UUID,
    publication_state Enum8('pending' = 1, 'visible' = 2),
    b_min_ms SimpleAggregateFunction(min, Int64),
    b_max_ms SimpleAggregateFunction(max, Int64),
    b_reqs SimpleAggregateFunction(sum, UInt64),
    w_b_reqs SimpleAggregateFunction(sum, Float64) DEFAULT 0,
    INDEX idx_batch_id batch_id TYPE bloom_filter(0.01) GRANULARITY 1
)
ENGINE = ReplicatedAggregatingMergeTree('/clickhouse/tables/{shard}/session_gap_buckets', '{replica}')
PARTITION BY toYYYYMMDD(gap_bucket)
ORDER BY (service_id, gap_bucket, has_ip, client_ip, ja4, batch_id, publication_state)
TTL gap_bucket + INTERVAL 30 DAY
SETTINGS ttl_only_drop_parts = 1,
         merge_selector_base = 8;

-- Compacted batch-free settled 30-minute session gap buckets.
CREATE TABLE IF NOT EXISTS session_gap_buckets_settled_v1
(
    service_id LowCardinality(String),
    gap_bucket DateTime('UTC') CODEC(Delta, ZSTD(1)),
    has_ip UInt8,
    client_ip IPv6 CODEC(ZSTD(1)),
    ja4 LowCardinality(String),
    generation UInt64 CODEC(ZSTD(1)),
    b_min_ms Int64,
    b_max_ms Int64,
    b_reqs UInt64,
    w_b_reqs Float64 DEFAULT 0
)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/session_gap_buckets_settled_v1', '{replica}')
PARTITION BY toYYYYMMDD(gap_bucket)
ORDER BY (service_id, gap_bucket, generation, has_ip, client_ip, ja4)
TTL gap_bucket + INTERVAL 30 DAY
SETTINGS ttl_only_drop_parts = 1;

CREATE TABLE IF NOT EXISTS session_gap_buckets_settled_v1_marker
(
    service_id LowCardinality(String),
    gap_bucket DateTime('UTC'),
    generation UInt64,
    source_rows UInt64,
    source_requests UInt64,
    batch_checksum UInt64,
    source_digest String,
    built_at UInt64,
    source_w_requests Float64 DEFAULT 0
)
ENGINE = ReplicatedReplacingMergeTree(generation)
('/clickhouse/tables/{shard}/session_gap_buckets_settled_v1_marker', '{replica}')
ORDER BY (service_id, gap_bucket)
TTL gap_bucket + INTERVAL 30 DAY;

CREATE TABLE IF NOT EXISTS session_gap_buckets_settled_v1_dirty
(
    service_id LowCardinality(String),
    gap_bucket DateTime('UTC'),
    dirty_at UInt64
)
ENGINE = ReplicatedReplacingMergeTree(dirty_at)
('/clickhouse/tables/{shard}/session_gap_buckets_settled_v1_dirty', '{replica}')
ORDER BY (service_id, gap_bucket)
TTL gap_bucket + INTERVAL 35 DAY;

-- Precomputed per-bucket row counts and adjacent-bucket session continuations for exact O(1) total_sessions.
CREATE TABLE IF NOT EXISTS session_gap_bucket_joins_v1
(
    service_id LowCardinality(String),
    gap_bucket DateTime('UTC'),
    cur_gen UInt64,
    prev_gen UInt64,
    bucket_rows UInt64 DEFAULT 0,
    prev_continued_sessions UInt64 DEFAULT 0,
    built_at UInt64
)
ENGINE = ReplicatedReplacingMergeTree(built_at)
('/clickhouse/tables/{shard}/session_gap_bucket_joins_v1', '{replica}')
ORDER BY (service_id, gap_bucket, cur_gen, prev_gen)
TTL gap_bucket + INTERVAL 30 DAY;
