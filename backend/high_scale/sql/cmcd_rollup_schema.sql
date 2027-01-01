-- Minute rollups for CMCD aggregates (summary, flat dims, and per-session-minute facts).
-- Histogram maps use the shared UInt16 log-bucket encoding (0 for <= 0, else
-- clamp(floor(ln(val / 100) / ln(600000) * 672) + 256, 1, 2047)).
CREATE TABLE IF NOT EXISTS cmcd_minute_summary
(
    service_id LowCardinality(String),
    bucket_start DateTime('UTC') CODEC(Delta, ZSTD(1)),
    ot LowCardinality(String),
    semantic_version UInt8,
    batch_id UUID,
    publication_state Enum8('pending' = 1, 'visible' = 2),
    events SimpleAggregateFunction(sum, UInt64),
    presence_bits SimpleAggregateFunction(groupBitOr, UInt32),
    bs_true_cnt SimpleAggregateFunction(sum, UInt64),
    su_true_cnt SimpleAggregateFunction(sum, UInt64),
    br_sum SimpleAggregateFunction(sum, Float64),
    br_cnt SimpleAggregateFunction(sum, UInt64),
    bl_sum SimpleAggregateFunction(sum, Float64),
    bl_cnt SimpleAggregateFunction(sum, UInt64),
    util_sum SimpleAggregateFunction(sum, Float64),
    util_cnt SimpleAggregateFunction(sum, UInt64),
    bl_hist SimpleAggregateFunction(sumMap, Map(UInt16, UInt64)) CODEC(ZSTD(1)),
    mtp_hist SimpleAggregateFunction(sumMap, Map(UInt16, UInt64)) CODEC(ZSTD(1)),
    w_events SimpleAggregateFunction(sum, Float64) DEFAULT 0,
    w_bs_true_cnt SimpleAggregateFunction(sum, Float64) DEFAULT 0,
    w_su_true_cnt SimpleAggregateFunction(sum, Float64) DEFAULT 0,
    w_br_sum SimpleAggregateFunction(sum, Float64) DEFAULT 0,
    w_br_cnt SimpleAggregateFunction(sum, Float64) DEFAULT 0,
    w_bl_sum SimpleAggregateFunction(sum, Float64) DEFAULT 0,
    w_bl_cnt SimpleAggregateFunction(sum, Float64) DEFAULT 0,
    w_util_sum SimpleAggregateFunction(sum, Float64) DEFAULT 0,
    w_util_cnt SimpleAggregateFunction(sum, Float64) DEFAULT 0,
    w_bl_hist SimpleAggregateFunction(sumMap, Map(UInt16, Float64)) CODEC(ZSTD(1)),
    w_mtp_hist SimpleAggregateFunction(sumMap, Map(UInt16, Float64)) CODEC(ZSTD(1)),
    INDEX idx_batch_id batch_id TYPE bloom_filter(0.01) GRANULARITY 4
)
ENGINE = ReplicatedAggregatingMergeTree('/clickhouse/tables/{shard}/cmcd_minute_summary', '{replica}')
PARTITION BY toYYYYMMDD(bucket_start)
ORDER BY (service_id, bucket_start, ot, semantic_version, batch_id, publication_state)
TTL bucket_start + INTERVAL 30 DAY
SETTINGS ttl_only_drop_parts = 1,
         min_bytes_for_wide_part = 67108864,
         merge_selector_base = 8;

CREATE TABLE IF NOT EXISTS cmcd_minute_dims
(
    service_id LowCardinality(String),
    bucket_start DateTime('UTC') CODEC(Delta, ZSTD(1)),
    dimension LowCardinality(String),
    value String CODEC(ZSTD(1)),
    semantic_version UInt8,
    batch_id UUID,
    publication_state Enum8('pending' = 1, 'visible' = 2),
    request_count SimpleAggregateFunction(sum, UInt64),
    bs_true_cnt SimpleAggregateFunction(sum, UInt64),
    br_sum SimpleAggregateFunction(sum, Float64),
    br_cnt SimpleAggregateFunction(sum, UInt64),
    w_request_count SimpleAggregateFunction(sum, Float64) DEFAULT 0,
    w_bs_true_cnt SimpleAggregateFunction(sum, Float64) DEFAULT 0,
    w_br_sum SimpleAggregateFunction(sum, Float64) DEFAULT 0,
    w_br_cnt SimpleAggregateFunction(sum, Float64) DEFAULT 0,
    INDEX idx_batch_id batch_id TYPE bloom_filter(0.01) GRANULARITY 4
)
ENGINE = ReplicatedAggregatingMergeTree('/clickhouse/tables/{shard}/cmcd_minute_dims', '{replica}')
PARTITION BY toYYYYMMDD(bucket_start)
ORDER BY (service_id, bucket_start, dimension, value, semantic_version, batch_id, publication_state)
TTL bucket_start + INTERVAL 30 DAY
SETTINGS ttl_only_drop_parts = 1,
         merge_selector_base = 8;

CREATE TABLE IF NOT EXISTS cmcd_session_minute
(
    service_id LowCardinality(String),
    bucket_start DateTime('UTC') CODEC(Delta, ZSTD(1)),
    sid_h UInt64,
    cid String CODEC(ZSTD(1)),
    country LowCardinality(String),
    asn UInt32,
    sf LowCardinality(String),
    st LowCardinality(String),
    semantic_version UInt8,
    batch_id UUID,
    publication_state Enum8('pending' = 1, 'visible' = 2),
    first_ts_ms SimpleAggregateFunction(min, Int64),
    last_ts_ms SimpleAggregateFunction(max, Int64),
    events SimpleAggregateFunction(sum, UInt64),
    bs_true_cnt SimpleAggregateFunction(sum, UInt64),
    ladder_mask SimpleAggregateFunction(groupBitOr, UInt16),
    br_sum_v SimpleAggregateFunction(sum, Float64),
    br_cnt_v SimpleAggregateFunction(sum, UInt64),
    br_sum_all SimpleAggregateFunction(sum, Float64),
    br_cnt_all SimpleAggregateFunction(sum, UInt64),
    bl_sum_v SimpleAggregateFunction(sum, Float64),
    bl_cnt_v SimpleAggregateFunction(sum, UInt64),
    bl_sum_all SimpleAggregateFunction(sum, Float64),
    bl_cnt_all SimpleAggregateFunction(sum, UInt64),
    mtp_hist_v SimpleAggregateFunction(sumMap, Map(UInt16, UInt64)) CODEC(ZSTD(1)),
    mtp_hist_all SimpleAggregateFunction(sumMap, Map(UInt16, UInt64)) CODEC(ZSTD(1)),
    w_events SimpleAggregateFunction(sum, Float64) DEFAULT 0,
    w_bs_true_cnt SimpleAggregateFunction(sum, Float64) DEFAULT 0,
    w_br_sum_v SimpleAggregateFunction(sum, Float64) DEFAULT 0,
    w_br_cnt_v SimpleAggregateFunction(sum, Float64) DEFAULT 0,
    w_br_sum_all SimpleAggregateFunction(sum, Float64) DEFAULT 0,
    w_br_cnt_all SimpleAggregateFunction(sum, Float64) DEFAULT 0,
    w_bl_sum_v SimpleAggregateFunction(sum, Float64) DEFAULT 0,
    w_bl_cnt_v SimpleAggregateFunction(sum, Float64) DEFAULT 0,
    w_bl_sum_all SimpleAggregateFunction(sum, Float64) DEFAULT 0,
    w_bl_cnt_all SimpleAggregateFunction(sum, Float64) DEFAULT 0,
    w_mtp_hist_v SimpleAggregateFunction(sumMap, Map(UInt16, Float64)) CODEC(ZSTD(1)),
    w_mtp_hist_all SimpleAggregateFunction(sumMap, Map(UInt16, Float64)) CODEC(ZSTD(1)),
    INDEX idx_batch_id batch_id TYPE bloom_filter(0.01) GRANULARITY 4
)
ENGINE = ReplicatedAggregatingMergeTree('/clickhouse/tables/{shard}/cmcd_session_minute', '{replica}')
PARTITION BY toYYYYMMDD(bucket_start)
ORDER BY (service_id, bucket_start, sid_h, cid, country, asn, sf, st, semantic_version, batch_id, publication_state)
TTL bucket_start + INTERVAL 30 DAY
SETTINGS ttl_only_drop_parts = 1,
         min_bytes_for_wide_part = 67108864,
         merge_selector_base = 8;

-- Batch-free split CMCD session rollups populated by rebuilding settled v1/v2 hours from visible
-- cmcd_session_minute rows under a single monotonic generation published atomically via
-- cmcd_session_hourly_v1_marker. cmcd_session_hourly_v1_dirty routes modified hours back to
-- cmcd_session_minute until rebuilt. All additive counters and histogram weights are materialized
-- as resolved Float64 values across mixed semantic_version 1/2 batches.
CREATE TABLE IF NOT EXISTS cmcd_session_core_minute_v1
(
    service_id LowCardinality(String),
    bucket_start DateTime('UTC') CODEC(Delta, ZSTD(1)),
    generation UInt64,
    sid_h UInt64,
    cid String CODEC(ZSTD(1)),
    sf LowCardinality(String),
    st LowCardinality(String),
    first_ts_ms Int64,
    last_ts_ms Int64,
    events Float64,
    bs_true_cnt Float64,
    ladder_mask UInt16,
    br_sum_v Float64,
    br_cnt_v Float64,
    br_sum_all Float64,
    br_cnt_all Float64,
    bl_sum_v Float64,
    bl_cnt_v Float64,
    bl_sum_all Float64,
    bl_cnt_all Float64
)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/cmcd_session_core_minute_v1', '{replica}')
PARTITION BY toYYYYMM(bucket_start)
ORDER BY (service_id, bucket_start, generation, sid_h, cid, sf, st)
TTL bucket_start + INTERVAL 90 DAY;

CREATE TABLE IF NOT EXISTS cmcd_session_hourly_country_v1
(
    service_id LowCardinality(String),
    bucket_start DateTime('UTC') CODEC(Delta, ZSTD(1)),
    generation UInt64,
    country LowCardinality(String),
    sid_h UInt64,
    events Float64,
    bs_true_cnt Float64,
    mtp_hist_v Map(UInt16, Float64) CODEC(ZSTD(1)),
    mtp_hist_all Map(UInt16, Float64) CODEC(ZSTD(1))
)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/cmcd_session_hourly_country_v1', '{replica}')
PARTITION BY toYYYYMM(bucket_start)
ORDER BY (service_id, bucket_start, generation, country, sid_h)
TTL bucket_start + INTERVAL 90 DAY;

CREATE TABLE IF NOT EXISTS cmcd_session_hourly_asn_v1
(
    service_id LowCardinality(String),
    bucket_start DateTime('UTC') CODEC(Delta, ZSTD(1)),
    generation UInt64,
    asn UInt32,
    sid_h UInt64,
    events Float64,
    bs_true_cnt Float64,
    br_sum_v Float64,
    br_cnt_v Float64,
    br_sum_all Float64,
    br_cnt_all Float64,
    bl_sum_v Float64,
    bl_cnt_v Float64,
    bl_sum_all Float64,
    bl_cnt_all Float64
)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/cmcd_session_hourly_asn_v1', '{replica}')
PARTITION BY toYYYYMM(bucket_start)
ORDER BY (service_id, bucket_start, generation, asn, sid_h)
TTL bucket_start + INTERVAL 90 DAY;

CREATE TABLE IF NOT EXISTS cmcd_session_hourly_v1_marker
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
('/clickhouse/tables/{shard}/cmcd_session_hourly_v1_marker', '{replica}')
ORDER BY (service_id, bucket_start)
TTL bucket_start + INTERVAL 90 DAY;

CREATE TABLE IF NOT EXISTS cmcd_session_hourly_v1_dirty
(
    service_id LowCardinality(String),
    bucket_start DateTime('UTC'),
    dirty_at UInt64
)
ENGINE = ReplicatedReplacingMergeTree(dirty_at)
('/clickhouse/tables/{shard}/cmcd_session_hourly_v1_dirty', '{replica}')
ORDER BY (service_id, bucket_start)
TTL bucket_start + INTERVAL 35 DAY;
