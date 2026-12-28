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
    INDEX idx_batch_id batch_id TYPE bloom_filter(0.01) GRANULARITY 1
)
ENGINE = ReplicatedAggregatingMergeTree('/clickhouse/tables/{shard}/cmcd_minute_summary', '{replica}')
PARTITION BY toYYYYMMDD(bucket_start)
ORDER BY (service_id, bucket_start, ot, semantic_version, batch_id, publication_state)
TTL bucket_start + INTERVAL 30 DAY
SETTINGS ttl_only_drop_parts = 1;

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
    INDEX idx_batch_id batch_id TYPE bloom_filter(0.01) GRANULARITY 1
)
ENGINE = ReplicatedAggregatingMergeTree('/clickhouse/tables/{shard}/cmcd_minute_dims', '{replica}')
PARTITION BY toYYYYMMDD(bucket_start)
ORDER BY (service_id, bucket_start, dimension, value, semantic_version, batch_id, publication_state)
TTL bucket_start + INTERVAL 30 DAY
SETTINGS ttl_only_drop_parts = 1;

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
    INDEX idx_batch_id batch_id TYPE bloom_filter(0.01) GRANULARITY 1
)
ENGINE = ReplicatedAggregatingMergeTree('/clickhouse/tables/{shard}/cmcd_session_minute', '{replica}')
PARTITION BY toYYYYMMDD(bucket_start)
ORDER BY (service_id, bucket_start, sid_h, cid, country, asn, sf, st, semantic_version, batch_id, publication_state)
TTL bucket_start + INTERVAL 30 DAY
SETTINGS ttl_only_drop_parts = 1,
         merge_selector_base = 8;
