-- Minute rollup for value_summary (overview, caching, performance, security, bots, network).
-- elapsed_hist maps log-bucket UInt16 key -> count UInt64: 0 for <= 0 us, else
-- clamp(floor(ln(us / 100) / ln(600000) * 672) + 256, 1, 2047) with inverse midpoint
-- 100 * 600000 ** ((key - 256 + 0.5) / 672) us.
CREATE TABLE IF NOT EXISTS value_minute_summary
(
    service_id LowCardinality(String),
    bucket_start DateTime('UTC') CODEC(Delta, ZSTD(1)),
    semantic_version UInt8,
    batch_id UUID,
    publication_state Enum8('pending' = 1, 'visible' = 2),
    requests UInt64,
    hit_cnt UInt64,
    miss_cnt UInt64,
    pass_cnt UInt64,
    synth_cnt UInt64,
    origin_cnt UInt64,
    shield_hit UInt64,
    shield_cacheable UInt64,
    bandwidth_saved Int64,
    total_bytes Int64,
    sum_hit_elapsed Float64,
    cnt_hit_elapsed UInt64,
    sum_miss_elapsed Float64,
    cnt_miss_elapsed UInt64,
    elapsed_hist SimpleAggregateFunction(sumMap, Map(UInt16, UInt64)) CODEC(ZSTD(1)),
    waf_sample_cnt UInt64,
    waf_inspected UInt64,
    waf_blocked UInt64,
    waf_logged UInt64,
    waf_passed UInt64,
    waf_sig_cnt UInt64,
    proto_sample_cnt UInt64,
    http3_cnt UInt64,
    h2_cnt UInt64,
    h11_cnt UInt64,
    tls_sample_cnt UInt64,
    tls_cnt UInt64,
    ipv6_sample_cnt UInt64,
    ipv6_cnt UInt64,
    bot_requests UInt64,
    verified_bots UInt64,
    ua_cnt UInt64,
    INDEX idx_batch_id batch_id TYPE bloom_filter(0.01) GRANULARITY 1
)
ENGINE = ReplicatedSummingMergeTree('/clickhouse/tables/{shard}/value_minute_summary', '{replica}')
PARTITION BY toYYYYMMDD(bucket_start)
ORDER BY (service_id, bucket_start, semantic_version, batch_id, publication_state)
TTL bucket_start + INTERVAL 30 DAY
SETTINGS ttl_only_drop_parts = 1;
