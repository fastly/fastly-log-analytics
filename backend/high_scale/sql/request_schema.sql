CREATE TABLE IF NOT EXISTS request_facts
(
    service_id LowCardinality(String),
    event_id UUID,
    event_timestamp DateTime64(3, 'UTC') CODEC(DoubleDelta, ZSTD(1)),
    ingest_timestamp DateTime64(3, 'UTC') CODEC(DoubleDelta, ZSTD(1)),
    source_object_key String CODEC(ZSTD(1)),
    source_object_version String,
    line_ordinal UInt64 CODEC(Delta, ZSTD(1)),
    transform_version LowCardinality(String),
    batch_id UUID,
    publication_state Enum8('pending' = 1, 'visible' = 2),
    country LowCardinality(String),
    client_ip String,
    url String CODEC(ZSTD(1)),
    custom_fields Map(String, String),
    cmcd Map(String, String),
    capture_v1 UInt32 DEFAULT 0,
-- CF_MATERIALIZED_BEGIN
    `_cf__bot_name` LowCardinality(String) DEFAULT '',
    `_cf__fla_encoding_captured_v1` LowCardinality(String) DEFAULT '',
    `_cf__fla_insight_capture_v1` LowCardinality(String) DEFAULT '',
    `_cf_age` String DEFAULT '',
    `_cf_asn` LowCardinality(String) DEFAULT '',
    `_cf_backend` LowCardinality(String) DEFAULT '',
    `_cf_bytes` String DEFAULT '',
    `_cf_c_speed` LowCardinality(String) DEFAULT '',
    `_cf_c_type` LowCardinality(String) DEFAULT '',
    `_cf_cache` LowCardinality(String) DEFAULT '',
    `_cf_cc_flags` LowCardinality(String) DEFAULT '',
    `_cf_cid` LowCardinality(String) DEFAULT '',
    `_cf_city` LowCardinality(String) DEFAULT '',
    `_cf_conn_requests` LowCardinality(String) DEFAULT '',
    `_cf_content_type` LowCardinality(String) DEFAULT '',
    `_cf_data_segs_out` String DEFAULT '',
    `_cf_ddos_detected` LowCardinality(String) DEFAULT '',
    `_cf_delivery_rate` String DEFAULT '',
    `_cf_digest` String DEFAULT '',
    `_cf_edge` LowCardinality(String) DEFAULT '',
    `_cf_edge_cookie_compliance` LowCardinality(String) DEFAULT '',
    `_cf_edge_score` String DEFAULT '',
    `_cf_edge_score_exec_us` String DEFAULT '',
    `_cf_edge_score_l1` String DEFAULT '',
    `_cf_edge_score_l2` String DEFAULT '',
    `_cf_edge_score_reason` LowCardinality(String) DEFAULT '',
    `_cf_edge_score_rtt_us` String DEFAULT '',
    `_cf_edge_sid` LowCardinality(String) DEFAULT '',
    `_cf_elapsed` String DEFAULT '',
    `_cf_fastly_error` LowCardinality(String) DEFAULT '',
    `_cf_hits` LowCardinality(String) DEFAULT '',
    `_cf_host` LowCardinality(String) DEFAULT '',
    `_cf_io_input_format` LowCardinality(String) DEFAULT '',
    `_cf_io_output_format` LowCardinality(String) DEFAULT '',
    `_cf_ipv6` LowCardinality(String) DEFAULT '',
    `_cf_is_bot` LowCardinality(String) DEFAULT '',
    `_cf_is_ipv6` LowCardinality(String) DEFAULT '',
    `_cf_is_shield` LowCardinality(String) DEFAULT '',
    `_cf_is_ssl` LowCardinality(String) DEFAULT '',
    `_cf_ja3` LowCardinality(String) DEFAULT '',
    `_cf_ja4` LowCardinality(String) DEFAULT '',
    `_cf_lat` String DEFAULT '',
    `_cf_lon` String DEFAULT '',
    `_cf_method` LowCardinality(String) DEFAULT '',
    `_cf_metro` LowCardinality(String) DEFAULT '',
    `_cf_ngwaf_bot` LowCardinality(String) DEFAULT '',
    `_cf_ngwaf_bot_category` LowCardinality(String) DEFAULT '',
    `_cf_ngwaf_wellknown_bot` LowCardinality(String) DEFAULT '',
    `_cf_obytes` String DEFAULT '',
    `_cf_oconnect_ms` String DEFAULT '',
    `_cf_oip` LowCardinality(String) DEFAULT '',
    `_cf_oretries` LowCardinality(String) DEFAULT '',
    `_cf_ost` LowCardinality(String) DEFAULT '',
    `_cf_ottfb` String DEFAULT '',
    `_cf_ottlb` String DEFAULT '',
    `_cf_p_desc` LowCardinality(String) DEFAULT '',
    `_cf_p_type` LowCardinality(String) DEFAULT '',
    `_cf_ploss` String DEFAULT '',
    `_cf_pop` LowCardinality(String) DEFAULT '',
    `_cf_prid` LowCardinality(String) DEFAULT '',
    `_cf_proto` LowCardinality(String) DEFAULT '',
    `_cf_protocol` LowCardinality(String) DEFAULT '',
    `_cf_referer` LowCardinality(String) DEFAULT '',
    `_cf_region` LowCardinality(String) DEFAULT '',
    `_cf_req_bytes` String DEFAULT '',
    `_cf_req_header_bytes` String DEFAULT '',
    `_cf_req_is_range` LowCardinality(String) DEFAULT '',
    `_cf_resp_bytes` String DEFAULT '',
    `_cf_resp_header_content_encoding` LowCardinality(String) DEFAULT '',
    `_cf_resp_vary` LowCardinality(String) DEFAULT '',
    `_cf_retrans` String DEFAULT '',
    `_cf_rid` String DEFAULT '',
    `_cf_rtt_min` String DEFAULT '',
    `_cf_rtt_var` String DEFAULT '',
    `_cf_sample_prob` String DEFAULT '',
    `_cf_server_region` LowCardinality(String) DEFAULT '',
    `_cf_span_id` String DEFAULT '',
    `_cf_status` LowCardinality(String) DEFAULT '',
    `_cf_tcp_rtt` String DEFAULT '',
    `_cf_tls` LowCardinality(String) DEFAULT '',
    `_cf_tls_cipher` LowCardinality(String) DEFAULT '',
    `_cf_tls_ciphers_sha` LowCardinality(String) DEFAULT '',
    `_cf_tls_version` LowCardinality(String) DEFAULT '',
    `_cf_trace_id` String DEFAULT '',
    `_cf_transport` LowCardinality(String) DEFAULT '',
    `_cf_ts_ms` String DEFAULT '',
    `_cf_ttfb` String DEFAULT '',
    `_cf_ttl` String DEFAULT '',
    `_cf_ua` LowCardinality(String) DEFAULT '',
    `_cf_vcl_generation` LowCardinality(String) DEFAULT '',
    `_cf_waf` LowCardinality(String) DEFAULT '',
    `_cf_waf_blocked_rules` LowCardinality(String) DEFAULT '',
    `_cf_waf_logged_rules` LowCardinality(String) DEFAULT '',
    `_cf_waf_ms` String DEFAULT '',
    `_cf_waf_req_id` String DEFAULT '',
    `_cf_waf_resp` LowCardinality(String) DEFAULT '',
    `_cf_waf_sig` LowCardinality(String) DEFAULT '',
-- CF_MATERIALIZED_END
    INDEX idx_capture_v1 capture_v1 TYPE minmax GRANULARITY 1,
    INDEX idx_mat_cf_rid _cf_rid TYPE bloom_filter(0.01) GRANULARITY 4,
    INDEX idx_mat_cf_edge_sid _cf_edge_sid TYPE bloom_filter(0.01) GRANULARITY 4,
    INDEX idx_mat_cf_trace_id _cf_trace_id TYPE bloom_filter(0.01) GRANULARITY 4,
    INDEX idx_batch_id batch_id TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_client_ip client_ip TYPE bloom_filter(0.01) GRANULARITY 4
)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/request_facts', '{replica}')
PARTITION BY toYYYYMMDD(event_timestamp)
ORDER BY (service_id, toStartOfHour(event_timestamp), event_timestamp)
TTL toDateTime(event_timestamp) + INTERVAL 30 DAY
SETTINGS index_granularity = 8192,
         map_serialization_version = 'basic',
         map_serialization_version_for_zero_level_parts = 'basic',
         ttl_only_drop_parts = 1,
         min_bytes_for_wide_part = 67108864,
         merge_selector_base = 8;


CREATE TABLE IF NOT EXISTS request_aggregates
(
    service_id LowCardinality(String),
    bucket_start DateTime('UTC') CODEC(Delta, ZSTD(1)),
    dimension LowCardinality(String),
    value String CODEC(ZSTD(1)),
    request_count UInt64,
    batch_id UUID,
    publication_state Enum8('pending' = 1, 'visible' = 2),
    w_request_count Float64 DEFAULT 0,
    INDEX idx_batch_id batch_id TYPE bloom_filter(0.01) GRANULARITY 1,
    PROJECTION proj_by_dimension
    (
        SELECT
            service_id,
            dimension,
            bucket_start,
            value,
            batch_id,
            publication_state,
            sum(request_count)
        GROUP BY
            service_id,
            dimension,
            bucket_start,
            value,
            batch_id,
            publication_state
    )
)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/request_aggregates', '{replica}')
PARTITION BY toYYYYMMDD(bucket_start)
ORDER BY (service_id, bucket_start, dimension, value, batch_id)
TTL bucket_start + INTERVAL 30 DAY
SETTINGS ttl_only_drop_parts = 1;

-- Replacement for request_aggregates without the duplicate proj_by_dimension projection.
-- Leading dimension in ORDER BY serves dimension-scoped reads directly, and idx_batch_id
-- accelerates per-batch count/delete lookups without storing a second sorted copy.
CREATE TABLE IF NOT EXISTS request_aggregates_v2
(
    service_id LowCardinality(String),
    bucket_start DateTime('UTC') CODEC(Delta, ZSTD(1)),
    dimension LowCardinality(String),
    value String CODEC(ZSTD(1)),
    request_count UInt64,
    batch_id UUID,
    publication_state Enum8('pending' = 1, 'visible' = 2),
    w_request_count Float64 DEFAULT 0,
    INDEX idx_batch_id batch_id TYPE bloom_filter(0.01) GRANULARITY 1
)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/request_aggregates_v2', '{replica}')
PARTITION BY toYYYYMMDD(bucket_start)
ORDER BY (service_id, dimension, bucket_start, value, batch_id)
TTL bucket_start + INTERVAL 30 DAY
SETTINGS ttl_only_drop_parts = 1,
         merge_selector_base = 8;

-- Batch-free hourly rollup populated by rebuilding settled hours from visible request_aggregates rows.
-- No batch_id and no full-table projection copy: generation isolates concurrent/repeated rebuilds atomically
-- via request_aggregates_1h_v2_marker, while request_aggregates_1h_v2_dirty routes modified hours back
-- to request_aggregates until rebuilt. Compact projections serve client_ip pigeonhole Pass 1 (>= 100)
-- and per-(dimension, hour, generation) totals without scanning single-hit tail IPs.
CREATE TABLE IF NOT EXISTS request_aggregates_1h_v2
(
    service_id LowCardinality(String),
    bucket_start DateTime('UTC') CODEC(Delta, ZSTD(1)),
    dimension LowCardinality(String),
    value String CODEC(ZSTD(1)),
    request_count UInt64,
    generation UInt64 CODEC(ZSTD(1)),
    w_request_count Float64 DEFAULT 0,
    PROJECTION proj_client_ip_ge_100
    (
        SELECT
            service_id,
            dimension,
            bucket_start,
            generation,
            value,
            request_count,
            w_request_count
        WHERE dimension = 'client_ip'
          AND if(w_request_count > 0, w_request_count, toFloat64(request_count)) >= 100.0
        ORDER BY (service_id, bucket_start, generation, value)
    ),
    PROJECTION proj_hour_totals
    (
        SELECT
            service_id,
            dimension,
            bucket_start,
            generation,
            sum(if(w_request_count > 0, w_request_count, toFloat64(request_count)))
        GROUP BY
            service_id,
            dimension,
            bucket_start,
            generation
    )
)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/request_aggregates_1h_v2', '{replica}')
PARTITION BY toYYYYMM(bucket_start)
ORDER BY (service_id, dimension, bucket_start, generation, value)
TTL bucket_start + INTERVAL 90 DAY;

CREATE TABLE IF NOT EXISTS request_aggregates_1h_v2_marker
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
('/clickhouse/tables/{shard}/request_aggregates_1h_v2_marker', '{replica}')
ORDER BY (service_id, bucket_start)
TTL bucket_start + INTERVAL 90 DAY;

CREATE TABLE IF NOT EXISTS request_aggregates_1h_v2_dirty
(
    service_id LowCardinality(String),
    bucket_start DateTime('UTC'),
    dirty_at UInt64
)
ENGINE = ReplicatedReplacingMergeTree(dirty_at)
('/clickhouse/tables/{shard}/request_aggregates_1h_v2_dirty', '{replica}')
ORDER BY (service_id, bucket_start)
TTL bucket_start + INTERVAL 35 DAY;

CREATE TABLE IF NOT EXISTS request_insight_hourly_v2
(
    service_id LowCardinality(String),
    bucket_start DateTime('UTC') CODEC(Delta, ZSTD(1)),
    shape LowCardinality(String),
    batch_id UUID,
    publication_state Enum8('pending' = 1, 'visible' = 2),
    url String CODEC(ZSTD(1)),
    country LowCardinality(String),
    cf_status LowCardinality(String),
    cf_cache LowCardinality(String),
    cf_transport LowCardinality(String),
    cf_ost LowCardinality(String),
    cf_p_type LowCardinality(String),
    cf_method LowCardinality(String),
    cf_c_type LowCardinality(String),
    cf_c_speed LowCardinality(String),
    cf_city LowCardinality(String),
    cf_region LowCardinality(String),
    cf_asn LowCardinality(String),
    cf_ua LowCardinality(String),
    cf_referer LowCardinality(String),
    cf_waf_sig LowCardinality(String),
    request_count Float64,
    row_count UInt64
)
ENGINE = ReplicatedSummingMergeTree('/clickhouse/tables/{shard}/request_insight_hourly_v2', '{replica}')
PARTITION BY toYYYYMMDD(bucket_start)
ORDER BY (service_id, shape, bucket_start, batch_id, publication_state,
          url, country, cf_status, cf_cache, cf_transport, cf_ost, cf_p_type, cf_method, cf_c_type, cf_c_speed, cf_city, cf_region, cf_asn, cf_ua, cf_referer, cf_waf_sig)
TTL bucket_start + INTERVAL 30 DAY
SETTINGS ttl_only_drop_parts = 1;

CREATE TABLE IF NOT EXISTS request_insight_hourly_v2_repair
(
    service_id LowCardinality(String),
    bucket_start DateTime('UTC') CODEC(Delta, ZSTD(1)),
    shape LowCardinality(String),
    batch_id UUID,
    publication_state Enum8('pending' = 1, 'visible' = 2),
    url String CODEC(ZSTD(1)),
    country LowCardinality(String),
    cf_status LowCardinality(String),
    cf_cache LowCardinality(String),
    cf_transport LowCardinality(String),
    cf_ost LowCardinality(String),
    cf_p_type LowCardinality(String),
    cf_method LowCardinality(String),
    cf_c_type LowCardinality(String),
    cf_c_speed LowCardinality(String),
    cf_city LowCardinality(String),
    cf_region LowCardinality(String),
    cf_asn LowCardinality(String),
    cf_ua LowCardinality(String),
    cf_referer LowCardinality(String),
    cf_waf_sig LowCardinality(String),
    request_count Float64,
    row_count UInt64,
    repair_generation UInt64,
    source_checksum String
)
ENGINE = ReplicatedReplacingMergeTree(repair_generation)
('/clickhouse/tables/{shard}/request_insight_hourly_v2_repair', '{replica}')
PARTITION BY toYYYYMMDD(bucket_start)
ORDER BY (service_id, shape, bucket_start, batch_id, publication_state,
          url, country, cf_status, cf_cache, cf_transport, cf_ost, cf_p_type, cf_method, cf_c_type, cf_c_speed, cf_city, cf_region, cf_asn, cf_ua, cf_referer, cf_waf_sig)
TTL bucket_start + INTERVAL 30 DAY
SETTINGS ttl_only_drop_parts = 1;

CREATE TABLE IF NOT EXISTS request_insight_hourly_v2_repair_marker
(
    service_id LowCardinality(String),
    bucket_start DateTime('UTC'),
    batch_id UUID,
    repair_generation UInt64,
    source_checksum String,
    built_at UInt64 DEFAULT 0,
    written_at UInt64 DEFAULT 0
)
ENGINE = ReplicatedReplacingMergeTree(repair_generation)
('/clickhouse/tables/{shard}/request_insight_hourly_v2_repair_marker', '{replica}')
PARTITION BY toYYYYMMDD(bucket_start)
ORDER BY (service_id, bucket_start, batch_id)
TTL bucket_start + INTERVAL 30 DAY
SETTINGS ttl_only_drop_parts = 1;

CREATE VIEW IF NOT EXISTS request_insight_hourly_v2_effective AS
WITH latest_markers AS
(
    SELECT service_id, bucket_start, batch_id, repair_generation
    FROM request_insight_hourly_v2_repair_marker FINAL
)
SELECT b.*
FROM request_insight_hourly_v2 AS b
WHERE (b.service_id, b.bucket_start, b.batch_id) NOT IN
(
    SELECT service_id, bucket_start, batch_id FROM latest_markers
)
UNION ALL
SELECT
    r.service_id, r.bucket_start, r.shape, r.batch_id, r.publication_state,
    r.url, r.country, r.cf_status, r.cf_cache, r.cf_transport, r.cf_ost, r.cf_p_type,
    r.cf_method, r.cf_c_type, r.cf_c_speed, r.cf_city, r.cf_region, r.cf_asn, r.cf_ua,
    r.cf_referer, r.cf_waf_sig, r.request_count, r.row_count
FROM (SELECT * FROM request_insight_hourly_v2_repair FINAL) AS r
INNER JOIN latest_markers AS m
    ON r.service_id = m.service_id
    AND r.bucket_start = m.bucket_start
    AND r.batch_id = m.batch_id
    AND r.repair_generation = m.repair_generation;

CREATE TABLE IF NOT EXISTS request_insight_hourly_settled_v1
(
    service_id LowCardinality(String),
    bucket_start DateTime('UTC') CODEC(Delta, ZSTD(1)),
    shape LowCardinality(String),
    url String CODEC(ZSTD(1)),
    country LowCardinality(String),
    cf_status LowCardinality(String),
    cf_cache LowCardinality(String),
    cf_transport LowCardinality(String),
    cf_ost LowCardinality(String),
    cf_p_type LowCardinality(String),
    cf_method LowCardinality(String),
    cf_c_type LowCardinality(String),
    cf_c_speed LowCardinality(String),
    cf_city LowCardinality(String),
    cf_region LowCardinality(String),
    cf_asn LowCardinality(String),
    cf_ua LowCardinality(String),
    cf_referer LowCardinality(String),
    cf_waf_sig LowCardinality(String),
    generation UInt64 CODEC(ZSTD(1)),
    request_count Float64,
    row_count UInt64
)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/request_insight_hourly_settled_v1', '{replica}')
PARTITION BY toYYYYMMDD(bucket_start)
ORDER BY (service_id, shape, bucket_start, generation,
          url, country, cf_status, cf_cache, cf_transport, cf_ost, cf_p_type, cf_method, cf_c_type, cf_c_speed, cf_city, cf_region, cf_asn, cf_ua, cf_referer, cf_waf_sig)
TTL bucket_start + INTERVAL 30 DAY
SETTINGS ttl_only_drop_parts = 1;

CREATE TABLE IF NOT EXISTS request_insight_hourly_settled_v1_marker
(
    service_id LowCardinality(String),
    bucket_start DateTime('UTC'),
    generation UInt64,
    source_rows UInt64,
    batch_checksum UInt64,
    source_digest String,
    built_at UInt64
)
ENGINE = ReplicatedReplacingMergeTree(generation)
('/clickhouse/tables/{shard}/request_insight_hourly_settled_v1_marker', '{replica}')
ORDER BY (service_id, bucket_start)
TTL bucket_start + INTERVAL 30 DAY;

CREATE TABLE IF NOT EXISTS request_insight_hourly_settled_v1_dirty
(
    service_id LowCardinality(String),
    bucket_start DateTime('UTC'),
    dirty_at UInt64
)
ENGINE = ReplicatedReplacingMergeTree(dirty_at)
('/clickhouse/tables/{shard}/request_insight_hourly_settled_v1_dirty', '{replica}')
ORDER BY (service_id, bucket_start)
TTL bucket_start + INTERVAL 35 DAY;
