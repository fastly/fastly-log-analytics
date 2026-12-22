CREATE TABLE IF NOT EXISTS request_facts
(
    service_id LowCardinality(String),
    event_id UUID,
    event_timestamp DateTime64(3, 'UTC'),
    ingest_timestamp DateTime64(3, 'UTC'),
    source_object_key String,
    source_object_version String,
    line_ordinal UInt64,
    transform_version LowCardinality(String),
    batch_id UUID,
    publication_state Enum8('pending' = 1, 'visible' = 2),
    country LowCardinality(String),
    client_ip String,
    url String,
    custom_fields Map(String, String),
    cmcd Map(String, String),
    capture_v1 UInt32 DEFAULT 0,
-- CF_MATERIALIZED_BEGIN
    `_cf__bot_name` LowCardinality(String) MATERIALIZED custom_fields['_bot_name'],
    `_cf__fla_encoding_captured_v1` LowCardinality(String) MATERIALIZED custom_fields['_fla_encoding_captured_v1'],
    `_cf__fla_insight_capture_v1` LowCardinality(String) MATERIALIZED custom_fields['_fla_insight_capture_v1'],
    `_cf_age` String MATERIALIZED custom_fields['age'],
    `_cf_asn` LowCardinality(String) MATERIALIZED custom_fields['asn'],
    `_cf_backend` LowCardinality(String) MATERIALIZED custom_fields['backend'],
    `_cf_bytes` String MATERIALIZED custom_fields['bytes'],
    `_cf_c_speed` LowCardinality(String) MATERIALIZED custom_fields['c_speed'],
    `_cf_c_type` LowCardinality(String) MATERIALIZED custom_fields['c_type'],
    `_cf_cache` LowCardinality(String) MATERIALIZED custom_fields['cache'],
    `_cf_cid` LowCardinality(String) MATERIALIZED custom_fields['cid'],
    `_cf_city` LowCardinality(String) MATERIALIZED custom_fields['city'],
    `_cf_conn_requests` LowCardinality(String) MATERIALIZED custom_fields['conn_requests'],
    `_cf_delivery_rate` String MATERIALIZED custom_fields['delivery_rate'],
    `_cf_digest` String MATERIALIZED custom_fields['digest'],
    `_cf_edge` LowCardinality(String) MATERIALIZED custom_fields['edge'],
    `_cf_edge_score_reason` LowCardinality(String) MATERIALIZED custom_fields['edge_score_reason'],
    `_cf_edge_sid` LowCardinality(String) MATERIALIZED custom_fields['edge_sid'],
    `_cf_elapsed` String MATERIALIZED custom_fields['elapsed'],
    `_cf_hits` LowCardinality(String) MATERIALIZED custom_fields['hits'],
    `_cf_host` LowCardinality(String) MATERIALIZED custom_fields['host'],
    `_cf_io_input_format` LowCardinality(String) MATERIALIZED custom_fields['io_input_format'],
    `_cf_io_output_format` LowCardinality(String) MATERIALIZED custom_fields['io_output_format'],
    `_cf_ipv6` LowCardinality(String) MATERIALIZED custom_fields['ipv6'],
    `_cf_is_bot` LowCardinality(String) MATERIALIZED custom_fields['is_bot'],
    `_cf_is_ipv6` LowCardinality(String) MATERIALIZED custom_fields['is_ipv6'],
    `_cf_is_shield` LowCardinality(String) MATERIALIZED custom_fields['is_shield'],
    `_cf_is_ssl` LowCardinality(String) MATERIALIZED custom_fields['is_ssl'],
    `_cf_ja3` LowCardinality(String) MATERIALIZED custom_fields['ja3'],
    `_cf_ja4` LowCardinality(String) MATERIALIZED custom_fields['ja4'],
    `_cf_lat` String MATERIALIZED custom_fields['lat'],
    `_cf_lon` String MATERIALIZED custom_fields['lon'],
    `_cf_method` LowCardinality(String) MATERIALIZED custom_fields['method'],
    `_cf_metro` LowCardinality(String) MATERIALIZED custom_fields['metro'],
    `_cf_ngwaf_bot` LowCardinality(String) MATERIALIZED custom_fields['ngwaf_bot'],
    `_cf_ngwaf_bot_category` LowCardinality(String) MATERIALIZED custom_fields['ngwaf_bot_category'],
    `_cf_ngwaf_wellknown_bot` LowCardinality(String) MATERIALIZED custom_fields['ngwaf_wellknown_bot'],
    `_cf_obytes` String MATERIALIZED custom_fields['obytes'],
    `_cf_oconnect_ms` String MATERIALIZED custom_fields['oconnect_ms'],
    `_cf_oip` LowCardinality(String) MATERIALIZED custom_fields['oip'],
    `_cf_oretries` LowCardinality(String) MATERIALIZED custom_fields['oretries'],
    `_cf_ost` LowCardinality(String) MATERIALIZED custom_fields['ost'],
    `_cf_ottfb` String MATERIALIZED custom_fields['ottfb'],
    `_cf_ottlb` String MATERIALIZED custom_fields['ottlb'],
    `_cf_p_desc` LowCardinality(String) MATERIALIZED custom_fields['p_desc'],
    `_cf_p_type` LowCardinality(String) MATERIALIZED custom_fields['p_type'],
    `_cf_ploss` String MATERIALIZED custom_fields['ploss'],
    `_cf_pop` LowCardinality(String) MATERIALIZED custom_fields['pop'],
    `_cf_prid` LowCardinality(String) MATERIALIZED custom_fields['prid'],
    `_cf_proto` LowCardinality(String) MATERIALIZED custom_fields['proto'],
    `_cf_protocol` LowCardinality(String) MATERIALIZED custom_fields['protocol'],
    `_cf_referer` LowCardinality(String) MATERIALIZED custom_fields['referer'],
    `_cf_region` LowCardinality(String) MATERIALIZED custom_fields['region'],
    `_cf_req_header_bytes` String MATERIALIZED custom_fields['req_header_bytes'],
    `_cf_resp_bytes` String MATERIALIZED custom_fields['resp_bytes'],
    `_cf_resp_header_content_encoding` LowCardinality(String) MATERIALIZED custom_fields['resp_header_content_encoding'],
    `_cf_retrans` String MATERIALIZED custom_fields['retrans'],
    `_cf_rid` String MATERIALIZED custom_fields['rid'],
    `_cf_rtt_min` String MATERIALIZED custom_fields['rtt_min'],
    `_cf_rtt_var` String MATERIALIZED custom_fields['rtt_var'],
    `_cf_sample_prob` String MATERIALIZED custom_fields['sample_prob'],
    `_cf_server_region` LowCardinality(String) MATERIALIZED custom_fields['server_region'],
    `_cf_span_id` String MATERIALIZED custom_fields['span_id'],
    `_cf_status` LowCardinality(String) MATERIALIZED custom_fields['status'],
    `_cf_tcp_rtt` String MATERIALIZED custom_fields['tcp_rtt'],
    `_cf_tls` LowCardinality(String) MATERIALIZED custom_fields['tls'],
    `_cf_tls_cipher` LowCardinality(String) MATERIALIZED custom_fields['tls_cipher'],
    `_cf_tls_ciphers_sha` LowCardinality(String) MATERIALIZED custom_fields['tls_ciphers_sha'],
    `_cf_trace_id` String MATERIALIZED custom_fields['trace_id'],
    `_cf_transport` LowCardinality(String) MATERIALIZED custom_fields['transport'],
    `_cf_ttfb` String MATERIALIZED custom_fields['ttfb'],
    `_cf_ttl` String MATERIALIZED custom_fields['ttl'],
    `_cf_ua` LowCardinality(String) MATERIALIZED custom_fields['ua'],
    `_cf_waf` LowCardinality(String) MATERIALIZED custom_fields['waf'],
    `_cf_waf_blocked_rules` LowCardinality(String) MATERIALIZED custom_fields['waf_blocked_rules'],
    `_cf_waf_logged_rules` LowCardinality(String) MATERIALIZED custom_fields['waf_logged_rules'],
    `_cf_waf_ms` String MATERIALIZED custom_fields['waf_ms'],
    `_cf_waf_resp` LowCardinality(String) MATERIALIZED custom_fields['waf_resp'],
    `_cf_waf_sig` LowCardinality(String) MATERIALIZED custom_fields['waf_sig'],
-- CF_MATERIALIZED_END
    INDEX idx_cf_rid custom_fields['rid'] TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_cf_edge_sid custom_fields['edge_sid'] TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_capture_v1 capture_v1 TYPE minmax GRANULARITY 1,
    INDEX idx_mat_cf_rid _cf_rid TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_mat_cf_edge_sid _cf_edge_sid TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_mat_cf_trace_id _cf_trace_id TYPE bloom_filter(0.01) GRANULARITY 4,
    INDEX idx_batch_id batch_id TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_publication_state publication_state TYPE minmax GRANULARITY 1,
    INDEX idx_client_ip client_ip TYPE bloom_filter(0.01) GRANULARITY 1
)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/request_facts', '{replica}')
PARTITION BY toYYYYMMDD(event_timestamp)
ORDER BY (service_id, toStartOfHour(event_timestamp), event_timestamp)
TTL toDateTime(event_timestamp) + INTERVAL 30 DAY
SETTINGS index_granularity = 8192,
         map_serialization_version = 'with_buckets',
         map_serialization_version_for_zero_level_parts = 'with_buckets',
         map_buckets_strategy = 'constant',
         max_buckets_in_map = 64,
         map_buckets_min_avg_size = 0;


CREATE TABLE IF NOT EXISTS request_aggregates
(
    service_id LowCardinality(String),
    bucket_start DateTime('UTC'),
    dimension LowCardinality(String),
    value String,
    request_count UInt64,
    batch_id UUID,
    publication_state Enum8('pending' = 1, 'visible' = 2),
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
TTL bucket_start + INTERVAL 30 DAY;

CREATE TABLE IF NOT EXISTS request_aggregates_1h
(
    service_id LowCardinality(String),
    bucket_start DateTime('UTC'),
    dimension LowCardinality(String),
    value String,
    request_count UInt64,
    batch_id UUID DEFAULT toUUID('00000000-0000-0000-0000-000000000000'),
    PROJECTION proj_hour_totals
    (
        SELECT
            service_id,
            dimension,
            bucket_start,
            value,
            sum(request_count)
        GROUP BY
            service_id,
            dimension,
            bucket_start,
            value
    )
)
ENGINE = ReplicatedSummingMergeTree('/clickhouse/tables/{shard}/request_aggregates_1h', '{replica}')
PARTITION BY toYYYYMM(bucket_start)
ORDER BY (service_id, dimension, bucket_start, value, batch_id)
TTL bucket_start + INTERVAL 90 DAY
SETTINGS deduplicate_merge_projection_mode = 'rebuild';

-- Never dropped and recreated: every start runs this file, and a batch another worker inserts in between would be
-- missing from the hourly table for good.
CREATE MATERIALIZED VIEW IF NOT EXISTS request_aggregates_1h_mv
TO request_aggregates_1h
AS SELECT
    service_id,
    toStartOfHour(bucket_start) AS bucket_start,
    dimension,
    value,
    sum(request_count) AS request_count,
    batch_id
FROM request_aggregates
WHERE publication_state = 'visible'
GROUP BY
    service_id,
    bucket_start,
    dimension,
    value,
    batch_id;

CREATE TABLE IF NOT EXISTS request_insight_hourly_v2
(
    service_id LowCardinality(String),
    bucket_start DateTime('UTC'),
    shape LowCardinality(String),
    batch_id UUID,
    publication_state Enum8('pending' = 1, 'visible' = 2),
    url String,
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
TTL bucket_start + INTERVAL 30 DAY;

CREATE TABLE IF NOT EXISTS request_insight_hourly_v2_repair
(
    service_id LowCardinality(String),
    bucket_start DateTime('UTC'),
    shape LowCardinality(String),
    batch_id UUID,
    publication_state Enum8('pending' = 1, 'visible' = 2),
    url String,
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
TTL bucket_start + INTERVAL 30 DAY;

CREATE TABLE IF NOT EXISTS request_insight_hourly_v2_repair_marker
(
    service_id LowCardinality(String),
    bucket_start DateTime('UTC'),
    batch_id UUID,
    repair_generation UInt64,
    source_checksum String
)
ENGINE = ReplicatedReplacingMergeTree(repair_generation)
('/clickhouse/tables/{shard}/request_insight_hourly_v2_repair_marker', '{replica}')
PARTITION BY toYYYYMMDD(bucket_start)
ORDER BY (service_id, bucket_start, batch_id)
TTL bucket_start + INTERVAL 30 DAY;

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

CREATE MATERIALIZED VIEW IF NOT EXISTS request_insight_hourly_v2_mv
TO request_insight_hourly_v2
AS SELECT service_id, bucket_start, k.1 AS shape, batch_id, publication_state,
    k.2 AS url, k.3 AS country, k.4 AS cf_status, k.5 AS cf_cache, k.6 AS cf_transport, k.7 AS cf_ost, k.8 AS cf_p_type, k.9 AS cf_method, k.10 AS cf_c_type, k.11 AS cf_c_speed, k.12 AS cf_city, k.13 AS cf_region, k.14 AS cf_asn, k.15 AS cf_ua, k.16 AS cf_referer, k.17 AS cf_waf_sig,
    sum(sample_weight) AS request_count,
    count() AS row_count
FROM (
    SELECT service_id, toStartOfHour(event_timestamp) AS bucket_start, batch_id, publication_state,
    custom_fields['sample_prob'] AS sample_prob,
    ifNull(if(isFinite(toFloat64OrNull(sample_prob)) AND toFloat64OrNull(sample_prob) > 0 AND toFloat64OrNull(sample_prob) <= 1,
        1.0 / toFloat64OrNull(sample_prob), 1.0), 1.0) AS sample_weight,
    [('url_status', url, '', custom_fields['status'], '', '', '', '', '', '', '', '', '', '', '', '', ''),
     ('url_cache', url, '', '', custom_fields['cache'], '', '', '', '', '', '', '', '', '', '', '', ''),
     ('misc', '', '', '', custom_fields['cache'], custom_fields['transport'], custom_fields['ost'], custom_fields['p_type'], custom_fields['method'], custom_fields['c_type'], custom_fields['c_speed'], '', '', '', '', '', ''),
     ('geo', '', CAST(country AS String), custom_fields['status'], '', '', '', '', '', '', '', custom_fields['city'], custom_fields['region'], '', '', '', ''),
     ('asn', '', '', '', '', '', '', custom_fields['p_type'], '', '', '', '', '', custom_fields['asn'], '', '', ''),
     ('ua', '', '', '', '', '', '', '', '', '', '', '', '', '', custom_fields['ua'], '', ''),
     ('referer', '', '', '', '', '', '', '', '', '', '', '', '', '', '', custom_fields['referer'], ''),
     ('waf', '', '', '', '', '', '', '', '', '', '', '', '', '', '', '', custom_fields['waf_sig'])] AS keys
    FROM request_facts
)
ARRAY JOIN keys AS k
GROUP BY service_id, bucket_start, shape, batch_id, publication_state, url, country, cf_status, cf_cache, cf_transport, cf_ost, cf_p_type, cf_method, cf_c_type, cf_c_speed, cf_city, cf_region, cf_asn, cf_ua, cf_referer, cf_waf_sig;
