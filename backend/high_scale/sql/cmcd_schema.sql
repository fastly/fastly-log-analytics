CREATE TABLE IF NOT EXISTS cmcd_projection_facts
(
    service_id LowCardinality(String),
    projection_key UUID,
    request_event_id UUID,
    event_timestamp DateTime64(3, 'UTC'),
    batch_id UUID,
    publication_state Enum8('pending' = 1, 'visible' = 2),
    cmcd Map(String, String),
    country LowCardinality(String),
    asn Nullable(UInt32),
    sample_prob Float64 DEFAULT 1,
    _cmcd_sid String MATERIALIZED cmcd['sid'],
    _cmcd_sid_h UInt64 MATERIALIZED cityHash64(cmcd['sid']),
    _cmcd_cid String MATERIALIZED cmcd['cid'],
    _cmcd_ot LowCardinality(String) MATERIALIZED cmcd['ot'],
    _cmcd_sf LowCardinality(String) MATERIALIZED cmcd['sf'],
    _cmcd_st LowCardinality(String) MATERIALIZED cmcd['st'],
    _cmcd_bl Nullable(Float64) MATERIALIZED toFloat64OrNull(cmcd['bl']),
    _cmcd_br Nullable(Float64) MATERIALIZED toFloat64OrNull(cmcd['br']),
    _cmcd_mtp Nullable(Float64) MATERIALIZED toFloat64OrNull(cmcd['mtp']),
    _cmcd_tb Nullable(Float64) MATERIALIZED toFloat64OrNull(cmcd['tb']),
    _cmcd_bs Nullable(UInt8) MATERIALIZED if(cmcd['bs'] = '', NULL, cmcd['bs'] IN ('true', '1', 'True', 'TRUE')),
    _cmcd_su Nullable(UInt8) MATERIALIZED if(cmcd['su'] = '', NULL, cmcd['su'] IN ('true', '1', 'True', 'TRUE')),
    _cmcd_has_event UInt8 MATERIALIZED toUInt8(cmcd['sid'] != '' OR mapContains(cmcd, 'br') OR mapContains(cmcd, 'bl') OR mapContains(cmcd, 'ot')),
    INDEX idx_batch_id batch_id TYPE bloom_filter(0.001) GRANULARITY 1
)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/cmcd_projection_facts', '{replica}')
PARTITION BY toYYYYMMDD(event_timestamp)
ORDER BY (service_id, toStartOfHour(event_timestamp), event_timestamp, projection_key)
TTL toDateTime(event_timestamp) + INTERVAL 30 DAY
SETTINGS index_granularity = 8192,
         map_serialization_version = 'basic',
         map_serialization_version_for_zero_level_parts = 'basic',
         ttl_only_drop_parts = 1,
         merge_selector_base = 8;
