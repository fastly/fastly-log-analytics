CREATE TABLE IF NOT EXISTS rum_vitals_facts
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
    client_id String,
    request_event_id Nullable(UUID),
    req_id String,
    metric_name LowCardinality(String),
    metric_value Float64,
    metric_rating LowCardinality(String),
    pathname String,
    country LowCardinality(String),
    browser LowCardinality(String),
    os LowCardinality(String),
    device LowCardinality(String),
    city String,
    region LowCardinality(String),
    pop LowCardinality(String),
    tls LowCardinality(String),
    ttfb Nullable(Float64),
    edge_sid Nullable(String),
    trace_id Nullable(String),
    resource_url String,
    asn LowCardinality(String),
    sample_rate Float64 DEFAULT 1,
    INDEX idx_rum_req_id req_id TYPE bloom_filter(0.01) GRANULARITY 4,
    INDEX idx_rum_client_id client_id TYPE bloom_filter(0.01) GRANULARITY 4,
    INDEX idx_rum_edge_sid edge_sid TYPE bloom_filter(0.01) GRANULARITY 4,
    INDEX idx_rum_trace_id trace_id TYPE bloom_filter(0.01) GRANULARITY 4,
    INDEX idx_batch_id batch_id TYPE bloom_filter(0.01) GRANULARITY 4
)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/rum_vitals_facts', '{replica}')
PARTITION BY toYYYYMMDD(event_timestamp)
ORDER BY (service_id, toStartOfHour(event_timestamp), event_timestamp)
TTL toDateTime(event_timestamp) + INTERVAL 30 DAY
SETTINGS ttl_only_drop_parts = 1,
         merge_selector_base = 8;

CREATE TABLE IF NOT EXISTS rum_error_facts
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
    client_id String,
    request_event_id Nullable(UUID),
    req_id String,
    error_message String,
    error_file String,
    pathname String,
    country LowCardinality(String),
    error_line UInt32,
    error_col UInt32,
    browser LowCardinality(String),
    os LowCardinality(String),
    device LowCardinality(String),
    city String,
    region LowCardinality(String),
    pop LowCardinality(String),
    tls LowCardinality(String),
    ttfb Nullable(Float64),
    edge_sid Nullable(String),
    trace_id Nullable(String),
    resource_url String,
    asn LowCardinality(String),
    sample_rate Float64 DEFAULT 1,
    INDEX idx_rum_req_id req_id TYPE bloom_filter(0.01) GRANULARITY 4,
    INDEX idx_rum_client_id client_id TYPE bloom_filter(0.01) GRANULARITY 4,
    INDEX idx_rum_edge_sid edge_sid TYPE bloom_filter(0.01) GRANULARITY 4,
    INDEX idx_rum_trace_id trace_id TYPE bloom_filter(0.01) GRANULARITY 4,
    INDEX idx_batch_id batch_id TYPE bloom_filter(0.01) GRANULARITY 4
)
ENGINE = ReplicatedMergeTree('/clickhouse/tables/{shard}/rum_error_facts', '{replica}')
PARTITION BY toYYYYMMDD(event_timestamp)
ORDER BY (service_id, toStartOfHour(event_timestamp), event_timestamp)
TTL toDateTime(event_timestamp) + INTERVAL 30 DAY
SETTINGS ttl_only_drop_parts = 1,
         merge_selector_base = 8;
