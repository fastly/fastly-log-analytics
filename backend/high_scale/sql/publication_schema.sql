CREATE TABLE IF NOT EXISTS high_scale_batch_publications
(
    batch_id String,
    service_id LowCardinality(String),
    domain LowCardinality(String),
    generation String,
    batch_digest String,
    expected_rows UInt64,
    visible_rows UInt64,
    quorum_acked UInt8,
    publication_state Enum8('pending' = 1, 'visible' = 2, 'retired' = 3),
    manifest_version UInt64,
    updated_at DateTime64(3, 'UTC'),
    INDEX idx_batch_id batch_id TYPE bloom_filter(0.01) GRANULARITY 1,
    INDEX idx_updated_at updated_at TYPE minmax GRANULARITY 4
)
ENGINE = ReplicatedReplacingMergeTree(manifest_version)
('/clickhouse/tables/{shard}/high_scale_batch_publications', '{replica}')
ORDER BY (service_id, domain, generation, batch_id)
TTL toDateTime(updated_at) + INTERVAL 60 DAY
SETTINGS merge_selector_base = 8;

-- Fact and aggregate readers must join or filter against the latest
-- publication row and require publication_state = 'visible'. Every table that
-- references this fence uses a 30-day TTL (the 90-day hourly rollups are
-- batch-free), so retaining rows for 60 days from updated_at stays strictly
-- past all fenced source TTLs with a 30-day safety margin. The external
-- manifest store remains authoritative for retries and replay.
