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
    INDEX idx_batch_id batch_id TYPE bloom_filter(0.001) GRANULARITY 1
)
ENGINE = ReplicatedReplacingMergeTree(manifest_version)
('/clickhouse/tables/{shard}/high_scale_batch_publications', '{replica}')
ORDER BY (service_id, domain, generation, batch_id)
TTL toDateTime(updated_at) + INTERVAL 120 DAY;

-- Fact and aggregate readers must join or filter against the latest
-- publication row and require publication_state = 'visible'. Every table that
-- references this fence uses a 30-day TTL (and the batch-free hourly rollup
-- uses 90 days), so retaining rows for 120 days from updated_at stays strictly
-- past all source TTLs. The external manifest store remains authoritative for
-- retries and replay.
