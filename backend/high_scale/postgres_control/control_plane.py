"""Transactional Postgres control-plane state for the isolated high-scale slice."""

from __future__ import annotations

import contextvars
import hashlib
import json
import logging
import math
import re
import threading
import uuid
from collections.abc import Iterator, Mapping, Sequence
from concurrent.futures import ThreadPoolExecutor
from contextlib import contextmanager
from dataclasses import dataclass
from datetime import UTC, datetime, timedelta
from typing import Any

import psycopg
from psycopg_pool import ConnectionPool

from backend.core.metadata.base import get_pg_pool
from backend.core.metadata.fos_usage import record_log_delivery_puts
from backend.high_scale.archive import (
    ArchiveArtifact,
    ArchiveManifest,
    ArchiveSourceEntry,
    ArchiveSourceObject,
    ArchiveState,
    validate_archive_transition,
)
from backend.high_scale.ingest_controller import (
    INITIAL_SOURCE_CURSOR,
    RUM_SOURCE_DOMAINS,
    TERMINAL_SOURCE_CURSOR_PREFIX,
)

logger = logging.getLogger("backend.high_scale.postgres_control")
_SOURCE_RETRY_BASE_SECONDS = 30.0
_SOURCE_RETRY_MAX_SECONDS = 3600.0
_DEFERRED_SOURCE_RETRY_DELAY_SECONDS = 2.0

# Bucket labels match the legacy ``ingested_files`` log-activity shape the usage page joins with Fastly stats.
# About 130 flushes on a ~35-node service: the average settles within ~1% of a 4x larger sample.
REQUEST_FLUSH_SAMPLE_OBJECTS = 5000

# Request keys sort by delivery minute, so bounding ``object_key`` walks the ``(service_id, object_key)`` index.
# The anchor recovers the service's configured key prefix, and request keys all sort below its RUM keys.
_REQUEST_KEY_BASE_CTE = (
    "anchor AS (SELECT left(object_key, strpos(object_key, 'raw/request/') - 1) AS base "
    "FROM high_scale_source_objects WHERE service_id=%s AND domain='request' "
    "AND strpos(object_key, 'raw/request/') > 0 LIMIT 1)"
)
_FLUSH_TIMESTAMP_RE = r"\d{4}-\d{2}-\d{2}T\d{2}:\d{2}:\d{2}"
_INGESTED = "status NOT IN ('discovered', 'claimed')"
# Raw lines Fastly delivered; rows recorded before line counts existed fall back to their decoded rows.
_LOG_LINES = "coalesce(log_lines, accepted_rows + malformed_rows)"
# Fastly names the minute partition and the basename from the same timestamp; the pad matches the legacy reader.
_FLUSH_PARTITION_PAD = timedelta(hours=2)

_ACTIVITY_BUCKET_LABELS = {
    "second": "%Y-%m-%dT%H:%M:%S",
    "minute": "%Y-%m-%dT%H:%M",
    "hour": "%Y-%m-%dT%H:00",
    "day": "%Y-%m-%d",
}
_ACTIVITY_HOUR_LABELS = {"hour": "%Y-%m-%dT%H:00", "day": "%Y-%m-%d"}
# Hours counted and stored per transaction, so a first view cut short by a timeout keeps what it finished.
_ACTIVITY_BACKFILL_HOURS = 72
_ACTIVITY_BACKFILL_GUARD = threading.Lock()
_ACTIVITY_BACKFILL_INFLIGHT: set[str] = set()


def _format_activity_bucket(bucket: Any, label: str) -> str:
    if isinstance(bucket, datetime):
        if bucket.tzinfo is not None:
            bucket = bucket.astimezone(UTC)
        return bucket.strftime(label)
    return str(bucket)


def _try_acquire_activity_backfill(service_id: str) -> bool:
    with _ACTIVITY_BACKFILL_GUARD:
        if service_id in _ACTIVITY_BACKFILL_INFLIGHT:
            return False
        _ACTIVITY_BACKFILL_INFLIGHT.add(service_id)
        return True


def _release_activity_backfill(service_id: str) -> None:
    with _ACTIVITY_BACKFILL_GUARD:
        _ACTIVITY_BACKFILL_INFLIGHT.discard(service_id)


# Advisory lock keys; 2080406 is the ClickHouse control schema lock in backend/core/clickhouse/health.py.
SCHEMA_LOCK_KEY = 2080407
COMMITTED_MANIFEST_INDEX_LOCK_KEY = 2080408
MIGRATION_MEMBERSHIP_LOCK_KEY = 4_606_595_298_871_122_249
INSIGHTS_MIGRATION_ID = "request_insight_hourly_v2:1"
SOURCE_FRONTIER_LOCK_SEED = 2080409
SERVICE_LOCK_SEED = 2080410
ARCHIVE_EXPIRY_MARGIN_DAYS = 1
FOS_MINIMUM_BILLING_DAYS = 30
USAGE_BILLING_LOOKBACK_DAYS = 30
BILLING_LEDGER_RETENTION_DAYS = FOS_MINIMUM_BILLING_DAYS + USAGE_BILLING_LOOKBACK_DAYS
# A pruned ledger row stopped being billed at least this long before it was pruned.
PRUNED_BILLING_AGE_DAYS = FOS_MINIMUM_BILLING_DAYS + ARCHIVE_EXPIRY_MARGIN_DAYS + 1
CONSUMED_AUTHORIZATION_RETENTION_DAYS = 1
ARCHIVED_MANIFEST_SOURCES_RETENTION_DAYS = 1
SETTLED_PUBLICATION_RETENTION_DAYS = 7
_REAPER_NONEMPTY_DEFAULT_TTL_S = 21600.0
_REAPER_NONEMPTY_TOMBSTONE_TTL_S = 3600.0
_REAPER_NONEMPTY_PRUNE_LIMIT = 200
# Matches the 7-day lookback used by request accounting and size sampling queries.
SOURCE_DELETED_ROLLUP_MIN_AGE_DAYS = 7
_PUBLICATION_PARENT_DOMAINS: dict[str, str] = {
    "request": "request",
    "request_aggregate": "request",
    "cmcd": "request",
    "cmcd_aggregate": "request",
    "cmcd_summary": "request",
    "cmcd_dims": "request",
    "cmcd_session_minute": "request",
    "session_gap_buckets": "request",
    "origin_summary": "request",
    "origin_dimensions": "request",
    "performance_summary": "request",
    "performance_dimensions": "request",
    "performance_scatter": "request",
    "value_summary": "request",
    "assets_dims": "request",
    "assets_hotspots": "request",
    "security_dimensions": "request",
    "network_dimensions": "request",
    "rum_vitals": "rum_vitals",
    "rum_vitals_aggregate": "rum_vitals",
    "rum_errors": "rum_errors",
    "rum_errors_aggregate": "rum_errors",
}
# The domains a RUM reset owns; every other domain is request data.
RUM_PUBLICATION_DOMAINS = tuple(
    sorted(domain for domain, parent in _PUBLICATION_PARENT_DOMAINS.items() if parent != "request")
)

# Every pod runs this at boot. The transaction lock serializes them: concurrent CREATE TABLE IF NOT EXISTS races on
# the catalog, and concurrent constraint swaps would each drop the other's constraint.
SCHEMA_DDL = f"""
SELECT pg_advisory_xact_lock({SCHEMA_LOCK_KEY});
CREATE TABLE IF NOT EXISTS high_scale_ownership (
    service_id TEXT PRIMARY KEY, owner_epoch BIGINT NOT NULL CHECK (owner_epoch > 0),
    current_owner TEXT NOT NULL, previous_owner TEXT, source_cursor TEXT NOT NULL,
    drain_complete BOOLEAN NOT NULL DEFAULT FALSE, cutover_committed BOOLEAN NOT NULL DEFAULT FALSE,
    rollback_allowed BOOLEAN NOT NULL DEFAULT FALSE, updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
-- How late pruned ledger rows were still billed, so usage windows reaching past it report incomplete.
DO $$
BEGIN
    IF to_regclass('high_scale_billing_prune_horizons') IS NULL THEN
        CREATE TABLE high_scale_billing_prune_horizons (
            service_id TEXT PRIMARY KEY, billed_through TIMESTAMPTZ NOT NULL
        );
        -- Rows may already have been pruned before this table existed.
        INSERT INTO high_scale_billing_prune_horizons
        SELECT service_id, clock_timestamp() - make_interval(days => {PRUNED_BILLING_AGE_DAYS})
        FROM high_scale_ownership;
    END IF;
END $$;
CREATE TABLE IF NOT EXISTS high_scale_source_cursors (
    service_id TEXT NOT NULL, domain TEXT NOT NULL, source_cursor TEXT NOT NULL,
    reinspection_cursor TEXT NOT NULL DEFAULT '__initial__',
    forward_pages_since_reinspection INTEGER NOT NULL DEFAULT 0 CHECK (forward_pages_since_reinspection >= 0),
    last_listed_at TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (service_id, domain),
    FOREIGN KEY (service_id) REFERENCES high_scale_ownership(service_id) ON DELETE CASCADE
);
CREATE TABLE IF NOT EXISTS high_scale_partition_cursors (
    service_id TEXT NOT NULL, domain TEXT NOT NULL, partition_id TEXT NOT NULL DEFAULT 'default',
    source_cursor TEXT NOT NULL, last_listed_at TIMESTAMPTZ,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (service_id, domain, partition_id),
    FOREIGN KEY (service_id) REFERENCES high_scale_ownership(service_id) ON DELETE CASCADE
);
CREATE TABLE IF NOT EXISTS high_scale_source_objects (
    object_id TEXT PRIMARY KEY, service_id TEXT NOT NULL, domain TEXT NOT NULL,
    object_key TEXT NOT NULL, checksum TEXT NOT NULL, size_bytes BIGINT NOT NULL CHECK (size_bytes >= 0),
    version TEXT, status TEXT NOT NULL CHECK (status IN (
        'discovered', 'claimed', 'appended', 'archived', 'acknowledged', 'source_deleted', 'source_missing'
    )),
    owner TEXT, lease_until TIMESTAMPTZ, lease_generation BIGINT NOT NULL DEFAULT 0 CHECK (lease_generation >= 0),
    archive_manifest_id TEXT, owner_epoch BIGINT, malformed_rows BIGINT NOT NULL DEFAULT 0 CHECK (malformed_rows >= 0),
    accepted_rows BIGINT NOT NULL DEFAULT 0 CHECK (accepted_rows >= 0), last_error TEXT,
    discovered_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    decoded_bytes BIGINT CHECK (decoded_bytes >= 0),
    log_lines BIGINT CHECK (log_lines >= 0),
    failure_count INTEGER NOT NULL DEFAULT 0 CHECK (failure_count >= 0),
    retry_after TIMESTAMPTZ,
    UNIQUE (service_id, object_key)
);
-- A NULL log_lines marks an hour stored as decoded rows, which is counted again. accepted_rows repeats log_lines
-- so pods from before the column still read these rows.
CREATE TABLE IF NOT EXISTS high_scale_source_activity_hours (
    service_id TEXT NOT NULL, hour TIMESTAMPTZ NOT NULL, objects BIGINT NOT NULL,
    accepted_rows BIGINT NOT NULL, size_bytes BIGINT NOT NULL, log_lines BIGINT,
    PRIMARY KEY (service_id, hour)
);
CREATE TABLE IF NOT EXISTS high_scale_insights_hour_history (
    service_id TEXT NOT NULL, del_gen BIGINT NOT NULL CHECK (del_gen >= 0),
    table_name TEXT NOT NULL, hour_epoch BIGINT NOT NULL,
    empty BOOLEAN NOT NULL, row_count BIGINT, batch_checksum TEXT,
    earliest TIMESTAMPTZ, hour_total DOUBLE PRECISION, min_sample_prob DOUBLE PRECISION,
    invalid_status BIGINT, captured BIGINT, insight_mask BIGINT,
    requests BIGINT NOT NULL CHECK (requests >= 0),
    minute_slices JSONB,
    coverage_shapes_sig TEXT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (service_id, del_gen, table_name, hour_epoch)
);
-- Minute-bucketed billing rollup for source_deleted rows; offsets stay in [0, 60) to avoid float8 epoch loss.
CREATE TABLE IF NOT EXISTS high_scale_source_deleted_rollups (
    service_id TEXT NOT NULL, domain TEXT NOT NULL,
    discovered_minute TIMESTAMPTZ NOT NULL, deleted_minute TIMESTAMPTZ NOT NULL,
    object_count BIGINT NOT NULL CHECK (object_count >= 0),
    size_bytes BIGINT NOT NULL CHECK (size_bytes >= 0),
    discovered_offset_sum DOUBLE PRECISION NOT NULL,
    deleted_offset_sum DOUBLE PRECISION NOT NULL,
    log_lines BIGINT NOT NULL DEFAULT 0 CHECK (log_lines >= 0),
    PRIMARY KEY (service_id, domain, discovered_minute, deleted_minute)
);
-- Catalog-guarded like high_scale_archive_manifests below: unguarded ALTER/CREATE INDEX locks the table even as a no-op and deadlocks against _CONCURRENT_BILLING_INDEXES builds.
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_attribute
        WHERE attrelid = 'high_scale_source_objects'::regclass AND attname = 'log_lines' AND NOT attisdropped
    ) THEN
        ALTER TABLE high_scale_source_objects ADD COLUMN IF NOT EXISTS log_lines BIGINT CHECK (log_lines >= 0);
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_attribute
        WHERE attrelid = 'high_scale_source_objects'::regclass AND attname = 'failure_count' AND NOT attisdropped
    ) THEN
        ALTER TABLE high_scale_source_objects ADD COLUMN IF NOT EXISTS failure_count INTEGER NOT NULL DEFAULT 0 CHECK (failure_count >= 0);
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_attribute
        WHERE attrelid = 'high_scale_source_objects'::regclass AND attname = 'retry_after' AND NOT attisdropped
    ) THEN
        ALTER TABLE high_scale_source_objects ADD COLUMN IF NOT EXISTS retry_after TIMESTAMPTZ;
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_attribute
        WHERE attrelid = 'high_scale_source_activity_hours'::regclass AND attname = 'log_lines' AND NOT attisdropped
    ) THEN
        ALTER TABLE high_scale_source_activity_hours ADD COLUMN IF NOT EXISTS log_lines BIGINT;
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_attribute
        WHERE attrelid = 'high_scale_insights_hour_history'::regclass AND attname = 'minute_slices' AND NOT attisdropped
    ) THEN
        ALTER TABLE high_scale_insights_hour_history ADD COLUMN IF NOT EXISTS minute_slices JSONB;
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_attribute
        WHERE attrelid = 'high_scale_insights_hour_history'::regclass AND attname = 'coverage_shapes_sig' AND NOT attisdropped
    ) THEN
        ALTER TABLE high_scale_insights_hour_history ADD COLUMN IF NOT EXISTS coverage_shapes_sig TEXT;
    END IF;
    IF to_regclass('high_scale_source_objects_claim_idx') IS NULL THEN
        CREATE INDEX IF NOT EXISTS high_scale_source_objects_claim_idx ON high_scale_source_objects (service_id, status, lease_until);
    END IF;
    IF to_regclass('high_scale_source_objects_domain_status_idx') IS NULL THEN
        CREATE INDEX IF NOT EXISTS high_scale_source_objects_domain_status_idx ON high_scale_source_objects (service_id, domain, status);
    END IF;
END $$;
CREATE TABLE IF NOT EXISTS high_scale_archive_manifests (
    manifest_id TEXT PRIMARY KEY, service_id TEXT NOT NULL, domain TEXT NOT NULL,
    source_key TEXT NOT NULL, source_checksum TEXT NOT NULL, source_size BIGINT NOT NULL CHECK (source_size >= 0),
    source_version TEXT, artifact_uri TEXT NOT NULL, artifact_checksum TEXT NOT NULL,
    artifact_size BIGINT NOT NULL CHECK (artifact_size >= 0), row_count BIGINT NOT NULL CHECK (row_count >= 0),
    byte_count BIGINT NOT NULL CHECK (byte_count >= 0), canonical_digest TEXT NOT NULL,
    schema_version TEXT NOT NULL, transform_version TEXT NOT NULL,
    coverage_start TIMESTAMPTZ NOT NULL, coverage_end TIMESTAMPTZ NOT NULL,
    retention_deadline TIMESTAMPTZ NOT NULL, deletion_authorization_deadline TIMESTAMPTZ NOT NULL,
    archive_epoch BIGINT NOT NULL CHECK (archive_epoch >= 0), owner_epoch BIGINT NOT NULL CHECK (owner_epoch > 0),
    state TEXT NOT NULL CHECK (state IN (
        'artifact_uploading', 'artifact_verified', 'manifest_prepared',
        'manifest_committed', 'deletion_eligible', 'source_deleted'
    )),
    sources_json TEXT, archive_expired_at TIMESTAMPTZ, created_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    CHECK (coverage_end >= coverage_start), CHECK (retention_deadline >= coverage_end),
    CHECK (deletion_authorization_deadline >= retention_deadline)
);
-- Catalog-guarded so a boot with nothing to change takes no lock on the table. ALTER and CREATE INDEX lock it
-- even when IF NOT EXISTS makes them no-ops, which would queue them (and every writer behind them) behind
-- another pod's concurrent index build, and that build would then deadlock waiting for this transaction.
DO $$
BEGIN
    IF to_regclass('high_scale_archive_manifest_source_idx') IS NULL THEN
        CREATE INDEX IF NOT EXISTS high_scale_archive_manifest_source_idx
            ON high_scale_archive_manifests (service_id, source_key);
    END IF;
    IF to_regclass('high_scale_source_objects_updated_idx') IS NULL THEN
        CREATE INDEX IF NOT EXISTS high_scale_source_objects_updated_idx
            ON high_scale_source_objects (service_id, updated_at);
    END IF;
    IF to_regclass('high_scale_archive_manifests_expired_idx') IS NULL THEN
        CREATE INDEX IF NOT EXISTS high_scale_archive_manifests_expired_idx
            ON high_scale_archive_manifests (service_id, archive_expired_at);
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_class WHERE oid = 'high_scale_archive_manifests'::regclass
          AND reloptions @> ARRAY['autovacuum_vacuum_scale_factor=0.02']
    ) THEN
        ALTER TABLE high_scale_archive_manifests SET (
            autovacuum_vacuum_scale_factor = 0.02,
            autovacuum_analyze_scale_factor = 0.02
        );
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_class WHERE oid = 'high_scale_source_objects'::regclass
          AND reloptions @> ARRAY['autovacuum_vacuum_scale_factor=0.02']
    ) THEN
        ALTER TABLE high_scale_source_objects SET (
            autovacuum_vacuum_scale_factor = 0.02,
            autovacuum_analyze_scale_factor = 0.02
        );
    END IF;
END $$;
CREATE TABLE IF NOT EXISTS high_scale_archive_manifest_sources (
    manifest_id TEXT NOT NULL REFERENCES high_scale_archive_manifests(manifest_id) ON DELETE CASCADE,
    source_key TEXT NOT NULL, source_checksum TEXT NOT NULL, source_size BIGINT NOT NULL CHECK (source_size >= 0),
    source_version TEXT, row_start BIGINT NOT NULL CHECK (row_start >= 0),
    row_count BIGINT NOT NULL CHECK (row_count >= 0), deletion_deadline TIMESTAMPTZ NOT NULL,
    PRIMARY KEY (manifest_id, source_key)
);
DO $$
BEGIN
    IF to_regclass('high_scale_archive_manifest_sources_key_idx') IS NULL THEN
        CREATE INDEX IF NOT EXISTS high_scale_archive_manifest_sources_key_idx ON high_scale_archive_manifest_sources (source_key);
    END IF;
END $$;
CREATE TABLE IF NOT EXISTS high_scale_batch_claims (
    batch_id TEXT PRIMARY KEY, service_id TEXT NOT NULL, domain TEXT NOT NULL, worker_id TEXT NOT NULL,
    owner_epoch BIGINT NOT NULL CHECK (owner_epoch > 0), lease_until TIMESTAMPTZ NOT NULL,
    lease_generation BIGINT NOT NULL DEFAULT 1 CHECK (lease_generation > 0),
    state TEXT NOT NULL CHECK (state IN ('claimed', 'completed', 'released')),
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
DO $$
BEGIN
    IF to_regclass('high_scale_batch_claims_lease_idx') IS NULL THEN
        CREATE INDEX IF NOT EXISTS high_scale_batch_claims_lease_idx ON high_scale_batch_claims (service_id, state, lease_until);
    END IF;
END $$;
CREATE TABLE IF NOT EXISTS high_scale_publication_manifests (
    batch_id TEXT PRIMARY KEY, service_id TEXT NOT NULL, domain TEXT NOT NULL, generation TEXT NOT NULL,
    batch_digest TEXT NOT NULL, expected_rows BIGINT NOT NULL CHECK (expected_rows >= 0),
    visible_rows BIGINT NOT NULL DEFAULT 0 CHECK (visible_rows >= 0),
    status TEXT NOT NULL CHECK (status IN ('pending', 'visible', 'superseded', 'abandoned')),
    source_keys_json TEXT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
DO $$
BEGIN
    IF to_regclass('high_scale_publication_manifests_domain_status_idx') IS NULL THEN
        CREATE INDEX IF NOT EXISTS high_scale_publication_manifests_domain_status_idx
            ON high_scale_publication_manifests (service_id, domain, status);
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_class WHERE oid = 'high_scale_publication_manifests'::regclass
          AND reloptions @> ARRAY[
              'autovacuum_vacuum_scale_factor=0.02',
              'autovacuum_analyze_scale_factor=0.02'
          ]
    ) THEN
        ALTER TABLE high_scale_publication_manifests SET (
            autovacuum_vacuum_scale_factor = 0.02,
            autovacuum_analyze_scale_factor = 0.02
        );
    END IF;
END $$;
CREATE TABLE IF NOT EXISTS high_scale_reaper_nonempty_batches (
    table_name TEXT NOT NULL,
    batch_uuid TEXT NOT NULL,
    expires_at TIMESTAMPTZ,
    deleted_at TIMESTAMPTZ,
    PRIMARY KEY (table_name, batch_uuid)
);
DO $$
BEGIN
    IF to_regclass('high_scale_reaper_nonempty_batches_expires_idx') IS NULL THEN
        CREATE INDEX IF NOT EXISTS high_scale_reaper_nonempty_batches_expires_idx
            ON high_scale_reaper_nonempty_batches (expires_at)
            WHERE expires_at IS NOT NULL;
    END IF;
    IF to_regclass('high_scale_reaper_nonempty_batches_deleted_idx') IS NULL THEN
        CREATE INDEX IF NOT EXISTS high_scale_reaper_nonempty_batches_deleted_idx
            ON high_scale_reaper_nonempty_batches (deleted_at)
            WHERE expires_at IS NULL;
    END IF;
END $$;
CREATE TABLE IF NOT EXISTS high_scale_deletion_authorizations (
    object_id TEXT NOT NULL REFERENCES high_scale_source_objects(object_id),
    manifest_id TEXT NOT NULL REFERENCES high_scale_archive_manifests(manifest_id),
    owner_epoch BIGINT NOT NULL CHECK (owner_epoch > 0),
    authorized_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(), consumed_at TIMESTAMPTZ,
    PRIMARY KEY (object_id, manifest_id)
);
CREATE TABLE IF NOT EXISTS high_scale_migration_state (
    service_id TEXT NOT NULL, migration_id TEXT NOT NULL,
    status TEXT NOT NULL CHECK (status IN ('pending', 'running', 'monitoring', 'failed')),
    cursor_hour TIMESTAMPTZ NOT NULL, audit_hour TIMESTAMPTZ NOT NULL,
    next_run_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    initial_completed_at TIMESTAMPTZ, audit_completed_at TIMESTAMPTZ,
    next_full_audit_at TIMESTAMPTZ, membership_version TEXT, frontier_generation BIGINT,
    lease_owner TEXT, lease_until TIMESTAMPTZ, lease_generation BIGINT NOT NULL DEFAULT 0,
    hours_scanned BIGINT NOT NULL DEFAULT 0, hours_changed BIGINT NOT NULL DEFAULT 0,
    last_error TEXT, updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (service_id, migration_id)
);
CREATE INDEX IF NOT EXISTS high_scale_migration_state_schedule_idx
    ON high_scale_migration_state (next_run_at, lease_until);
CREATE TABLE IF NOT EXISTS high_scale_migration_desired_membership (
    migration_id TEXT PRIMARY KEY, membership_version TEXT NOT NULL,
    service_ids TEXT[] NOT NULL, conflict_version TEXT,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp()
);
CREATE OR REPLACE FUNCTION high_scale_sync_migration_membership() RETURNS void
LANGUAGE plpgsql AS $$
BEGIN
    PERFORM pg_advisory_xact_lock({MIGRATION_MEMBERSHIP_LOCK_KEY});
    INSERT INTO high_scale_migration_desired_membership
        (migration_id, membership_version, service_ids, conflict_version)
    SELECT
        '{INSIGHTS_MIGRATION_ID}',
        md5(COALESCE(string_agg(service_id || ':' || revision::text, chr(31) ORDER BY service_id), '')),
        COALESCE(array_agg(service_id ORDER BY service_id), ARRAY[]::TEXT[]),
        NULL
    FROM service_configs
    ON CONFLICT (migration_id) DO UPDATE SET
        membership_version=EXCLUDED.membership_version,
        service_ids=EXCLUDED.service_ids,
        conflict_version=NULL,
        updated_at=clock_timestamp();
END $$;
CREATE SEQUENCE IF NOT EXISTS high_scale_migration_repair_generation_seq;
CREATE TABLE IF NOT EXISTS high_scale_settled_watermarks (
    service_id TEXT NOT NULL, domain TEXT NOT NULL, settled_through TIMESTAMPTZ NOT NULL,
    source_cursor TEXT NOT NULL, generation BIGINT NOT NULL DEFAULT 1 CHECK (generation > 0),
    valid BOOLEAN NOT NULL DEFAULT FALSE,
    updated_at TIMESTAMPTZ NOT NULL DEFAULT clock_timestamp(),
    PRIMARY KEY (service_id, domain)
);
CREATE OR REPLACE FUNCTION high_scale_source_key_time(source_key TEXT) RETURNS TIMESTAMPTZ
LANGUAGE plpgsql IMMUTABLE AS $$
DECLARE
    raw_timestamp TEXT;
BEGIN
    raw_timestamp := substring(source_key from '{_FLUSH_TIMESTAMP_RE}');
    IF raw_timestamp IS NULL THEN
        RETURN NULL;
    END IF;
    RETURN raw_timestamp::TIMESTAMP AT TIME ZONE 'UTC';
EXCEPTION WHEN OTHERS THEN
    RETURN NULL;
END $$;
CREATE OR REPLACE FUNCTION high_scale_invalidate_request_frontier() RETURNS trigger
LANGUAGE plpgsql AS $$
DECLARE
    target_service TEXT;
    target_domain TEXT;
    cutoff TIMESTAMPTZ;
    source_key TEXT;
    source_time TIMESTAMPTZ;
    raw_keys TEXT;
    candidate_key TEXT;
    affects_frontier BOOLEAN := FALSE;
BEGIN
    target_service := NEW.service_id;
    target_domain := NEW.domain;
    IF target_domain <> 'request' THEN
        RETURN NEW;
    END IF;
    -- Shared lock lets concurrent non-invalidating writes proceed; advance_settled_watermark takes the exclusive lock.
    PERFORM pg_advisory_xact_lock_shared(
        hashtextextended(target_service || chr(31) || target_domain, {SOURCE_FRONTIER_LOCK_SEED})
    );
    SELECT settled_through INTO cutoff
    FROM high_scale_settled_watermarks
    WHERE service_id=target_service AND domain=target_domain;
    IF NOT FOUND THEN
        RETURN NEW;
    END IF;
    IF TG_TABLE_NAME = 'high_scale_source_objects' THEN
        source_key := NEW.object_key;
        source_time := high_scale_source_key_time(source_key);
        affects_frontier := source_time IS NULL OR source_time <= cutoff;
    ELSE
        raw_keys := NEW.source_keys_json;
        IF raw_keys IS NULL THEN
            affects_frontier := TRUE;
        ELSE
            FOR candidate_key IN SELECT jsonb_array_elements_text(raw_keys::jsonb)
            LOOP
                source_time := high_scale_source_key_time(candidate_key);
                IF source_time IS NULL OR source_time <= cutoff THEN
                    affects_frontier := TRUE;
                    EXIT;
                END IF;
            END LOOP;
        END IF;
    END IF;
    IF affects_frontier THEN
        UPDATE high_scale_settled_watermarks
        SET generation=generation + 1, valid=FALSE, updated_at=clock_timestamp()
        WHERE service_id=target_service AND domain=target_domain;
        UPDATE high_scale_migration_state
        SET status='pending', audit_completed_at=NULL,
            next_full_audit_at=NULL, frontier_generation=NULL,
            next_run_at=LEAST(next_run_at, clock_timestamp()),
            updated_at=clock_timestamp()
        WHERE service_id=target_service AND migration_id='{INSIGHTS_MIGRATION_ID}';
    END IF;
    RETURN NEW;
END $$;
DO $$
BEGIN
    IF NOT EXISTS (
        SELECT 1 FROM pg_trigger
        WHERE tgrelid = 'high_scale_source_objects'::regclass
          AND tgname = 'high_scale_source_objects_frontier_trigger'
          AND NOT tgisinternal
    ) THEN
        EXECUTE 'CREATE TRIGGER high_scale_source_objects_frontier_trigger
            AFTER INSERT OR UPDATE OF checksum, version, status, accepted_rows, malformed_rows, archive_manifest_id
            ON high_scale_source_objects
            FOR EACH ROW EXECUTE FUNCTION high_scale_invalidate_request_frontier()';
    END IF;
    IF NOT EXISTS (
        SELECT 1 FROM pg_trigger
        WHERE tgrelid = 'high_scale_publication_manifests'::regclass
          AND tgname = 'high_scale_publication_manifests_frontier_trigger'
          AND NOT tgisinternal
    ) THEN
        EXECUTE 'CREATE TRIGGER high_scale_publication_manifests_frontier_trigger
            AFTER INSERT OR UPDATE OF generation, batch_digest, expected_rows, visible_rows, status, source_keys_json
            ON high_scale_publication_manifests
            FOR EACH ROW EXECUTE FUNCTION high_scale_invalidate_request_frontier()';
    END IF;
END $$;
"""

AUTHORITATIVE_MEMBERSHIP_SYNC_DDL = "SELECT high_scale_sync_migration_membership()"

# Built by ``ensure_committed_manifest_index``, not SCHEMA_DDL: CONCURRENTLY cannot run inside a transaction.
COMMITTED_MANIFEST_INDEX = "high_scale_archive_manifests_committed_idx"
_COMMITTED_MANIFEST_INDEX_DDL = (
    f"CREATE INDEX CONCURRENTLY IF NOT EXISTS {COMMITTED_MANIFEST_INDEX} "
    "ON high_scale_archive_manifests (service_id, created_at, manifest_id) WHERE state = 'manifest_committed'"
)
SOURCE_OBJECTS_BILLING_INDEX = "high_scale_source_objects_billing_idx"
_SOURCE_OBJECTS_BILLING_INDEX_DDL = (
    f"CREATE INDEX CONCURRENTLY IF NOT EXISTS {SOURCE_OBJECTS_BILLING_INDEX} "
    "ON high_scale_source_objects (service_id, discovered_at) INCLUDE (size_bytes, status, updated_at, domain)"
)
SOURCE_OBJECTS_UPDATED_BILLING_INDEX = "high_scale_source_objects_updated_billing_idx"
_SOURCE_OBJECTS_UPDATED_BILLING_INDEX_DDL = (
    f"CREATE INDEX CONCURRENTLY IF NOT EXISTS {SOURCE_OBJECTS_UPDATED_BILLING_INDEX} "
    "ON high_scale_source_objects (service_id, updated_at) "
    "INCLUDE (size_bytes, status, discovered_at) "
    "WHERE status IN ('source_deleted', 'source_missing')"
)
ARCHIVE_MANIFESTS_BILLING_INDEX = "high_scale_archive_manifests_billing_idx"
_ARCHIVE_MANIFESTS_BILLING_INDEX_DDL = (
    f"CREATE INDEX CONCURRENTLY IF NOT EXISTS {ARCHIVE_MANIFESTS_BILLING_INDEX} "
    "ON high_scale_archive_manifests (service_id, created_at) INCLUDE (artifact_size, archive_expired_at, state, domain)"
)
ARCHIVE_MANIFESTS_EXPIRED_BILLING_INDEX = "high_scale_archive_manifests_expired_billing_idx"
_ARCHIVE_MANIFESTS_EXPIRED_BILLING_INDEX_DDL = (
    f"CREATE INDEX CONCURRENTLY IF NOT EXISTS {ARCHIVE_MANIFESTS_EXPIRED_BILLING_INDEX} "
    "ON high_scale_archive_manifests (service_id, archive_expired_at) "
    "INCLUDE (artifact_size, created_at, state, domain) "
    "WHERE state <> 'artifact_uploading'"
)
SOURCE_OBJECTS_ACTIVITY_INDEX = "high_scale_source_objects_activity_lines_idx"
_SOURCE_OBJECTS_ACTIVITY_INDEX_DDL = (
    f"CREATE INDEX CONCURRENTLY IF NOT EXISTS {SOURCE_OBJECTS_ACTIVITY_INDEX} "
    "ON high_scale_source_objects (service_id, discovered_at) "
    "INCLUDE (log_lines, accepted_rows, malformed_rows, size_bytes) "
    "WHERE status NOT IN ('discovered', 'claimed')"
)
SOURCE_OBJECTS_REQUEST_FLUSH_INDEX = "high_scale_source_objects_request_flush_idx"
_SOURCE_OBJECTS_REQUEST_FLUSH_INDEX_DDL = (
    f"CREATE INDEX CONCURRENTLY IF NOT EXISTS {SOURCE_OBJECTS_REQUEST_FLUSH_INDEX} "
    "ON high_scale_source_objects (service_id, object_key) "
    "INCLUDE (accepted_rows) "
    "WHERE domain = 'request' AND status NOT IN ('discovered', 'claimed')"
)
SOURCE_OBJECTS_ACTIVE_BILLING_INDEX = "high_scale_source_objects_active_billing_idx"
_SOURCE_OBJECTS_ACTIVE_BILLING_INDEX_DDL = (
    f"CREATE INDEX CONCURRENTLY IF NOT EXISTS {SOURCE_OBJECTS_ACTIVE_BILLING_INDEX} "
    "ON high_scale_source_objects (service_id, discovered_at) "
    "INCLUDE (size_bytes) "
    "WHERE status = ANY(ARRAY['discovered', 'claimed', 'appended', 'archived', 'acknowledged'])"
)
SOURCE_OBJECTS_DELETED_BILLING_INDEX = "high_scale_source_objects_deleted_billing_idx"
_SOURCE_OBJECTS_DELETED_BILLING_INDEX_DDL = (
    f"CREATE INDEX CONCURRENTLY IF NOT EXISTS {SOURCE_OBJECTS_DELETED_BILLING_INDEX} "
    "ON high_scale_source_objects (service_id, discovered_at) "
    "INCLUDE (size_bytes, status, updated_at) "
    "WHERE status IN ('source_deleted', 'source_missing')"
)
# Few rows ever carry an error, so this stays tiny and /admin/queue counts them without reading the rest.
SOURCE_OBJECTS_NOTED_INDEX = "high_scale_source_objects_noted_idx"
_SOURCE_OBJECTS_NOTED_INDEX_DDL = (
    f"CREATE INDEX CONCURRENTLY IF NOT EXISTS {SOURCE_OBJECTS_NOTED_INDEX} "
    "ON high_scale_source_objects (service_id, status) WHERE last_error IS NOT NULL"
)
ARCHIVE_MANIFESTS_LIVE_BILLING_INDEX = "high_scale_archive_manifests_live_billing_idx"
_ARCHIVE_MANIFESTS_LIVE_BILLING_INDEX_DDL = (
    f"CREATE INDEX CONCURRENTLY IF NOT EXISTS {ARCHIVE_MANIFESTS_LIVE_BILLING_INDEX} "
    "ON high_scale_archive_manifests (service_id, created_at) "
    "INCLUDE (artifact_size) "
    "WHERE state <> 'artifact_uploading' AND archive_expired_at IS NULL"
)
ARCHIVE_MANIFESTS_CREATED_EXPIRED_BILLING_INDEX = "high_scale_archive_manifests_created_expired_billing_idx"
_ARCHIVE_MANIFESTS_CREATED_EXPIRED_BILLING_INDEX_DDL = (
    f"CREATE INDEX CONCURRENTLY IF NOT EXISTS {ARCHIVE_MANIFESTS_CREATED_EXPIRED_BILLING_INDEX} "
    "ON high_scale_archive_manifests (service_id, created_at) "
    "INCLUDE (artifact_size, archive_expired_at) "
    "WHERE state <> 'artifact_uploading' AND archive_expired_at IS NOT NULL"
)
DELETION_AUTHORIZATIONS_MANIFEST_INDEX = "high_scale_deletion_authorizations_manifest_idx"
_DELETION_AUTHORIZATIONS_MANIFEST_INDEX_DDL = (
    f"CREATE INDEX CONCURRENTLY IF NOT EXISTS {DELETION_AUTHORIZATIONS_MANIFEST_INDEX} "
    "ON high_scale_deletion_authorizations (manifest_id, object_id)"
)
PUBLICATION_MANIFESTS_PRUNE_V2_INDEX = "high_scale_publication_manifests_prune_v2_idx"
_PUBLICATION_MANIFESTS_PRUNE_V2_INDEX_DDL = (
    f"CREATE INDEX CONCURRENTLY IF NOT EXISTS {PUBLICATION_MANIFESTS_PRUNE_V2_INDEX} "
    "ON high_scale_publication_manifests (service_id, domain, updated_at, batch_id) "
    "WHERE status IN ('visible', 'superseded', 'abandoned')"
)
DELETION_AUTHORIZATIONS_CONSUMED_INDEX = "high_scale_deletion_authorizations_consumed_idx"
_DELETION_AUTHORIZATIONS_CONSUMED_INDEX_DDL = (
    f"CREATE INDEX CONCURRENTLY IF NOT EXISTS {DELETION_AUTHORIZATIONS_CONSUMED_INDEX} "
    "ON high_scale_deletion_authorizations (consumed_at, object_id, manifest_id) "
    "WHERE consumed_at IS NOT NULL"
)
ARCHIVE_MANIFESTS_SOURCE_DELETED_INDEX = "high_scale_archive_manifests_source_deleted_idx"
_ARCHIVE_MANIFESTS_SOURCE_DELETED_INDEX_DDL = (
    f"CREATE INDEX CONCURRENTLY IF NOT EXISTS {ARCHIVE_MANIFESTS_SOURCE_DELETED_INDEX} "
    "ON high_scale_archive_manifests (service_id, updated_at, manifest_id) "
    "WHERE state = 'source_deleted' AND sources_json IS NOT NULL"
)
SOURCE_DELETED_ROLLUPS_DISCOVERED_INDEX = "high_scale_source_deleted_rollups_discovered_idx"
_SOURCE_DELETED_ROLLUPS_DISCOVERED_INDEX_DDL = (
    f"CREATE INDEX CONCURRENTLY IF NOT EXISTS {SOURCE_DELETED_ROLLUPS_DISCOVERED_INDEX} "
    "ON high_scale_source_deleted_rollups (service_id, discovered_minute)"
)
SOURCE_DELETED_ROLLUPS_DELETED_INDEX = "high_scale_source_deleted_rollups_deleted_idx"
_SOURCE_DELETED_ROLLUPS_DELETED_INDEX_DDL = (
    f"CREATE INDEX CONCURRENTLY IF NOT EXISTS {SOURCE_DELETED_ROLLUPS_DELETED_INDEX} "
    "ON high_scale_source_deleted_rollups (service_id, deleted_minute)"
)
SOURCE_OBJECTS_SOURCE_DELETED_PRUNE_V2_INDEX = "high_scale_source_objects_source_deleted_prune_v2_idx"
_SOURCE_OBJECTS_SOURCE_DELETED_PRUNE_V2_INDEX_DDL = (
    f"CREATE INDEX CONCURRENTLY IF NOT EXISTS {SOURCE_OBJECTS_SOURCE_DELETED_PRUNE_V2_INDEX} "
    "ON high_scale_source_objects (service_id, domain, updated_at, object_id) "
    "INCLUDE (archive_manifest_id) "
    "WHERE status = 'source_deleted' AND discovered_at IS NOT NULL AND updated_at IS NOT NULL"
)
ARCHIVE_MANIFESTS_NOT_SOURCE_DELETED_INDEX = "high_scale_archive_manifests_not_source_deleted_idx"
_ARCHIVE_MANIFESTS_NOT_SOURCE_DELETED_INDEX_DDL = (
    f"CREATE INDEX CONCURRENTLY IF NOT EXISTS {ARCHIVE_MANIFESTS_NOT_SOURCE_DELETED_INDEX} "
    "ON high_scale_archive_manifests (manifest_id) "
    "WHERE state <> 'source_deleted'"
)
# The ingest queue, in the orders workers read it. Settled rows leave both, so they stay as small as the backlog.
SOURCE_OBJECTS_QUEUE_INDEX = "high_scale_source_objects_queue_idx"
_SOURCE_OBJECTS_QUEUE_INDEX_DDL = (
    f"CREATE INDEX CONCURRENTLY IF NOT EXISTS {SOURCE_OBJECTS_QUEUE_INDEX} "
    "ON high_scale_source_objects (service_id, domain, discovered_at, object_key) "
    "WHERE status = 'discovered' AND lease_until IS NULL"
)
SOURCE_OBJECTS_QUEUE_AGE_INDEX = "high_scale_source_objects_queue_age_idx"
_SOURCE_OBJECTS_QUEUE_AGE_INDEX_DDL = (
    f"CREATE INDEX CONCURRENTLY IF NOT EXISTS {SOURCE_OBJECTS_QUEUE_AGE_INDEX} "
    "ON high_scale_source_objects (service_id, domain, updated_at, object_key) "
    "WHERE status = 'discovered' AND lease_until IS NULL"
)
PUBLICATION_MANIFESTS_PENDING_INDEX = "high_scale_publication_manifests_pending_idx"
_PUBLICATION_MANIFESTS_PENDING_INDEX_DDL = (
    f"CREATE INDEX CONCURRENTLY IF NOT EXISTS {PUBLICATION_MANIFESTS_PENDING_INDEX} "
    "ON high_scale_publication_manifests (service_id, updated_at, batch_id) INCLUDE (domain) "
    "WHERE status = 'pending'"
)
ARCHIVE_MANIFESTS_EXPIRY_INDEX = "high_scale_archive_manifests_expiry_idx"
_ARCHIVE_MANIFESTS_EXPIRY_INDEX_DDL = (
    f"CREATE INDEX CONCURRENTLY IF NOT EXISTS {ARCHIVE_MANIFESTS_EXPIRY_INDEX} "
    "ON high_scale_archive_manifests (service_id, domain, coverage_end) WHERE archive_expired_at IS NULL"
)
_CONCURRENT_BILLING_INDEXES: tuple[tuple[str, str], ...] = (
    (SOURCE_OBJECTS_QUEUE_INDEX, _SOURCE_OBJECTS_QUEUE_INDEX_DDL),
    (SOURCE_OBJECTS_QUEUE_AGE_INDEX, _SOURCE_OBJECTS_QUEUE_AGE_INDEX_DDL),
    (PUBLICATION_MANIFESTS_PENDING_INDEX, _PUBLICATION_MANIFESTS_PENDING_INDEX_DDL),
    (ARCHIVE_MANIFESTS_EXPIRY_INDEX, _ARCHIVE_MANIFESTS_EXPIRY_INDEX_DDL),
    (SOURCE_OBJECTS_BILLING_INDEX, _SOURCE_OBJECTS_BILLING_INDEX_DDL),
    (SOURCE_OBJECTS_UPDATED_BILLING_INDEX, _SOURCE_OBJECTS_UPDATED_BILLING_INDEX_DDL),
    (ARCHIVE_MANIFESTS_BILLING_INDEX, _ARCHIVE_MANIFESTS_BILLING_INDEX_DDL),
    (ARCHIVE_MANIFESTS_EXPIRED_BILLING_INDEX, _ARCHIVE_MANIFESTS_EXPIRED_BILLING_INDEX_DDL),
    (SOURCE_OBJECTS_ACTIVITY_INDEX, _SOURCE_OBJECTS_ACTIVITY_INDEX_DDL),
    (SOURCE_OBJECTS_REQUEST_FLUSH_INDEX, _SOURCE_OBJECTS_REQUEST_FLUSH_INDEX_DDL),
    (SOURCE_OBJECTS_ACTIVE_BILLING_INDEX, _SOURCE_OBJECTS_ACTIVE_BILLING_INDEX_DDL),
    (SOURCE_OBJECTS_DELETED_BILLING_INDEX, _SOURCE_OBJECTS_DELETED_BILLING_INDEX_DDL),
    (SOURCE_OBJECTS_NOTED_INDEX, _SOURCE_OBJECTS_NOTED_INDEX_DDL),
    (ARCHIVE_MANIFESTS_LIVE_BILLING_INDEX, _ARCHIVE_MANIFESTS_LIVE_BILLING_INDEX_DDL),
    (ARCHIVE_MANIFESTS_CREATED_EXPIRED_BILLING_INDEX, _ARCHIVE_MANIFESTS_CREATED_EXPIRED_BILLING_INDEX_DDL),
    (DELETION_AUTHORIZATIONS_MANIFEST_INDEX, _DELETION_AUTHORIZATIONS_MANIFEST_INDEX_DDL),
    (PUBLICATION_MANIFESTS_PRUNE_V2_INDEX, _PUBLICATION_MANIFESTS_PRUNE_V2_INDEX_DDL),
    (DELETION_AUTHORIZATIONS_CONSUMED_INDEX, _DELETION_AUTHORIZATIONS_CONSUMED_INDEX_DDL),
    (ARCHIVE_MANIFESTS_SOURCE_DELETED_INDEX, _ARCHIVE_MANIFESTS_SOURCE_DELETED_INDEX_DDL),
    (SOURCE_DELETED_ROLLUPS_DISCOVERED_INDEX, _SOURCE_DELETED_ROLLUPS_DISCOVERED_INDEX_DDL),
    (SOURCE_DELETED_ROLLUPS_DELETED_INDEX, _SOURCE_DELETED_ROLLUPS_DELETED_INDEX_DDL),
    (SOURCE_OBJECTS_SOURCE_DELETED_PRUNE_V2_INDEX, _SOURCE_OBJECTS_SOURCE_DELETED_PRUNE_V2_INDEX_DDL),
    (ARCHIVE_MANIFESTS_NOT_SOURCE_DELETED_INDEX, _ARCHIVE_MANIFESTS_NOT_SOURCE_DELETED_INDEX_DDL),
)
# Dropped once their replacement is built.
_SUPERSEDED_INDEXES: dict[str, str] = {
    SOURCE_OBJECTS_BILLING_INDEX: "high_scale_source_objects_discovered_idx",
    ARCHIVE_MANIFESTS_EXPIRY_INDEX: "high_scale_archive_manifests_domain_expiry_idx",
    SOURCE_OBJECTS_ACTIVITY_INDEX: "high_scale_source_objects_activity_idx",
    PUBLICATION_MANIFESTS_PRUNE_V2_INDEX: "high_scale_publication_manifests_prune_idx",
    SOURCE_OBJECTS_SOURCE_DELETED_PRUNE_V2_INDEX: "high_scale_source_objects_source_deleted_prune_idx",
}
# A concurrent build waits for every older transaction in the database; an idle-in-transaction session would
# otherwise stall the booting worker forever. Timing out leaves an INVALID index the next boot rebuilds.
_INDEX_BUILD_LOCK_TIMEOUT = "60s"


@dataclass(frozen=True)
class OwnerEpochRecord:
    service_id: str
    owner_epoch: int
    current_owner: str
    previous_owner: str | None
    source_cursor: str
    drain_complete: bool
    cutover_committed: bool
    rollback_allowed: bool


@dataclass(frozen=True)
class SourceObjectRecord:
    object_id: str
    service_id: str
    domain: str
    object_key: str
    checksum: str
    size_bytes: int
    version: str | None
    status: str
    owner: str | None
    lease_until: datetime | None
    lease_generation: int
    archive_manifest_id: str | None
    owner_epoch: int | None
    malformed_rows: int
    accepted_rows: int
    last_error: str | None = None
    discovered_at: datetime | None = None
    updated_at: datetime | None = None
    failure_count: int = 0
    retry_after: datetime | None = None

    @property
    def claim_token(self) -> SourceClaimToken:
        if self.status != "claimed" or not self.owner or self.owner_epoch is None:
            raise ValueError(f"source {self.object_key} does not have an active claim")
        return SourceClaimToken(self.object_key, self.owner, self.owner_epoch, self.lease_generation)


@dataclass(frozen=True)
class SourceClaim:
    object_id: str
    claimed: bool
    lease_generation: int
    owner: str | None = None
    owner_epoch: int | None = None


@dataclass(frozen=True)
class SourceClaimToken:
    object_key: str
    owner: str
    owner_epoch: int
    lease_generation: int


@dataclass(frozen=True)
class ArchiveManifestRecord:
    manifest: ArchiveManifest
    state: ArchiveState
    owner_epoch: int


@dataclass(frozen=True)
class ArchivedPublicationClaim:
    """Sources bound to a committed archive manifest whose publications this worker now retries."""

    manifest_id: str
    object_keys: tuple[str, ...]
    publication_epoch: int
    claim_tokens: tuple[SourceClaimToken, ...] = ()


class _ClaimRenewalMismatch(Exception):
    """Internal sentinel used to roll back partial claim renewals inside a transaction."""


class PostgresControlPlane:
    """Postgres-backed control state with explicit transaction boundaries."""

    def __init__(self, *, pool: ConnectionPool | Any | None = None, pool_timeout: float | None = None) -> None:
        self.pool = get_pg_pool() if pool is None else pool
        self.pool_timeout = pool_timeout
        # Per service and domains: every manifest last updated before this has had its source rows pruned.
        self._manifest_sources_pruned_before: dict[tuple[str, tuple[str, ...]], datetime] = {}
        self._last_stale_pending_parents: dict[str, tuple[str, ...]] = {}
        self._last_stale_pending_domains: dict[str, tuple[str, ...]] = {}

    def last_stale_pending_parents(self, service_id: str) -> tuple[str, ...]:
        return self._last_stale_pending_parents.get(service_id, ())

    def last_stale_pending_domains(self, service_id: str) -> tuple[str, ...]:
        return self._last_stale_pending_domains.get(service_id, ())

    @contextmanager
    def transaction(self, *, read_only: bool = False) -> Iterator[Any]:
        ctx = (
            self.pool.connection(timeout=self.pool_timeout) if self.pool_timeout is not None else self.pool.connection()
        )
        with ctx as connection, connection.transaction():
            if read_only:
                connection.execute("SET TRANSACTION READ ONLY")
            yield connection

    @contextmanager
    def try_service_lock(self, service_id: str, name: str) -> Iterator[bool]:
        """Acquire a non-blocking session advisory lock scoped to ``(service_id, name)``.

        Holds a dedicated autocommit connection so inner transactions cannot release the lock.
        """
        _require_texts(service_id=service_id, name=name)
        ctx = (
            self.pool.connection(timeout=self.pool_timeout) if self.pool_timeout is not None else self.pool.connection()
        )
        params = (service_id, name, SERVICE_LOCK_SEED)
        with ctx as connection:
            autocommit = connection.autocommit
            connection.autocommit = True
            acquired = False
            try:
                row = connection.execute(
                    "SELECT pg_try_advisory_lock(hashtextextended(%s || chr(31) || %s, %s))",
                    params,
                ).fetchone()
                acquired = bool(row and row[0])
                if acquired:
                    yield True
                    return
            finally:
                if acquired and not connection.closed and not connection.broken:
                    try:
                        connection.execute(
                            "SELECT pg_advisory_unlock(hashtextextended(%s || chr(31) || %s, %s))",
                            params,
                        )
                    except psycopg.Error:
                        logger.warning(
                            "high-scale service advisory lock release failed; discarding session connection",
                            extra={"service_id": service_id, "lock_name": name},
                            exc_info=True,
                        )
                        connection.close()
                if not connection.closed and not connection.broken:
                    connection.autocommit = autocommit
        yield False

    def create_schema(self) -> None:
        with self.transaction() as connection:
            connection.execute(SCHEMA_DDL)
        try:
            self.ensure_committed_manifest_index()
        except psycopg.Error:
            logger.warning(
                "high-scale committed-manifest index build failed; the publication reaper scans without it",
                exc_info=True,
            )

    def ensure_committed_manifest_index(self) -> str:
        """Build the publication reaper's partial index without blocking writers.

        Runs on an autocommit connection after the schema transaction has committed. One pod builds under a
        session advisory lock and the others skip; an INVALID leftover of an interrupted build is dropped and
        rebuilt. The reaper only reads faster with the index. Returns present, built, rebuilt or skipped.
        """
        ctx = (
            self.pool.connection(timeout=self.pool_timeout) if self.pool_timeout is not None else self.pool.connection()
        )
        with ctx as connection:
            autocommit = connection.autocommit
            connection.autocommit = True
            try:
                locked = connection.execute(
                    "SELECT pg_try_advisory_lock(%s)", (COMMITTED_MANIFEST_INDEX_LOCK_KEY,)
                ).fetchone()
                if locked is None or not locked[0]:
                    return "skipped"
                try:
                    status = _build_committed_manifest_index(connection)
                    for idx_name, idx_ddl in _CONCURRENT_BILLING_INDEXES:
                        try:
                            _build_concurrent_index(connection, idx_name, idx_ddl)
                            if superseded := _SUPERSEDED_INDEXES.get(idx_name):
                                _drop_concurrent_index(connection, superseded)
                        except psycopg.Error:
                            logger.warning(
                                "high-scale billing index %s build failed; usage queries scan without it",
                                idx_name,
                                exc_info=True,
                            )
                    return status
                finally:
                    connection.execute("SELECT pg_advisory_unlock(%s)", (COMMITTED_MANIFEST_INDEX_LOCK_KEY,))
            finally:
                connection.autocommit = autocommit

    def operational_snapshot(self, service_id: str) -> dict[str, list[dict[str, Any]]]:
        """Return bounded aggregate state for high-scale operational metrics."""
        _require_text(service_id, "service_id")
        with self.transaction(read_only=True) as connection:
            source_rows = connection.execute(
                "SELECT domain, status, COUNT(*) AS object_count FROM high_scale_source_objects "
                "WHERE service_id=%s GROUP BY domain, status ORDER BY domain, status",
                (service_id,),
            ).fetchall()
            source_age_rows = connection.execute(
                "SELECT domain, EXTRACT(EPOCH FROM (clock_timestamp() - MIN(updated_at))) AS age_seconds "
                "FROM high_scale_source_objects WHERE service_id=%s "
                "AND status IN ('discovered', 'claimed', 'appended', 'archived') GROUP BY domain",
                (service_id,),
            ).fetchall()
            publication_rows = connection.execute(
                "SELECT domain, COUNT(*) FILTER (WHERE status='pending') AS pending_count, "
                "COALESCE(SUM(visible_rows) FILTER (WHERE status='visible'), 0) AS published_rows, "
                "COALESCE(EXTRACT(EPOCH FROM (clock_timestamp() - MIN(updated_at) FILTER (WHERE status='pending'))), 0) AS lag_seconds "
                "FROM high_scale_publication_manifests WHERE service_id=%s GROUP BY domain",
                (service_id,),
            ).fetchall()
        return {
            "source_objects": [{"domain": str(r[0]), "status": str(r[1]), "count": int(r[2])} for r in source_rows],
            "source_age": [{"domain": str(r[0]), "age_seconds": max(0.0, float(r[1] or 0.0))} for r in source_age_rows],
            "publications": [
                {
                    "domain": str(r[0]),
                    "pending": int(r[1] or 0),
                    "published_rows": int(r[2] or 0),
                    "lag_seconds": max(0.0, float(r[3] or 0.0)),
                }
                for r in publication_rows
            ],
        }

    def count_sources_by_status(self, service_id: str, domain: str, status: str) -> int:
        """Count source objects for one service/domain/status using the narrow domain-status index."""
        _require_texts(service_id=service_id, domain=domain, status=status)
        with self.transaction(read_only=True) as connection:
            row = connection.execute(
                "SELECT COUNT(*) FROM high_scale_source_objects WHERE service_id=%s AND domain=%s AND status=%s",
                (service_id, domain, status),
            ).fetchone()
        return int(row[0]) if row is not None else 0

    def initialize_owner(self, service_id: str, *, owner: str, source_cursor: str) -> OwnerEpochRecord:
        _require_texts(service_id=service_id, owner=owner, source_cursor=source_cursor)
        with self.transaction() as connection:
            connection.execute(
                "INSERT INTO high_scale_ownership (service_id, owner_epoch, current_owner, source_cursor) "
                "VALUES (%s, 1, %s, %s) ON CONFLICT (service_id) DO NOTHING",
                (service_id, owner, source_cursor),
            )
            return self._owner(connection, service_id)

    def owner(self, service_id: str) -> OwnerEpochRecord:
        _require_text(service_id, "service_id")
        with self.transaction(read_only=True) as connection:
            return self._owner(connection, service_id)

    def advance_source_cursor(
        self,
        service_id: str,
        source_cursor: str,
        *,
        expected_owner: str,
        expected_owner_epoch: int,
        domain: str | None = None,
        partition_id: str = "default",
        reinspection_cursor: str | None = None,
        forward_pages_since_reinspection: int | None = None,
    ) -> OwnerEpochRecord:
        _require_texts(source_cursor=source_cursor, expected_owner=expected_owner, partition_id=partition_id)
        if forward_pages_since_reinspection is not None and forward_pages_since_reinspection < 0:
            raise ValueError("forward_pages_since_reinspection cannot be negative")
        with self.transaction() as connection:
            current = self._fenced_owner(
                connection,
                service_id,
                expected_owner_epoch=expected_owner_epoch,
                expected_owner=expected_owner,
                fence_name="cursor",
                for_update=domain is None,
            )
            if domain is not None:
                _require_text(domain, "domain")
                if partition_id != "default":
                    connection.execute(
                        "INSERT INTO high_scale_partition_cursors (service_id, domain, partition_id, source_cursor, updated_at) "
                        "VALUES (%s, %s, %s, %s, clock_timestamp()) "
                        "ON CONFLICT (service_id, domain, partition_id) DO UPDATE "
                        "SET source_cursor=EXCLUDED.source_cursor, updated_at=clock_timestamp()",
                        (service_id, domain, partition_id, source_cursor),
                    )
                    if reinspection_cursor is not None and forward_pages_since_reinspection is not None:
                        _save_partition_sweep(
                            connection,
                            service_id,
                            domain,
                            partition_id,
                            reinspection_cursor,
                            forward_pages_since_reinspection,
                        )
                    return current
                _upsert_domain_cursor(
                    connection,
                    service_id,
                    domain,
                    source_cursor,
                    reinspection_cursor=reinspection_cursor,
                    forward_pages_since_reinspection=forward_pages_since_reinspection,
                )
                return current
            connection.execute(
                "UPDATE high_scale_ownership SET source_cursor=%s, updated_at=clock_timestamp() "
                "WHERE service_id=%s AND owner_epoch=%s AND current_owner=%s",
                (source_cursor, service_id, expected_owner_epoch, expected_owner),
            )
            return self._owner(connection, service_id)

    def advance_settled_watermark(
        self,
        service_id: str,
        domain: str,
        *,
        settled_through: datetime,
        source_cursor: str,
        expected_owner: str,
        expected_owner_epoch: int,
    ) -> tuple[datetime, int] | None:
        """Advance a durable watermark only after source discovery and publication are settled."""
        _require_texts(
            service_id=service_id,
            domain=domain,
            source_cursor=source_cursor,
            expected_owner=expected_owner,
        )
        through = settled_through.astimezone(UTC)
        with self.transaction() as connection:
            self._fenced_owner(
                connection,
                service_id,
                expected_owner_epoch=expected_owner_epoch,
                expected_owner=expected_owner,
                fence_name="settled watermark",
            )
            connection.execute(
                "SELECT pg_advisory_xact_lock(hashtextextended(%s || chr(31) || %s, %s))",
                (service_id, domain, SOURCE_FRONTIER_LOCK_SEED),
            )
            # Stale stats make shallower indexes look cheaper with a Sort than domain_status_idx is without one.
            connection.execute("SET LOCAL enable_sort = off")
            unsettled = connection.execute(
                # The range holds the same four statuses. Asking for the first in index order stops the planner
                # scanning the table for a match its statistics wrongly expect to be common.
                "SELECT "
                "(SELECT status FROM high_scale_source_objects "
                "WHERE service_id=%s AND domain=%s AND status BETWEEN 'appended' AND 'discovered' "
                "AND status IN ('discovered', 'claimed', 'appended', 'archived') "
                "ORDER BY status LIMIT 1) IS NOT NULL, "
                "EXISTS (SELECT 1 FROM high_scale_publication_manifests "
                "WHERE service_id=%s AND domain=%s AND status='pending')",
                (service_id, domain, service_id, domain),
            ).fetchone()
            connection.execute("RESET enable_sort")
            if unsettled is None or bool(unsettled[0]) or bool(unsettled[1]):
                return None
            row = connection.execute(
                "INSERT INTO high_scale_settled_watermarks "
                "(service_id, domain, settled_through, source_cursor, valid) VALUES (%s, %s, %s, %s, TRUE) "
                "ON CONFLICT (service_id, domain) DO UPDATE SET "
                "settled_through=GREATEST(high_scale_settled_watermarks.settled_through, EXCLUDED.settled_through), "
                "source_cursor=CASE WHEN EXCLUDED.settled_through > high_scale_settled_watermarks.settled_through "
                "THEN EXCLUDED.source_cursor ELSE high_scale_settled_watermarks.source_cursor END, "
                "generation=CASE WHEN NOT high_scale_settled_watermarks.valid "
                "OR EXCLUDED.settled_through > high_scale_settled_watermarks.settled_through "
                "THEN high_scale_settled_watermarks.generation + 1 ELSE high_scale_settled_watermarks.generation END, "
                "valid=TRUE, "
                "updated_at=clock_timestamp() "
                "RETURNING settled_through, generation",
                (service_id, domain, through, source_cursor),
            ).fetchone()
        return None if row is None else (_parse_iso_or_dt(row[0]), int(row[1]))

    def settled_watermark(self, service_id: str, domain: str) -> tuple[datetime, int] | None:
        _require_texts(service_id=service_id, domain=domain)
        with self.transaction(read_only=True) as connection:
            row = connection.execute(
                "SELECT settled_through, generation FROM high_scale_settled_watermarks "
                "WHERE service_id=%s AND domain=%s AND valid",
                (service_id, domain),
            ).fetchone()
        return None if row is None else (_parse_iso_or_dt(row[0]), int(row[1]))

    def source_reinspection_state_for(
        self, service_id: str, domain: str, *, partition_id: str = "default"
    ) -> tuple[str, int]:
        """Return the independent bounded-reinspection state for one domain."""
        _require_texts(service_id=service_id, domain=domain)
        if domain != "request" and domain not in RUM_SOURCE_DOMAINS:
            raise ValueError("unsupported source domain")
        if partition_id != "default":
            state = self.source_cursor_for(service_id, f"{domain}:deep", partition_id=partition_id)
            if state == INITIAL_SOURCE_CURSOR:
                return INITIAL_SOURCE_CURSOR, 0
            cursor, pages = json.loads(state)
            return str(cursor), int(pages)
        with self.transaction(read_only=True) as connection:
            row = connection.execute(
                "SELECT reinspection_cursor, forward_pages_since_reinspection "
                "FROM high_scale_source_cursors WHERE service_id=%s AND domain=%s",
                (service_id, domain),
            ).fetchone()
            return (INITIAL_SOURCE_CURSOR, 0) if row is None else (str(row[0]), int(row[1]))

    def advance_reinspection_state(
        self,
        service_id: str,
        domain: str,
        reinspection_cursor: str,
        forward_pages_since_reinspection: int,
        *,
        partition_id: str = "default",
        expected_owner: str,
        expected_owner_epoch: int,
    ) -> None:
        """Advance only the bounded sweep, leaving forward progress intact."""
        _require_texts(
            service_id=service_id, domain=domain, reinspection_cursor=reinspection_cursor, expected_owner=expected_owner
        )
        if domain != "request" and domain not in RUM_SOURCE_DOMAINS:
            raise ValueError("unsupported source domain")
        if forward_pages_since_reinspection < 0:
            raise ValueError("forward_pages_since_reinspection cannot be negative")
        with self.transaction() as connection:
            self._fenced_owner(
                connection,
                service_id,
                expected_owner_epoch=expected_owner_epoch,
                expected_owner=expected_owner,
                fence_name="reinspection cursor",
            )
            if partition_id != "default":
                _save_partition_sweep(
                    connection, service_id, domain, partition_id, reinspection_cursor, forward_pages_since_reinspection
                )
                return
            updated = connection.execute(
                "UPDATE high_scale_source_cursors SET reinspection_cursor=%s, "
                "forward_pages_since_reinspection=%s, updated_at=clock_timestamp() WHERE service_id=%s AND domain=%s",
                (reinspection_cursor, forward_pages_since_reinspection, service_id, domain),
            )
            if getattr(updated, "rowcount", None) == 0:
                raise RuntimeError("reinspection cursor state disappeared during update")

    def acquire_recent_scan(
        self, service_id: str, domain: str, *, partition_id: str, min_interval_seconds: float
    ) -> tuple[str, datetime] | None:
        """Reserve one overlap page across pods, even when forward tokens bypass the gate."""
        with self.transaction() as connection:
            row = connection.execute(
                "INSERT INTO high_scale_partition_cursors (service_id, domain, partition_id, source_cursor, last_listed_at) "
                "VALUES (%s, %s, %s, %s, clock_timestamp()) "
                "ON CONFLICT (service_id, domain, partition_id) DO UPDATE SET last_listed_at=clock_timestamp() "
                "WHERE high_scale_partition_cursors.last_listed_at IS NULL "
                "OR high_scale_partition_cursors.last_listed_at <= clock_timestamp() - (%s * interval '1 second') "
                "RETURNING source_cursor, last_listed_at",
                (service_id, f"{domain}:recent", partition_id, INITIAL_SOURCE_CURSOR, min_interval_seconds),
            ).fetchone()
        return None if row is None else (str(row[0]), row[1])

    def advance_recent_scan(
        self,
        service_id: str,
        domain: str,
        *,
        partition_id: str,
        listed_at: datetime,
        cursor: str,
        expected_owner: str,
        expected_owner_epoch: int,
    ) -> None:
        with self.transaction() as connection:
            self._fenced_owner(
                connection,
                service_id,
                expected_owner_epoch=expected_owner_epoch,
                expected_owner=expected_owner,
                fence_name="recent scan",
            )
            connection.execute(
                "UPDATE high_scale_partition_cursors SET source_cursor=%s, updated_at=clock_timestamp() "
                "WHERE service_id=%s AND domain=%s AND partition_id=%s AND last_listed_at=%s",
                (cursor, service_id, f"{domain}:recent", partition_id, listed_at),
            )

    def source_cursor_for(self, service_id: str, domain: str, *, partition_id: str = "default") -> str:
        """Return this domain's persisted cursor or INITIAL_SOURCE_CURSOR (never the owner-level cursor)."""
        _require_texts(domain=domain, partition_id=partition_id)
        with self.transaction(read_only=True) as connection:
            if partition_id != "default":
                row = connection.execute(
                    "SELECT source_cursor FROM high_scale_partition_cursors WHERE service_id=%s AND domain=%s AND partition_id=%s",
                    (service_id, domain, partition_id),
                ).fetchone()
                return str(row[0]) if row is not None else INITIAL_SOURCE_CURSOR
            row = connection.execute(
                "SELECT source_cursor FROM high_scale_source_cursors WHERE service_id=%s AND domain=%s",
                (service_id, domain),
            ).fetchone()
            return str(row[0]) if row is not None else INITIAL_SOURCE_CURSOR

    def try_acquire_discovery_slot(
        self,
        service_id: str,
        domain: str,
        *,
        partition_id: str = "default",
        min_interval_seconds: float = 2.0,
    ) -> bool:
        """Atomically gate cross-pod S3 source listings once per ``min_interval_seconds``.

        Mid-page S3 continuation tokens bypass the interval so backlogs drain continuously.
        """
        _require_texts(service_id=service_id, domain=domain, partition_id=partition_id)
        if min_interval_seconds <= 0:
            return True
        return (
            self.acquire_discovery_page(
                service_id, domain, partition_id=partition_id, min_interval_seconds=min_interval_seconds
            )
            is not None
        )

    def acquire_discovery_page(
        self, service_id: str, domain: str, *, partition_id: str, min_interval_seconds: float
    ) -> tuple[str, datetime] | None:
        """Return the forward cursor and its progress version atomically with the LIST slot."""
        _require_texts(service_id=service_id, domain=domain, partition_id=partition_id)
        keys: tuple[str, ...] = (service_id, domain)
        table, key_columns = "high_scale_source_cursors", "service_id, domain"
        if partition_id != "default":
            keys = (*keys, partition_id)
            table, key_columns = "high_scale_partition_cursors", "service_id, domain, partition_id"
        key_values = ", ".join(["%s"] * len(keys))
        due = (
            "(c.last_listed_at IS NULL OR c.last_listed_at <= clock_timestamp() - (%s * interval '1 second') "
            "OR (c.source_cursor <> %s AND c.last_listed_at < c.updated_at AND left(c.source_cursor, %s) <> %s))"
        )
        due_params = (
            float(min_interval_seconds),
            INITIAL_SOURCE_CURSOR,
            len(TERMINAL_SOURCE_CURSOR_PREFIX),
            TERMINAL_SOURCE_CURSOR_PREFIX,
        )
        with self.transaction() as connection:
            # ON CONFLICT locks the row even when its WHERE then refuses the slot, and every worker asks far more often
            # than slots come due. NOT EXISTS turns those requests away as plain reads: no lock, nothing to sync.
            row = connection.execute(
                f"INSERT INTO {table} AS c ({key_columns}, source_cursor, updated_at, last_listed_at) "
                f"SELECT {key_values}, %s, clock_timestamp(), clock_timestamp() "
                f"WHERE NOT EXISTS (SELECT 1 FROM {table} c WHERE ({key_columns}) = ({key_values}) "
                f"AND {due} IS NOT TRUE) "
                f"ON CONFLICT ({key_columns}) DO UPDATE SET last_listed_at = clock_timestamp() WHERE {due} "
                "RETURNING c.source_cursor, c.updated_at",
                (*keys, INITIAL_SOURCE_CURSOR, *keys, *due_params, *due_params),
            ).fetchone()
        return None if row is None else (str(row[0]), row[1])

    def commit_discovery_page(
        self,
        service_id: str,
        domain: str,
        *,
        partition_id: str,
        version: datetime,
        cursor: str,
        sweep_cursor: str | None,
        forward_pages: int | None,
        expected_owner: str,
        expected_owner_epoch: int,
    ) -> bool:
        """Fence on completed progress, not admission, so overlapping long LISTs cannot starve each other."""
        if (sweep_cursor is None) != (forward_pages is None):
            raise ValueError("reinspection cursor and page count must be updated together")
        with self.transaction() as connection:
            self._fenced_owner(
                connection,
                service_id,
                expected_owner_epoch=expected_owner_epoch,
                expected_owner=expected_owner,
                fence_name="discovery page",
            )
            if partition_id == "default":
                updated = connection.execute(
                    "UPDATE high_scale_source_cursors SET source_cursor=%s, "
                    "reinspection_cursor=COALESCE(%s, reinspection_cursor), "
                    "forward_pages_since_reinspection=COALESCE(%s, forward_pages_since_reinspection), "
                    "updated_at=GREATEST(clock_timestamp(), updated_at + interval '1 microsecond') "
                    "WHERE service_id=%s AND domain=%s AND updated_at=%s",
                    (cursor, sweep_cursor, forward_pages, service_id, domain, version),
                )
            else:
                updated = connection.execute(
                    "UPDATE high_scale_partition_cursors SET source_cursor=%s, "
                    "updated_at=GREATEST(clock_timestamp(), updated_at + interval '1 microsecond') "
                    "WHERE service_id=%s AND domain=%s AND partition_id=%s AND updated_at=%s",
                    (cursor, service_id, domain, partition_id, version),
                )
                if updated.rowcount and sweep_cursor is not None and forward_pages is not None:
                    _save_partition_sweep(connection, service_id, domain, partition_id, sweep_cursor, forward_pages)
            return updated.rowcount == 1

    def source(self, service_id: str, object_key: str) -> SourceObjectRecord:
        with self.transaction(read_only=True) as connection:
            return self._locked_source(connection, service_id, object_key, for_update=False)

    def recent_sources(self, service_id: str, *, limit: int = 100) -> tuple[SourceObjectRecord, ...]:
        _require_text(service_id, "service_id")
        if limit <= 0:
            raise ValueError("limit must be positive")
        with self.transaction(read_only=True) as connection:
            rows = connection.execute(
                """
                SELECT *
                FROM high_scale_source_objects
                WHERE service_id=%s
                  AND (status IN ('appended', 'archived', 'acknowledged')
                       -- A reset unlinks the raw files it deletes, which keeps them out of this list.
                       OR (status = 'source_deleted' AND archive_manifest_id IS NOT NULL))
                ORDER BY updated_at DESC, object_key ASC
                LIMIT %s
                """,
                (service_id, limit),
            ).fetchall()
        return tuple(_source_from_row(row) for row in rows)

    def expired_claims(self, service_id: str, domain: str, *, limit: int) -> tuple[SourceObjectRecord, ...]:
        _require_texts(service_id=service_id, domain=domain)
        if limit <= 0:
            raise ValueError("limit must be positive")
        with self.transaction(read_only=True) as connection:
            # Stale stats make shallower indexes look cheaper with a Sort than the queue indexes are without one.
            connection.execute("SET LOCAL enable_sort = off")
            claimed = connection.execute(
                "SELECT * FROM high_scale_source_objects WHERE service_id=%s AND domain=%s "
                "AND status='claimed' AND lease_until <= statement_timestamp() "
                "ORDER BY lease_until, object_key LIMIT %s",
                (service_id, domain, limit),
            ).fetchall()
            # Keep incremental sort on above so claim_idx beats active_billing_idx; disable it here for queue_age_idx.
            connection.execute("SET LOCAL enable_incremental_sort = off")
            discovered = connection.execute(
                "SELECT * FROM high_scale_source_objects WHERE service_id=%s AND domain=%s "
                "AND status='discovered' AND lease_until IS NULL "
                "AND updated_at <= statement_timestamp() - interval '30 seconds' "
                "ORDER BY updated_at, object_key LIMIT %s",
                (service_id, domain, limit),
            ).fetchall()
        records = [_source_from_row(row) for row in (*claimed, *discovered)]
        epoch_min = datetime.min.replace(tzinfo=UTC)
        records.sort(key=lambda r: (r.lease_until or r.updated_at or epoch_min, r.object_key))
        return tuple(records[:limit])

    def rollback(self, service_id: str, *, expected_epoch: int) -> OwnerEpochRecord:
        with self.transaction() as connection:
            current = self._fenced_owner(connection, service_id, expected_owner_epoch=expected_epoch, for_update=True)
            if not current.rollback_allowed or not current.previous_owner:
                raise ValueError("rollback fence is not satisfied")
            connection.execute(
                "UPDATE high_scale_ownership SET owner_epoch=owner_epoch+1, current_owner=previous_owner, "
                "previous_owner=NULL, cutover_committed=FALSE, rollback_allowed=FALSE, "
                "updated_at=clock_timestamp() WHERE service_id=%s",
                (service_id,),
            )
            return self._owner(connection, service_id)

    def discover_source(
        self,
        service_id: str,
        domain: str,
        object_key: str,
        checksum: str,
        *,
        size_bytes: int = 0,
        version: str | None = None,
        expected_owner: str,
        expected_owner_epoch: int,
    ) -> SourceObjectRecord:
        _require_texts(service_id=service_id, domain=domain, object_key=object_key, checksum=checksum)
        if size_bytes < 0:
            raise ValueError("size_bytes must be non-negative")
        _require_text(expected_owner, "expected_owner")
        if expected_owner_epoch <= 0:
            raise ValueError("owner epoch must be positive")
        object_id = _source_object_id(service_id, domain, object_key, checksum)
        select_sql = "SELECT * FROM high_scale_source_objects WHERE service_id=%s AND object_key=%s FOR UPDATE"
        with self.transaction() as connection:
            self._fenced_owner(
                connection,
                service_id,
                expected_owner_epoch=expected_owner_epoch,
                expected_owner=expected_owner,
                fence_name="source discovery",
            )
            row = connection.execute(select_sql, (service_id, object_key)).fetchone()
            if row is None:
                inserted = connection.execute(
                    "INSERT INTO high_scale_source_objects "
                    "(object_id, service_id, domain, object_key, checksum, size_bytes, version, status) "
                    "VALUES (%s, %s, %s, %s, %s, %s, %s, 'discovered') ON CONFLICT (service_id, object_key) DO NOTHING "
                    "RETURNING object_key, size_bytes",
                    (object_id, service_id, domain, object_key, checksum, size_bytes, version),
                ).fetchall()
                self._record_log_delivery(connection, service_id, inserted)
                row = connection.execute(select_sql, (service_id, object_key)).fetchone()
            if row is None:
                raise RuntimeError("source discovery insert did not produce a row")
            source = _source_from_row(row)
            if source.checksum != checksum or source.version != version:
                raise ValueError(f"source identity changed for {object_key}")
            return source

    def discover_sources_batch(
        self,
        service_id: str,
        domain: str,
        objects: Sequence[Any],
        *,
        expected_owner: str,
        expected_owner_epoch: int,
    ) -> dict[str, SourceObjectRecord]:
        _require_texts(service_id=service_id, domain=domain, expected_owner=expected_owner)
        if expected_owner_epoch <= 0:
            raise ValueError("owner epoch must be positive")
        if not objects:
            return {}
        for obj in objects:
            _require_texts(object_key=obj.object_key, checksum=obj.checksum)
            if obj.size_bytes < 0:
                raise ValueError("size_bytes must be non-negative")
        object_keys = [obj.object_key for obj in objects]
        with self.transaction() as connection:
            self._fenced_owner(
                connection,
                service_id,
                expected_owner_epoch=expected_owner_epoch,
                expected_owner=expected_owner,
                fence_name="source discovery",
            )
            existing_rows = connection.execute(
                "SELECT * FROM high_scale_source_objects WHERE service_id=%s AND object_key = ANY(%s)",
                (service_id, object_keys),
            ).fetchall()
            by_key: dict[str, SourceObjectRecord] = {}
            for row in existing_rows:
                rec = _source_from_row(row)
                by_key[rec.object_key] = rec
            missing = [obj for obj in objects if obj.object_key not in by_key]
            if missing:
                placeholders = ", ".join(["(%s, %s, %s, %s, %s, %s, %s, 'discovered')"] * len(missing))
                params: list[Any] = []
                for obj in missing:
                    params.extend(
                        (
                            _source_object_id(service_id, domain, obj.object_key, obj.checksum),
                            service_id,
                            domain,
                            obj.object_key,
                            obj.checksum,
                            obj.size_bytes,
                            obj.version,
                        )
                    )
                inserted = connection.execute(
                    "INSERT INTO high_scale_source_objects "
                    "(object_id, service_id, domain, object_key, checksum, size_bytes, version, status) "
                    f"VALUES {placeholders} ON CONFLICT (service_id, object_key) DO NOTHING "
                    "RETURNING object_key, size_bytes",
                    tuple(params),
                ).fetchall()
                self._record_log_delivery(connection, service_id, inserted)
                new_rows = connection.execute(
                    "SELECT * FROM high_scale_source_objects WHERE service_id=%s AND object_key = ANY(%s)",
                    (service_id, [obj.object_key for obj in missing]),
                ).fetchall()
                for row in new_rows:
                    rec = _source_from_row(row)
                    by_key[rec.object_key] = rec
            for obj in objects:
                source = by_key.get(obj.object_key)
                if source is None:
                    raise RuntimeError(f"source discovery insert did not produce a row for {obj.object_key}")
                if source.checksum != obj.checksum or source.version != obj.version:
                    raise ValueError(f"source identity changed for {obj.object_key}")
            return by_key

    @staticmethod
    def _record_log_delivery(connection: Any, service_id: str, inserted: Sequence[Any]) -> None:
        if not inserted:
            return
        try:
            # A savepoint: a failed usage write must not abort discovery.
            with connection.transaction():
                record_log_delivery_puts(connection, service_id, [(str(r[0]), int(r[1])) for r in inserted])
        except psycopg.Error:
            logger.warning("high-scale log delivery usage accounting failed for %s", service_id, exc_info=True)

    def claim_source(
        self,
        service_id: str,
        object_key: str,
        worker_id: str,
        *,
        expected_owner: str,
        expected_owner_epoch: int,
        lease_seconds: float = 300.0,
        now: datetime | None = None,
    ) -> SourceClaim:
        _require_texts(worker_id=worker_id, expected_owner=expected_owner)
        if expected_owner_epoch <= 0 or lease_seconds <= 0:
            raise ValueError("owner epoch and lease duration must be positive")
        observed = _observed_utc(now)
        with self.transaction() as connection:
            self._fenced_owner(
                connection,
                service_id,
                expected_owner_epoch=expected_owner_epoch,
                expected_owner=expected_owner,
                fence_name="source claim",
            )
            source = self._locked_source(connection, service_id, object_key)
            if source.status == "source_deleted":
                raise ValueError(f"source object is already deleted: {object_key}")
            if source.status not in {"discovered", "claimed"}:
                raise ValueError(f"source object is not claimable: {object_key}")
            if source.lease_until is not None and source.lease_until > observed:
                return SourceClaim(
                    source.object_id,
                    source.owner == worker_id,
                    source.lease_generation,
                    source.owner,
                    source.owner_epoch,
                )
            generation = source.lease_generation + 1
            connection.execute(
                "UPDATE high_scale_source_objects SET status='claimed', owner=%s, lease_until=%s, "
                "lease_generation=%s, owner_epoch=%s, last_error=NULL, updated_at=clock_timestamp() WHERE object_id=%s",
                (
                    worker_id,
                    observed + timedelta(seconds=lease_seconds),
                    generation,
                    expected_owner_epoch,
                    source.object_id,
                ),
            )
            return SourceClaim(source.object_id, True, generation, worker_id, expected_owner_epoch)

    def claim_sources_batch(
        self,
        service_id: str,
        object_keys: Sequence[str],
        worker_id: str,
        lease_seconds: float = 300.0,
        expected_owner_epoch: int = 1,
        *,
        expected_owner: str | None = None,
        now: datetime | None = None,
    ) -> tuple[SourceObjectRecord, ...]:
        _require_texts(service_id=service_id, worker_id=worker_id)
        if expected_owner_epoch <= 0 or lease_seconds <= 0:
            raise ValueError("owner epoch and lease duration must be positive")
        observed = _observed_utc(now)
        lease_until = observed + timedelta(seconds=lease_seconds)
        with self.transaction() as connection:
            self._fenced_owner(
                connection,
                service_id,
                expected_owner_epoch=expected_owner_epoch,
                expected_owner=expected_owner,
                fence_name="source claim",
            )
            if not object_keys:
                return ()
            rows = connection.execute(
                "SELECT * FROM high_scale_source_objects WHERE service_id=%s AND object_key = ANY(%s) FOR UPDATE",
                (service_id, list(object_keys)),
            ).fetchall()
            claimed_records: list[SourceObjectRecord] = []
            keys_to_claim: list[str] = []
            for row in rows:
                source = _source_from_row(row)
                if source.status not in {"discovered", "claimed"}:
                    continue
                if source.lease_until is not None and source.lease_until > observed:
                    if source.owner == worker_id:
                        claimed_records.append(source)
                    continue
                keys_to_claim.append(source.object_key)
            if keys_to_claim:
                connection.execute(
                    "UPDATE high_scale_source_objects SET status='claimed', owner=%s, lease_until=%s, "
                    "lease_generation=lease_generation + 1, owner_epoch=%s, last_error=NULL, updated_at=clock_timestamp() "
                    "WHERE service_id=%s AND object_key = ANY(%s)",
                    (worker_id, lease_until, expected_owner_epoch, service_id, keys_to_claim),
                )
                updated_rows = connection.execute(
                    "SELECT * FROM high_scale_source_objects WHERE service_id=%s AND object_key = ANY(%s)",
                    (service_id, keys_to_claim),
                ).fetchall()
                claimed_records.extend(_source_from_row(row) for row in updated_rows)
            return tuple(claimed_records)

    def mark_source_missing(
        self,
        service_id: str,
        object_key: str,
        *,
        expected_owner: str,
        expected_owner_epoch: int,
        error: str,
        now: datetime | None = None,
    ) -> None:
        """Record a claimed source object as durably, permanently missing."""
        _require_text(expected_owner, "expected_owner")
        if expected_owner_epoch <= 0:
            raise ValueError("owner epoch must be positive")
        if not error:
            raise ValueError("an error description is required to mark a source missing")
        observed = _observed_utc(now)
        with self.transaction() as connection:
            self._fenced_owner(
                connection,
                service_id,
                expected_owner_epoch=expected_owner_epoch,
                expected_owner=expected_owner,
                fence_name="source-missing",
            )
            source = self._locked_source(connection, service_id, object_key)
            if source.status == "source_missing":
                return
            if source.status in {"acknowledged", "source_deleted"}:
                raise ValueError(f"cannot mark a durably archived source missing: {object_key}")
            connection.execute(
                "UPDATE high_scale_source_objects SET status='source_missing', last_error=%s, "
                "lease_until=NULL, updated_at=%s WHERE object_id=%s",
                (error, observed, source.object_id),
            )

    def record_source_counts(
        self,
        service_id: str,
        object_key: str,
        *,
        accepted_rows: int,
        malformed_rows: int,
        expected_owner_epoch: int,
        decoded_bytes: int | None = None,
        log_lines: int | None = None,
    ) -> None:
        if min(accepted_rows, malformed_rows) < 0 or (decoded_bytes is not None and decoded_bytes < 0):
            raise ValueError("ledger counts must be non-negative")
        with self.transaction() as connection:
            self._fenced_owner(connection, service_id, expected_owner_epoch=expected_owner_epoch)
            source = self._locked_source(connection, service_id, object_key)
            if source.status != "claimed" or source.owner_epoch != expected_owner_epoch:
                raise RuntimeError(f"stale or missing claim for {object_key}")
            connection.execute(
                "UPDATE high_scale_source_objects SET accepted_rows=%s, malformed_rows=%s, decoded_bytes=%s, "
                "log_lines=%s, updated_at=clock_timestamp() "
                "WHERE object_id=%s AND status='claimed' AND owner_epoch=%s",
                (accepted_rows, malformed_rows, decoded_bytes, log_lines, source.object_id, expected_owner_epoch),
            )

    def record_source_counts_batch(
        self,
        service_id: str,
        counts: Sequence[tuple[str, int, int] | tuple[str, int, int, int] | tuple[str, int, int, int, int]],
        *,
        expected_owner_epoch: int,
    ) -> None:
        """Record ``(object_key, accepted_rows, malformed_rows[, decoded_bytes[, log_lines]])`` for claimed objects."""
        if not counts:
            return
        normalized = [
            (
                entry[0],
                entry[1],
                entry[2],
                entry[3] if len(entry) > 3 else None,
                entry[4] if len(entry) > 4 else None,
            )
            for entry in counts
        ]
        for _, accepted_rows, malformed_rows, decoded_bytes, _ in normalized:
            if min(accepted_rows, malformed_rows) < 0 or (decoded_bytes is not None and decoded_bytes < 0):
                raise ValueError("ledger counts must be non-negative")
        object_keys = [entry[0] for entry in normalized]
        with self.transaction() as connection:
            self._fenced_owner(connection, service_id, expected_owner_epoch=expected_owner_epoch)
            rows = connection.execute(
                "SELECT * FROM high_scale_source_objects WHERE service_id=%s AND object_key = ANY(%s) FOR UPDATE",
                (service_id, object_keys),
            ).fetchall()
            by_key = {rec.object_key: rec for rec in (_source_from_row(r) for r in rows)}
            for object_key in object_keys:
                source = by_key.get(object_key)
                if source is None or source.status != "claimed" or source.owner_epoch != expected_owner_epoch:
                    raise RuntimeError(f"stale or missing claim for {object_key}")
            placeholders = ", ".join(["(%s, %s::bigint, %s::bigint, %s::bigint, %s::bigint)"] * len(normalized))
            params: list[Any] = []
            for object_key, accepted_rows, malformed_rows, decoded_bytes, log_lines in normalized:
                params.extend((by_key[object_key].object_id, accepted_rows, malformed_rows, decoded_bytes, log_lines))
            params.append(expected_owner_epoch)
            connection.execute(
                "UPDATE high_scale_source_objects AS o "
                "SET accepted_rows = v.accepted_rows, malformed_rows = v.malformed_rows, "
                "decoded_bytes = v.decoded_bytes, log_lines = v.log_lines, updated_at = clock_timestamp() "
                f"FROM (VALUES {placeholders}) "
                "AS v(object_id, accepted_rows, malformed_rows, decoded_bytes, log_lines) "
                "WHERE o.object_id = v.object_id AND o.status = 'claimed' AND o.owner_epoch = %s",
                tuple(params),
            )

    def get_batch_manifest(self, batch_id: str) -> Any | None:
        from backend.high_scale.archive import BatchManifest, PublicationStatus

        _require_text(batch_id, "batch_id")
        with self.transaction(read_only=True) as connection:
            row = connection.execute(
                "SELECT batch_id, service_id, domain, generation, batch_digest, expected_rows, visible_rows, status, "
                "source_keys_json FROM high_scale_publication_manifests WHERE batch_id=%s",
                (batch_id,),
            ).fetchone()
        if row is None:
            return None
        source_keys = tuple(str(k) for k in json.loads(row[8])) if row[8] else ()
        return BatchManifest(
            batch_id=row[0],
            service_id=row[1],
            domain=row[2],
            generation=row[3],
            digest=row[4],
            expected_rows=row[5],
            status=PublicationStatus(row[7]),
            visible_rows=row[6],
            source_keys=source_keys,
        )

    def get_batch_manifests(self, batch_ids: Sequence[str]) -> dict[str, Any]:
        from backend.high_scale.archive import BatchManifest, PublicationStatus

        if not batch_ids:
            return {}
        unique_ids: list[str] = []
        seen: set[str] = set()
        for batch_id in batch_ids:
            _require_text(batch_id, "batch_id")
            if batch_id not in seen:
                seen.add(batch_id)
                unique_ids.append(batch_id)
        with self.transaction(read_only=True) as connection:
            rows = connection.execute(
                "SELECT batch_id, service_id, domain, generation, batch_digest, expected_rows, visible_rows, status, "
                "source_keys_json FROM high_scale_publication_manifests WHERE batch_id = ANY(%s)",
                (unique_ids,),
            ).fetchall()
        decoded_keys: dict[str, tuple[str, ...]] = {}
        manifests: dict[str, Any] = {}
        for row in rows:
            raw_json = row[8]
            if not raw_json:
                source_keys: tuple[str, ...] = ()
            elif raw_json in decoded_keys:
                source_keys = decoded_keys[raw_json]
            else:
                source_keys = tuple(str(k) for k in json.loads(raw_json))
                decoded_keys[raw_json] = source_keys
            manifests[row[0]] = BatchManifest(
                batch_id=row[0],
                service_id=row[1],
                domain=row[2],
                generation=row[3],
                digest=row[4],
                expected_rows=row[5],
                status=PublicationStatus(row[7]),
                visible_rows=row[6],
                source_keys=source_keys,
            )
        return manifests

    def put_batch_manifest(self, manifest: Any) -> None:
        raw_keys = getattr(manifest, "source_keys", ()) or ()
        normalized_keys = sorted({str(k) for k in raw_keys if k})
        source_keys_json = json.dumps(normalized_keys) if normalized_keys else None
        with self.transaction() as connection:
            connection.execute(
                "INSERT INTO high_scale_publication_manifests "
                "(batch_id, service_id, domain, generation, batch_digest, expected_rows, visible_rows, status, "
                "source_keys_json, updated_at) "
                "VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, clock_timestamp()) "
                "ON CONFLICT (batch_id) DO UPDATE SET "
                "visible_rows=EXCLUDED.visible_rows, status=EXCLUDED.status, "
                "source_keys_json=COALESCE(EXCLUDED.source_keys_json, high_scale_publication_manifests.source_keys_json), "
                "updated_at=clock_timestamp()",
                (
                    manifest.batch_id,
                    manifest.service_id,
                    manifest.domain,
                    manifest.generation,
                    manifest.digest,
                    manifest.expected_rows,
                    manifest.visible_rows,
                    manifest.status.value,
                    source_keys_json,
                ),
            )

    def put_batch_manifests(self, manifests: Sequence[Any]) -> None:
        if not manifests:
            return
        source_keys_cache: dict[tuple[Any, ...], str | None] = {}
        rows_by_id: dict[str, tuple[Any, ...]] = {}
        for manifest in manifests:
            raw_keys = getattr(manifest, "source_keys", ()) or ()
            if isinstance(raw_keys, tuple) and raw_keys in source_keys_cache:
                source_keys_json = source_keys_cache[raw_keys]
            else:
                normalized_keys = sorted({str(k) for k in raw_keys if k})
                norm_key = tuple(normalized_keys)
                if norm_key in source_keys_cache:
                    source_keys_json = source_keys_cache[norm_key]
                else:
                    source_keys_json = json.dumps(normalized_keys) if normalized_keys else None
                    source_keys_cache[norm_key] = source_keys_json
                if isinstance(raw_keys, tuple):
                    source_keys_cache[raw_keys] = source_keys_json
            prior = rows_by_id.get(manifest.batch_id)
            if prior is None:
                rows_by_id[manifest.batch_id] = (
                    manifest.batch_id,
                    manifest.service_id,
                    manifest.domain,
                    manifest.generation,
                    manifest.digest,
                    manifest.expected_rows,
                    manifest.visible_rows,
                    manifest.status.value,
                    source_keys_json,
                )
            else:
                rows_by_id[manifest.batch_id] = (
                    prior[0],
                    prior[1],
                    prior[2],
                    prior[3],
                    prior[4],
                    prior[5],
                    manifest.visible_rows,
                    manifest.status.value,
                    source_keys_json if source_keys_json is not None else prior[8],
                )
        # Lock rows in deterministic PK order to avoid cross-transaction deadlocks.
        ordered_rows = [rows_by_id[bid] for bid in sorted(rows_by_id)]
        placeholders = ", ".join(["(%s, %s, %s, %s, %s, %s, %s, %s, %s, clock_timestamp())"] * len(ordered_rows))
        params = [value for row in ordered_rows for value in row]
        with self.transaction() as connection:
            connection.execute(
                "INSERT INTO high_scale_publication_manifests "
                "(batch_id, service_id, domain, generation, batch_digest, expected_rows, visible_rows, status, "
                "source_keys_json, updated_at) "
                f"VALUES {placeholders} "
                "ON CONFLICT (batch_id) DO UPDATE SET "
                "visible_rows=EXCLUDED.visible_rows, status=EXCLUDED.status, "
                "source_keys_json=COALESCE(EXCLUDED.source_keys_json, high_scale_publication_manifests.source_keys_json), "
                "updated_at=clock_timestamp()",
                tuple(params),
            )

    def committed_archive_manifests(
        self,
        service_id: str,
        *,
        min_age_seconds: float,
        max_age_seconds: float | None = None,
        after: tuple[datetime, str] | None = None,
        limit: int = 500,
    ) -> list[tuple[str, str, datetime]]:
        """Archive manifests still ``manifest_committed`` (never acknowledged), oldest first, keyset-paged."""
        _require_text(service_id, "service_id")
        sql = (
            "SELECT manifest_id, domain, created_at FROM high_scale_archive_manifests "
            "WHERE service_id=%s AND state='manifest_committed' "
            "AND created_at < clock_timestamp() - make_interval(secs => %s)"
        )
        params: list[Any] = [service_id, float(min_age_seconds)]
        if max_age_seconds is not None:
            sql += " AND created_at >= clock_timestamp() - make_interval(secs => %s)"
            params.append(float(max_age_seconds))
        if after is not None:
            sql += " AND (created_at, manifest_id) > (%s, %s)"
            params.extend(after)
        sql += " ORDER BY created_at, manifest_id LIMIT %s"
        params.append(max(1, int(limit)))
        with self.transaction(read_only=True) as connection:
            rows = connection.execute(sql, tuple(params)).fetchall()
        return [(str(r[0]), str(r[1]), r[2]) for r in rows]

    def pending_publication_domains(self, service_id: str) -> tuple[str, ...]:
        _require_text(service_id, "service_id")
        with self.transaction(read_only=True) as connection:
            rows = connection.execute(
                "SELECT DISTINCT domain FROM high_scale_publication_manifests WHERE service_id=%s AND status='pending'",
                (service_id,),
            ).fetchall()
        return tuple(sorted(str(r[0]) for r in rows))

    def pending_publication_manifests(
        self,
        service_id: str,
        *,
        min_age_seconds: float = 0.0,
        after: tuple[datetime, str] | None = None,
        limit: int = 500,
    ) -> list[dict[str, Any]]:
        """Pending publication manifests older than ``min_age_seconds``, oldest first, keyset-paged."""
        _require_text(service_id, "service_id")
        sql = (
            "SELECT batch_id, domain, generation, expected_rows, "
            "EXTRACT(EPOCH FROM (clock_timestamp() - updated_at)), updated_at, source_keys_json "
            "FROM high_scale_publication_manifests "
            "WHERE service_id=%s AND status='pending' "
            "AND updated_at < clock_timestamp() - make_interval(secs => %s)"
        )
        params: list[Any] = [service_id, float(min_age_seconds)]
        if after is not None:
            sql += " AND (updated_at, batch_id) > (%s, %s)"
            params.extend(after)
        sql += " ORDER BY updated_at, batch_id LIMIT %s"
        params.append(max(1, int(limit)))
        with self.transaction(read_only=True) as connection:
            rows = connection.execute(sql, tuple(params)).fetchall()
        return [
            {
                "batch_id": str(r[0]),
                "domain": str(r[1]),
                "generation": str(r[2]),
                "expected_rows": int(r[3]),
                "age_seconds": float(r[4]),
                "updated_at": r[5],
                "source_keys": tuple(str(k) for k in json.loads(r[6])) if r[6] is not None else None,
            }
            for r in rows
        ]

    def source_statuses_for_keys(
        self, service_id: str, source_domains: str | Sequence[str], object_keys: Sequence[str]
    ) -> dict[str, str]:
        """Return ``{object_key: status}`` for ``object_keys`` tracked in ``source_domains``."""
        _require_text(service_id, "service_id")
        domains = [source_domains] if isinstance(source_domains, str) else [str(d) for d in source_domains if d]
        keys = sorted({str(k) for k in object_keys if k})
        if not domains or not keys:
            return {}
        with self.transaction(read_only=True) as connection:
            rows = connection.execute(
                "SELECT object_key, status FROM high_scale_source_objects "
                "WHERE service_id=%s AND domain = ANY(%s) AND object_key = ANY(%s)",
                (service_id, domains, keys),
            ).fetchall()
        return {str(r[0]): str(r[1]) for r in rows}

    def source_accepted_rows(
        self, service_id: str, source_domains: Sequence[str], object_keys: Sequence[str]
    ) -> dict[str, int]:
        """Return ``{object_key: accepted_rows}`` for ``object_keys`` tracked in ``source_domains``."""
        _require_text(service_id, "service_id")
        keys = sorted({str(k) for k in object_keys if k})
        if not source_domains or not keys:
            return {}
        with self.transaction(read_only=True) as connection:
            rows = connection.execute(
                "SELECT object_key, accepted_rows FROM high_scale_source_objects "
                "WHERE service_id=%s AND domain = ANY(%s) AND object_key = ANY(%s)",
                (service_id, list(source_domains), keys),
            ).fetchall()
        return {str(r[0]): int(r[1]) for r in rows}

    def publications_sharing_sources(
        self, service_id: str, domains: Sequence[str], object_keys: Sequence[str]
    ) -> list[dict[str, Any]]:
        """Visible publications in ``domains``, and superseded ``request`` ones, built from any of ``object_keys``.

        A source turns durable only after its publications are visible, so the visible ones were last updated between
        the source's discovery and its last update. Reading only those windows keeps this off the full history. A
        ``request`` publication can be superseded long after its sources settle, so that status is read in full.
        """
        _require_text(service_id, "service_id")
        keys = sorted({str(k) for k in object_keys if k})
        wanted = sorted({str(d) for d in domains if d})
        if not wanted or not keys:
            return []
        columns = "batch_id, domain, generation, status, expected_rows, visible_rows, source_keys_json"
        with self.transaction(read_only=True) as connection:
            # Compiling this query takes longer than running it.
            connection.execute("SET LOCAL jit = off")
            # OFFSET 0 keeps the planner on one index range per domain and window; joined directly, it scans the table.
            rows = connection.execute(
                "WITH source_windows AS MATERIALIZED ("
                "SELECT unnest(range_agg(tstzrange(discovered_at, updated_at, '[]'))) AS span "
                "FROM high_scale_source_objects WHERE service_id=%s AND object_key = ANY(%s)) "
                "SELECT p.* FROM source_windows w CROSS JOIN unnest(%s::text[]) AS d(domain) CROSS JOIN LATERAL ("
                f"SELECT {columns} FROM high_scale_publication_manifests m "
                "WHERE m.service_id=%s AND m.domain = d.domain AND m.status='visible' "
                "AND m.updated_at BETWEEN lower(w.span) AND upper(w.span) "
                "AND m.source_keys_json::jsonb ?| %s OFFSET 0) p "
                f"UNION ALL SELECT {columns} FROM high_scale_publication_manifests "
                "WHERE service_id=%s AND domain='request' AND status='superseded' AND source_keys_json::jsonb ?| %s",
                (service_id, keys, wanted, service_id, keys, service_id, keys),
            ).fetchall()
        return [
            {
                "batch_id": str(r[0]),
                "domain": str(r[1]),
                "generation": str(r[2]),
                "status": str(r[3]),
                "expected_rows": int(r[4]),
                "visible_rows": int(r[5]),
                "source_keys": tuple(str(k) for k in json.loads(r[6])),
            }
            for r in rows
        ]

    def derived_publication_presence(
        self,
        service_id: str,
        domains: Sequence[str],
        generations: Sequence[str],
        object_keys: Sequence[str],
        request_batch_ids: Sequence[str] = (),
    ) -> tuple[dict[str, set[tuple[str, frozenset[str]]]], set[tuple[str, str]]]:
        """Return derived attempts present in any status/window plus domain rows linked by archive manifest."""
        _require_text(service_id, "service_id")
        wanted_domains = sorted({str(d) for d in domains if d})
        wanted_generations = sorted({str(g) for g in generations if g})
        keys = sorted({str(k) for k in object_keys if k})
        wanted_req_bids = {str(b) for b in request_batch_ids if b}
        if not wanted_domains or not keys:
            return {}, set()
        present_by_domain: dict[str, set[tuple[str, frozenset[str]]]] = {}
        blocked_request_batches: set[tuple[str, str]] = set()
        with self.transaction(read_only=True) as connection:
            connection.execute("SET LOCAL jit = off")
            if wanted_generations:
                rows = connection.execute(
                    "SELECT domain, generation, source_keys_json "
                    "FROM high_scale_publication_manifests "
                    "WHERE service_id=%s AND domain = ANY(%s) AND generation = ANY(%s) "
                    "AND source_keys_json IS NOT NULL AND source_keys_json::jsonb ?| %s",
                    (service_id, wanted_domains, wanted_generations, keys),
                ).fetchall()
                for row in rows:
                    dom = str(row[0])
                    gen = str(row[1])
                    raw_keys = json.loads(row[2])
                    present_by_domain.setdefault(dom, set()).add((gen, frozenset(str(k) for k in raw_keys)))
            if wanted_req_bids:
                from backend.high_scale.archive.manifests import build_batch_id_from_manifest_id

                manifest_rows = connection.execute(
                    "SELECT DISTINCT am.manifest_id "
                    "FROM high_scale_archive_manifest_sources ms "
                    "JOIN high_scale_archive_manifests am ON am.manifest_id = ms.manifest_id "
                    "WHERE am.service_id=%s AND am.domain='request' AND ms.source_key = ANY(%s)",
                    (service_id, keys),
                ).fetchall()
                derived_bid_to_key: dict[str, tuple[str, str]] = {}
                for row in manifest_rows:
                    manifest_id = str(row[0])
                    req_bid = build_batch_id_from_manifest_id(manifest_id)
                    if req_bid not in wanted_req_bids:
                        continue
                    for dom in wanted_domains:
                        derived_bid = build_batch_id_from_manifest_id(f"{manifest_id}:{dom}")
                        derived_bid_to_key[derived_bid] = (dom, req_bid)
                if derived_bid_to_key:
                    found_rows = connection.execute(
                        "SELECT batch_id FROM high_scale_publication_manifests "
                        "WHERE service_id=%s AND batch_id = ANY(%s)",
                        (service_id, sorted(derived_bid_to_key)),
                    ).fetchall()
                    for row in found_rows:
                        blocked_request_batches.add(derived_bid_to_key[str(row[0])])
        return present_by_domain, blocked_request_batches

    def all_sources_durable(
        self, service_id: str, source_domains: str | Sequence[str], object_keys: Sequence[str]
    ) -> bool:
        """Return True iff every ``object_key`` exists in ``source_domains`` with a durable status."""
        _require_text(service_id, "service_id")
        keys = sorted({str(k) for k in object_keys if k})
        if not keys:
            return False
        by_key = self.source_statuses_for_keys(service_id, source_domains, keys)
        return len(by_key) == len(keys) and all(
            by_key[k] in {"appended", "acknowledged", "source_deleted"} for k in keys
        )

    def has_settled_durable_sources_before(
        self, service_id: str, source_domains: str | Sequence[str], *, cutoff: datetime
    ) -> bool:
        """Return True iff ``source_domains`` has >= 1 durable and 0 active/uncommitted sources discovered <= cutoff."""
        _require_text(service_id, "service_id")
        domains = [source_domains] if isinstance(source_domains, str) else [str(d) for d in source_domains if d]
        if not domains:
            return False
        # Every probe stops at its first match in index order. The status ranges name neighbours in that order: a
        # list of statuses would be filtered instead, reading the whole queue or history to get past it.
        source = "SELECT 1 FROM high_scale_source_objects WHERE service_id=%s AND domain=%s AND"
        durable = (
            f"({source} status BETWEEN 'source_deleted' AND 'source_deleted' ORDER BY status LIMIT 1) UNION ALL "
            f"({source} status BETWEEN 'acknowledged' AND 'appended' ORDER BY status LIMIT 1)"
        )
        unfinished = (
            f"({source} status='discovered' AND lease_until IS NULL AND discovered_at <= %s "
            "ORDER BY discovered_at, object_key LIMIT 1) UNION ALL "
            f"({source} status='discovered' AND lease_until IS NOT NULL AND discovered_at <= %s "
            "ORDER BY lease_until LIMIT 1) UNION ALL "
            f"({source} status BETWEEN 'archived' AND 'claimed' AND discovered_at <= %s ORDER BY status LIMIT 1)"
        )
        params: list[Any] = [value for domain in domains for value in (service_id, domain) * 2]
        params += [value for domain in domains for value in (service_id, domain, cutoff) * 3]
        with self.transaction(read_only=True) as connection:
            # Stale stats make shallower indexes look cheaper with a Sort than the queue/status indexes are without one.
            connection.execute("SET LOCAL enable_sort = off")
            connection.execute("SET LOCAL enable_incremental_sort = off")
            row = connection.execute(
                f"SELECT EXISTS ({' UNION ALL '.join([durable] * len(domains))}), "
                f"EXISTS ({' UNION ALL '.join([unfinished] * len(domains))})",
                params,
            ).fetchone()
        return row is not None and bool(row[0]) and not bool(row[1])

    def publication_manifest_states(self, service_id: str, batch_ids: Sequence[str]) -> dict[str, dict[str, Any]]:
        _require_text(service_id, "service_id")
        if not batch_ids:
            return {}
        with self.transaction(read_only=True) as connection:
            rows = connection.execute(
                "SELECT batch_id, status, domain, generation, "
                "EXTRACT(EPOCH FROM (clock_timestamp() - updated_at)), expected_rows "
                "FROM high_scale_publication_manifests "
                "WHERE service_id=%s AND batch_id = ANY(%s)",
                (service_id, list(batch_ids)),
            ).fetchall()
        return {
            str(r[0]): {
                "status": str(r[1]),
                "domain": str(r[2]),
                "generation": str(r[3]),
                "age_seconds": float(r[4]),
                "expected_rows": int(r[5]),
            }
            for r in rows
        }

    def archive_manifest_source_states(
        self, service_id: str, manifest_ids: Sequence[str]
    ) -> dict[str, list[tuple[str | None, str | None]]]:
        """``(source status, owning archive manifest)`` for each source of each manifest; ``None`` when untracked."""
        _require_text(service_id, "service_id")
        if not manifest_ids:
            return {}
        with self.transaction(read_only=True) as connection:
            rows = connection.execute(
                "SELECT ms.manifest_id, so.status, so.archive_manifest_id FROM high_scale_archive_manifest_sources ms "
                "LEFT JOIN high_scale_source_objects so ON so.service_id=%s AND so.object_key=ms.source_key "
                "WHERE ms.manifest_id = ANY(%s)",
                (service_id, list(manifest_ids)),
            ).fetchall()
        states: dict[str, list[tuple[str | None, str | None]]] = {}
        for manifest_id, status, owner in rows:
            states.setdefault(str(manifest_id), []).append((status, owner))
        return states

    def archive_manifest_domains(self, service_id: str, manifest_ids: Sequence[str]) -> dict[str, str]:
        _require_text(service_id, "service_id")
        if not manifest_ids:
            return {}
        with self.transaction(read_only=True) as connection:
            rows = connection.execute(
                "SELECT manifest_id, domain FROM high_scale_archive_manifests WHERE service_id=%s AND manifest_id = ANY(%s)",
                (service_id, list(manifest_ids)),
            ).fetchall()
        return {str(r[0]): str(r[1]) for r in rows}

    def expired_archive_manifest_ids(self, service_id: str, manifest_ids: Sequence[str]) -> frozenset[str]:
        """Return the subset of ``manifest_ids`` whose archive manifest has been marked expired."""
        _require_text(service_id, "service_id")
        ids = sorted({str(m) for m in manifest_ids if m})
        if not ids:
            return frozenset()
        with self.transaction(read_only=True) as connection:
            rows = connection.execute(
                "SELECT manifest_id FROM high_scale_archive_manifests "
                "WHERE service_id=%s AND manifest_id = ANY(%s) AND archive_expired_at IS NOT NULL",
                (service_id, ids),
            ).fetchall()
        return frozenset(str(r[0]) for r in rows)

    def archive_manifest_domains_for_service(
        self, service_id: str, *, max_age_seconds: float | None = None
    ) -> list[tuple[str, str]]:
        """Archive ``(manifest_id, domain)`` pairs, in any archive state, that pending publications can belong to.

        A publication's sources include its manifest's first one, so when every pending publication names its
        sources only the manifests that start with one of them are listed. Otherwise all of the service's are.
        """
        _require_text(service_id, "service_id")
        sql = "SELECT manifest_id, domain FROM high_scale_archive_manifests WHERE service_id=%s"
        params: list[Any] = [service_id]
        if max_age_seconds is not None:
            sql += " AND created_at >= clock_timestamp() - make_interval(secs => %s)"
            params.append(float(max_age_seconds))
        with self.transaction(read_only=True) as connection:
            pending = connection.execute(
                "SELECT DISTINCT source_keys_json FROM high_scale_publication_manifests "
                "WHERE service_id=%s AND status='pending'",
                (service_id,),
            ).fetchall()
            named = [json.loads(r[0]) if r[0] else [] for r in pending]
            if all(named):
                sql += " AND source_key = ANY(%s)"
                params.append(sorted({str(key) for keys in named for key in keys}))
            rows = connection.execute(sql, tuple(params)).fetchall()
        return [(str(r[0]), str(r[1])) for r in rows]

    def mark_publications_visible(self, service_id: str, visible_rows_by_batch: Mapping[str, int]) -> int:
        """Reconcile still-pending publications to ``visible`` with their ClickHouse ``visible_rows``."""
        _require_text(service_id, "service_id")
        if not visible_rows_by_batch:
            return 0
        updated = 0
        with self.transaction() as connection:
            for batch_id, visible_rows in sorted(visible_rows_by_batch.items()):
                cursor = connection.execute(
                    "UPDATE high_scale_publication_manifests "
                    "SET status='visible', visible_rows=%s, updated_at=clock_timestamp() "
                    "WHERE service_id=%s AND batch_id=%s AND status='pending'",
                    (max(0, int(visible_rows)), service_id, batch_id),
                )
                updated += int(cursor.rowcount or 0)
        return updated

    def mark_publications_superseded(self, service_id: str, batch_ids: Sequence[str]) -> int:
        """Move still-pending publications to ``superseded``; never touches a row that became visible."""
        return self._retire_pending_publications(service_id, batch_ids, "superseded")

    def mark_publications_abandoned(self, service_id: str, batch_ids: Sequence[str]) -> int:
        """Move still-pending publications to ``abandoned``; never touches a row that became visible."""
        return self._retire_pending_publications(service_id, batch_ids, "abandoned")

    def retired_publication_batch_uuids(
        self,
        service_id: str,
        domain: str,
        *,
        since: datetime,
    ) -> frozenset[str]:
        """Return ClickHouse batch UUIDs terminally retired (superseded or abandoned) since ``since``."""
        _require_text(service_id, "service_id")
        _require_text(domain, "domain")
        from backend.high_scale.archive.clickhouse_batch import publication_batch_uuid

        with self.transaction(read_only=True) as connection:
            rows = connection.execute(
                "SELECT generation, batch_id FROM high_scale_publication_manifests "
                "WHERE service_id=%s AND domain=%s AND status IN ('superseded', 'abandoned') "
                "AND updated_at >= %s",
                (service_id, domain, since),
            ).fetchall()
        out: set[str] = set()
        for row in rows:
            generation = str((row["generation"] if isinstance(row, Mapping) else row[0]) or "")
            batch_id = str((row["batch_id"] if isinstance(row, Mapping) else row[1]) or "")
            if generation and batch_id:
                out.add(publication_batch_uuid(service_id, domain, generation, batch_id))
        return frozenset(out)

    def reaper_db_now(self) -> datetime:
        """Return the Postgres wall clock used to order reaper probes against batch deletes."""
        with self.transaction(read_only=True) as connection:
            row = connection.execute("SELECT clock_timestamp() AS db_now").fetchone()
        if row is None:
            raise RuntimeError("Postgres clock_timestamp() returned no value")
        value = _row_value(row, "db_now", 0)
        if value is None:
            raise RuntimeError("Postgres clock_timestamp() returned NULL")
        return _parse_iso_or_dt(value)

    def reaper_nonempty_lookup(self, table_name: str, batch_uuids: Sequence[str]) -> set[str]:
        """Return batch UUIDs with an active, undeleted non-empty cache entry for ``table_name``."""
        _require_text(table_name, "table_name")
        normalized = sorted({uid for raw in batch_uuids if (uid := _normalize_reaper_batch_uuid(raw))})
        if not normalized:
            return set()
        with self.transaction(read_only=True) as connection:
            rows = connection.execute(
                "SELECT batch_uuid FROM high_scale_reaper_nonempty_batches "
                "WHERE table_name=%s AND batch_uuid = ANY(%s::text[]) "
                "AND expires_at IS NOT NULL AND expires_at > clock_timestamp() "
                "AND deleted_at IS NULL",
                (table_name, normalized),
            ).fetchall()
        return {str(_row_value(row, "batch_uuid", 0)) for row in rows}

    def mark_reaper_batches_present(
        self,
        table_name: str,
        batch_uuids: Sequence[str],
        probe_started_at: datetime,
        ttl_s: float = _REAPER_NONEMPTY_DEFAULT_TTL_S,
        *,
        tombstone_ttl_s: float = _REAPER_NONEMPTY_TOMBSTONE_TTL_S,
    ) -> int:
        """Cache confirmed non-empty batches unless a delete tombstone at or after ``probe_started_at`` exists."""
        _require_text(table_name, "table_name")
        if probe_started_at.tzinfo is None:
            raise ValueError("probe_started_at must be timezone-aware")
        if not math.isfinite(ttl_s) or ttl_s <= 0:
            raise ValueError("ttl_s must be positive")
        if not math.isfinite(tombstone_ttl_s) or tombstone_ttl_s <= 0:
            raise ValueError("tombstone_ttl_s must be positive")
        normalized = sorted({uid for raw in batch_uuids if (uid := _normalize_reaper_batch_uuid(raw))})
        if not normalized:
            return 0
        with self.transaction() as connection:
            cursor = connection.execute(
                "INSERT INTO high_scale_reaper_nonempty_batches (table_name, batch_uuid, expires_at, deleted_at) "
                "SELECT %s, uid, clock_timestamp() + make_interval(secs => %s), NULL "
                "FROM unnest(%s::text[]) AS t(uid) "
                "ON CONFLICT (table_name, batch_uuid) DO UPDATE SET "
                "expires_at = GREATEST("
                "COALESCE(high_scale_reaper_nonempty_batches.expires_at, EXCLUDED.expires_at), "
                "EXCLUDED.expires_at"
                "), "
                "deleted_at = NULL "
                "WHERE high_scale_reaper_nonempty_batches.deleted_at IS NULL "
                "OR high_scale_reaper_nonempty_batches.deleted_at < %s",
                (table_name, float(ttl_s), normalized, probe_started_at),
            )
            written = int(cursor.rowcount or 0)
            _prune_expired_reaper_nonempty_batches(connection, tombstone_ttl_s=float(tombstone_ttl_s))
            return written

    def mark_reaper_batch_deleted(
        self,
        table_names: Sequence[str],
        batch_uuid: str,
        tombstone_ttl_s: float = _REAPER_NONEMPTY_TOMBSTONE_TTL_S,
    ) -> int:
        """Clear cached presence and record a delete tombstone preventing older probes from resurrecting it."""
        uid = _normalize_reaper_batch_uuid(batch_uuid)
        tables = sorted({str(t).strip() for t in table_names if str(t).strip()})
        if not uid or not tables:
            return 0
        if not math.isfinite(tombstone_ttl_s) or tombstone_ttl_s <= 0:
            raise ValueError("tombstone_ttl_s must be positive")
        with self.transaction() as connection:
            cursor = connection.execute(
                "INSERT INTO high_scale_reaper_nonempty_batches (table_name, batch_uuid, expires_at, deleted_at) "
                "SELECT tbl, %s, NULL, clock_timestamp() "
                "FROM unnest(%s::text[]) AS t(tbl) "
                "ON CONFLICT (table_name, batch_uuid) DO UPDATE SET "
                "expires_at = NULL, "
                "deleted_at = GREATEST("
                "COALESCE(high_scale_reaper_nonempty_batches.deleted_at, EXCLUDED.deleted_at), "
                "EXCLUDED.deleted_at"
                ")",
                (uid, tables),
            )
            written = int(cursor.rowcount or 0)
            _prune_expired_reaper_nonempty_batches(connection, tombstone_ttl_s=float(tombstone_ttl_s))
            return written

    def _retire_pending_publications(self, service_id: str, batch_ids: Sequence[str], status: str) -> int:
        _require_text(service_id, "service_id")
        if not batch_ids:
            return 0
        with self.transaction() as connection:
            cursor = connection.execute(
                "UPDATE high_scale_publication_manifests SET status=%s, updated_at=clock_timestamp() "
                "WHERE service_id=%s AND batch_id = ANY(%s) AND status='pending'",
                (status, service_id, list(batch_ids)),
            )
            return int(cursor.rowcount or 0)

    def register_archive_manifest(
        self,
        manifest: ArchiveManifest,
        *,
        owner_epoch: int,
        state: ArchiveState = ArchiveState.ARTIFACT_UPLOADING,
        created_at: datetime | None = None,
    ) -> ArchiveManifestRecord:
        manifest.validate()
        if owner_epoch <= 0:
            raise ValueError("owner epoch must be positive")
        src_obj = getattr(manifest, "source", None)
        service_id = getattr(manifest, "service_id", None) or (src_obj.service_id if src_obj is not None else None)
        if not service_id:
            raise ValueError("service_id is required on manifest")
        domain = getattr(manifest, "domain", None) or (src_obj.domain if src_obj is not None else None) or "request"
        sources = getattr(manifest, "sources", None)
        with self.transaction() as connection:
            self._fenced_owner(connection, service_id, expected_owner_epoch=owner_epoch)
            if src_obj is not None:
                source_meta = (src_obj.object_key, src_obj.checksum, src_obj.size_bytes, src_obj.version)
            elif sources:
                first = sources[0]
                source_meta = (first.key, first.checksum, first.size_bytes, first.version)
            else:
                source_meta = ("", "", 0, None)
            sources_json = (
                json.dumps(
                    [
                        {
                            "key": s.key,
                            "checksum": s.checksum,
                            "size_bytes": s.size_bytes,
                            "row_start": s.row_start,
                            "row_count": s.row_count,
                            "version": s.version,
                        }
                        for s in sources
                    ]
                )
                if sources
                else None
            )
            art = manifest.artifact
            connection.execute(
                "INSERT INTO high_scale_archive_manifests ("
                "manifest_id, service_id, domain, source_key, source_checksum, source_size, source_version, "
                "artifact_uri, artifact_checksum, artifact_size, row_count, byte_count, canonical_digest, "
                "schema_version, transform_version, coverage_start, coverage_end, retention_deadline, "
                "deletion_authorization_deadline, archive_epoch, owner_epoch, state, sources_json, created_at"
                ") VALUES (%s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, %s, "
                "COALESCE(%s, clock_timestamp())) "
                "ON CONFLICT (manifest_id) DO NOTHING",
                (
                    manifest.manifest_id,
                    service_id,
                    domain,
                    *source_meta,
                    art.uri,
                    art.checksum,
                    art.size_bytes,
                    art.row_count,
                    art.byte_count,
                    art.canonical_digest,
                    art.schema_version,
                    art.transform_version,
                    manifest.coverage_start,
                    manifest.coverage_end,
                    manifest.retention_deadline,
                    manifest.deletion_authorization_deadline,
                    manifest.archive_epoch,
                    owner_epoch,
                    state.value,
                    sources_json,
                    created_at,
                ),
            )
            if sources:
                placeholders = ", ".join(["(%s, %s, %s, %s, %s, %s, %s, %s)"] * len(sources))
                src_params: list[Any] = []
                for src in sources:
                    src_params.extend(
                        (
                            manifest.manifest_id,
                            src.key,
                            src.checksum,
                            src.size_bytes,
                            src.version,
                            src.row_start,
                            src.row_count,
                            manifest.deletion_authorization_deadline,
                        )
                    )
                connection.execute(
                    "INSERT INTO high_scale_archive_manifest_sources "
                    "(manifest_id, source_key, source_checksum, source_size, source_version, row_start, row_count, deletion_deadline) "
                    f"VALUES {placeholders} ON CONFLICT (manifest_id, source_key) DO NOTHING",
                    tuple(src_params),
                )
            result = self._archive_manifest(connection, manifest.manifest_id)
            if result.manifest != manifest or result.owner_epoch != owner_epoch:
                raise ValueError("archive manifest identity changed")
            return result

    def transition_archive_manifest(
        self, manifest_id: str, *, expected_state: ArchiveState, next_state: ArchiveState, expected_owner_epoch: int
    ) -> ArchiveManifestRecord:
        validate_archive_transition(expected_state, next_state)
        with self.transaction() as connection:
            result = self._locked_archive_manifest(connection, manifest_id)
            _check_epoch_value(result.owner_epoch, expected_owner_epoch)
            if result.state is not expected_state:
                raise ValueError("archive state does not match transition fence")
            connection.execute(
                "UPDATE high_scale_archive_manifests SET state=%s, updated_at=clock_timestamp() "
                "WHERE manifest_id=%s AND owner_epoch=%s AND state=%s",
                (next_state.value, manifest_id, expected_owner_epoch, expected_state.value),
            )
            return self._archive_manifest(connection, manifest_id)

    def archive_manifest(self, manifest_id: str) -> ArchiveManifestRecord:
        _require_text(manifest_id, "manifest_id")
        with self.transaction(read_only=True) as connection:
            return self._archive_manifest(connection, manifest_id)

    def manifests_covering(
        self, service_id: str, domain: str, start: datetime, end: datetime
    ) -> tuple[ArchiveManifest, ...]:
        """List archive manifests whose coverage overlaps ``[start, end)``."""
        _require_texts(service_id=service_id, domain=domain)
        if end <= start:
            raise ValueError("manifest coverage range must have end after start")
        with self.transaction(read_only=True) as connection:
            rows = connection.execute(
                "SELECT * FROM high_scale_archive_manifests WHERE service_id = %s AND domain = %s "
                "AND archive_expired_at IS NULL AND coverage_end > %s AND coverage_start < %s ORDER BY coverage_start",
                (service_id, domain, start, end),
            ).fetchall()
            return tuple(_archive_from_row(row).manifest for row in rows)

    def deletable_sources(self, service_id: str, *, limit: int = 100) -> tuple[SourceObjectRecord, ...]:
        """List sources whose archive manifest has passed its deletion grace period, oldest first.

        Ones that could not be deleted (``record_kept_sources``) wait an hour and then come after all others, or
        they would fill every page.
        """
        _require_text(service_id, "service_id")
        if limit <= 0:
            raise ValueError("limit must be positive")
        rows: list[Any] = []
        with self.transaction(read_only=True) as connection:
            for condition in (
                "o.last_error IS NULL",
                "o.last_error IS NOT NULL AND (o.lease_until IS NULL OR o.lease_until <= statement_timestamp())",
            ):
                if len(rows) < limit:
                    rows += connection.execute(
                        "SELECT o.* FROM high_scale_source_objects o "
                        "JOIN high_scale_archive_manifests m ON m.manifest_id = o.archive_manifest_id "
                        "WHERE o.service_id = %s AND o.status = 'acknowledged' "
                        "AND m.state IN ('manifest_committed', 'deletion_eligible') "
                        "AND m.deletion_authorization_deadline <= statement_timestamp() "
                        f"AND {condition} ORDER BY o.discovered_at LIMIT %s",
                        (service_id, limit - len(rows)),
                    ).fetchall()
        return tuple(_source_from_row(row) for row in rows)

    def record_kept_sources(self, service_id: str, object_keys: Sequence[str], *, reason: str) -> None:
        """Note on processed sources why their raw objects stay in storage; ``/admin/queue`` lists them.

        ``lease_until`` holds when to look again. ``updated_at`` stays: pages show it as the time of ingest.
        """
        _require_texts(service_id=service_id, reason=reason)
        with self.transaction() as connection:
            connection.execute(
                "UPDATE high_scale_source_objects SET last_error=%s, lease_until=clock_timestamp() + interval '1 hour' "
                "WHERE service_id=%s AND object_key = ANY(%s) AND status='acknowledged'",
                (f"Raw log kept: {reason}", service_id, sorted(set(object_keys))),
            )

    def expirable_archive_manifests(
        self,
        service_id: str,
        domain_retention_days: Mapping[str, int],
        *,
        limit: int = 100,
        include_retained_sources: bool = False,
    ) -> tuple[ArchiveManifest, ...]:
        """Manifests whose raw source is already gone (or retained under delete_after=False) and whose coverage is older than retention.

        A domain with a retention of 0 days (or less) is kept forever.
        """
        _require_text(service_id, "service_id")
        if limit <= 0:
            raise ValueError("limit must be positive")
        windows = [(domain, int(days)) for domain, days in domain_retention_days.items() if int(days) > 0]
        if not windows:
            return ()
        state_clause = (
            "state IN ('manifest_committed', 'deletion_eligible', 'source_deleted')"
            if include_retained_sources
            else "state = 'source_deleted'"
        )
        if len(windows) == 1:
            domain, days = windows[0]
            sql = (
                f"SELECT * FROM high_scale_archive_manifests WHERE service_id = %s AND {state_clause} "
                "AND archive_expired_at IS NULL AND domain = %s "
                "AND coverage_end < statement_timestamp() - make_interval(days => %s) "
                "ORDER BY coverage_end LIMIT %s"
            )
            query_params: tuple[Any, ...] = (service_id, domain, days, limit)
        else:
            branches = [
                f"(SELECT * FROM high_scale_archive_manifests WHERE service_id = %s AND {state_clause} "
                "AND archive_expired_at IS NULL AND domain = %s "
                "AND coverage_end < statement_timestamp() - make_interval(days => %s) "
                "ORDER BY coverage_end LIMIT %s)"
                for _ in windows
            ]
            branch_params: list[Any] = []
            for domain, days in windows:
                branch_params.extend((service_id, domain, days, limit))
            sql = f"SELECT * FROM ({' UNION ALL '.join(branches)}) AS expirable_union ORDER BY coverage_end LIMIT %s"
            query_params = (*branch_params, limit)
        with self.transaction(read_only=True) as connection:
            rows = connection.execute(sql, query_params).fetchall()
            return tuple(_archive_from_row(row).manifest for row in rows)

    def archive_storage_summary(self, service_id: str) -> dict[str, int]:
        """FOS footprint of a service's archive: live bytes and objects, and expired bytes still billed.

        Each non-expired manifest is three objects (artifact, manifest, commit marker). FOS bills every object
        for at least 30 days from creation, so only expired artifacts younger than that are still billed.
        """
        _require_text(service_id, "service_id")
        with self.transaction(read_only=True) as connection:
            # Two disjoint branches avoid an OR on archive_expired_at so Postgres can execute pure
            # Index Only Scans on the live and expired billing indexes.
            row = connection.execute(
                "SELECT "
                "coalesce(sum(live_bytes), 0), "
                "coalesce(sum(live_count), 0), "
                "coalesce(sum(expired_30d_bytes), 0), "
                "coalesce(sum(live_rum_bytes), 0), "
                "coalesce(sum(live_rum_count), 0) "
                "FROM ("
                "SELECT "
                "coalesce(sum(artifact_size), 0) AS live_bytes, "
                "count(*) AS live_count, "
                "0::bigint AS expired_30d_bytes, "
                "coalesce(sum(artifact_size) FILTER (WHERE domain LIKE 'rum%%'), 0) AS live_rum_bytes, "
                "count(*) FILTER (WHERE domain LIKE 'rum%%') AS live_rum_count "
                "FROM high_scale_archive_manifests "
                "WHERE service_id = %s AND state <> 'artifact_uploading' AND archive_expired_at IS NULL "
                "UNION ALL "
                "SELECT "
                "0::bigint, "
                "0::bigint, "
                "coalesce(sum(artifact_size), 0), "
                "0::bigint, "
                "0::bigint "
                "FROM high_scale_archive_manifests "
                "WHERE service_id = %s AND state <> 'artifact_uploading' AND archive_expired_at IS NOT NULL "
                "AND created_at > statement_timestamp() - interval '30 days'"
                ") AS arc_summary",
                (service_id, service_id),
            ).fetchone()
        return {
            "live_bytes": int(row[0]),
            "live_objects": int(row[1]) * 3,
            "expired_30d_bytes": int(row[2]),
            "live_rum_bytes": int(row[3]),
            "live_rum_objects": int(row[4]) * 3,
        }

    def storage_billing_summary(
        self,
        service_id: str,
        start: datetime,
        end: datetime,
        *,
        minimum_days: int = 30,
    ) -> StorageBillingSummary:
        """Aggregate selected-period GB-hours directly in SQL across source objects and archive manifests."""
        _require_text(service_id, "service_id")
        start_utc = _observed_utc(start)
        end_utc = _observed_utc(end)
        if end_utc <= start_utc:
            return StorageBillingSummary(
                0.0, 0.0, 0.0, True, ["high-scale:archive_manifests", "high-scale:source_objects"]
            )
        min_days = max(int(minimum_days), 1)
        min_cutoff = start_utc - timedelta(days=min_days)
        gb_hour_denom = 1_000_000_000.0 * 3600.0

        def _query_source_objects() -> Any:
            live_expr = (
                "GREATEST(size_bytes, 0)::double precision * GREATEST(0.0, EXTRACT(EPOCH FROM ("
                "%s::timestamptz - GREATEST(COALESCE(discovered_at, %s::timestamptz), %s::timestamptz)"
                "))) / %s"
            )
            del_expr = (
                "CASE WHEN discovered_at IS NOT NULL AND updated_at IS NOT NULL AND updated_at > discovered_at THEN "
                "GREATEST(size_bytes, 0)::double precision * GREATEST(0.0, EXTRACT(EPOCH FROM ("
                "LEAST(updated_at, %s::timestamptz) - GREATEST(discovered_at, %s::timestamptz)"
                "))) / %s ELSE 0.0 END"
            )
            min_expr = (
                "CASE "
                "WHEN updated_at IS NULL THEN "
                "GREATEST(size_bytes, 0)::double precision * GREATEST(0.0, EXTRACT(EPOCH FROM ("
                "%s::timestamptz - GREATEST(COALESCE(discovered_at, %s::timestamptz), %s::timestamptz)"
                "))) / %s "
                "WHEN discovered_at IS NULL THEN "
                "GREATEST(size_bytes, 0)::double precision * GREATEST(0.0, EXTRACT(EPOCH FROM ("
                "LEAST(updated_at + make_interval(days => %s), %s::timestamptz) - GREATEST(updated_at, %s::timestamptz)"
                "))) / %s "
                "WHEN discovered_at + make_interval(days => %s) > updated_at THEN "
                "GREATEST(size_bytes, 0)::double precision * GREATEST(0.0, EXTRACT(EPOCH FROM ("
                "LEAST(discovered_at + make_interval(days => %s), %s::timestamptz) - GREATEST(updated_at, %s::timestamptz)"
                "))) / %s "
                "ELSE 0.0 END"
            )
            del_inc_expr = (
                "CASE WHEN discovered_at IS NULL OR status = 'source_missing' OR updated_at IS NULL THEN 1 ELSE 0 END"
            )
            del_inc_bytes_expr = (
                "CASE WHEN discovered_at IS NULL OR status = 'source_missing' OR updated_at IS NULL "
                "THEN GREATEST(size_bytes, 0) ELSE 0 END"
            )
            del_params = (
                end_utc,
                start_utc,
                gb_hour_denom,
                end_utc,
                start_utc,
                start_utc,
                gb_hour_denom,
                min_days,
                end_utc,
                start_utc,
                gb_hour_denom,
                min_days,
                min_days,
                end_utc,
                start_utc,
                gb_hour_denom,
            )
            # Four disjoint, index-targeted branches avoid scanning historical source_deleted rows
            # outside the billing window: (1) live statuses via claim_idx, (2) deleted/missing
            # discovered in (min_cutoff, end_utc) via covering billing_idx, (3a) older-discovered
            # rows deleted during [start_utc, ...) bounded tightly to updated_at > start_utc via
            # updated_billing_idx, and (3b) null-discovered rows via billing_idx (NULLs are indexed).
            with self.transaction(read_only=True) as connection:
                return connection.execute(
                    "SELECT COALESCE(SUM(live_gbh), 0.0), COALESCE(SUM(del_gbh), 0.0), "
                    "COALESCE(SUM(min_gbh), 0.0), COALESCE(SUM(incomplete_cnt), 0), "
                    "(SELECT billed_through FROM high_scale_billing_prune_horizons WHERE service_id = %s), "
                    "COALESCE(SUM(incomplete_bytes), 0) FROM ("
                    f"SELECT COALESCE(SUM({live_expr}), 0.0) AS live_gbh, "
                    "0.0::double precision AS del_gbh, "
                    "0.0::double precision AS min_gbh, "
                    "COALESCE(SUM(CASE WHEN discovered_at IS NULL THEN 1 ELSE 0 END), 0) AS incomplete_cnt, "
                    "COALESCE(SUM(CASE WHEN discovered_at IS NULL THEN GREATEST(size_bytes, 0) ELSE 0 END), 0)::bigint "
                    "AS incomplete_bytes "
                    "FROM high_scale_source_objects "
                    "WHERE service_id = %s "
                    "AND status = ANY(ARRAY['discovered', 'claimed', 'appended', 'archived', 'acknowledged']) "
                    "AND (discovered_at IS NULL OR discovered_at < %s) "
                    "UNION ALL "
                    f"SELECT 0.0::double precision, COALESCE(SUM({del_expr}), 0.0), "
                    f"COALESCE(SUM({min_expr}), 0.0), COALESCE(SUM({del_inc_expr}), 0), "
                    f"COALESCE(SUM({del_inc_bytes_expr}), 0)::bigint "
                    "FROM high_scale_source_objects "
                    "WHERE service_id = %s "
                    "AND status IN ('source_deleted', 'source_missing') "
                    "AND discovered_at > %s AND discovered_at < %s "
                    "UNION ALL "
                    f"SELECT 0.0::double precision, COALESCE(SUM({del_expr}), 0.0), "
                    f"COALESCE(SUM({min_expr}), 0.0), COALESCE(SUM({del_inc_expr}), 0), "
                    f"COALESCE(SUM({del_inc_bytes_expr}), 0)::bigint "
                    "FROM high_scale_source_objects "
                    "WHERE service_id = %s "
                    "AND status IN ('source_deleted', 'source_missing') "
                    "AND updated_at > %s AND discovered_at <= %s "
                    "UNION ALL "
                    f"SELECT 0.0::double precision, COALESCE(SUM({del_expr}), 0.0), "
                    f"COALESCE(SUM({min_expr}), 0.0), COALESCE(SUM({del_inc_expr}), 0), "
                    f"COALESCE(SUM({del_inc_bytes_expr}), 0)::bigint "
                    "FROM high_scale_source_objects "
                    "WHERE service_id = %s "
                    "AND status IN ('source_deleted', 'source_missing') "
                    "AND discovered_at IS NULL AND updated_at > %s "
                    "UNION ALL "
                    f"SELECT 0.0::double precision, COALESCE(SUM({del_expr}), 0.0), "
                    f"COALESCE(SUM({min_expr}), 0.0), 0, 0::bigint "
                    "FROM high_scale_source_deleted_rollups "
                    "CROSS JOIN LATERAL (SELECT "
                    "discovered_minute + make_interval(secs => COALESCE(discovered_offset_sum / NULLIF(size_bytes, 0), 0.0)) AS discovered_at, "
                    "deleted_minute + make_interval(secs => COALESCE(deleted_offset_sum / NULLIF(size_bytes, 0), 0.0)) AS updated_at"
                    ") AS rt "
                    "WHERE service_id = %s AND discovered_minute > %s AND discovered_minute < %s "
                    "UNION ALL "
                    f"SELECT 0.0::double precision, COALESCE(SUM({del_expr}), 0.0), "
                    f"COALESCE(SUM({min_expr}), 0.0), 0, 0::bigint "
                    "FROM high_scale_source_deleted_rollups "
                    "CROSS JOIN LATERAL (SELECT "
                    "discovered_minute + make_interval(secs => COALESCE(discovered_offset_sum / NULLIF(size_bytes, 0), 0.0)) AS discovered_at, "
                    "deleted_minute + make_interval(secs => COALESCE(deleted_offset_sum / NULLIF(size_bytes, 0), 0.0)) AS updated_at"
                    ") AS rt "
                    "WHERE service_id = %s AND deleted_minute > %s AND discovered_minute <= %s"
                    ") AS src_billing",
                    (
                        service_id,
                        end_utc,
                        start_utc,
                        start_utc,
                        gb_hour_denom,
                        service_id,
                        end_utc,
                        *del_params,
                        service_id,
                        min_cutoff,
                        end_utc,
                        *del_params,
                        service_id,
                        start_utc,
                        min_cutoff,
                        *del_params,
                        service_id,
                        min_cutoff,
                        *del_params,
                        service_id,
                        min_cutoff - timedelta(minutes=1),
                        end_utc,
                        *del_params,
                        service_id,
                        start_utc - timedelta(minutes=1),
                        min_cutoff - timedelta(minutes=1),
                    ),
                ).fetchone()

        def _query_archive_manifests() -> Any:
            live_expr = (
                "GREATEST(artifact_size, 0)::double precision * GREATEST(0.0, EXTRACT(EPOCH FROM ("
                "%s::timestamptz - GREATEST(COALESCE(created_at, %s::timestamptz), %s::timestamptz)"
                "))) / %s"
            )
            del_expr = (
                "CASE WHEN created_at IS NOT NULL AND archive_expired_at > created_at THEN "
                "GREATEST(artifact_size, 0)::double precision * GREATEST(0.0, EXTRACT(EPOCH FROM ("
                "LEAST(archive_expired_at, %s::timestamptz) - GREATEST(created_at, %s::timestamptz)"
                "))) / %s ELSE 0.0 END"
            )
            min_expr = (
                "CASE "
                "WHEN created_at IS NULL THEN "
                "GREATEST(artifact_size, 0)::double precision * GREATEST(0.0, EXTRACT(EPOCH FROM ("
                "LEAST(archive_expired_at + make_interval(days => %s), %s::timestamptz) "
                "- GREATEST(archive_expired_at, %s::timestamptz)"
                "))) / %s "
                "WHEN created_at + make_interval(days => %s) > archive_expired_at THEN "
                "GREATEST(artifact_size, 0)::double precision * GREATEST(0.0, EXTRACT(EPOCH FROM ("
                "LEAST(created_at + make_interval(days => %s), %s::timestamptz) "
                "- GREATEST(archive_expired_at, %s::timestamptz)"
                "))) / %s "
                "ELSE 0.0 END"
            )
            exp_params = (
                end_utc,
                start_utc,
                gb_hour_denom,
                min_days,
                end_utc,
                start_utc,
                gb_hour_denom,
                min_days,
                min_days,
                end_utc,
                start_utc,
                gb_hour_denom,
            )
            with self.transaction(read_only=True) as connection:
                return connection.execute(
                    "SELECT COALESCE(SUM(live_gbh), 0.0), COALESCE(SUM(del_gbh), 0.0), "
                    "COALESCE(SUM(min_gbh), 0.0), COALESCE(SUM(incomplete_cnt), 0), "
                    "COALESCE(SUM(incomplete_bytes), 0) FROM ("
                    f"SELECT COALESCE(SUM({live_expr}), 0.0) AS live_gbh, "
                    "0.0::double precision AS del_gbh, "
                    "0.0::double precision AS min_gbh, "
                    "COALESCE(SUM(CASE WHEN created_at IS NULL THEN 1 ELSE 0 END), 0) AS incomplete_cnt, "
                    "COALESCE(SUM(CASE WHEN created_at IS NULL THEN GREATEST(artifact_size, 0) ELSE 0 END), 0)::bigint "
                    "AS incomplete_bytes "
                    "FROM high_scale_archive_manifests "
                    "WHERE service_id = %s AND state <> 'artifact_uploading' "
                    "AND archive_expired_at IS NULL "
                    "AND (created_at IS NULL OR created_at < %s) "
                    "UNION ALL "
                    f"SELECT 0.0::double precision, COALESCE(SUM({del_expr}), 0.0), "
                    f"COALESCE(SUM({min_expr}), 0.0), 0, 0::bigint "
                    "FROM high_scale_archive_manifests "
                    "WHERE service_id = %s AND state <> 'artifact_uploading' "
                    "AND archive_expired_at IS NOT NULL "
                    "AND created_at > %s AND created_at < %s "
                    "UNION ALL "
                    f"SELECT 0.0::double precision, COALESCE(SUM({del_expr}), 0.0), "
                    f"COALESCE(SUM({min_expr}), 0.0), 0, 0::bigint "
                    "FROM high_scale_archive_manifests "
                    "WHERE service_id = %s AND state <> 'artifact_uploading' "
                    "AND archive_expired_at > %s AND created_at <= %s "
                    "UNION ALL "
                    f"SELECT 0.0::double precision, COALESCE(SUM({del_expr}), 0.0), "
                    f"COALESCE(SUM({min_expr}), 0.0), "
                    "COALESCE(SUM(CASE WHEN created_at IS NULL THEN 1 ELSE 0 END), 0), "
                    "COALESCE(SUM(CASE WHEN created_at IS NULL THEN GREATEST(artifact_size, 0) ELSE 0 END), 0)::bigint "
                    "FROM high_scale_archive_manifests "
                    "WHERE service_id = %s AND state <> 'artifact_uploading' "
                    "AND created_at IS NULL AND archive_expired_at > %s"
                    ") AS arc_billing",
                    (
                        end_utc,
                        start_utc,
                        start_utc,
                        gb_hour_denom,
                        service_id,
                        end_utc,
                        *exp_params,
                        service_id,
                        min_cutoff,
                        end_utc,
                        *exp_params,
                        service_id,
                        start_utc,
                        min_cutoff,
                        *exp_params,
                        service_id,
                        min_cutoff,
                    ),
                ).fetchone()

        with ThreadPoolExecutor(max_workers=2, thread_name_prefix="hs-storage-billing") as pool:
            fut_src = pool.submit(contextvars.copy_context().run, _query_source_objects)
            fut_arc = pool.submit(contextvars.copy_context().run, _query_archive_manifests)
            src_row = fut_src.result()
            arc_row = fut_arc.result()

        src_row = src_row or (0.0, 0.0, 0.0, 0, None, 0)
        arc_row = arc_row or (0.0, 0.0, 0.0, 0, 0)
        src_live, src_del, src_min, src_incomplete, pruned_through = src_row[:5]
        src_incomplete_bytes = int(src_row[5] or 0) if len(src_row) > 5 else 0
        arc_live, arc_del, arc_min, arc_incomplete = arc_row[:4]
        arc_incomplete_bytes = int(arc_row[4] or 0) if len(arc_row) > 4 else 0
        incomplete_rows = int(src_incomplete or 0) + int(arc_incomplete or 0)
        incomplete_bytes = src_incomplete_bytes + arc_incomplete_bytes
        complete, sources = _billing_completeness(incomplete_rows == 0, start_utc, pruned_through)
        return StorageBillingSummary(
            float(src_live or 0.0) + float(arc_live or 0.0),
            float(src_del or 0.0) + float(arc_del or 0.0),
            float(src_min or 0.0) + float(arc_min or 0.0),
            complete,
            sources,
            incomplete_rows=incomplete_rows,
            incomplete_bytes=incomplete_bytes,
        )

    def storage_billing_summaries_multi(
        self,
        service_id: str,
        windows: Sequence[tuple[datetime, datetime]],
        *,
        minimum_days: int = 30,
    ) -> dict[tuple[datetime, datetime], StorageBillingSummary]:
        """Compute `storage_billing_summary` for multiple windows using one scan per Postgres table."""
        _require_text(service_id, "service_id")
        sources = ["high-scale:archive_manifests", "high-scale:source_objects"]
        min_days = max(int(minimum_days), 1)
        gb_hour_denom = 1_000_000_000.0 * 3600.0
        out: dict[tuple[datetime, datetime], StorageBillingSummary] = {}
        active: list[tuple[tuple[datetime, datetime], datetime, datetime, datetime]] = []
        for raw_start, raw_end in windows:
            s_utc = _observed_utc(raw_start)
            e_utc = _observed_utc(raw_end)
            if e_utc <= s_utc:
                out[(raw_start, raw_end)] = StorageBillingSummary(0.0, 0.0, 0.0, True, list(sources))
            else:
                active.append(((raw_start, raw_end), s_utc, e_utc, s_utc - timedelta(days=min_days)))
        if not active:
            return out

        idxs = list(range(len(active)))
        starts = [item[1] for item in active]
        ends = [item[2] for item in active]
        cutoffs = [item[3] for item in active]
        min_start = min(starts)
        max_end = max(ends)
        min_cutoff_all = min_start - timedelta(days=min_days)

        def _query_source_multi() -> dict[int, tuple[float, float, float, int, datetime | None, int]]:
            live_expr = (
                "GREATEST(r.size_bytes, 0)::double precision * GREATEST(0.0, EXTRACT(EPOCH FROM ("
                "w.e - GREATEST(COALESCE(r.discovered_at, w.s), w.s)"
                "))) / %s"
            )
            del_expr = (
                "CASE WHEN r.discovered_at IS NOT NULL AND r.updated_at IS NOT NULL AND r.updated_at > r.discovered_at THEN "
                "GREATEST(r.size_bytes, 0)::double precision * GREATEST(0.0, EXTRACT(EPOCH FROM ("
                "LEAST(r.updated_at, w.e) - GREATEST(r.discovered_at, w.s)"
                "))) / %s ELSE 0.0 END"
            )
            min_expr = (
                "CASE "
                "WHEN r.updated_at IS NULL THEN "
                "GREATEST(r.size_bytes, 0)::double precision * GREATEST(0.0, EXTRACT(EPOCH FROM ("
                "w.e - GREATEST(COALESCE(r.discovered_at, w.s), w.s)"
                "))) / %s "
                "WHEN r.discovered_at IS NULL THEN "
                "GREATEST(r.size_bytes, 0)::double precision * GREATEST(0.0, EXTRACT(EPOCH FROM ("
                "LEAST(r.updated_at + make_interval(days => %s), w.e) - GREATEST(r.updated_at, w.s)"
                "))) / %s "
                "WHEN r.discovered_at + make_interval(days => %s) > r.updated_at THEN "
                "GREATEST(r.size_bytes, 0)::double precision * GREATEST(0.0, EXTRACT(EPOCH FROM ("
                "LEAST(r.discovered_at + make_interval(days => %s), w.e) - GREATEST(r.updated_at, w.s)"
                "))) / %s "
                "ELSE 0.0 END"
            )
            src_win_match = (
                "((r.discovered_at > w.mc AND r.discovered_at < w.e) "
                "OR (r.updated_at > w.s AND r.discovered_at <= w.mc) "
                "OR (r.discovered_at IS NULL AND r.updated_at > w.mc))"
            )
            # A month of small objects is millions of rows, and each would be weighed against every window. The
            # expressions are linear in both timestamps, so one row per minute at its size-weighted mean times adds
            # up to the same total; only the minute a window starts or ends in is a few seconds off.
            mean_time = "COALESCE(to_timestamp(SUM(GREATEST(size_bytes, 0) * EXTRACT(EPOCH FROM {0})::float8) / NULLIF(SUM(GREATEST(size_bytes, 0)), 0)), MIN({0}))"
            sql = (
                "WITH win AS ("
                "SELECT idx::int AS idx, s::timestamptz AS s, e::timestamptz AS e, mc::timestamptz AS mc "
                "FROM UNNEST(%s::int[], %s::timestamptz[], %s::timestamptz[], %s::timestamptz[]) AS w(idx, s, e, mc)"
                "), src_rows AS ("
                "SELECT status, size_bytes, discovered_at, updated_at FROM high_scale_source_objects "
                "WHERE service_id = %s "
                "AND status = ANY(ARRAY['discovered', 'claimed', 'appended', 'archived', 'acknowledged']) "
                "AND (discovered_at IS NULL OR discovered_at < %s) "
                "UNION ALL "
                "SELECT status, size_bytes, discovered_at, updated_at FROM high_scale_source_objects "
                "WHERE service_id = %s AND status IN ('source_deleted', 'source_missing') "
                "AND discovered_at > %s AND discovered_at < %s "
                "UNION ALL "
                "SELECT status, size_bytes, discovered_at, updated_at FROM high_scale_source_objects "
                "WHERE service_id = %s AND status IN ('source_deleted', 'source_missing') "
                "AND updated_at > %s AND discovered_at <= %s "
                "UNION ALL "
                "SELECT status, size_bytes, discovered_at, updated_at FROM high_scale_source_objects "
                "WHERE service_id = %s AND status IN ('source_deleted', 'source_missing') "
                "AND discovered_at IS NULL AND updated_at > %s"
                "), src_minutes AS ("
                "SELECT status IN ('source_deleted', 'source_missing') AS gone, "
                f"SUM(GREATEST(size_bytes, 0)) AS size_bytes, {mean_time.format('discovered_at')} AS discovered_at, "
                f"{mean_time.format('updated_at')} AS updated_at, "
                "COUNT(*) FILTER (WHERE discovered_at IS NULL OR (status IN ('source_deleted', 'source_missing') "
                "AND (status = 'source_missing' OR updated_at IS NULL))) AS unknown, "
                "COALESCE(SUM(GREATEST(size_bytes, 0)) FILTER (WHERE discovered_at IS NULL OR "
                "(status IN ('source_deleted', 'source_missing') "
                "AND (status = 'source_missing' OR updated_at IS NULL))), 0)::bigint AS unknown_bytes "
                "FROM src_rows GROUP BY 1, date_trunc('minute', discovered_at), "
                "CASE WHEN status IN ('source_deleted', 'source_missing') THEN date_trunc('minute', updated_at) END "
                "UNION ALL "
                "SELECT TRUE AS gone, size_bytes, "
                "discovered_minute + make_interval(secs => COALESCE(discovered_offset_sum / NULLIF(size_bytes, 0), 0.0)) AS discovered_at, "
                "deleted_minute + make_interval(secs => COALESCE(deleted_offset_sum / NULLIF(size_bytes, 0), 0.0)) AS updated_at, "
                "0::bigint AS unknown, 0::bigint AS unknown_bytes "
                "FROM high_scale_source_deleted_rollups "
                "WHERE service_id = %s AND discovered_minute > %s AND discovered_minute < %s "
                "UNION ALL "
                "SELECT TRUE AS gone, size_bytes, "
                "discovered_minute + make_interval(secs => COALESCE(discovered_offset_sum / NULLIF(size_bytes, 0), 0.0)) AS discovered_at, "
                "deleted_minute + make_interval(secs => COALESCE(deleted_offset_sum / NULLIF(size_bytes, 0), 0.0)) AS updated_at, "
                "0::bigint AS unknown, 0::bigint AS unknown_bytes "
                "FROM high_scale_source_deleted_rollups "
                "WHERE service_id = %s AND deleted_minute > %s AND discovered_minute <= %s"
                ") "
                "SELECT w.idx, "
                f"COALESCE(SUM(CASE WHEN NOT r.gone AND (r.discovered_at IS NULL OR r.discovered_at < w.e) THEN {live_expr} ELSE 0.0 END), 0.0), "
                f"COALESCE(SUM(CASE WHEN r.gone AND {src_win_match} THEN {del_expr} ELSE 0.0 END), 0.0), "
                f"COALESCE(SUM(CASE WHEN r.gone AND {src_win_match} THEN {min_expr} ELSE 0.0 END), 0.0), "
                f"COALESCE(SUM(CASE WHEN (NOT r.gone AND (r.discovered_at IS NULL OR r.discovered_at < w.e)) OR (r.gone AND {src_win_match}) THEN r.unknown ELSE 0 END), 0), "
                "(SELECT billed_through FROM high_scale_billing_prune_horizons WHERE service_id = %s), "
                f"COALESCE(SUM(CASE WHEN (NOT r.gone AND (r.discovered_at IS NULL OR r.discovered_at < w.e)) OR (r.gone AND {src_win_match}) THEN r.unknown_bytes ELSE 0 END), 0) "
                "FROM win w LEFT JOIN src_minutes r ON true GROUP BY w.idx ORDER BY w.idx"
            )
            params = (
                idxs,
                starts,
                ends,
                cutoffs,
                service_id,
                max_end,
                service_id,
                min_cutoff_all,
                max_end,
                service_id,
                min_start,
                min_cutoff_all,
                service_id,
                min_cutoff_all,
                service_id,
                min_cutoff_all - timedelta(minutes=1),
                max_end,
                service_id,
                min_start - timedelta(minutes=1),
                min_cutoff_all - timedelta(minutes=1),
                gb_hour_denom,
                gb_hour_denom,
                gb_hour_denom,
                min_days,
                gb_hour_denom,
                min_days,
                min_days,
                gb_hour_denom,
                service_id,
            )
            with self.transaction(read_only=True) as connection:
                # A month has some 100,000 minute groups; the default 4 MB would send them to disk.
                connection.execute("SET LOCAL work_mem = '64MB'")
                rows = connection.execute(sql, params).fetchall()
            return {
                int(r[0]): (
                    float(r[1] or 0.0),
                    float(r[2] or 0.0),
                    float(r[3] or 0.0),
                    int(r[4] or 0),
                    r[5],
                    int(r[6] or 0) if len(r) > 6 else 0,
                )
                for r in rows
            }

        def _query_archive_multi() -> dict[int, tuple[float, float, float, int, int]]:
            live_expr = (
                "GREATEST(r.artifact_size, 0)::double precision * GREATEST(0.0, EXTRACT(EPOCH FROM ("
                "w.e - GREATEST(COALESCE(r.created_at, w.s), w.s)"
                "))) / %s"
            )
            del_expr = (
                "CASE WHEN r.created_at IS NOT NULL AND r.archive_expired_at > r.created_at THEN "
                "GREATEST(r.artifact_size, 0)::double precision * GREATEST(0.0, EXTRACT(EPOCH FROM ("
                "LEAST(r.archive_expired_at, w.e) - GREATEST(r.created_at, w.s)"
                "))) / %s ELSE 0.0 END"
            )
            min_expr = (
                "CASE "
                "WHEN r.created_at IS NULL THEN "
                "GREATEST(r.artifact_size, 0)::double precision * GREATEST(0.0, EXTRACT(EPOCH FROM ("
                "LEAST(r.archive_expired_at + make_interval(days => %s), w.e) - GREATEST(r.archive_expired_at, w.s)"
                "))) / %s "
                "WHEN r.created_at + make_interval(days => %s) > r.archive_expired_at THEN "
                "GREATEST(r.artifact_size, 0)::double precision * GREATEST(0.0, EXTRACT(EPOCH FROM ("
                "LEAST(r.created_at + make_interval(days => %s), w.e) - GREATEST(r.archive_expired_at, w.s)"
                "))) / %s "
                "ELSE 0.0 END"
            )
            arc_win_match = (
                "((r.created_at > w.mc AND r.created_at < w.e) "
                "OR (r.archive_expired_at > w.s AND r.created_at <= w.mc) "
                "OR (r.created_at IS NULL AND r.archive_expired_at > w.mc))"
            )
            sql = (
                "WITH win AS ("
                "SELECT idx::int AS idx, s::timestamptz AS s, e::timestamptz AS e, mc::timestamptz AS mc "
                "FROM UNNEST(%s::int[], %s::timestamptz[], %s::timestamptz[], %s::timestamptz[]) AS w(idx, s, e, mc)"
                "), arc_rows AS ("
                "SELECT artifact_size, created_at, archive_expired_at FROM high_scale_archive_manifests "
                "WHERE service_id = %s AND state <> 'artifact_uploading' AND archive_expired_at IS NULL "
                "AND (created_at IS NULL OR created_at < %s) "
                "UNION ALL "
                "SELECT artifact_size, created_at, archive_expired_at FROM high_scale_archive_manifests "
                "WHERE service_id = %s AND state <> 'artifact_uploading' AND archive_expired_at IS NOT NULL "
                "AND created_at > %s AND created_at < %s "
                "UNION ALL "
                "SELECT artifact_size, created_at, archive_expired_at FROM high_scale_archive_manifests "
                "WHERE service_id = %s AND state <> 'artifact_uploading' "
                "AND archive_expired_at > %s AND created_at <= %s "
                "UNION ALL "
                "SELECT artifact_size, created_at, archive_expired_at FROM high_scale_archive_manifests "
                "WHERE service_id = %s AND state <> 'artifact_uploading' "
                "AND created_at IS NULL AND archive_expired_at > %s"
                ") "
                "SELECT w.idx, "
                f"COALESCE(SUM(CASE WHEN r.archive_expired_at IS NULL AND (r.created_at IS NULL OR r.created_at < w.e) THEN {live_expr} ELSE 0.0 END), 0.0), "
                f"COALESCE(SUM(CASE WHEN r.archive_expired_at IS NOT NULL AND {arc_win_match} THEN {del_expr} ELSE 0.0 END), 0.0), "
                f"COALESCE(SUM(CASE WHEN r.archive_expired_at IS NOT NULL AND {arc_win_match} THEN {min_expr} ELSE 0.0 END), 0.0), "
                # A service without archives joins one row of nulls, which is no archive of unknown age.
                "COALESCE(SUM(CASE WHEN r.artifact_size IS NULL THEN 0 WHEN r.archive_expired_at IS NULL AND (r.created_at IS NULL OR r.created_at < w.e) THEN CASE WHEN r.created_at IS NULL THEN 1 ELSE 0 END WHEN r.created_at IS NULL AND r.archive_expired_at > w.mc THEN 1 ELSE 0 END), 0), "
                "COALESCE(SUM(CASE WHEN r.artifact_size IS NULL THEN 0 WHEN r.archive_expired_at IS NULL AND (r.created_at IS NULL OR r.created_at < w.e) THEN CASE WHEN r.created_at IS NULL THEN GREATEST(r.artifact_size, 0) ELSE 0 END WHEN r.created_at IS NULL AND r.archive_expired_at > w.mc THEN GREATEST(r.artifact_size, 0) ELSE 0 END), 0) "
                "FROM win w LEFT JOIN arc_rows r ON true GROUP BY w.idx ORDER BY w.idx"
            )
            params = (
                idxs,
                starts,
                ends,
                cutoffs,
                service_id,
                max_end,
                service_id,
                min_cutoff_all,
                max_end,
                service_id,
                min_start,
                min_cutoff_all,
                service_id,
                min_cutoff_all,
                gb_hour_denom,
                gb_hour_denom,
                min_days,
                gb_hour_denom,
                min_days,
                min_days,
                gb_hour_denom,
            )
            with self.transaction(read_only=True) as connection:
                rows = connection.execute(sql, params).fetchall()
            return {
                int(r[0]): (
                    float(r[1] or 0.0),
                    float(r[2] or 0.0),
                    float(r[3] or 0.0),
                    int(r[4] or 0),
                    int(r[5] or 0) if len(r) > 5 else 0,
                )
                for r in rows
            }

        with ThreadPoolExecutor(max_workers=2, thread_name_prefix="hs-storage-billing") as pool:
            fut_src = pool.submit(contextvars.copy_context().run, _query_source_multi)
            fut_arc = pool.submit(contextvars.copy_context().run, _query_archive_multi)
            src_map = fut_src.result()
            arc_map = fut_arc.result()

        for idx, (orig_key, s_utc, _, _) in enumerate(active):
            s_live, s_del, s_min, s_inc, pruned_through, s_inc_bytes = src_map.get(idx, (0.0, 0.0, 0.0, 0, None, 0))
            a_live, a_del, a_min, a_inc, a_inc_bytes = arc_map.get(idx, (0.0, 0.0, 0.0, 0, 0))
            incomplete_rows = s_inc + a_inc
            incomplete_bytes = s_inc_bytes + a_inc_bytes
            complete, out_sources = _billing_completeness(incomplete_rows == 0, s_utc, pruned_through)
            out[orig_key] = StorageBillingSummary(
                s_live + a_live,
                s_del + a_del,
                s_min + a_min,
                complete,
                out_sources,
                incomplete_rows=incomplete_rows,
                incomplete_bytes=incomplete_bytes,
            )
        return out

    def source_activity(self, service_id: str, start: datetime, end: datetime, by: str) -> list[tuple[str, int, int]]:
        """``(bucket, log_lines, size_bytes)`` of processed source objects by UTC discovery time.

        A log line is one raw line Fastly delivered, so a RUM beacon counts once. Rows recorded before
        line counts existed fall back to their decoded rows. The window is inclusive at both ends.
        Objects still ``discovered`` or ``claimed`` are not processed yet.
        """
        _require_text(service_id, "service_id")
        if by not in _ACTIVITY_BUCKET_LABELS:
            raise ValueError(f"unsupported activity bucket: {by}")
        if by in _ACTIVITY_HOUR_LABELS:
            return self._source_activity_by_hours(service_id, start, end, _ACTIVITY_HOUR_LABELS[by])
        label = _ACTIVITY_BUCKET_LABELS[by]
        with self.transaction(read_only=True) as connection:
            rows = connection.execute(
                "SELECT bucket, coalesce(sum(lines), 0), coalesce(sum(size_bytes), 0) FROM ("
                "SELECT date_trunc(%s, discovered_at AT TIME ZONE 'UTC') AS bucket, "
                f"coalesce(sum({_LOG_LINES}), 0) AS lines, coalesce(sum(size_bytes), 0) AS size_bytes "
                "FROM high_scale_source_objects "
                "WHERE service_id=%s AND status NOT IN ('discovered', 'claimed') "
                "AND discovered_at >= %s AND discovered_at <= %s GROUP BY 1 "
                "UNION ALL "
                "SELECT date_trunc(%s, discovered_minute AT TIME ZONE 'UTC') AS bucket, "
                "coalesce(sum(log_lines), 0) AS lines, coalesce(sum(size_bytes), 0) AS size_bytes "
                "FROM high_scale_source_deleted_rollups "
                "WHERE service_id=%s AND discovered_minute >= %s AND discovered_minute <= %s GROUP BY 1"
                ") AS combined GROUP BY bucket ORDER BY bucket",
                (by, service_id, start, end, by, service_id, start, end),
            ).fetchall()
        return [(_format_activity_bucket(r[0], label), int(r[1]), int(r[2])) for r in rows]

    def _source_activity_by_hours(
        self, service_id: str, start: datetime, end: datetime, label: str
    ) -> list[tuple[str, int, int]]:
        """Adds up finished hours from ``high_scale_source_activity_hours`` and counts only the rest from the ledger.

        Objects are only ever discovered now and leave ``discovered``/``claimed`` once, so an hour without any left
        never changes until its rows are deleted. Counting a month of them on every view read the whole ledger.
        """
        hour = timedelta(hours=1)
        now = datetime.now(UTC)
        first = max(start.astimezone(UTC), now - timedelta(days=BILLING_LEDGER_RETENTION_DAYS))
        if first != (floor := first.replace(minute=0, second=0, microsecond=0)):
            first = floor + hour
        # An insert that is still uncommitted can carry a slightly older discovery time.
        last = min(end.astimezone(UTC), now - hour).replace(minute=0, second=0, microsecond=0)
        totals: dict[str, list[int]] = {}

        def add(hours: Mapping[datetime, tuple[int, int, int]]) -> None:
            for at, (objects, lines, size) in hours.items():
                if objects:
                    total = totals.setdefault(at.strftime(label), [0, 0])
                    total[0] += lines
                    total[1] += size

        if first >= last:
            with self.transaction(read_only=True) as connection:
                add(self._ledger_activity_hours(connection, service_id, start, end, "<="))
            return [(bucket, lines, size) for bucket, (lines, size) in sorted(totals.items())]

        with self.transaction(read_only=True) as connection:
            add(self._ledger_activity_hours(connection, service_id, start, first, "<"))
            add(self._ledger_activity_hours(connection, service_id, last, end, "<="))
            stored = {
                row[0].astimezone(UTC): (int(row[1]), int(row[2]), int(row[3]))
                for row in connection.execute(
                    "SELECT hour, objects, log_lines, size_bytes FROM high_scale_source_activity_hours "
                    "WHERE service_id=%s AND hour >= %s AND hour < %s AND log_lines IS NOT NULL",
                    (service_id, first, last),
                ).fetchall()
            }
        add(stored)
        runs: list[list[datetime]] = []
        for at in (first + hour * n for n in range((last - first) // hour)):
            if at in stored:
                continue
            if runs and runs[-1][-1] + hour == at and len(runs[-1]) < _ACTIVITY_BACKFILL_HOURS:
                runs[-1].append(at)
            else:
                runs.append([at])
        if runs:
            acquired_backfill = _try_acquire_activity_backfill(service_id)
            try:
                for run in runs:
                    if acquired_backfill:
                        add(self._finish_activity_hours(service_id, run))
                    else:
                        with self.transaction(read_only=True) as connection:
                            add(self._ledger_activity_hours(connection, service_id, run[0], run[-1] + hour, "<"))
            finally:
                if acquired_backfill:
                    _release_activity_backfill(service_id)
        return [(bucket, lines, size) for bucket, (lines, size) in sorted(totals.items())]

    @staticmethod
    def _ledger_activity_hours(
        connection: Any, service_id: str, start: datetime, end: datetime, until: str
    ) -> dict[datetime, tuple[int, int, int]]:
        rows = connection.execute(
            "SELECT hour, sum(objects), sum(lines), sum(size_bytes) FROM ("
            f"SELECT date_trunc('hour', discovered_at, 'UTC') AS hour, count(*) AS objects, "
            f"sum({_LOG_LINES}) AS lines, sum(size_bytes) AS size_bytes "
            f"FROM high_scale_source_objects WHERE service_id=%s AND {_INGESTED} "
            f"AND discovered_at >= %s AND discovered_at {until} %s GROUP BY 1 "
            "UNION ALL "
            "SELECT date_trunc('hour', discovered_minute, 'UTC') AS hour, sum(object_count) AS objects, "
            "sum(log_lines) AS lines, sum(size_bytes) AS size_bytes "
            "FROM high_scale_source_deleted_rollups WHERE service_id=%s "
            f"AND discovered_minute >= %s AND discovered_minute {until} %s GROUP BY 1"
            ") AS combined GROUP BY hour",
            (service_id, start, end, service_id, start, end),
        ).fetchall()
        return {row[0].astimezone(UTC): (int(row[1]), int(row[2]), int(row[3])) for row in rows}

    def _finish_activity_hours(self, service_id: str, hours: list[datetime]) -> dict[datetime, tuple[int, int, int]]:
        """Counts consecutive ``hours`` from the ledger and stores those with nothing left to ingest."""
        until = hours[-1] + timedelta(hours=1)
        with self.transaction() as connection:
            # Read first: an object ingested in between leaves its hour unstored, never stored without it.
            unfinished = {
                row[0].astimezone(UTC)
                for row in connection.execute(
                    "SELECT DISTINCT date_trunc('hour', discovered_at, 'UTC') FROM high_scale_source_objects "
                    "WHERE service_id=%s AND status IN ('discovered', 'claimed') "
                    "AND discovered_at >= %s AND discovered_at < %s",
                    (service_id, hours[0], until),
                ).fetchall()
            }
            counted = self._ledger_activity_hours(connection, service_id, hours[0], until, "<")
            finished = [at for at in hours if at not in unfinished]
            if finished:
                columns = list(zip(*(counted.get(at, (0, 0, 0)) for at in finished), strict=True))
                connection.execute(
                    "INSERT INTO high_scale_source_activity_hours "
                    "(service_id, hour, objects, accepted_rows, size_bytes, log_lines) "
                    "SELECT %s, hour, objects, lines, size_bytes, lines "
                    "FROM UNNEST(%s::timestamptz[], %s::bigint[], %s::bigint[], %s::bigint[]) "
                    "AS counted(hour, objects, lines, size_bytes) "
                    "ON CONFLICT (service_id, hour) DO UPDATE SET objects = EXCLUDED.objects, "
                    "accepted_rows = EXCLUDED.accepted_rows, size_bytes = EXCLUDED.size_bytes, "
                    "log_lines = EXCLUDED.log_lines",
                    (service_id, finished, *(list(column) for column in columns)),
                )
        return counted

    def source_storage_window(self, service_id: str, start: datetime, end: datetime) -> dict[str, int]:
        """Raw source objects FOS bills: every one still stored, plus deleted ones discovered in the window.

        The ``stored_*`` values are the still-stored share; the window is the minimum billing window.
        """
        _require_text(service_id, "service_id")
        rum = sorted(RUM_SOURCE_DOMAINS)
        with self.transaction(read_only=True) as connection:
            row = connection.execute(
                "SELECT coalesce(sum(file_count), 0), coalesce(sum(size_bytes), 0), "
                "coalesce(sum(size_bytes) FILTER (WHERE domain = ANY(%s)), 0), "
                "coalesce(sum(file_count) FILTER (WHERE stored), 0), "
                "coalesce(sum(size_bytes) FILTER (WHERE stored), 0), "
                "coalesce(sum(size_bytes) FILTER (WHERE stored AND domain = ANY(%s)), 0) FROM ("
                "SELECT domain, size_bytes, TRUE AS stored, 1::bigint AS file_count FROM high_scale_source_objects "
                "WHERE service_id=%s "
                "AND status = ANY(ARRAY['discovered', 'claimed', 'appended', 'archived', 'acknowledged']) "
                "UNION ALL "
                "SELECT domain, size_bytes, FALSE, 1::bigint FROM high_scale_source_objects "
                "WHERE service_id=%s AND status IN ('source_deleted', 'source_missing') "
                "AND discovered_at >= %s AND discovered_at <= %s "
                "UNION ALL "
                "SELECT domain, size_bytes, FALSE, object_count FROM high_scale_source_deleted_rollups "
                "WHERE service_id=%s AND discovered_minute >= date_trunc('minute', %s::timestamptz) "
                "AND discovered_minute <= %s::timestamptz "
                "AND discovered_minute + make_interval(secs => COALESCE(discovered_offset_sum / NULLIF(size_bytes, 0), 0.0)) >= %s "
                "AND discovered_minute + make_interval(secs => COALESCE(discovered_offset_sum / NULLIF(size_bytes, 0), 0.0)) <= %s"
                ") AS raw_objects",
                (rum, rum, service_id, service_id, start, end, service_id, start, end, start, end),
            ).fetchone()
        return {
            "files": int(row[0]),
            "bytes": int(row[1]),
            "rum_bytes": int(row[2]),
            "stored_files": int(row[3]),
            "stored_bytes": int(row[4]),
            "stored_rum_bytes": int(row[5]),
        }

    def request_log_size_sample(self, service_id: str) -> tuple[int, int, int] | None:
        _require_text(service_id, "service_id")
        with self.transaction(read_only=True) as connection:
            row = connection.execute(
                "SELECT sum(decoded_bytes), sum(size_bytes), sum(accepted_rows) FROM ("
                "SELECT decoded_bytes, size_bytes, accepted_rows, malformed_rows FROM high_scale_source_objects "
                "WHERE service_id=%s AND domain='request' AND discovered_at >= clock_timestamp() - interval '7 days' "
                "AND status NOT IN ('discovered', 'claimed', 'source_missing') "
                "ORDER BY discovered_at DESC LIMIT %s) AS sample "
                "WHERE decoded_bytes > 0 AND size_bytes > 0 AND accepted_rows > 0 AND malformed_rows=0",
                (service_id, REQUEST_FLUSH_SAMPLE_OBJECTS),
            ).fetchone()
        return None if row[0] is None else (int(row[0]), int(row[1]), int(row[2]))

    def request_files_per_flush(
        self, service_id: str, recent_objects: int = REQUEST_FLUSH_SAMPLE_OBJECTS
    ) -> float | None:
        """Average request source objects per log flush among the most recent request objects.

        Request keys sort by delivery minute, so the newest objects are a backward walk of the
        ``(service_id, object_key)`` index that stops below the service's RUM keys. Flushes group by the
        basename timestamp Fastly writes; the oldest sampled flush may be cut off by the sample and the
        newest may still be arriving, so both are left out.
        """
        _require_text(service_id, "service_id")
        with self.transaction(read_only=True) as connection:
            row = connection.execute(
                f"WITH {_REQUEST_KEY_BASE_CTE}, "
                f"recent AS (SELECT substring(object_key from '{_FLUSH_TIMESTAMP_RE}') AS flushed_at "
                "FROM high_scale_source_objects WHERE service_id=%s AND domain='request' "
                "AND object_key < (SELECT base || 'raw/rum/' FROM anchor) ORDER BY object_key DESC LIMIT %s), "
                "flushes AS (SELECT flushed_at, count(*) AS files FROM recent WHERE flushed_at IS NOT NULL "
                "GROUP BY flushed_at) "
                "SELECT avg(files) FROM flushes WHERE flushed_at > (SELECT min(flushed_at) FROM flushes) "
                "AND flushed_at < (SELECT max(flushed_at) FROM flushes)",
                (service_id, service_id, recent_objects),
            ).fetchone()
        return None if row[0] is None else float(row[0])

    def request_flush_accounting(
        self, service_id: str, start: datetime, end: datetime, width: int
    ) -> dict[str, tuple[int, int]]:
        """``{emission bucket: (rows, files)}`` for ingested request objects, buckets inclusive of ``start``/``end``.

        Buckets are the first ``width`` characters (13 = hour, 10 = day) of the basename timestamp Fastly writes.
        """
        from backend.core.fos_paths import minute_list_prefix

        _require_text(service_id, "service_id")
        if width not in (10, 13):
            raise ValueError("width must be 10 (day) or 13 (hour)")
        start_utc = start.astimezone(UTC)
        end_utc = end.astimezone(UTC)
        low_suffix = minute_list_prefix(start_utc - _FLUSH_PARTITION_PAD)
        high_suffix = minute_list_prefix(end_utc + _FLUSH_PARTITION_PAD)
        low_bucket = start_utc.strftime("%Y-%m-%dT%H")[:width]
        high_bucket = end_utc.strftime("%Y-%m-%dT%H")[:width]
        with self.transaction(read_only=True) as connection:
            anchor = connection.execute(
                "SELECT left(object_key, strpos(object_key, 'raw/request/') - 1) "
                "FROM high_scale_source_objects WHERE service_id=%s AND domain='request' "
                "AND strpos(object_key, 'raw/request/') > 0 LIMIT 1",
                (service_id,),
            ).fetchone()
            if anchor is None:
                return {}
            base = str(anchor[0] or "")
            # Concrete bounds let the planner use the (service_id, object_key) B-tree index directly.
            # Standard Fastly keys place the basename timestamp right after raw/request/year=.../minute=MM/ (56 chars);
            # translate() avoids compiling/running the regex on every row while falling back for non-standard layouts.
            ts_offset = len(base) + 57
            if re.search(_FLUSH_TIMESTAMP_RE, base) is None:
                bucket_expr = (
                    "CASE WHEN translate(substr(object_key, %s, 19), '0123456789', '0000000000') "
                    "= '0000-00-00T00:00:00' THEN substr(object_key, %s, %s) "
                    f"ELSE left(substring(object_key from '{_FLUSH_TIMESTAMP_RE}'), %s) END"
                )
                bucket_params: tuple[Any, ...] = (ts_offset, ts_offset, width, width)
            else:
                bucket_expr = f"left(substring(object_key from '{_FLUSH_TIMESTAMP_RE}'), %s)"
                bucket_params = (width,)
            rows = connection.execute(
                "SELECT bucket, sum(accepted_rows), count(*) FROM ("
                f"SELECT {bucket_expr} AS bucket, "
                "accepted_rows FROM high_scale_source_objects "
                f"WHERE service_id=%s AND domain='request' AND {_INGESTED} "
                "AND object_key >= %s AND object_key < %s) AS files "
                "WHERE bucket >= %s AND bucket <= %s "
                "GROUP BY bucket",
                (*bucket_params, service_id, base + low_suffix, base + high_suffix, low_bucket, high_bucket),
            ).fetchall()
        return {str(bucket): (int(rows_sum or 0), int(files)) for bucket, rows_sum, files in rows}

    def latest_request_ingest(self, service_id: str) -> datetime | None:
        """Discovery time of the newest ingested request object: everything up to it has been picked up."""
        _require_text(service_id, "service_id")
        with self.transaction(read_only=True) as connection:
            row = connection.execute(
                f"WITH {_REQUEST_KEY_BASE_CTE} SELECT discovered_at FROM high_scale_source_objects "
                f"WHERE service_id=%s AND domain='request' AND {_INGESTED} "
                "AND object_key < (SELECT base || 'raw/rum/' FROM anchor) ORDER BY object_key DESC LIMIT 1",
                (service_id, service_id),
            ).fetchone()
        return None if row is None else row[0]

    def mark_archive_expired(self, manifest_id: str) -> None:
        _require_text(manifest_id, "manifest_id")
        with self.transaction() as connection:
            connection.execute(
                "UPDATE high_scale_archive_manifests SET archive_expired_at = clock_timestamp(), "
                "updated_at = clock_timestamp() WHERE manifest_id = %s AND archive_expired_at IS NULL",
                (manifest_id,),
            )

    def prune_expired_ledger_rows(
        self,
        service_id: str,
        domain_retention_days: Mapping[str, int],
        *,
        limit: int = 2000,
    ) -> dict[str, int]:
        """Delete bounded batches of expired archive, source, and settled publication ledger rows."""
        _require_text(service_id, "service_id")
        row_limit = int(limit)
        if row_limit <= 0:
            raise ValueError("limit must be positive")
        counts = {
            "archive_manifest_sources": 0,
            "deletion_authorizations": 0,
            "archive_manifests": 0,
            "source_objects": 0,
            "source_deleted_rolled_up": 0,
            "source_deleted_rollups": 0,
            "publication_manifests": 0,
        }
        retention_by_domain = {str(d): int(days) for d, days in domain_retention_days.items()}
        prunable_base = {d: days for d, days in retention_by_domain.items() if days > 0}
        prunable_pub: dict[str, int] = {}
        for pub_domain, parent_domain in _PUBLICATION_PARENT_DOMAINS.items():
            if pub_domain in retention_by_domain:
                days = retention_by_domain[pub_domain]
            else:
                days = retention_by_domain.get(parent_domain, 0)
            if days > 0:
                prunable_pub[pub_domain] = days
        for d, days in prunable_base.items():
            prunable_pub.setdefault(d, days)

        observed_stale_parents: set[str] = set()
        observed_stale_domains: set[str] = set()

        def _record_stale_pending() -> None:
            parents_cache = getattr(self, "_last_stale_pending_parents", None)
            if isinstance(parents_cache, dict):
                parents_cache[service_id] = tuple(sorted(observed_stale_parents))
            domains_cache = getattr(self, "_last_stale_pending_domains", None)
            if isinstance(domains_cache, dict):
                domains_cache[service_id] = tuple(sorted(observed_stale_domains))

        if not prunable_base and not prunable_pub:
            _record_stale_pending()
            return counts

        @contextmanager
        def _prune_tx() -> Iterator[Any]:
            with self.transaction() as connection:
                connection.execute("SET LOCAL lock_timeout = '5s'")
                connection.execute("SET LOCAL statement_timeout = '30s'")
                yield connection

        # Fail closed: a stale pending publication protects its base parent domain(s) for manifest
        # sources and source rollups (RUM shares both RUM source domains). For early visible
        # publication pruning, a stale base domain pauses its full parent family (both RUM families
        # for RUM bases); a stale derived domain pauses only itself, plus "request" when a derived
        # request domain is stuck so _prove_republished_siblings still sees visible request attempts.
        stale_pending_days = min(
            ARCHIVED_MANIFEST_SOURCES_RETENTION_DAYS,
            SETTLED_PUBLICATION_RETENTION_DAYS,
            SOURCE_DELETED_ROLLUP_MIN_AGE_DAYS,
        )

        def _stale_pending_scope(connection: Any) -> tuple[set[str], set[str], set[str]]:
            stale_rows = connection.execute(
                "SELECT DISTINCT domain FROM high_scale_publication_manifests "
                "WHERE service_id = %s AND status = 'pending' "
                "AND updated_at < statement_timestamp() - make_interval(days => %s)",
                (service_id, stale_pending_days),
            ).fetchall()
            stale_domains: set[str] = set()
            blocked_pub_domains: set[str] = set()
            parents: set[str] = set()
            for row in stale_rows:
                dom = str(row[0])
                stale_domains.add(dom)
                blocked_pub_domains.add(dom)
                parent = _PUBLICATION_PARENT_DOMAINS.get(dom, dom)
                blocked_parents = set(RUM_SOURCE_DOMAINS) if parent in RUM_SOURCE_DOMAINS else {parent}
                parents.update(blocked_parents)
                if dom == parent:
                    blocked_pub_domains.update(
                        d for d, p in _PUBLICATION_PARENT_DOMAINS.items() if p in blocked_parents
                    )
                elif parent == "request":
                    blocked_pub_domains.add("request")
            observed_stale_domains.update(stale_domains)
            observed_stale_parents.update(parents)
            return stale_domains, blocked_pub_domains, parents

        def _record_billed_ends(connection: Any, billed_ends: Sequence[datetime]) -> None:
            if billed_ends:
                connection.execute(
                    "INSERT INTO high_scale_billing_prune_horizons (service_id, billed_through) VALUES (%s, %s) "
                    "ON CONFLICT (service_id) DO UPDATE SET billed_through = "
                    "GREATEST(high_scale_billing_prune_horizons.billed_through, EXCLUDED.billed_through)",
                    (service_id, max(billed_ends)),
                )

        # Commit independent cleanup phases separately so a timeout scanning source_objects
        # cannot roll back consumed authorization, manifest, rollup, or publication pruning.
        base_domains = sorted(prunable_base)
        archive_expired_cutoff_days = PRUNED_BILLING_AGE_DAYS
        archive_created_cutoff_days = BILLING_LEDGER_RETENTION_DAYS + ARCHIVE_EXPIRY_MARGIN_DAYS + 1
        source_cutoffs: dict[tuple[int, int], list[str]] = {}
        for dom, days in sorted(prunable_base.items()):
            updated_cutoff_days = max(days, FOS_MINIMUM_BILLING_DAYS) + ARCHIVE_EXPIRY_MARGIN_DAYS + 1
            discovered_cutoff_days = max(days, BILLING_LEDGER_RETENTION_DAYS) + ARCHIVE_EXPIRY_MARGIN_DAYS + 1
            source_cutoffs.setdefault((updated_cutoff_days, discovered_cutoff_days), []).append(dom)

        try:
            if prunable_base:
                # Consumed authorizations are never read once their source reaches source_deleted.
                with _prune_tx() as connection:
                    cur = connection.execute(
                        "WITH doomed AS MATERIALIZED ("
                        "SELECT da.ctid FROM high_scale_deletion_authorizations da "
                        "JOIN high_scale_source_objects so ON so.object_id = da.object_id "
                        "WHERE so.service_id = %s AND so.domain = ANY(%s) "
                        "AND so.status = 'source_deleted' "
                        "AND da.consumed_at IS NOT NULL "
                        "AND da.consumed_at < statement_timestamp() - make_interval(days => %s) "
                        "ORDER BY da.consumed_at, da.object_id, da.manifest_id LIMIT %s "
                        "FOR UPDATE OF da SKIP LOCKED"
                        ") "
                        "DELETE FROM high_scale_deletion_authorizations target "
                        "USING doomed WHERE target.ctid = doomed.ctid",
                        (service_id, base_domains, CONSUMED_AUTHORIZATION_RETENTION_DAYS, row_limit),
                    )
                    counts["deletion_authorizations"] = int(cur.rowcount or 0)

                # Once sources are deleted and sources_json holds the manifest copy, only pending
                # publications (guarded above) read high_scale_archive_manifest_sources.
                with _prune_tx() as connection:
                    _stale_domains, _blocked_pub, stale_pending_parents = _stale_pending_scope(connection)
                    early_base_domains = [d for d in base_domains if d not in stale_pending_parents]
                    if early_base_domains:
                        pruned_key = (service_id, tuple(early_base_domains))
                        pruned_before = self._manifest_sources_pruned_before.get(pruned_key, "-infinity")
                        cur = connection.execute(
                            "WITH doomed AS MATERIALIZED ("
                            "SELECT ms.ctid FROM high_scale_archive_manifest_sources ms "
                            "JOIN high_scale_archive_manifests am ON am.manifest_id = ms.manifest_id "
                            "WHERE am.service_id = %s AND am.domain = ANY(%s) "
                            "AND am.state = 'source_deleted' AND am.sources_json IS NOT NULL "
                            "AND am.updated_at >= %s::timestamptz "
                            "AND am.updated_at < statement_timestamp() - make_interval(days => %s) "
                            "ORDER BY am.updated_at, ms.manifest_id, ms.source_key LIMIT %s "
                            "FOR UPDATE OF ms SKIP LOCKED"
                            ") "
                            "DELETE FROM high_scale_archive_manifest_sources target "
                            "USING doomed WHERE target.ctid = doomed.ctid",
                            (
                                service_id,
                                early_base_domains,
                                pruned_before,
                                ARCHIVED_MANIFEST_SOURCES_RETENTION_DAYS,
                                row_limit,
                            ),
                        )
                        counts["archive_manifest_sources"] = int(cur.rowcount or 0)
                        # A manifest reaching source_deleted is stamped with the current time, so none can turn up
                        # behind this point. One whose rows the limit cut off, or another sweep holds, keeps it back.
                        pruned_through = connection.execute(
                            "SELECT COALESCE(("
                            "SELECT am.updated_at FROM high_scale_archive_manifests am "
                            "WHERE am.service_id = %s AND am.domain = ANY(%s) "
                            "AND am.state = 'source_deleted' AND am.sources_json IS NOT NULL "
                            "AND am.updated_at >= %s::timestamptz AND am.updated_at < aged.cutoff "
                            "AND EXISTS (SELECT 1 FROM high_scale_archive_manifest_sources ms "
                            "WHERE ms.manifest_id = am.manifest_id) "
                            "ORDER BY am.updated_at LIMIT 1), aged.cutoff) "
                            "FROM (SELECT statement_timestamp() - make_interval(days => %s) AS cutoff) aged",
                            (service_id, early_base_domains, pruned_before, ARCHIVED_MANIFEST_SOURCES_RETENTION_DAYS),
                        ).fetchone()
                if early_base_domains:
                    self._manifest_sources_pruned_before[pruned_key] = pruned_through[0]

                # Child rows first: deletion_authorizations has no ON DELETE CASCADE and manifest_sources
                # cascades are bounded explicitly instead of deleting unbounded children in one statement.
                with _prune_tx() as connection:
                    archive_billed_ends: list[datetime] = []
                    ms_remaining = row_limit - counts["archive_manifest_sources"]
                    if ms_remaining > 0:
                        cur = connection.execute(
                            "WITH doomed AS MATERIALIZED ("
                            "SELECT ms.ctid FROM high_scale_archive_manifest_sources ms "
                            "JOIN high_scale_archive_manifests am ON am.manifest_id = ms.manifest_id "
                            "WHERE am.service_id = %s AND am.domain = ANY(%s) "
                            "AND am.archive_expired_at IS NOT NULL "
                            "AND am.archive_expired_at < statement_timestamp() - make_interval(days => %s) "
                            "AND COALESCE(am.created_at, am.archive_expired_at) < statement_timestamp() - make_interval(days => %s) "
                            "ORDER BY am.archive_expired_at, ms.manifest_id, ms.source_key LIMIT %s "
                            "FOR UPDATE OF ms SKIP LOCKED"
                            ") "
                            "DELETE FROM high_scale_archive_manifest_sources target "
                            "USING doomed WHERE target.ctid = doomed.ctid",
                            (
                                service_id,
                                base_domains,
                                archive_expired_cutoff_days,
                                archive_created_cutoff_days,
                                ms_remaining,
                            ),
                        )
                        counts["archive_manifest_sources"] += int(cur.rowcount or 0)

                    da_remaining = row_limit - counts["deletion_authorizations"]
                    if da_remaining > 0:
                        cur = connection.execute(
                            "WITH doomed AS MATERIALIZED ("
                            "SELECT da.ctid FROM high_scale_deletion_authorizations da "
                            "JOIN high_scale_archive_manifests am ON am.manifest_id = da.manifest_id "
                            "WHERE am.service_id = %s AND am.domain = ANY(%s) "
                            "AND am.archive_expired_at IS NOT NULL "
                            "AND am.archive_expired_at < statement_timestamp() - make_interval(days => %s) "
                            "AND COALESCE(am.created_at, am.archive_expired_at) < statement_timestamp() - make_interval(days => %s) "
                            "ORDER BY am.archive_expired_at, da.manifest_id, da.object_id LIMIT %s "
                            "FOR UPDATE OF da SKIP LOCKED"
                            ") "
                            "DELETE FROM high_scale_deletion_authorizations target "
                            "USING doomed WHERE target.ctid = doomed.ctid",
                            (
                                service_id,
                                base_domains,
                                archive_expired_cutoff_days,
                                archive_created_cutoff_days,
                                da_remaining,
                            ),
                        )
                        counts["deletion_authorizations"] += int(cur.rowcount or 0)

                    cur = connection.execute(
                        "WITH doomed AS MATERIALIZED ("
                        "SELECT am.ctid FROM high_scale_archive_manifests am "
                        "WHERE am.service_id = %s AND am.domain = ANY(%s) "
                        "AND am.archive_expired_at IS NOT NULL "
                        "AND am.archive_expired_at < statement_timestamp() - make_interval(days => %s) "
                        "AND COALESCE(am.created_at, am.archive_expired_at) < statement_timestamp() - make_interval(days => %s) "
                        "AND NOT EXISTS (SELECT 1 FROM high_scale_archive_manifest_sources ms WHERE ms.manifest_id = am.manifest_id) "
                        "AND NOT EXISTS (SELECT 1 FROM high_scale_deletion_authorizations da WHERE da.manifest_id = am.manifest_id) "
                        "ORDER BY am.archive_expired_at, am.manifest_id LIMIT %s "
                        "FOR UPDATE OF am SKIP LOCKED"
                        ") "
                        "DELETE FROM high_scale_archive_manifests target "
                        "USING doomed WHERE target.ctid = doomed.ctid "
                        "RETURNING GREATEST(target.archive_expired_at, target.created_at + make_interval(days => %s))",
                        (
                            service_id,
                            base_domains,
                            archive_expired_cutoff_days,
                            archive_created_cutoff_days,
                            row_limit,
                            FOS_MINIMUM_BILLING_DAYS,
                        ),
                    )
                    counts["archive_manifests"] = int(cur.rowcount or 0)
                    if counts["archive_manifests"]:
                        archive_billed_ends.extend(row[0] for row in cur.fetchall())
                    _record_billed_ends(connection, archive_billed_ends)

                with _prune_tx() as connection:
                    rollup_billed_ends: list[datetime] = []
                    for (updated_cutoff_days, discovered_cutoff_days), doms in source_cutoffs.items():
                        remaining = row_limit - counts["source_deleted_rollups"]
                        if remaining <= 0:
                            break
                        cur = connection.execute(
                            "WITH doomed AS MATERIALIZED ("
                            "SELECT sr.ctid FROM high_scale_source_deleted_rollups sr "
                            "WHERE sr.service_id = %s AND sr.domain = ANY(%s) "
                            "AND sr.deleted_minute < statement_timestamp() - make_interval(days => %s) "
                            "AND sr.discovered_minute < statement_timestamp() - make_interval(days => %s) "
                            "ORDER BY sr.deleted_minute, sr.discovered_minute, sr.domain LIMIT %s "
                            "FOR UPDATE OF sr SKIP LOCKED"
                            ") "
                            "DELETE FROM high_scale_source_deleted_rollups target "
                            "USING doomed WHERE target.ctid = doomed.ctid "
                            "RETURNING GREATEST("
                            "target.deleted_minute + interval '1 minute', "
                            "target.discovered_minute + interval '1 minute' + make_interval(days => %s)"
                            ")",
                            (
                                service_id,
                                doms,
                                updated_cutoff_days,
                                discovered_cutoff_days,
                                remaining,
                                FOS_MINIMUM_BILLING_DAYS,
                            ),
                        )
                        deleted = int(cur.rowcount or 0)
                        counts["source_deleted_rollups"] += deleted
                        if deleted:
                            rollup_billed_ends.extend(row[0] for row in cur.fetchall())
                    connection.execute(
                        "DELETE FROM high_scale_source_activity_hours WHERE service_id = %s "
                        "AND hour < statement_timestamp() - make_interval(days => %s)",
                        (service_id, BILLING_LEDGER_RETENTION_DAYS),
                    )
                    _record_billed_ends(connection, rollup_billed_ends)

            if prunable_pub:
                with _prune_tx() as connection:
                    _stale_domains, blocked_pub_domains, _stale_parents = _stale_pending_scope(connection)
                    early_pub_domains = sorted(
                        dom
                        for dom, days in prunable_pub.items()
                        if days > SETTLED_PUBLICATION_RETENTION_DAYS and dom not in blocked_pub_domains
                    )
                    if early_pub_domains:
                        for dom in early_pub_domains:
                            remaining = row_limit - counts["publication_manifests"]
                            if remaining <= 0:
                                break
                            cur = connection.execute(
                                "WITH doomed AS MATERIALIZED ("
                                "SELECT pm.ctid FROM high_scale_publication_manifests pm "
                                "WHERE pm.service_id = %s AND pm.domain = %s "
                                "AND pm.status = 'visible' "
                                "AND pm.updated_at < statement_timestamp() - make_interval(days => %s) "
                                "AND NOT EXISTS ("
                                "SELECT 1 FROM high_scale_publication_manifests p "
                                "WHERE p.service_id = %s AND p.domain = pm.domain AND p.status = 'pending' "
                                "AND p.updated_at <= pm.updated_at"
                                ") "
                                "ORDER BY pm.updated_at, pm.batch_id LIMIT %s "
                                "FOR UPDATE OF pm SKIP LOCKED"
                                ") "
                                "DELETE FROM high_scale_publication_manifests target "
                                "USING doomed WHERE target.ctid = doomed.ctid",
                                (service_id, dom, SETTLED_PUBLICATION_RETENTION_DAYS, service_id, remaining),
                            )
                            counts["publication_manifests"] += int(cur.rowcount or 0)

                    pub_cutoffs: dict[int, list[str]] = {}
                    for dom, days in sorted(prunable_pub.items()):
                        cutoff_days = days + ARCHIVE_EXPIRY_MARGIN_DAYS + 1
                        pub_cutoffs.setdefault(cutoff_days, []).append(dom)
                    for cutoff_days, doms in pub_cutoffs.items():
                        for dom in doms:
                            remaining = row_limit - counts["publication_manifests"]
                            if remaining <= 0:
                                break
                            cur = connection.execute(
                                "WITH doomed AS MATERIALIZED ("
                                "SELECT pm.ctid FROM high_scale_publication_manifests pm "
                                "WHERE pm.service_id = %s AND pm.domain = %s "
                                "AND pm.status IN ('visible', 'superseded', 'abandoned') "
                                "AND pm.updated_at < statement_timestamp() - make_interval(days => %s) "
                                "ORDER BY pm.updated_at, pm.batch_id LIMIT %s "
                                "FOR UPDATE OF pm SKIP LOCKED"
                                ") "
                                "DELETE FROM high_scale_publication_manifests target "
                                "USING doomed WHERE target.ctid = doomed.ctid",
                                (service_id, dom, cutoff_days, remaining),
                            )
                            counts["publication_manifests"] += int(cur.rowcount or 0)

            if prunable_base:
                with _prune_tx() as connection:
                    source_billed_ends: list[datetime] = []
                    for (updated_cutoff_days, discovered_cutoff_days), doms in source_cutoffs.items():
                        remaining = row_limit - counts["source_objects"]
                        if remaining <= 0:
                            break
                        cur = connection.execute(
                            "WITH doomed AS MATERIALIZED ("
                            "SELECT so.ctid FROM high_scale_source_objects so "
                            "WHERE so.service_id = %s AND so.domain = ANY(%s) "
                            "AND so.status IN ('source_deleted', 'source_missing') "
                            "AND so.updated_at < statement_timestamp() - make_interval(days => %s) "
                            "AND (so.discovered_at IS NULL OR so.discovered_at < statement_timestamp() - make_interval(days => %s)) "
                            "AND (so.archive_manifest_id IS NULL OR NOT EXISTS ("
                            "SELECT 1 FROM high_scale_archive_manifests am "
                            "WHERE am.manifest_id = so.archive_manifest_id AND am.archive_expired_at IS NULL"
                            ")) "
                            "AND NOT EXISTS ("
                            "SELECT 1 FROM high_scale_deletion_authorizations da WHERE da.object_id = so.object_id"
                            ") "
                            "ORDER BY so.updated_at, so.object_id LIMIT %s "
                            "FOR UPDATE OF so SKIP LOCKED"
                            ") "
                            "DELETE FROM high_scale_source_objects target "
                            "USING doomed WHERE target.ctid = doomed.ctid "
                            "RETURNING GREATEST(target.updated_at, target.discovered_at + make_interval(days => %s))",
                            (
                                service_id,
                                doms,
                                updated_cutoff_days,
                                discovered_cutoff_days,
                                remaining,
                                FOS_MINIMUM_BILLING_DAYS,
                            ),
                        )
                        deleted = int(cur.rowcount or 0)
                        counts["source_objects"] += deleted
                        if deleted:
                            source_billed_ends.extend(row[0] for row in cur.fetchall())
                    _record_billed_ends(connection, source_billed_ends)

                # Roll up remaining source_deleted rows atomically after full-retention pruning so
                # billing and activity queries remain exact without advancing the prune horizon.
                rollup_remaining = row_limit - counts["source_objects"]
                if rollup_remaining > 0:
                    with _prune_tx() as connection:
                        _stale_domains, _blocked_pub, stale_pending_parents = _stale_pending_scope(connection)
                        early_base_domains = [d for d in base_domains if d not in stale_pending_parents]
                        if early_base_domains:
                            counts["source_deleted_rolled_up"] = 0
                            for dom in early_base_domains:
                                if rollup_remaining <= 0:
                                    break
                                cur = connection.execute(
                                    "WITH doomed AS MATERIALIZED ("
                                    "SELECT so.ctid FROM high_scale_source_objects so "
                                    "WHERE so.service_id = %s AND so.domain = %s "
                                    "AND so.status = 'source_deleted' "
                                    "AND so.discovered_at IS NOT NULL AND so.updated_at IS NOT NULL "
                                    "AND so.updated_at >= so.discovered_at "
                                    "AND so.updated_at < statement_timestamp() - make_interval(days => %s) "
                                    "AND (so.archive_manifest_id IS NULL OR NOT EXISTS ("
                                    "SELECT 1 FROM high_scale_archive_manifests am "
                                    "WHERE am.manifest_id = so.archive_manifest_id AND am.state <> 'source_deleted'"
                                    ")) "
                                    "AND NOT EXISTS ("
                                    "SELECT 1 FROM high_scale_deletion_authorizations da WHERE da.object_id = so.object_id"
                                    ") "
                                    "ORDER BY so.updated_at, so.object_id LIMIT %s "
                                    "FOR UPDATE OF so SKIP LOCKED"
                                    "), deleted AS ("
                                    "DELETE FROM high_scale_source_objects target "
                                    "USING doomed WHERE target.ctid = doomed.ctid "
                                    "RETURNING target.domain, "
                                    "date_trunc('minute', target.discovered_at, 'UTC') AS discovered_minute, "
                                    "date_trunc('minute', target.updated_at, 'UTC') AS deleted_minute, "
                                    "GREATEST(target.size_bytes, 0) AS size_bytes, "
                                    "GREATEST(target.size_bytes, 0)::double precision "
                                    "* EXTRACT(EPOCH FROM (target.discovered_at - date_trunc('minute', target.discovered_at, 'UTC'))) AS disc_off, "
                                    "GREATEST(target.size_bytes, 0)::double precision "
                                    "* EXTRACT(EPOCH FROM (target.updated_at - date_trunc('minute', target.updated_at, 'UTC'))) AS del_off, "
                                    "COALESCE(target.log_lines, target.accepted_rows + target.malformed_rows) AS log_lines"
                                    "), rolled AS ("
                                    "SELECT domain, discovered_minute, deleted_minute, "
                                    "COUNT(*) AS object_count, SUM(size_bytes) AS size_bytes, "
                                    "SUM(disc_off) AS discovered_offset_sum, SUM(del_off) AS deleted_offset_sum, "
                                    "SUM(log_lines) AS log_lines "
                                    "FROM deleted GROUP BY domain, discovered_minute, deleted_minute"
                                    "), upserted AS ("
                                    "INSERT INTO high_scale_source_deleted_rollups ("
                                    "service_id, domain, discovered_minute, deleted_minute, "
                                    "object_count, size_bytes, discovered_offset_sum, deleted_offset_sum, log_lines"
                                    ") "
                                    "SELECT %s, domain, discovered_minute, deleted_minute, "
                                    "object_count, size_bytes, discovered_offset_sum, deleted_offset_sum, log_lines "
                                    "FROM rolled ORDER BY domain, discovered_minute, deleted_minute "
                                    "ON CONFLICT (service_id, domain, discovered_minute, deleted_minute) DO UPDATE SET "
                                    "object_count = high_scale_source_deleted_rollups.object_count + EXCLUDED.object_count, "
                                    "size_bytes = high_scale_source_deleted_rollups.size_bytes + EXCLUDED.size_bytes, "
                                    "discovered_offset_sum = high_scale_source_deleted_rollups.discovered_offset_sum + EXCLUDED.discovered_offset_sum, "
                                    "deleted_offset_sum = high_scale_source_deleted_rollups.deleted_offset_sum + EXCLUDED.deleted_offset_sum, "
                                    "log_lines = high_scale_source_deleted_rollups.log_lines + EXCLUDED.log_lines"
                                    ") "
                                    "SELECT COUNT(*) FROM deleted",
                                    (
                                        service_id,
                                        dom,
                                        SOURCE_DELETED_ROLLUP_MIN_AGE_DAYS,
                                        rollup_remaining,
                                        service_id,
                                    ),
                                )
                                rolled_row = cur.fetchone()
                                rolled = int(rolled_row[0]) if rolled_row else 0
                                counts["source_deleted_rolled_up"] += rolled
                                rollup_remaining -= rolled
        finally:
            _record_stale_pending()
        return counts

    @staticmethod
    def _locked_claim_rows(
        connection: Any,
        service_id: str,
        object_keys: Sequence[str],
        *,
        claim_tokens: Sequence[SourceClaimToken],
        expected_owner_epoch: int,
    ) -> dict[str, SourceObjectRecord]:
        expected_keys = list(dict.fromkeys(object_keys))
        if not claim_tokens:
            raise RuntimeError("source claim tokens are required")
        tokens = {token.object_key: token for token in claim_tokens}
        if len(tokens) != len(claim_tokens) or set(tokens) != set(expected_keys):
            raise RuntimeError("source claim tokens do not match the requested objects")
        if any(token.owner_epoch != expected_owner_epoch or not token.owner for token in tokens.values()):
            raise RuntimeError("stale or missing claim")
        rows = (
            connection.execute(
                "SELECT * FROM high_scale_source_objects WHERE service_id=%s AND object_key = ANY(%s) FOR UPDATE",
                (service_id, expected_keys),
            ).fetchall()
            if expected_keys
            else ()
        )
        sources = {source.object_key: source for source in (_source_from_row(row) for row in rows)}
        if len(sources) != len(expected_keys):
            raise RuntimeError("stale or missing claim")
        for key, token in tokens.items():
            source = sources[key]
            if (
                source.status not in {"claimed", "archived"}
                or source.owner != token.owner
                or source.owner_epoch != token.owner_epoch
                or source.lease_generation != token.lease_generation
            ):
                raise RuntimeError(f"stale or missing claim for {key}")
        return sources

    def renew_and_verify_source_claims(
        self,
        service_id: str,
        domain: str,
        claim_tokens: Sequence[SourceClaimToken],
        *,
        worker_id: str,
        expected_owner_epoch: int,
        lease_seconds: float = 300.0,
        now: datetime | None = None,
    ) -> bool:
        """Atomically renew and verify all claimed sources in a batch; rolls back if any lease was lost."""
        _require_texts(service_id=service_id, domain=domain, worker_id=worker_id)
        if expected_owner_epoch <= 0 or lease_seconds <= 0:
            raise ValueError("owner epoch and lease duration must be positive")
        if not claim_tokens:
            return False
        seen_keys: dict[str, int] = {}
        for token in claim_tokens:
            if token.object_key in seen_keys:
                raise ValueError(f"duplicate source claim token for {token.object_key}")
            if token.owner != worker_id or token.owner_epoch != expected_owner_epoch:
                return False
            seen_keys[token.object_key] = token.lease_generation
        ordered_keys = sorted(seen_keys)
        ordered_gens = [seen_keys[key] for key in ordered_keys]
        observed = _observed_utc(now)
        lease_until = observed + timedelta(seconds=lease_seconds)
        try:
            with self.transaction() as connection:
                self._fenced_owner(
                    connection,
                    service_id,
                    expected_owner_epoch=expected_owner_epoch,
                    fence_name="source claim renewal",
                )
                rows = connection.execute(
                    "UPDATE high_scale_source_objects AS s "
                    "SET lease_until=%s, updated_at=clock_timestamp() "
                    "FROM unnest(%s::text[], %s::bigint[]) AS expected(object_key, lease_generation) "
                    "WHERE s.service_id=%s AND s.domain=%s AND s.object_key=expected.object_key "
                    "AND s.status='claimed' AND s.owner=%s AND s.owner_epoch=%s "
                    "AND s.lease_generation=expected.lease_generation "
                    "RETURNING s.object_key",
                    (
                        lease_until,
                        ordered_keys,
                        ordered_gens,
                        service_id,
                        domain,
                        worker_id,
                        expected_owner_epoch,
                    ),
                ).fetchall()
                renewed = {str(_row_value(row, "object_key", 0)) for row in rows}
                if renewed != set(ordered_keys):
                    missing = sorted(set(ordered_keys) - renewed)
                    logger.warning(
                        "high-scale source claim renewal failed; aborting batch",
                        extra={
                            "service_id": service_id,
                            "domain": domain,
                            "worker_id": worker_id,
                            "expected_owner_epoch": expected_owner_epoch,
                            "missing_or_stale_count": len(missing),
                            "missing_or_stale_sample": missing[:5],
                        },
                    )
                    raise _ClaimRenewalMismatch()
        except _ClaimRenewalMismatch:
            return False
        return True

    def acknowledge_sources_batch(
        self,
        service_id: str,
        object_keys: Sequence[str],
        *,
        manifest_id: str,
        expected_owner_epoch: int,
        claim_tokens: Sequence[SourceClaimToken],
        next_cursor: str | None = None,
        domain: str = "request",
        partition_id: str = "default",
    ) -> None:
        _require_texts(service_id=service_id, manifest_id=manifest_id)
        if expected_owner_epoch <= 0:
            raise ValueError("owner epoch must be positive")
        with self.transaction() as connection:
            self._fenced_owner(connection, service_id, expected_owner_epoch=expected_owner_epoch)
            self._locked_claim_rows(
                connection,
                service_id,
                object_keys,
                claim_tokens=claim_tokens,
                expected_owner_epoch=expected_owner_epoch,
            )
            if object_keys:
                connection.execute(
                    "UPDATE high_scale_source_objects SET status='acknowledged', archive_manifest_id=%s, "
                    "lease_until=NULL, last_error=NULL, failure_count=0, retry_after=NULL, updated_at=clock_timestamp() "
                    "WHERE service_id=%s AND object_key = ANY(%s)",
                    (manifest_id, service_id, list(object_keys)),
                )
            if next_cursor is not None:
                connection.execute(
                    "INSERT INTO high_scale_partition_cursors (service_id, domain, partition_id, source_cursor, updated_at) "
                    "VALUES (%s, %s, %s, %s, clock_timestamp()) "
                    "ON CONFLICT (service_id, domain, partition_id) DO UPDATE "
                    "SET source_cursor=EXCLUDED.source_cursor, updated_at=clock_timestamp()",
                    (service_id, domain, partition_id, next_cursor),
                )
                if partition_id == "default":
                    _upsert_domain_cursor(connection, service_id, domain, next_cursor)

    def mark_sources_appended_batch(
        self,
        service_id: str,
        object_keys: Sequence[str],
        *,
        expected_owner_epoch: int,
        claim_tokens: Sequence[SourceClaimToken],
        next_cursor: str | None = None,
        domain: str = "request",
        partition_id: str = "default",
    ) -> None:
        """Mark claimed sources as 'appended' (visible in ClickHouse, archive flush deferred)."""
        _require_texts(service_id=service_id)
        if expected_owner_epoch <= 0:
            raise ValueError("owner epoch must be positive")
        with self.transaction() as connection:
            self._fenced_owner(connection, service_id, expected_owner_epoch=expected_owner_epoch)
            self._locked_claim_rows(
                connection,
                service_id,
                object_keys,
                claim_tokens=claim_tokens,
                expected_owner_epoch=expected_owner_epoch,
            )
            if object_keys:
                connection.execute(
                    "UPDATE high_scale_source_objects SET status='appended', archive_manifest_id=NULL, "
                    "owner=NULL, lease_until=NULL, last_error=NULL, failure_count=0, retry_after=NULL, updated_at=clock_timestamp() "
                    "WHERE service_id=%s AND object_key = ANY(%s)",
                    (service_id, list(object_keys)),
                )
            if next_cursor is not None:
                connection.execute(
                    "INSERT INTO high_scale_partition_cursors (service_id, domain, partition_id, source_cursor, updated_at) "
                    "VALUES (%s, %s, %s, %s, clock_timestamp()) "
                    "ON CONFLICT (service_id, domain, partition_id) DO UPDATE "
                    "SET source_cursor=EXCLUDED.source_cursor, updated_at=clock_timestamp()",
                    (service_id, domain, partition_id, next_cursor),
                )
                if partition_id == "default":
                    _upsert_domain_cursor(connection, service_id, domain, next_cursor)

    def unarchived_appended_summary(self, service_id: str, domain: str) -> tuple[int, int, datetime | None]:
        """Return (count, total_bytes, oldest_updated_at) for 'appended' sources awaiting archive flush."""
        _require_texts(service_id=service_id, domain=domain)
        with self.transaction(read_only=True) as connection:
            row = connection.execute(
                "SELECT COUNT(*), COALESCE(SUM(size_bytes), 0), MIN(updated_at) "
                "FROM high_scale_source_objects "
                "WHERE service_id=%s AND domain=%s AND status='appended' AND archive_manifest_id IS NULL",
                (service_id, domain),
            ).fetchone()
        if not row:
            return (0, 0, None)
        return (int(row[0] or 0), int(row[1] or 0), _parse_iso_or_dt(row[2]))

    def unarchived_appended_sources(
        self,
        service_id: str,
        domain: str,
        *,
        limit: int = 500,
    ) -> tuple[SourceObjectRecord, ...]:
        """List 'appended' sources awaiting archive flush in discovery order."""
        _require_texts(service_id=service_id, domain=domain)
        with self.transaction(read_only=True) as connection:
            rows = connection.execute(
                "SELECT * FROM high_scale_source_objects "
                "WHERE service_id=%s AND domain=%s AND status='appended' AND archive_manifest_id IS NULL "
                "ORDER BY discovered_at, object_key LIMIT %s",
                (service_id, domain, max(1, int(limit))),
            ).fetchall()
        return tuple(_source_from_row(row) for row in rows)

    def claim_unarchived_appended_sources(
        self,
        service_id: str,
        domain: str,
        worker_id: str,
        *,
        expected_owner_epoch: int,
        lease_seconds: float = 300.0,
        limit: int = 500,
        max_bytes: int | None = None,
        now: datetime | None = None,
        preferred_keys: Sequence[str] | None = None,
        only_preferred: bool = False,
    ) -> tuple[SourceObjectRecord, ...]:
        """Lease a bounded batch of 'appended' sources for consolidated archive flushing."""
        _require_texts(service_id=service_id, domain=domain, worker_id=worker_id)
        if expected_owner_epoch <= 0:
            raise ValueError("owner epoch must be positive")
        preferred_list = list(dict.fromkeys(preferred_keys)) if preferred_keys else []
        if only_preferred and not preferred_list:
            return ()
        observed = (now or datetime.now(UTC)).astimezone(UTC)
        lease_until = observed + timedelta(seconds=max(1.0, float(lease_seconds)))
        with self.transaction() as connection:
            self._fenced_owner(
                connection,
                service_id,
                expected_owner_epoch=expected_owner_epoch,
                expected_owner="high_scale",
            )
            if only_preferred:
                rows = connection.execute(
                    "SELECT * FROM high_scale_source_objects "
                    "WHERE service_id=%s AND domain=%s AND status='appended' AND archive_manifest_id IS NULL "
                    "AND (lease_until IS NULL OR lease_until <= %s) "
                    "AND object_key = ANY(%s) "
                    "ORDER BY discovered_at, object_key LIMIT %s FOR UPDATE SKIP LOCKED",
                    (service_id, domain, observed, preferred_list, max(1, int(limit))),
                ).fetchall()
            elif preferred_list:
                rows = connection.execute(
                    "SELECT * FROM high_scale_source_objects "
                    "WHERE service_id=%s AND domain=%s AND status='appended' AND archive_manifest_id IS NULL "
                    "AND (lease_until IS NULL OR lease_until <= %s) "
                    "ORDER BY (object_key = ANY(%s)) DESC, discovered_at, object_key LIMIT %s FOR UPDATE SKIP LOCKED",
                    (service_id, domain, observed, preferred_list, max(1, int(limit))),
                ).fetchall()
            else:
                rows = connection.execute(
                    "SELECT * FROM high_scale_source_objects "
                    "WHERE service_id=%s AND domain=%s AND status='appended' AND archive_manifest_id IS NULL "
                    "AND (lease_until IS NULL OR lease_until <= %s) "
                    "ORDER BY discovered_at, object_key LIMIT %s FOR UPDATE SKIP LOCKED",
                    (service_id, domain, observed, max(1, int(limit))),
                ).fetchall()
            candidates = [_source_from_row(row) for row in rows]
            if not candidates:
                return ()
            selected: list[SourceObjectRecord] = []
            running_bytes = 0
            for rec in candidates:
                if max_bytes is not None and selected and running_bytes + rec.size_bytes > max_bytes:
                    break
                selected.append(rec)
                running_bytes += rec.size_bytes
            selected_keys = [rec.object_key for rec in selected]
            updated_rows = connection.execute(
                "UPDATE high_scale_source_objects "
                "SET owner=%s, owner_epoch=%s, lease_until=%s, lease_generation=lease_generation+1 "
                "WHERE service_id=%s AND object_key = ANY(%s) RETURNING *",
                (worker_id, expected_owner_epoch, lease_until, service_id, selected_keys),
            ).fetchall()
        updated_by_key = {rec.object_key: rec for rec in (_source_from_row(row) for row in updated_rows)}
        return tuple(updated_by_key[key] for key in selected_keys if key in updated_by_key)

    def release_unarchived_appended_sources(
        self,
        service_id: str,
        object_keys: Sequence[str],
        *,
        worker_id: str,
        error: str | None = None,
    ) -> None:
        """Release flush leases on 'appended' sources after a transient archive error."""
        _require_texts(service_id=service_id, worker_id=worker_id)
        if not object_keys:
            return
        with self.transaction() as connection:
            connection.execute(
                "UPDATE high_scale_source_objects "
                "SET owner=NULL, lease_until=NULL, last_error=%s "
                "WHERE service_id=%s AND object_key = ANY(%s) "
                "AND status='appended' AND archive_manifest_id IS NULL AND owner=%s",
                (error, service_id, list(object_keys), worker_id),
            )

    def attach_archive_manifest_to_sources(
        self,
        service_id: str,
        object_keys: Sequence[str],
        *,
        manifest_id: str,
        expected_owner_epoch: int,
        worker_id: str | None = None,
    ) -> None:
        """Transition 'appended' sources to 'acknowledged' once their archive manifest is committed."""
        _require_texts(service_id=service_id, manifest_id=manifest_id)
        if expected_owner_epoch <= 0:
            raise ValueError("owner epoch must be positive")
        if not object_keys:
            return
        with self.transaction() as connection:
            self._fenced_owner(connection, service_id, expected_owner_epoch=expected_owner_epoch)
            manifest = self._archive_manifest(connection, manifest_id)
            if manifest.state not in {ArchiveState.MANIFEST_COMMITTED, ArchiveState.DELETION_ELIGIBLE}:
                raise RuntimeError(f"archive manifest {manifest_id} is not committed (state={manifest.state.value})")
            if worker_id is not None:
                connection.execute(
                    "UPDATE high_scale_source_objects "
                    "SET status='acknowledged', archive_manifest_id=%s, owner_epoch=%s, owner=NULL, lease_until=NULL, "
                    "last_error=NULL, failure_count=0, retry_after=NULL, updated_at=clock_timestamp() "
                    "WHERE service_id=%s AND object_key = ANY(%s) "
                    "AND status='appended' AND archive_manifest_id IS NULL AND owner=%s",
                    (manifest_id, expected_owner_epoch, service_id, list(object_keys), worker_id),
                )
            else:
                connection.execute(
                    "UPDATE high_scale_source_objects "
                    "SET status='acknowledged', archive_manifest_id=%s, owner_epoch=%s, owner=NULL, lease_until=NULL, "
                    "last_error=NULL, failure_count=0, retry_after=NULL, updated_at=clock_timestamp() "
                    "WHERE service_id=%s AND object_key = ANY(%s) "
                    "AND status='appended' AND archive_manifest_id IS NULL",
                    (manifest_id, expected_owner_epoch, service_id, list(object_keys)),
                )

    def fail_sources_batch(
        self,
        service_id: str,
        object_keys: Sequence[str],
        *,
        expected_owner_epoch: int,
        error: str,
        claim_tokens: Sequence[SourceClaimToken],
    ) -> None:
        _require_texts(service_id=service_id, error=error)
        if expected_owner_epoch <= 0:
            raise ValueError("owner epoch must be positive")
        with self.transaction() as connection:
            self._fenced_owner(connection, service_id, expected_owner_epoch=expected_owner_epoch)
            self._locked_claim_rows(
                connection,
                service_id,
                object_keys,
                claim_tokens=claim_tokens,
                expected_owner_epoch=expected_owner_epoch,
            )
            if object_keys:
                if error.startswith("deferred:"):
                    connection.execute(
                        "UPDATE high_scale_source_objects SET status='discovered', owner=NULL, lease_until=NULL, "
                        "last_error=%s, retry_after=clock_timestamp() + make_interval(secs => %s::double precision), "
                        "updated_at=clock_timestamp() "
                        "WHERE service_id=%s AND object_key = ANY(%s) AND status='claimed' AND owner_epoch=%s",
                        (
                            error,
                            _DEFERRED_SOURCE_RETRY_DELAY_SECONDS,
                            service_id,
                            list(object_keys),
                            expected_owner_epoch,
                        ),
                    )
                else:
                    connection.execute(
                        "UPDATE high_scale_source_objects SET status='discovered', owner=NULL, lease_until=NULL, "
                        "last_error=%s, failure_count=failure_count + 1, "
                        "retry_after=clock_timestamp() + make_interval("
                        "secs => LEAST(%s::double precision, "
                        "%s::double precision * power(2.0::double precision, LEAST(failure_count, 10)::double precision))"
                        "), updated_at=clock_timestamp() "
                        "WHERE service_id=%s AND object_key = ANY(%s) AND status='claimed' AND owner_epoch=%s",
                        (
                            error,
                            _SOURCE_RETRY_MAX_SECONDS,
                            _SOURCE_RETRY_BASE_SECONDS,
                            service_id,
                            list(object_keys),
                            expected_owner_epoch,
                        ),
                    )

    def bind_sources_to_archive_manifest(
        self,
        service_id: str,
        object_keys: Sequence[str],
        *,
        manifest_id: str,
        expected_owner_epoch: int,
        error: str,
        claim_tokens: Sequence[SourceClaimToken],
    ) -> None:
        """Hold claimed sources on their committed archive so a failed publication retries from it, not from raw."""
        _require_texts(service_id=service_id, manifest_id=manifest_id, error=error)
        if expected_owner_epoch <= 0:
            raise ValueError("owner epoch must be positive")
        with self.transaction() as connection:
            self._fenced_owner(connection, service_id, expected_owner_epoch=expected_owner_epoch)
            self._locked_claim_rows(
                connection,
                service_id,
                object_keys,
                claim_tokens=claim_tokens,
                expected_owner_epoch=expected_owner_epoch,
            )
            state = self._archive_manifest(connection, manifest_id).state
            if state not in {ArchiveState.MANIFEST_COMMITTED, ArchiveState.DELETION_ELIGIBLE}:
                raise ValueError(f"archive manifest {manifest_id} is not committed: {state.value}")
            if object_keys:
                connection.execute(
                    "UPDATE high_scale_source_objects SET status='archived', archive_manifest_id=%s, owner=NULL, "
                    "lease_until=NULL, last_error=%s, updated_at=clock_timestamp() "
                    "WHERE service_id=%s AND object_key = ANY(%s) AND status='claimed' AND owner_epoch=%s",
                    (manifest_id, error, service_id, list(object_keys), expected_owner_epoch),
                )

    def claim_archived_publication_retries(
        self,
        service_id: str,
        worker_id: str,
        *,
        expected_owner_epoch: int,
        lease_seconds: float,
        min_idle_seconds: float = 0.0,
        limit: int = 1,
        exclude_manifest_ids: Sequence[str] = (),
    ) -> tuple[ArchivedPublicationClaim, ...]:
        """Lease committed manifests whose bound sources still wait for their publications."""
        _require_texts(service_id=service_id, worker_id=worker_id)
        if expected_owner_epoch <= 0 or lease_seconds <= 0:
            raise ValueError("owner epoch and lease duration must be positive")
        if limit <= 0:
            raise ValueError("limit must be positive")
        if min_idle_seconds < 0:
            raise ValueError("min_idle_seconds must be non-negative")
        claims: list[ArchivedPublicationClaim] = []
        with self.transaction() as connection:
            self._fenced_owner(
                connection,
                service_id,
                expected_owner_epoch=expected_owner_epoch,
                expected_owner="high_scale",
                fence_name="publication-retry",
            )
            candidates = connection.execute(
                "SELECT o.archive_manifest_id FROM high_scale_source_objects o "
                "JOIN high_scale_archive_manifests m ON m.manifest_id = o.archive_manifest_id "
                "WHERE o.service_id = %s AND o.status = 'archived' "
                "AND m.state IN ('manifest_committed', 'deletion_eligible') "
                "AND NOT (o.archive_manifest_id = ANY(%s)) "
                "GROUP BY o.archive_manifest_id "
                "HAVING bool_and(o.lease_until IS NULL OR o.lease_until <= clock_timestamp()) "
                "AND MAX(o.updated_at) <= clock_timestamp() - make_interval(secs => %s) "
                "ORDER BY MIN(o.updated_at), o.archive_manifest_id LIMIT %s",
                (service_id, list(exclude_manifest_ids), min_idle_seconds, limit),
            ).fetchall()
            for (manifest_id,) in candidates:
                rows = connection.execute(
                    "SELECT object_key, owner_epoch, lease_generation, COALESCE(lease_until > clock_timestamp(), FALSE) "
                    "FROM high_scale_source_objects WHERE service_id = %s AND archive_manifest_id = %s "
                    "AND status = 'archived' ORDER BY object_key FOR UPDATE",
                    (service_id, manifest_id),
                ).fetchall()
                if not rows or any(row[3] for row in rows):
                    continue
                keys = [str(row[0]) for row in rows]
                connection.execute(
                    "UPDATE high_scale_source_objects SET owner=%s, "
                    "lease_generation=lease_generation+1, "
                    "lease_until=clock_timestamp() + make_interval(secs => %s) "
                    "WHERE service_id=%s AND object_key = ANY(%s)",
                    (worker_id, lease_seconds, service_id, keys),
                )
                tokens = tuple(
                    SourceClaimToken(str(row[0]), worker_id, int(row[1] or expected_owner_epoch), int(row[2]) + 1)
                    for row in rows
                )
                claims.append(
                    ArchivedPublicationClaim(
                        str(manifest_id),
                        tuple(keys),
                        max(int(row[1] or expected_owner_epoch) for row in rows),
                        tokens,
                    )
                )
        return tuple(claims)

    def release_archived_publication_retry(
        self,
        service_id: str,
        manifest_id: str,
        worker_id: str,
        *,
        expected_owner_epoch: int,
        error: str,
    ) -> None:
        """Drop a retry lease and keep the sources bound to their archive manifest for the next attempt."""
        self._end_archived_publication_retry(
            service_id,
            manifest_id,
            worker_id,
            expected_owner_epoch=expected_owner_epoch,
            error=error,
            assignments="",
        )

    def unbind_archived_sources(
        self,
        service_id: str,
        manifest_id: str,
        worker_id: str,
        *,
        expected_owner_epoch: int,
        error: str,
    ) -> None:
        """Return bound sources to raw ingest when their archive manifest cannot be republished."""
        self._end_archived_publication_retry(
            service_id,
            manifest_id,
            worker_id,
            expected_owner_epoch=expected_owner_epoch,
            error=error,
            assignments="status='discovered', archive_manifest_id=NULL, ",
        )

    def _end_archived_publication_retry(
        self,
        service_id: str,
        manifest_id: str,
        worker_id: str,
        *,
        expected_owner_epoch: int,
        error: str,
        assignments: str,
    ) -> None:
        _require_texts(service_id=service_id, manifest_id=manifest_id, worker_id=worker_id, error=error)
        if expected_owner_epoch <= 0:
            raise ValueError("owner epoch must be positive")
        with self.transaction() as connection:
            self._fenced_owner(connection, service_id, expected_owner_epoch=expected_owner_epoch)
            connection.execute(
                f"UPDATE high_scale_source_objects SET {assignments}owner=NULL, lease_until=NULL, last_error=%s, "
                "updated_at=clock_timestamp() "
                "WHERE service_id=%s AND archive_manifest_id=%s AND status='archived' AND owner=%s",
                (error, service_id, manifest_id, worker_id),
            )

    @staticmethod
    def _manifest_source_keys(manifest: ArchiveManifestRecord) -> set[str]:
        keys: set[str] = set()
        if manifest.manifest.source is not None:
            keys.add(manifest.manifest.source.object_key)
        if manifest.manifest.sources:
            keys.update(s.key for s in manifest.manifest.sources)
        return keys

    @staticmethod
    def _validate_manifest_deletion_window(manifest: ArchiveManifestRecord, observed: datetime) -> set[str]:
        if manifest.state is not ArchiveState.DELETION_ELIGIBLE:
            raise ValueError("archive manifest is not deletion eligible")
        if observed < manifest.manifest.deletion_authorization_deadline:
            raise ValueError("source deletion grace period has not elapsed")
        return PostgresControlPlane._manifest_source_keys(manifest)

    def _maybe_complete_archive_manifest(
        self, connection: Any, service_id: str, manifest_id: str, expected_owner_epoch: int
    ) -> None:
        manifest = self._locked_archive_manifest(connection, manifest_id)
        if manifest.state is not ArchiveState.DELETION_ELIGIBLE:
            return
        all_deleted = True
        if manifest.manifest.sources:
            source_keys = [s.key for s in manifest.manifest.sources]
            count_not_deleted = connection.execute(
                "SELECT count(*) FROM high_scale_source_objects "
                "WHERE service_id=%s AND object_key = ANY(%s) AND status != 'source_deleted'",
                (service_id, source_keys),
            ).fetchone()
            if count_not_deleted and count_not_deleted[0] > 0:
                all_deleted = False
        if all_deleted:
            connection.execute(
                "UPDATE high_scale_archive_manifests SET state=%s, updated_at=clock_timestamp() "
                "WHERE manifest_id=%s AND owner_epoch=%s",
                (ArchiveState.SOURCE_DELETED.value, manifest_id, expected_owner_epoch),
            )

    def authorize_source_delete(
        self,
        service_id: str,
        object_key: str,
        *,
        manifest_id: str,
        expected_owner_epoch: int,
        replay_lease_active: bool = False,
        now: datetime | None = None,
    ) -> DeletionAuthorization:
        if replay_lease_active:
            raise ValueError("source deletion blocked by active replay lease")
        observed = _observed_utc(now)
        with self.transaction() as connection:
            self._fenced_owner(connection, service_id, expected_owner_epoch=expected_owner_epoch)
            source = self._locked_source(connection, service_id, object_key)
            if (
                source.status not in {"archived", "acknowledged"}
                or source.archive_manifest_id != manifest_id
                or source.owner_epoch != expected_owner_epoch
            ):
                raise ValueError(f"source deletion is not authorized for {object_key}")
            manifest = self._locked_archive_manifest(connection, manifest_id)
            manifest_keys = self._validate_manifest_deletion_window(manifest, observed)
            if object_key not in manifest_keys:
                raise ValueError("archive manifest does not match source")
            row = connection.execute(
                "INSERT INTO high_scale_deletion_authorizations (object_id, manifest_id, owner_epoch) "
                "VALUES (%s, %s, %s) ON CONFLICT (object_id, manifest_id) DO NOTHING "
                "RETURNING object_id, manifest_id, owner_epoch, authorized_at, consumed_at",
                (source.object_id, manifest_id, expected_owner_epoch),
            ).fetchone()
            if row is None:
                row = connection.execute(
                    "SELECT object_id, manifest_id, owner_epoch, authorized_at, consumed_at "
                    "FROM high_scale_deletion_authorizations WHERE object_id=%s AND manifest_id=%s FOR UPDATE",
                    (source.object_id, manifest_id),
                ).fetchone()
            if row is None or _row_value(row, "consumed_at", 4) is not None:
                raise ValueError("source deletion authorization was already consumed")
            return DeletionAuthorization(
                _row_value(row, "object_id", 0),
                _row_value(row, "manifest_id", 1),
                int(_row_value(row, "owner_epoch", 2)),
                _row_value(row, "authorized_at", 3),
            )

    def authorize_source_deletes_batch(
        self,
        service_id: str,
        object_keys: Sequence[str],
        *,
        manifest_id: str,
        expected_owner_epoch: int,
        replay_lease_active: bool = False,
        now: datetime | None = None,
    ) -> list[str]:
        """Authorize up to a manifest's batch of source deletions in one transaction."""
        unique_keys = sorted(set(object_keys))
        if not unique_keys:
            return []
        if replay_lease_active:
            raise ValueError("source deletion blocked by active replay lease")
        observed = _observed_utc(now)
        with self.transaction() as connection:
            self._fenced_owner(connection, service_id, expected_owner_epoch=expected_owner_epoch)
            manifest = self._locked_archive_manifest(connection, manifest_id)
            manifest_keys = self._validate_manifest_deletion_window(manifest, observed)
            rows = connection.execute(
                "SELECT * FROM high_scale_source_objects WHERE service_id=%s AND object_key = ANY(%s) "
                "ORDER BY object_key FOR UPDATE",
                (service_id, unique_keys),
            ).fetchall()
            eligible = [
                src
                for src in (_source_from_row(r) for r in rows)
                if src.status in {"archived", "acknowledged"}
                and src.archive_manifest_id == manifest_id
                and src.owner_epoch == expected_owner_epoch
                and src.object_key in manifest_keys
            ]
            if not eligible:
                return []
            placeholders = ", ".join(["(%s, %s, %s)"] * len(eligible))
            insert_params: list[Any] = []
            for src in eligible:
                insert_params.extend((src.object_id, manifest_id, expected_owner_epoch))
            connection.execute(
                "INSERT INTO high_scale_deletion_authorizations (object_id, manifest_id, owner_epoch) "
                f"VALUES {placeholders} ON CONFLICT (object_id, manifest_id) DO NOTHING",
                tuple(insert_params),
            )
            eligible_ids = [src.object_id for src in eligible]
            unconsumed_rows = connection.execute(
                "SELECT object_id FROM high_scale_deletion_authorizations "
                "WHERE object_id = ANY(%s) AND manifest_id=%s AND consumed_at IS NULL FOR UPDATE",
                (eligible_ids, manifest_id),
            ).fetchall()
            unconsumed_ids = {str(_row_value(r, "object_id", 0)) for r in unconsumed_rows}
            return [src.object_key for src in eligible if src.object_id in unconsumed_ids]

    def mark_source_deleted(
        self, service_id: str, object_key: str, *, manifest_id: str, expected_owner_epoch: int
    ) -> None:
        with self.transaction() as connection:
            self._fenced_owner(connection, service_id, expected_owner_epoch=expected_owner_epoch)
            source = self._locked_source(connection, service_id, object_key)
            if source.status == "source_deleted" and source.archive_manifest_id == manifest_id:
                return
            if source.status not in {"archived", "acknowledged"} or source.archive_manifest_id != manifest_id:
                raise ValueError(f"source deletion was not authorized for {object_key}")
            authorization = connection.execute(
                "SELECT object_id FROM high_scale_deletion_authorizations "
                "WHERE object_id=%s AND manifest_id=%s AND owner_epoch=%s AND consumed_at IS NULL FOR UPDATE",
                (source.object_id, manifest_id, expected_owner_epoch),
            ).fetchone()
            if authorization is None:
                raise ValueError(f"source deletion was not authorized for {object_key}")
            connection.execute(
                "UPDATE high_scale_source_objects SET status='source_deleted', lease_until=NULL, "
                "updated_at=clock_timestamp() WHERE object_id=%s",
                (source.object_id,),
            )
            connection.execute(
                "UPDATE high_scale_deletion_authorizations SET consumed_at=clock_timestamp() "
                "WHERE object_id=%s AND manifest_id=%s AND consumed_at IS NULL",
                (source.object_id, manifest_id),
            )
            self._maybe_complete_archive_manifest(connection, service_id, manifest_id, expected_owner_epoch)

    def mark_sources_deleted_batch(
        self, service_id: str, object_keys: Sequence[str], *, manifest_id: str, expected_owner_epoch: int
    ) -> list[str]:
        """Mark a manifest's deleted raw objects in one transaction and check completion once."""
        unique_keys = sorted(set(object_keys))
        if not unique_keys:
            return []
        with self.transaction() as connection:
            self._fenced_owner(connection, service_id, expected_owner_epoch=expected_owner_epoch)
            rows = connection.execute(
                "SELECT * FROM high_scale_source_objects WHERE service_id=%s AND object_key = ANY(%s) "
                "ORDER BY object_key FOR UPDATE",
                (service_id, unique_keys),
            ).fetchall()
            sources = [_source_from_row(r) for r in rows]
            already_deleted = [
                src.object_key
                for src in sources
                if src.status == "source_deleted" and src.archive_manifest_id == manifest_id
            ]
            pending = [
                src
                for src in sources
                if src.status in {"archived", "acknowledged"} and src.archive_manifest_id == manifest_id
            ]
            marked_keys: list[str] = []
            if pending:
                pending_ids = [src.object_id for src in pending]
                auth_rows = connection.execute(
                    "SELECT object_id FROM high_scale_deletion_authorizations "
                    "WHERE object_id = ANY(%s) AND manifest_id=%s AND owner_epoch=%s AND consumed_at IS NULL FOR UPDATE",
                    (pending_ids, manifest_id, expected_owner_epoch),
                ).fetchall()
                authorized_ids = {str(_row_value(r, "object_id", 0)) for r in auth_rows}
                to_delete = [src for src in pending if src.object_id in authorized_ids]
                if to_delete:
                    delete_ids = [src.object_id for src in to_delete]
                    connection.execute(
                        "UPDATE high_scale_source_objects SET status='source_deleted', lease_until=NULL, "
                        "updated_at=clock_timestamp() WHERE object_id = ANY(%s)",
                        (delete_ids,),
                    )
                    connection.execute(
                        "UPDATE high_scale_deletion_authorizations SET consumed_at=clock_timestamp() "
                        "WHERE object_id = ANY(%s) AND manifest_id=%s AND consumed_at IS NULL",
                        (delete_ids, manifest_id),
                    )
                    marked_keys = [src.object_key for src in to_delete]
            if already_deleted or marked_keys:
                self._maybe_complete_archive_manifest(connection, service_id, manifest_id, expected_owner_epoch)
            return sorted([*already_deleted, *marked_keys])

    @staticmethod
    def _owner(
        connection: Any, service_id: str, *, for_update: bool = False, for_share: bool = False
    ) -> OwnerEpochRecord:
        row = _fetch_required(
            connection,
            "SELECT * FROM high_scale_ownership WHERE service_id=%s",
            (service_id,),
            service_id,
            for_update=for_update,
            for_share=for_share,
        )
        return _owner_from_row(row)

    @classmethod
    def _locked_owner(cls, connection: Any, service_id: str, *, for_update: bool = True) -> OwnerEpochRecord:
        return cls._owner(connection, service_id, for_update=for_update, for_share=not for_update)

    @classmethod
    def _fenced_owner(
        cls,
        connection: Any,
        service_id: str,
        *,
        expected_owner_epoch: int,
        expected_owner: str | None = None,
        fence_name: str = "owner",
        for_update: bool = False,
    ) -> OwnerEpochRecord:
        owner = cls._locked_owner(connection, service_id, for_update=for_update)
        _check_epoch(owner, expected_owner_epoch)
        if expected_owner is not None and owner.current_owner != expected_owner:
            raise ValueError(f"owner does not match {fence_name} fence")
        return owner

    @staticmethod
    def _locked_source(
        connection: Any, service_id: str, object_key: str, *, for_update: bool = True
    ) -> SourceObjectRecord:
        row = _fetch_required(
            connection,
            "SELECT * FROM high_scale_source_objects WHERE service_id=%s AND object_key=%s",
            (service_id, object_key),
            object_key,
            for_update=for_update,
        )
        return _source_from_row(row)

    @staticmethod
    def _archive_manifest(connection: Any, manifest_id: str, *, for_update: bool = False) -> ArchiveManifestRecord:
        row = _fetch_required(
            connection,
            "SELECT * FROM high_scale_archive_manifests WHERE manifest_id=%s",
            (manifest_id,),
            manifest_id,
            for_update=for_update,
        )
        return _archive_from_row(row)

    @classmethod
    def _locked_archive_manifest(cls, connection: Any, manifest_id: str) -> ArchiveManifestRecord:
        return cls._archive_manifest(connection, manifest_id, for_update=True)


def _build_concurrent_index(connection: Any, index_name: str, ddl: str) -> str:
    row = connection.execute(
        "SELECT indisvalid FROM pg_index WHERE indexrelid = to_regclass(%s)", (index_name,)
    ).fetchone()
    if row is not None and row[0]:
        return "present"
    if row is not None:
        logger.warning("dropping invalid %s left by an interrupted concurrent build", index_name)
        connection.execute(f"DROP INDEX CONCURRENTLY IF EXISTS {index_name}")
    connection.execute(f"SET lock_timeout = '{_INDEX_BUILD_LOCK_TIMEOUT}'")
    try:
        connection.execute(ddl)
    finally:
        connection.execute("RESET lock_timeout")
    return "built" if row is None else "rebuilt"


def _drop_concurrent_index(connection: Any, index_name: str) -> None:
    connection.execute(f"SET lock_timeout = '{_INDEX_BUILD_LOCK_TIMEOUT}'")
    try:
        connection.execute(f"DROP INDEX CONCURRENTLY IF EXISTS {index_name}")
    finally:
        connection.execute("RESET lock_timeout")


def _build_committed_manifest_index(connection: Any) -> str:
    return _build_concurrent_index(connection, COMMITTED_MANIFEST_INDEX, _COMMITTED_MANIFEST_INDEX_DDL)


def _fetch_required(
    connection: Any,
    sql: str,
    params: Sequence[Any],
    key: Any,
    *,
    for_update: bool = False,
    for_share: bool = False,
) -> Any:
    if for_update and for_share:
        raise ValueError("cannot specify both for_update and for_share")
    suffix = " FOR UPDATE" if for_update else (" FOR SHARE" if for_share else "")
    row = connection.execute(f"{sql}{suffix}", tuple(params)).fetchone()
    if row is None:
        raise KeyError(key)
    return row


def _save_partition_sweep(
    connection: Any, service_id: str, domain: str, partition_id: str, cursor: str, pages: int
) -> None:
    connection.execute(
        "INSERT INTO high_scale_partition_cursors (service_id, domain, partition_id, source_cursor) "
        "VALUES (%s, %s, %s, %s) ON CONFLICT (service_id, domain, partition_id) DO UPDATE "
        "SET source_cursor=EXCLUDED.source_cursor, updated_at=clock_timestamp()",
        (service_id, f"{domain}:deep", partition_id, json.dumps((cursor, pages))),
    )


def _upsert_domain_cursor(
    connection: Any,
    service_id: str,
    domain: str,
    source_cursor: str,
    *,
    reinspection_cursor: str | None = None,
    forward_pages_since_reinspection: int | None = None,
) -> None:
    if (reinspection_cursor is None) != (forward_pages_since_reinspection is None):
        raise ValueError("reinspection cursor and page count must be updated together")
    if reinspection_cursor is None and forward_pages_since_reinspection is None:
        connection.execute(
            "INSERT INTO high_scale_source_cursors (service_id, domain, source_cursor) VALUES (%s, %s, %s) "
            "ON CONFLICT (service_id, domain) DO UPDATE SET source_cursor=EXCLUDED.source_cursor, updated_at=clock_timestamp()",
            (service_id, domain, source_cursor),
        )
        return
    connection.execute(
        "INSERT INTO high_scale_source_cursors "
        "(service_id, domain, source_cursor, reinspection_cursor, forward_pages_since_reinspection) "
        "VALUES (%s, %s, %s, %s, %s) ON CONFLICT (service_id, domain) DO UPDATE "
        "SET source_cursor=EXCLUDED.source_cursor, reinspection_cursor=EXCLUDED.reinspection_cursor, "
        "forward_pages_since_reinspection=EXCLUDED.forward_pages_since_reinspection, updated_at=clock_timestamp()",
        (
            service_id,
            domain,
            source_cursor,
            reinspection_cursor or INITIAL_SOURCE_CURSOR,
            forward_pages_since_reinspection or 0,
        ),
    )


def _owner_from_row(row: Mapping[str, Any] | Any) -> OwnerEpochRecord:
    return OwnerEpochRecord(
        str(_row_value(row, "service_id", 0)),
        int(_row_value(row, "owner_epoch", 1)),
        str(_row_value(row, "current_owner", 2)),
        _row_value(row, "previous_owner", 3),
        str(_row_value(row, "source_cursor", 4)),
        bool(_row_value(row, "drain_complete", 5)),
        bool(_row_value(row, "cutover_committed", 6)),
        bool(_row_value(row, "rollback_allowed", 7)),
    )


def _source_from_row(row: Mapping[str, Any] | Any) -> SourceObjectRecord:
    epoch = _row_value(row, "owner_epoch", 12)
    return SourceObjectRecord(
        str(_row_value(row, "object_id", 0)),
        str(_row_value(row, "service_id", 1)),
        str(_row_value(row, "domain", 2)),
        str(_row_value(row, "object_key", 3)),
        str(_row_value(row, "checksum", 4)),
        int(_row_value(row, "size_bytes", 5)),
        _row_value(row, "version", 6),
        str(_row_value(row, "status", 7)),
        _row_value(row, "owner", 8),
        _row_value(row, "lease_until", 9),
        int(_row_value(row, "lease_generation", 10)),
        _row_value(row, "archive_manifest_id", 11),
        None if epoch is None else int(epoch),
        int(_row_value(row, "malformed_rows", 13)),
        int(_row_value(row, "accepted_rows", 14)),
        _row_value(row, "last_error", 15),
        _parse_iso_or_dt(_row_value_optional(row, "discovered_at", 16)),
        _parse_iso_or_dt(_row_value_optional(row, "updated_at", 17)),
        int(_row_value_optional(row, "failure_count", 20) or 0),
        _parse_iso_or_dt(_row_value_optional(row, "retry_after", 21)),
    )


def _parse_iso_or_dt(val: Any, fallback: datetime | None = None) -> Any:
    if val is None:
        return fallback
    return datetime.fromisoformat(val) if isinstance(val, str) else val


def _archive_from_row(row: Mapping[str, Any] | Any, source_rows: Sequence[Any] | None = None) -> ArchiveManifestRecord:
    source = ArchiveSourceObject(
        service_id=str(_row_value(row, "service_id", 1)),
        domain=str(_row_value(row, "domain", 2)),
        object_key=str(_row_value(row, "source_key", 3)),
        checksum=str(_row_value(row, "source_checksum", 4)),
        size_bytes=int(_row_value(row, "source_size", 5)),
        version=_row_value(row, "source_version", 6),
    )
    artifact = ArchiveArtifact(
        uri=str(_row_value(row, "artifact_uri", 7)),
        checksum=str(_row_value(row, "artifact_checksum", 8)),
        size_bytes=int(_row_value(row, "artifact_size", 9)),
        row_count=int(_row_value(row, "row_count", 10)),
        byte_count=int(_row_value(row, "byte_count", 11)),
        canonical_digest=str(_row_value(row, "canonical_digest", 12)),
        schema_version=str(_row_value(row, "schema_version", 13)),
        transform_version=str(_row_value(row, "transform_version", 14)),
    )
    resolved_sources = None
    sources_json_val = _row_value_optional(row, "sources_json", 22)
    fallback_deadline = _parse_iso_or_dt(_row_value(row, "deletion_authorization_deadline", 18))
    if sources_json_val:
        data = json.loads(sources_json_val) if isinstance(sources_json_val, str) else sources_json_val
        resolved_sources = tuple(
            ArchiveSourceEntry(
                key=str(item["key"]),
                checksum=str(item["checksum"]),
                size_bytes=int(item["size_bytes"]),
                row_start=int(item["row_start"]),
                row_count=int(item["row_count"]),
                deletion_deadline=_parse_iso_or_dt(item.get("deletion_deadline"), fallback_deadline),
                version=item.get("version"),
            )
            for item in data
        )
    elif source_rows:
        resolved_sources = tuple(
            ArchiveSourceEntry(
                key=str(_row_value(sr, "source_key", 0)),
                checksum=str(_row_value(sr, "source_checksum", 1)),
                size_bytes=int(_row_value(sr, "source_size", 2)),
                row_start=int(_row_value(sr, "row_start", 3)),
                row_count=int(_row_value(sr, "row_count", 4)),
                deletion_deadline=fallback_deadline,
                version=_row_value(sr, "source_version", 5),
            )
            for sr in source_rows
        )
    manifest = ArchiveManifest(
        manifest_id=str(_row_value(row, "manifest_id", 0)),
        source=source,
        sources=resolved_sources or (),
        artifact=artifact,
        coverage_start=_row_value(row, "coverage_start", 15),
        coverage_end=_row_value(row, "coverage_end", 16),
        retention_deadline=_row_value(row, "retention_deadline", 17),
        deletion_authorization_deadline=_row_value(row, "deletion_authorization_deadline", 18),
        archive_epoch=int(_row_value(row, "archive_epoch", 19)),
        service_id=source.service_id,
        domain=source.domain,
    )
    return ArchiveManifestRecord(
        manifest, ArchiveState(str(_row_value(row, "state", 21))), int(_row_value(row, "owner_epoch", 20))
    )


def _row_value(row: Mapping[str, Any] | Any, key: str, index: int) -> Any:
    return row[key] if isinstance(row, Mapping) else row[index]


def _row_value_optional(row: Mapping[str, Any] | Any, key: str, index: int | None = None) -> Any:
    if isinstance(row, Mapping):
        return row.get(key)
    if index is not None and hasattr(row, "__len__") and len(row) > index:
        return row[index]
    return None


def _check_epoch(owner: OwnerEpochRecord, expected_epoch: int) -> None:
    _check_epoch_value(owner.owner_epoch, expected_epoch)


def _check_epoch_value(actual: int, expected: int) -> None:
    if actual != expected:
        raise ValueError("owner epoch mismatch: stale owner epoch; owner epoch does not match fence")


def _normalize_reaper_batch_uuid(batch_uuid: str) -> str:
    raw = str(batch_uuid).strip()
    if not raw:
        return ""
    try:
        return str(uuid.UUID(raw))
    except ValueError:
        return raw.lower()


def _prune_expired_reaper_nonempty_batches(connection: Any, *, tombstone_ttl_s: float) -> None:
    connection.execute(
        "DELETE FROM high_scale_reaper_nonempty_batches "
        "WHERE ctid IN ("
        "SELECT ctid FROM high_scale_reaper_nonempty_batches "
        "WHERE (expires_at IS NOT NULL AND expires_at < clock_timestamp()) "
        "OR (expires_at IS NULL AND deleted_at < clock_timestamp() - make_interval(secs => %s)) "
        "LIMIT %s FOR UPDATE SKIP LOCKED"
        ")",
        (tombstone_ttl_s, _REAPER_NONEMPTY_PRUNE_LIMIT),
    )


def _source_object_id(service_id: str, domain: str, object_key: str, checksum: str) -> str:
    return hashlib.sha256("\0".join((service_id, domain, object_key, checksum)).encode()).hexdigest()


def _require_text(value: str, name: str) -> None:
    if not value:
        raise ValueError(f"{name} is required")


def _require_texts(**fields: str) -> None:
    for name, value in fields.items():
        _require_text(value, name)


class StorageBillingSummary(tuple):
    """Five-tuple ``(live, deleted, minimum, complete, provenance)`` carrying incomplete counts."""

    incomplete_rows: int
    incomplete_bytes: int

    def __new__(
        cls,
        live_gbh: float,
        deleted_gbh: float,
        minimum_gbh: float,
        complete: bool,
        provenance: list[str],
        *,
        incomplete_rows: int = 0,
        incomplete_bytes: int = 0,
    ) -> StorageBillingSummary:
        obj = super().__new__(cls, (live_gbh, deleted_gbh, minimum_gbh, complete, provenance))
        obj.incomplete_rows = int(incomplete_rows)
        obj.incomplete_bytes = int(incomplete_bytes)
        return obj


def _billing_completeness(
    rows_complete: bool, start: datetime, pruned_through: datetime | None
) -> tuple[bool, list[str]]:
    sources = ["high-scale:archive_manifests", "high-scale:source_objects"]
    if pruned_through is not None and start < pruned_through:
        return False, [*sources, "high-scale:pruned_ledger_rows"]
    return rows_complete, sources


def _observed_utc(now: datetime | None) -> datetime:
    return (now or datetime.now(UTC)).astimezone(UTC)


from backend.high_scale.postgres_control.deletion import DeletionAuthorization  # noqa: E402, F401
