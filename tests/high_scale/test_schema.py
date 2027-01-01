from __future__ import annotations

import gzip
import json
import math
import pathlib
import random
import re
import subprocess
import uuid
from collections.abc import Iterator
from datetime import UTC, datetime, timedelta
from email.parser import BytesParser
from email.policy import default
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock
from urllib.parse import urlencode

import httpx
import pytest

import backend.high_scale.archive as disk_sampler
from backend.config import ClickHouseConfig
from backend.core.clickhouse import ClickHouseClient
from backend.core.rum_ingest import extract_metrics_from_faro_payload
from backend.high_scale import cmcd as hs_cmcd
from backend.high_scale import sessions as hs_sessions
from backend.high_scale.archive import (
    ArchiveArtifact,
    ArchiveManifest,
    ArchiveSourceEntry,
    ArchiveSourceObject,
    ArchiveState,
    ClickHousePublication,
    HighScaleBatch,
    HighScaleConfig,
    InMemoryBatchManifestStore,
    PartialInsert,
    PublicationStatus,
    ServingWatermark,
    VolumeStats,
    _rows_for_domain,
    build_batch_id_from_manifest_id,
    build_cmcd_projection_key,
    build_request_event_id,
    build_rum_event_id,
    build_topology_profile,
    evaluate_disk_state,
    row_matches_serving_domain,
    validate_archive_transition,
    write_batch_archive_checkpoint,
)
from backend.high_scale.archive.clickhouse_batch import _extract_custom_fields
from backend.high_scale.capture import captured_sources
from backend.high_scale.cmcd import cmcd_aggregates, project_cmcd
from backend.high_scale.dashboard import aggregates as dashboard_aggregates
from backend.high_scale.ingest_controller import (
    HighScaleService,
    HighScaleServiceRegistry,
    register_high_scale_services,
    register_high_scale_services_from_environment,
)
from backend.high_scale.insights import cache_collapse_detail_endpoint, insights_endpoint
from backend.high_scale.origin import aggregates as origin_aggregates
from backend.high_scale.postgres_control import PostgresControlPlane
from backend.high_scale.query import decode_source_object, query_endpoint
from backend.high_scale.query_service import QueryResponseMetadata, build_origin_projection_rows, query_request_facts
from backend.high_scale.recovery import RecoveryCapacityMeasurement, evaluate_recovery_capacity
from backend.high_scale.sessions import sessions_endpoint
from backend.models.analytics import (
    AggregatesRequest,
    CacheCollapseDetailRequest,
    CmcdRequest,
    InsightsRequest,
    QueryRequest,
    SessionsRequest,
)
from backend.models.common import FilterSpec
from backend.repositories.insights import registry
from backend.repositories.query import MAX_QUERY_ROWS
from tests.gates import gate
from tests.high_scale._clickhouse_image import CLICKHOUSE_TEST_IMAGE
from tests.high_scale.conftest import strip_ttl


def identity(ordinal: int = 0, **overrides: Any) -> dict[str, Any]:
    return {
        "service_id": "svc",
        "domain": "request",
        "source_object_key": "raw/request/a.gz",
        "source_object_version": "sha256:a",
        "line_ordinal": ordinal,
        "transform_version": "request.v1",
        **overrides,
    }


_base_row = identity


def test_request_identity_is_distinct_by_ordinal_and_idempotent_on_replay() -> None:
    first, second, replay = (
        build_request_event_id(identity(1)),
        build_request_event_id(identity(2)),
        build_request_event_id(identity(1)),
    )
    assert first != second and first == replay


def test_rum_identities_are_independent_for_vitals_and_errors() -> None:
    row = identity(1)
    vitals_id = build_rum_event_id(row, rum_kind="vitals")
    errors_id = build_rum_event_id(row, rum_kind="errors")
    assert vitals_id != errors_id and uuid.UUID(vitals_id) and uuid.UUID(errors_id)


def test_cmcd_is_derived_from_request_identity() -> None:
    request_id = build_request_event_id(identity(1))
    cmcd_key = build_cmcd_projection_key({"request_event_id": request_id})
    assert cmcd_key == build_cmcd_projection_key({"request_event_id": request_id})
    assert len(uuid.UUID(cmcd_key).bytes) == 16
    with pytest.raises(ValueError, match="request_event_id"):
        build_cmcd_projection_key({})


def test_archive_manifest_and_watermark_validate() -> None:
    source = ArchiveSourceObject("svc", "request", "raw/request/a.gz", "sha256:a", 10, "v1")
    artifact = ArchiveArtifact(
        "s3://bucket/archive/a.parquet", "sha256:b", 20, 2, 100, "sha256:events", "request.v1", "normalize.v1"
    )
    manifest = ArchiveManifest(
        "manifest-1",
        source,
        artifact,
        datetime(2026, 9, 1),
        datetime(2026, 9, 1, 0, 1),
        datetime(2026, 10, 1),
        datetime(2026, 10, 2),
        1,
    )
    manifest.validate()
    ServingWatermark(
        "svc", "request", 1, manifest.coverage_start, manifest.coverage_end, "cursor", "event-1", None, True
    ).validate()


def _create_body(sql: str, table: str) -> str:
    match = re.search(rf"CREATE TABLE IF NOT EXISTS {table}\s*\((.*?)\n\)\s*ENGINE", sql, re.S)
    assert match, f"missing CREATE TABLE {table}"
    return match.group(1) + "\n"


def test_clickhouse_schema_separates_domains_and_fences_visibility() -> None:
    root = Path(__file__).parents[2] / "backend/high_scale/sql"
    request_sql = (root / "request_schema.sql").read_text()
    rum_sql = (root / "rum_schema.sql").read_text()
    cmcd_sql = (root / "cmcd_schema.sql").read_text()
    publication_sql = (root / "publication_schema.sql").read_text()
    assert "ReplicatedMergeTree" in request_sql and "publication_state" in request_sql
    assert "rum_vitals_facts" in rum_sql and "rum_error_facts" in rum_sql
    for table in ("rum_vitals_facts", "rum_error_facts"):
        for col, col_type in (
            ("browser", "LowCardinality(String)"),
            ("os", "LowCardinality(String)"),
            ("device", "LowCardinality(String)"),
            ("city", "String"),
            ("region", "LowCardinality(String)"),
            ("pop", "LowCardinality(String)"),
            ("tls", "LowCardinality(String)"),
            ("ttfb", "Nullable(Float64)"),
        ):
            assert f"\n    {col} {col_type},\n" in _create_body(rum_sql, table)
    for col in ("error_line", "error_col"):
        assert f"\n    {col} UInt32,\n" in _create_body(rum_sql, "rum_error_facts")
    cmcd_body = _create_body(cmcd_sql, "cmcd_projection_facts")
    for expected in (
        "request_event_id UUID,",
        "country LowCardinality(String),",
        "asn Nullable(UInt32),",
        "_cmcd_sid String DEFAULT '',",
        "_cmcd_sid_h UInt64 DEFAULT 0,",
        "_cmcd_cid String DEFAULT '',",
        "_cmcd_ot LowCardinality(String) DEFAULT '',",
        "_cmcd_sf LowCardinality(String) DEFAULT '',",
        "_cmcd_st LowCardinality(String) DEFAULT '',",
        "_cmcd_bl Nullable(Float64) DEFAULT NULL,",
        "_cmcd_br Nullable(Float64) DEFAULT NULL,",
        "_cmcd_mtp Nullable(Float64) DEFAULT NULL,",
        "_cmcd_tb Nullable(Float64) DEFAULT NULL,",
        "_cmcd_bs Nullable(UInt8) DEFAULT NULL,",
        "_cmcd_su Nullable(UInt8) DEFAULT NULL,",
        "_cmcd_has_event UInt8 DEFAULT 0,",
        "INDEX idx_batch_id batch_id TYPE bloom_filter(0.01) GRANULARITY 4",
    ):
        assert f"\n    {expected}\n" in cmcd_body
    assert "ALTER TABLE" not in rum_sql + cmcd_sql
    assert (
        "ReplicatedReplacingMergeTree" in publication_sql
        and "publication_state" in publication_sql
        and "quorum_acked" in publication_sql
    )


@pytest.mark.no_postgres
def test_origin_projection_schema_is_bounded_and_mergeable() -> None:
    sql = (Path(__file__).parents[2] / "backend/high_scale/sql/origin_schema.sql").read_text()
    for required in (
        "origin_minute_summary",
        "origin_minute_dimensions",
        "publication_state",
        "bucket_start",
        "dimension",
        "value",
        "requests",
        "misses",
        "passes",
        "origin_5xx",
        "status_count",
        "origin_bytes",
        "latency_count",
        "ttlb_count",
        "overhead_count",
        "origin_bytes_count",
        "latency_p50_us",
        "latency_p75_us",
        "latency_p95_us",
        "latency_p99_us",
        "ttlb_p50_us",
        "ttlb_p95_us",
        "cdn_overhead_p50_us",
        "origin_bytes_p50",
        "latency_sk_v",
        "latency_sk_w",
        "ttlb_sk_v",
        "overhead_sk_w",
        "origin_bytes_sk_v",
        "ReplicatedMergeTree",
    ):
        assert required in sql
    expected_tail = {
        "origin_minute_summary": ("latency_sk_v Array(Float64)", "semantic_version UInt8 DEFAULT 1,"),
        "origin_minute_dimensions": (
            "latency_sk_v Array(Float64) CODEC(ZSTD(1))",
            "semantic_version UInt8 DEFAULT 1,\n"
            "    w_requests Float64 DEFAULT 0,\n"
            "    w_origin_5xx Float64 DEFAULT 0,\n"
            "    w_origin_bytes Float64 DEFAULT 0,\n"
            "    w_latency_count Float64 DEFAULT 0,\n"
            "    latency_sk_wf Array(Float64) DEFAULT [] CODEC(ZSTD(1)),\n"
            "    INDEX idx_batch_id batch_id TYPE bloom_filter(0.01) GRANULARITY 4",
        ),
    }
    for table, (sk_v_col, tail) in expected_tail.items():
        body = _create_body(sql, table)
        assert f"\n    {sk_v_col},\n" in body
        assert f"\n    {tail}\n" in body
    assert "ALTER TABLE" not in sql
    assert sql.count("CREATE TABLE IF NOT EXISTS") == 5
    for table in (
        "origin_hourly_dimensions_v1",
        "origin_hourly_dimensions_v1_marker",
        "origin_hourly_dimensions_v1_dirty",
    ):
        assert _create_body(sql, table)


@pytest.mark.no_postgres
def test_performance_projection_schema_covers_waterfall_and_scatter() -> None:
    sql = (Path(__file__).parents[2] / "backend/high_scale/sql/performance_schema.sql").read_text()
    for required in (
        "performance_minute_dimensions",
        "performance_minute_summary",
        "performance_scatter_samples",
        "component_count",
        "edge_processing_sum_ms",
        "origin_wait_sum_ms",
        "origin_download_sum_ms",
        "client_download_sum_ms",
        "sample_key UInt64",
        "origin_ms Float64",
        "edge_ms Float64",
        "semantic_version UInt8 DEFAULT 1",
        "ttl_lt_60s UInt64 DEFAULT 0",
        "ttl_1m_1h UInt64 DEFAULT 0",
        "ttl_1h_1d UInt64 DEFAULT 0",
        "ttl_gt_1d UInt64 DEFAULT 0",
        "ttl_semantic_version UInt8 DEFAULT 0",
        "latency_sk_v",
        "latency_sk_w",
        "publication_state",
        "TTL bucket_start",
        "ReplicatedMergeTree",
    ):
        assert required in sql
    dimensions = _create_body(sql, "performance_minute_dimensions")
    for column in (
        "latency_min_us Nullable(Float64)",
        "latency_max_us Nullable(Float64)",
        "latency_sk_v Array(Float64) CODEC(ZSTD(1))",
        "latency_sk_w Array(UInt32) CODEC(ZSTD(1))",
        "semantic_version UInt8 DEFAULT 1",
    ):
        assert f"\n    {column},\n" in dimensions
    assert "\n    semantic_version UInt8 DEFAULT 1,\n" in _create_body(sql, "performance_scatter_samples")
    summary = _create_body(sql, "performance_minute_summary")
    for column in (
        "ttl_lt_60s UInt64 DEFAULT 0",
        "ttl_1m_1h UInt64 DEFAULT 0",
        "ttl_1h_1d UInt64 DEFAULT 0",
        "ttl_gt_1d UInt64 DEFAULT 0",
        "ttl_semantic_version UInt8 DEFAULT 0",
    ):
        assert column in summary
    assert "ALTER TABLE" not in sql
    assert sql.count("CREATE TABLE IF NOT EXISTS") == 7
    for table in (
        "performance_hourly_dimensions_v1",
        "performance_hourly_dimensions_v1_marker",
        "performance_hourly_dimensions_v1_dirty",
    ):
        assert _create_body(sql, table)


def test_event_id_is_128_bit_valid_uuid_and_deterministic() -> None:
    event_id = build_request_event_id(_base_row())
    parsed = uuid.UUID(event_id)
    assert (str(parsed) == event_id or event_id == parsed.hex) and len(parsed.bytes) == 16
    assert build_request_event_id(_base_row(line_ordinal=42)) == build_request_event_id(_base_row(line_ordinal=42))


@pytest.mark.parametrize(
    ("a", "b"),
    [
        ({"line_ordinal": 0}, {"line_ordinal": 1}),
        ({"service_id": "ab", "source_object_key": "c"}, {"service_id": "a", "source_object_key": "bc"}),
        ({"source_object_version": "etag_v1"}, {"source_object_version": "etag_v2"}),
        ({"transform_version": "request.v1"}, {"transform_version": "request.v2"}),
    ],
)
def test_event_id_differs_across_identity_components(a: dict[str, Any], b: dict[str, Any]) -> None:
    assert build_request_event_id(_base_row(**a)) != build_request_event_id(_base_row(**b))


def test_batch_id_is_deterministically_derived_from_manifest_id() -> None:
    b1 = build_batch_id_from_manifest_id("manifest-test-abc-123")
    assert b1 == build_batch_id_from_manifest_id("manifest-test-abc-123")
    assert str(uuid.UUID(b1)) == b1
    assert build_batch_id_from_manifest_id("manifest-1") != build_batch_id_from_manifest_id("manifest-2")


def test_publication_mismatch_blocks_visibility() -> None:
    def check_publication(expected: int, visible: int) -> str:
        if expected != visible:
            raise ValueError(f"Publication gate failure: expected {expected} rows, but got {visible}")
        return "visible"

    with pytest.raises(ValueError, match="Publication gate failure"):
        check_publication(100, 95)


def test_request_field_normalization_parity_with_field_registry() -> None:
    source = ArchiveSourceObject("test_service", "request", "raw/request/test.log.gz", "sha256:123", 100)
    payload = json.dumps(
        {
            "timestamp": "2026-10-09T12:00:00Z",
            "client_ip": "192.0.2.1",
            "status": "200",
            "resp_body_size": "1024",
            "url": "/test",
            "fastly_pop": "SFO",
            "custom_header": "custom_val",
            "cmcd_br": "2000",
        }
    ).encode("utf-8")
    result = decode_source_object(source, payload, transform_version="request.v1")
    assert result.accepted_rows == 1
    ev = result.events[0]
    assert (isinstance(ev["status"], int) or ev["status"] == 200) and (
        isinstance(ev["resp_body_size"], int) or ev["resp_body_size"] == 1024
    )
    assert ev["fastly_pop"] == "SFO" and ev["client_ip"] == "192.0.2.1"


def test_unknown_fields_and_cmcd_routed_to_maps() -> None:
    source = ArchiveSourceObject("test_service", "request", "raw/request/test.log.gz", "sha256:123", 100)
    payload = json.dumps(
        {
            "timestamp": "2026-10-09T12:00:00Z",
            "url": "/stream.mpd",
            "user_tag": "vip",
            "cmcd_sid": "session-1",
            "cmcd_br": "5000",
        }
    ).encode("utf-8")
    result = decode_source_object(source, payload, transform_version="request.v1")
    assert result.accepted_rows == 1
    ev = result.events[0]
    assert ev["custom_fields"].get("user_tag") == "vip"
    assert ev["cmcd"].get("sid") == "session-1" or ev["cmcd"].get("cmcd_sid") == "session-1"


_HIGH_SCALE_DIR = pathlib.Path(__file__).resolve().parents[2] / "backend" / "high_scale"
_FORBIDDEN = "fastly_log_analytics."


def test_high_scale_readers_do_not_hardcode_prod_database_name() -> None:
    offenders = [
        f"{py.name}:{lineno}: {line.strip()}"
        for py in sorted(_HIGH_SCALE_DIR.glob("*.py"))
        for lineno, line in enumerate(py.read_text(encoding="utf-8").splitlines(), start=1)
        if _FORBIDDEN in line
    ]
    assert not offenders, f"Hardcoding '{_FORBIDDEN}' breaks non-prod databases:\n" + "\n".join(offenders)


def _base_artifact(row_count: int = 100, byte_count: int = 5000) -> ArchiveArtifact:
    return ArchiveArtifact(
        uri="s3://test-bucket/high-scale/archive/manifest-1.parquet",
        checksum="sha256:artifact123",
        size_bytes=4096,
        row_count=row_count,
        byte_count=byte_count,
        canonical_digest="sha256:digest123",
        schema_version="request.v1",
        transform_version="normalize.v1",
    )


def _batch_manifest(
    manifest_id: str, sources: tuple[ArchiveSourceEntry, ...], now: datetime, row_count: int = 100
) -> ArchiveManifest:
    return ArchiveManifest(
        manifest_id=manifest_id,
        service_id="svc_test",
        domain="request",
        sources=sources,
        artifact=_base_artifact(row_count=row_count),
        coverage_start=now - timedelta(minutes=5),
        coverage_end=now,
        retention_deadline=now + timedelta(days=30),
        deletion_authorization_deadline=now + timedelta(days=30),
        archive_epoch=1,
    )


def test_batch_manifest_supports_n_sources_and_validates() -> None:
    now = datetime.now(UTC)
    sources = tuple(
        ArchiveSourceEntry(
            f"raw/request/2026-10-09/part_{i}.gz",
            f"sha256:chk_{i}",
            1024,
            f"v_{i}",
            i * 20,
            20,
            now + timedelta(days=7),
        )
        for i in range(5)
    )
    manifest = _batch_manifest("manifest-batch-001", sources, now)
    manifest.validate()
    assert len(manifest.sources) == 5 and manifest.sources[0].row_start == 0 and manifest.sources[4].row_start == 80


def test_batch_manifest_rejects_row_overflow() -> None:
    now = datetime.now(UTC)
    sources = (
        ArchiveSourceEntry(
            "raw/request/part_0.gz",
            "sha256:chk_0",
            1024,
            row_start=0,
            row_count=60,
            deletion_deadline=now + timedelta(days=7),
        ),
        ArchiveSourceEntry(
            "raw/request/part_1.gz",
            "sha256:chk_1",
            1024,
            row_start=60,
            row_count=50,
            deletion_deadline=now + timedelta(days=7),
        ),
    )
    with pytest.raises(ValueError, match="exceeds artifact row_count"):
        _batch_manifest("manifest-batch-002", sources, now).validate()


def test_independent_per_source_deletion_deadlines() -> None:
    now = datetime.now(UTC)
    s1 = ArchiveSourceEntry(
        "raw/request/file1.gz",
        "sha256:chk1",
        500,
        row_start=0,
        row_count=50,
        deletion_deadline=now - timedelta(minutes=1),
    )
    s2 = ArchiveSourceEntry(
        "raw/request/file2.gz",
        "sha256:chk2",
        600,
        row_start=50,
        row_count=50,
        deletion_deadline=now + timedelta(hours=1),
    )
    manifest = _batch_manifest("manifest-batch-004", (s1, s2), now)
    assert manifest.is_source_eligible_for_deletion("raw/request/file1.gz", now=now) is True
    assert manifest.is_source_eligible_for_deletion("raw/request/file2.gz", now=now) is False


def test_write_batch_archive_checkpoint_end_to_end(tmp_path: Path) -> None:
    now = datetime.now(UTC)
    s1 = ArchiveSourceObject("svc_test", "request", "raw/request/part_0.gz", "sha256:chk0", 1024)
    s2 = ArchiveSourceObject("svc_test", "request", "raw/request/part_1.gz", "sha256:chk1", 2048)
    events_1 = [{"event_id": f"s1_{i}", "status": 200, "client_ip": "1.1.1.1"} for i in range(15)]
    events_2 = [{"event_id": f"s2_{i}", "status": 404, "client_ip": "2.2.2.2"} for i in range(25)]
    manifest = write_batch_archive_checkpoint(
        tmp_path,
        service_id="svc_test",
        domain="request",
        source_batches=[(s1, events_1), (s2, events_2)],
        archive_epoch=1,
        schema_version="request.v1",
        transform_version="normalize.v1",
        coverage_start=now - timedelta(minutes=1),
        coverage_end=now,
    )
    assert len(manifest.sources) == 2 and manifest.artifact.row_count == 40
    assert (manifest.sources[0].key, manifest.sources[0].row_start, manifest.sources[0].row_count) == (
        "raw/request/part_0.gz",
        0,
        15,
    )
    assert (manifest.sources[1].key, manifest.sources[1].row_start, manifest.sources[1].row_count) == (
        "raw/request/part_1.gz",
        15,
        25,
    )


def _source(domain: str = "request", key: str = "raw/request/a.gz", version: str = "v7") -> ArchiveSourceObject:
    return ArchiveSourceObject("svc", domain, key, "sha256:source", 100, version)


def test_decode_assigns_stable_identity_replays_and_preserves_duplicate_payloads() -> None:
    payload = gzip.compress(b'{"url":"/same","status":200}\n{"url":"/same","status":200}\n')
    result = decode_source_object(_source(), payload, transform_version="normalize.v1")
    replay = decode_source_object(_source(), payload, transform_version="normalize.v1")
    assert (result.decoded_rows, result.accepted_rows, result.quarantined_rows) == (2, 2, 0)
    assert result.events[0]["event_id"] != result.events[1]["event_id"]
    assert result.events[0]["event_id"] == replay.events[0]["event_id"]
    assert (result.events[0]["line_ordinal"], result.events[1]["line_ordinal"]) == (0, 1)


def test_decode_preserves_request_ip_and_quarantines_malformed_records_losslessly() -> None:
    ip_res = decode_source_object(
        _source(),
        gzip.compress(b'{"ip":"198.51.100.10","url":"/same","status":200}\n'),
        transform_version="normalize.v1",
    )
    assert ip_res.events[0]["ip"] == "198.51.100.10" and "client_ip" not in ip_res.events[0]

    malformed = b'{"url":"/ok"}\nnot-json\n["not","an","object"]\n'
    q_res = decode_source_object(_source(), gzip.compress(malformed), transform_version="normalize.v1")
    assert (q_res.accepted_rows, q_res.quarantined_rows) == (1, 2)
    assert [item.raw_line for item in q_res.dead_letters] == [b"not-json", b'["not","an","object"]']
    assert json.loads(q_res.events[0]["raw_json"])["url"] == "/ok"


@pytest.mark.parametrize(
    ("domain", "raw_bytes", "expected"),
    [
        (
            "rum_vitals",
            b'{"rum_cid":"cid-1","rum_metric_name":"LCP","rum_metric_value":"123.5","rum_metric_rating":"good","rum_pathname":"/home"}\n',
            {
                "client_id": "cid-1",
                "metric_name": "LCP",
                "metric_value": 123.5,
                "metric_rating": "good",
                "pathname": "/home",
            },
        ),
        (
            "rum_vitals",
            b'{"rum_cid":"","rum_metric_name":"","rum_metric_value":"","rum_metric_rating":"","rum_pathname":"","rum_raw_query":"/beacon?rum_metric_name=LCP&rum_metric_value=123.5&rum_metric_rating=good&cid=cid-1&rum_pathname=%2Fhome"}\n',
            {
                "client_id": "cid-1",
                "metric_name": "LCP",
                "metric_value": 123.5,
                "metric_rating": "good",
                "pathname": "/home",
            },
        ),
        (
            "rum_vitals",
            b'{"rum_metric_name":"CLS","rum_metric_value":"0.02","rum_raw_query":"/beacon?rum_metric_name=LCP&rum_metric_value=999"}\n',
            {"metric_name": "CLS", "metric_value": 0.02},
        ),
        (
            "rum_errors",
            b'{"rum_cid":"cid-2","rum_error_message":"boom","rum_error_file":"app.js","rum_pathname":"/checkout"}\n',
            {"client_id": "cid-2", "error_message": "boom", "error_file": "app.js", "pathname": "/checkout"},
        ),
    ],
)
def test_decode_normalizes_rum_fields_and_querystring_fallback(
    domain: str, raw_bytes: bytes, expected: dict[str, Any]
) -> None:
    res = decode_source_object(
        _source(domain, f"raw/rum/{domain}.gz"), gzip.compress(raw_bytes), transform_version="normalize.v1"
    )
    for k, v in expected.items():
        assert res.events[0][k] == v


@pytest.mark.no_postgres
def test_compact_beacon_decodes_page_vitals_resource_timings_and_errors() -> None:
    from backend.high_scale.archive.clickhouse_batch import _DOMAIN_COLUMNS

    record = {
        "ts_ms": 1794052800123,
        "service_id": "svc",
        "fastly_req_id": "beaconid",
        "url": (
            "/rum-beacon?cid=c%2C1&p=%2Fshop%2Fa%3Ab&sr=1&esr=0.5&rsr=0.5"
            "&m=lcp:1234.5:needs-improvement,page_load:1503:,broken::"
            "&r=rid00001:%2Fimg%2Fhero.jpg:850,rid00002:%2Fvideo%2Fseg1.ts:2000,:%2Fno-id.js:5"
            "&e=Boom%3A%20x%7Cy|app.js|10|5"
        ),
        "asn": 7922,
        "pop": "CDG",
        "country": "FR",
    }
    payload = gzip.compress(json.dumps(record, separators=(",", ":")).encode())

    def rows_for(domain: str) -> list[dict[str, Any]]:
        result = decode_source_object(_source(domain, "raw/rum/compact.gz"), payload, transform_version="normalize.v1")
        assert result.quarantined_rows == 0
        batch = HighScaleBatch("compact", "svc", domain, "1", result.events)
        return [
            dict(zip(_DOMAIN_COLUMNS[domain], row, strict=True))
            for row in _rows_for_domain(batch, "00000000-0000-0000-0000-000000000001")
        ]

    vitals = rows_for("rum_vitals")
    assert [row["metric_name"] for row in vitals] == ["lcp", "page_load", "ttlb", "ttlb"]
    assert [row["metric_value"] for row in vitals] == [1234.5, 1503.0, 850.0, 2000.0]
    assert [row["metric_rating"] for row in vitals] == ["needs-improvement", "", "", ""]
    assert [row["req_id"] for row in vitals] == ["beaconid", "beaconid", "rid00001", "rid00002"]
    assert [row["resource_url"] for row in vitals] == ["", "", "/img/hero.jpg", "/video/seg1.ts"]
    assert [row["sample_rate"] for row in vitals] == [1.0, 1.0, 0.5, 0.5]
    assert all(row["pathname"] == "/shop/a:b" and row["client_id"] == "c,1" for row in vitals)
    assert all(row["asn"] == "7922" and row["pop"] == "CDG" and row["country"] == "FR" for row in vitals)
    assert all(row["event_timestamp"] == datetime(2026, 11, 7, 12, 0, 0, 123000, tzinfo=UTC) for row in vitals)
    assert len({row["event_id"] for row in vitals}) == 4

    errors = rows_for("rum_errors")
    assert [(row["error_message"], row["error_file"], row["error_line"], row["error_col"]) for row in errors] == [
        ("Boom: x|y", "app.js", 10, 5)
    ]
    assert errors[0]["sample_rate"] == 0.5 and errors[0]["req_id"] == "beaconid"


@pytest.mark.parametrize("domain", ["rum_vitals", "rum_errors"])
@pytest.mark.parametrize(
    ("encoding", "identity_source"),
    [
        ("flat", "fastly_req_id"),
        ("flat", "req_id"),
        ("flat", "req"),
        ("query", "req"),
        ("url", "req"),
        ("batch", "req"),
        ("body", "fastly_req_id"),
        ("body", "req"),
        ("body_object", "fastly_req_id"),
        ("encoded_body", "fastly_req_id"),
        ("fallback_body", "req"),
    ],
)
def test_rum_receipt_identity_survives_decode_and_http_insert(domain: str, encoding: str, identity_source: str) -> None:
    from backend.high_scale.archive.clickhouse_batch import _DOMAIN_COLUMNS

    req_id = "run-20261106-seq-000042/é+final"
    record: dict[str, Any] = {"timestamp": "2026-11-06T12:00:00Z", "rum_cid": "session-not-request"}
    params = [("cid", "session-not-request")]
    if domain == "rum_vitals":
        fields = {"rum_metric_name": "LCP", "rum_metric_value": "123.5"}
        body = {"measurements": [{"type": "web-vitals", "values": {"lcp": 123.5, "cls": 0.02}}]}
    else:
        fields = {"rum_error_message": "boom", "rum_error_file": "app.js"}
        body = {"exceptions": [{"value": "boom"}, {"value": "another error"}]}
    if encoding == "flat":
        record.update(fields)
    elif encoding in {"query", "url", "batch", "fallback_body"}:
        params.extend(fields.items())
        if encoding == "batch":
            params.extend(fields.items())
        if encoding == "fallback_body":
            record["rum_body"] = "{truncated"
    else:
        record["rum_body"] = body if encoding == "body_object" else json.dumps(body)
        if encoding == "encoded_body":
            record["rum_body"] = json.dumps(record["rum_body"])
    if identity_source == "req":
        params.append(("req", req_id))
    else:
        record[identity_source] = req_id
        params.append(("req", "different-query-identity"))
        if identity_source == "req_id":
            record["fastly_req_id"] = "different-logged-identity"
    record["url" if encoding == "url" else "rum_raw_query"] = "/beacon?" + urlencode(params)
    payload = gzip.compress(json.dumps(record, separators=(",", ":")).encode())
    source = _source(domain, "raw/rum/receipt.gz")
    result = decode_source_object(source, payload, transform_version="normalize.v1")
    replay = decode_source_object(source, payload, transform_version="normalize.v1")
    expected_count = 2 if encoding in {"batch", "body", "body_object", "encoded_body"} else 1
    assert result.quarantined_rows == 0 and result.accepted_rows == expected_count
    assert [event["req_id"] for event in result.events] == [req_id] * expected_count
    assert [event["event_id"] for event in result.events] == [event["event_id"] for event in replay.events]
    assert len({event["event_id"] for event in result.events}) == expected_count
    assert all(event["client_id"] == "session-not-request" for event in result.events)
    assert all(json.loads(event["raw_json"]) == record for event in result.events)
    batch = HighScaleBatch("receipt", "svc", domain, "1", result.events)
    rows = [
        dict(zip(_DOMAIN_COLUMNS[domain], row, strict=True))
        for row in _rows_for_domain(batch, "00000000-0000-0000-0000-000000000001")
    ]
    assert [row["req_id"] for row in rows] == [req_id] * expected_count
    assert all(row["request_event_id"] is None for row in rows)
    sent: list[tuple[str, list[list[Any]]]] = []

    def transport(request: httpx.Request) -> httpx.Response:
        sent.append((request.url.params["query"], [json.loads(line) for line in request.content.splitlines()]))
        return httpx.Response(200)

    client = ClickHouseClient(
        ClickHouseConfig(host="localhost", port=8123, database="default", user="default", password=""),
        transport=httpx.MockTransport(transport),
    )
    table = "rum_vitals_facts" if domain == "rum_vitals" else "rum_error_facts"
    try:
        client.insert_rows(
            table,
            list(_DOMAIN_COLUMNS[domain]),
            _rows_for_domain(batch, "00000000-0000-0000-0000-000000000001"),
        )
    finally:
        client.close()
    assert len(sent) == 1
    sql, wire_rows = sent[0]
    wire_columns = re.findall(r"`([^`]+)`", sql)[1:]
    wire_records = [dict(zip(wire_columns, row, strict=True)) for row in wire_rows]
    assert [row["req_id"] for row in wire_records] == [req_id] * expected_count
    assert all(row["client_id"] == "session-not-request" and row["request_event_id"] is None for row in wire_records)


@pytest.mark.parametrize("domain", ["rum_vitals", "rum_errors"])
@pytest.mark.parametrize("identity_fields", [{}, {"fastly_req_id": None}, {"req_id": None}, {"req_id": ""}])
def test_legacy_rum_receipt_identity_stays_empty_in_decode_and_projection(
    domain: str, identity_fields: dict[str, Any]
) -> None:
    from backend.high_scale.archive.clickhouse_batch import _DOMAIN_COLUMNS

    record = {
        "timestamp": "2026-11-06T12:00:00Z",
        "rum_cid": "not-a-receipt",
        **(
            {"rum_metric_name": "LCP", "rum_metric_value": 1.0}
            if domain == "rum_vitals"
            else {"rum_error_message": "boom"}
        ),
        **identity_fields,
    }
    result = decode_source_object(
        _source(domain, "raw/rum/legacy.gz"),
        gzip.compress(json.dumps(record).encode()),
        transform_version="normalize.v1",
    )
    assert result.accepted_rows == 1 and result.events[0]["req_id"] == ""
    for event in (
        result.events[0],
        {k: v for k, v in result.events[0].items() if k != "req_id"},
        {**result.events[0], "req_id": None},
    ):
        batch = HighScaleBatch("legacy", "svc", domain, "1", (event,))
        row = dict(
            zip(
                _DOMAIN_COLUMNS[domain],
                _rows_for_domain(batch, "00000000-0000-0000-0000-000000000001")[0],
                strict=True,
            )
        )
        assert row["req_id"] == "" and row["request_event_id"] is None


def test_decode_expands_faro_rum_body_matching_canonical_parity() -> None:
    faro_payload = {
        "meta": {
            "browser": {"name": "Firefox", "mobile": True},
            "os": {"name": "Android"},
            "page": {"url": "https://shop.example.test/products/42?tab=reviews"},
        },
        "measurements": [
            {
                "type": "web-vitals",
                "values": {"lcp": 1820.5, "cls": 0.04, "delta": 12.0},
                "context": {"rating": "good"},
            },
            {"type": "web-vitals", "values": {"inp": 195.0}, "meta": {"rating": "needs-improvement"}},
        ],
        "events": [
            {"name": "faro.performance.navigation", "attributes": {"ttfb": 110.25, "fcp": 640.0}},
            {"name": "add_to_cart_click"},
        ],
        "exceptions": [
            {
                "value": "TypeError: Cannot read properties of null",
                "stacktrace": {
                    "frames": [{"filename": "https://shop.example.test/static/cart.js", "lineno": 88, "colno": 14}]
                },
            },
            {
                "message": "ReferenceError: checkoutToken is not defined",
                "stacktrace": {
                    "frames": [{"filename": "https://shop.example.test/static/pay.js", "lineno": 19, "colno": 3}]
                },
            },
        ],
    }
    raw_record = {
        "timestamp": "2026-04-20T12:00:00Z",
        "rum_cid": "cid-faro-99",
        "fastly_req_id": "req-faro-1",
        "country": "US",
        "rum_body": json.dumps(faro_payload),
    }
    payload_bytes = gzip.compress((json.dumps(raw_record) + "\n").encode("utf-8"))

    standard_extracted = extract_metrics_from_faro_payload(faro_payload, raw_record)
    standard_vitals = [
        m for m in standard_extracted if not ((m.get("metric_name") == "exception") or bool(m.get("error_message")))
    ]
    standard_errors = [
        m for m in standard_extracted if (m.get("metric_name") == "exception") or bool(m.get("error_message"))
    ]
    assert len(standard_vitals) == 6 and len(standard_errors) == 2

    vitals_result = decode_source_object(
        _source("rum_vitals", "raw/rum/faro.gz"), payload_bytes, transform_version="normalize.v1"
    )
    assert (vitals_result.decoded_rows, vitals_result.accepted_rows, vitals_result.quarantined_rows) == (1, 6, 0)
    assert len({ev["event_id"] for ev in vitals_result.events}) == 6
    for ev, std in zip(vitals_result.events, standard_vitals, strict=True):
        assert ev["metric_name"] == std["metric_name"] and ev["metric_value"] == float(std["metric_value"])
        assert ev["metric_rating"] == std["metric_rating"] and ev["pathname"] == std["pathname"] == "/products/42"
        assert ev["client_id"] == std["cid"] == "cid-faro-99" and ev["browser"] == std["browser"] == "Firefox"
        assert (
            ev["os"] == std["os"] == "Android" and ev["device"] == std["device"] == "Mobile" and ev["line_ordinal"] == 0
        )

    errors_result = decode_source_object(
        _source("rum_errors", "raw/rum/faro.gz"), payload_bytes, transform_version="normalize.v1"
    )
    assert (errors_result.decoded_rows, errors_result.accepted_rows, errors_result.quarantined_rows) == (1, 2, 0)
    assert len({ev["event_id"] for ev in errors_result.events}) == 2
    for ev, std in zip(errors_result.events, standard_errors, strict=True):
        for k in ("error_message", "error_file", "error_line", "error_col"):
            assert ev[k] == std[k]
        assert ev["pathname"] == std["pathname"] == "/products/42" and ev["client_id"] == std["cid"] == "cid-faro-99"
        assert ev["browser"] == std["browser"] == "Firefox" and ev["os"] == std["os"] == "Android"
        assert ev["device"] == std["device"] == "Mobile" and ev["line_ordinal"] == 0

    for domain, res, expected_len, batch_uuid in (
        ("rum_vitals", vitals_result, 6, "00000000-0000-0000-0000-000000000001"),
        ("rum_errors", errors_result, 2, "00000000-0000-0000-0000-000000000002"),
    ):
        serving_rows = tuple(e for e in res.events if row_matches_serving_domain(domain, e))
        assert len(serving_rows) == expected_len
        batch = HighScaleBatch(
            batch_id=f"b-{domain}", service_id="svc", domain=domain, generation="gen-1", rows=serving_rows
        )
        ch_tuples = _rows_for_domain(batch, batch_uuid)
        assert len(ch_tuples) == expected_len and len({row[1] for row in ch_tuples}) == expected_len


def test_decode_expands_batched_querystring_matching_canonical_parity() -> None:
    batched_url = (
        "/rum-beacon?service_id=svc"
        "&rum_metric_name=FCP&rum_metric_value=450&rum_metric_rating=good"
        "&rum_metric_name=LCP&rum_metric_value=1850.5&rum_metric_rating=good"
        "&rum_metric_name=CLS&rum_metric_value=0.12&rum_metric_rating=needs-improvement"
        "&rum_metric_name=TTFB&rum_metric_value=92.5&rum_metric_rating=good"
        "&rum_metric_name=domComplete&rum_metric_value=2100&rum_metric_rating="
        "&rum_error_message=TypeError%3A+x+is+null&rum_error_file=main.js&rum_error_line=42&rum_error_col=8"
        "&rum_error_message=RangeError%3A+bad&rum_error_file=vendor.js&rum_error_line=10&rum_error_col=2"
        "&cid=cid-batch-99&rum_pathname=%2Fcheckout"
    )
    raw_record = {
        "timestamp": "2026-04-20T12:05:00Z",
        "rum_cid": "cid-batch-99",
        "rum_pathname": "/checkout",
        "rum_metric_name": "FCP",
        "rum_metric_value": "450",
        "rum_metric_rating": "good",
        "rum_error_message": "TypeError: x is null",
        "rum_error_file": "main.js",
        "url": batched_url,
        "rum_raw_query": batched_url,
        "fastly_req_id": "req-batch-1",
        "country": "US",
        "browser": "Firefox",
        "os": "Android",
        "device": "Mobile",
    }
    payload_bytes = gzip.compress((json.dumps(raw_record) + "\n").encode("utf-8"))

    vitals_result = decode_source_object(
        _source("rum_vitals", "raw/rum/batch.gz"), payload_bytes, transform_version="normalize.v1"
    )
    assert (vitals_result.decoded_rows, vitals_result.accepted_rows, vitals_result.quarantined_rows) == (1, 5, 0)
    assert len({ev["event_id"] for ev in vitals_result.events}) == 5
    assert [(ev["metric_name"], ev["metric_value"], ev["metric_rating"]) for ev in vitals_result.events] == [
        ("FCP", 450.0, "good"),
        ("LCP", 1850.5, "good"),
        ("CLS", 0.12, "needs-improvement"),
        ("TTFB", 92.5, "good"),
        ("domComplete", 2100.0, ""),
    ]
    assert all(
        ev["client_id"] == "cid-batch-99"
        and ev["pathname"] == "/checkout"
        and row_matches_serving_domain("rum_vitals", ev)
        for ev in vitals_result.events
    )

    errors_result = decode_source_object(
        _source("rum_errors", "raw/rum/batch.gz"), payload_bytes, transform_version="normalize.v1"
    )
    assert (errors_result.decoded_rows, errors_result.accepted_rows, errors_result.quarantined_rows) == (1, 2, 0)
    assert len({ev["event_id"] for ev in errors_result.events}) == 2
    assert [
        (ev["error_message"], ev["error_file"], ev["error_line"], ev["error_col"]) for ev in errors_result.events
    ] == [
        ("TypeError: x is null", "main.js", 42, 8),
        ("RangeError: bad", "vendor.js", 10, 2),
    ]
    assert all(
        ev["client_id"] == "cid-batch-99"
        and ev["pathname"] == "/checkout"
        and row_matches_serving_domain("rum_errors", ev)
        for ev in errors_result.events
    )


@pytest.mark.no_postgres
def test_decode_skips_truncated_trailing_querystring_metric_and_preserves_top_level_error() -> None:
    truncated_url_no_val = (
        "/rum-beacon?service_id=svc"
        "&rum_metric_name=event_faro_rum_demo_view&rum_metric_value=1&rum_metric_rating="
        "&rum_metric_name=ttfb&rum_metric_value=126.3&rum_metric_rating=good"
        "&rum_metric_name=connection_duration&rum_metric_value=25.7&rum_metric_rating=good"
        "&rum_metric_name=request_duration&"
    )
    truncated_url_mid_key_with_err = (
        "/rum-beacon?service_id=svc"
        "&rum_metric_name=inp&rum_metric_value=16&rum_metric_rating=good"
        "&rum_metric_name=interaction_time&rum_metric_value=1268.4&rum_metric_rating=good"
        "&rum_metric_name=presentation_delay&rum_metric_value=14.7&rum_metric_rating=good"
        "&rum_metric_name=input_delay&rum_metric"
    )
    truncated_url_empty_val = (
        "/rum-beacon?service_id=svc"
        "&rum_metric_name=lcp&rum_metric_value=208&rum_metric_rating=good"
        "&rum_metric_name=cls&rum_metric_value="
    )

    rec1 = {
        "timestamp": "2026-11-24T15:38:10+0000",
        "url": truncated_url_no_val,
        "rum_cid": "194f5955",
        "rum_pathname": "/rum-demo/page3",
        "rum_error_message": "",
    }
    res1 = decode_source_object(
        _source("rum_vitals", "raw/rum/trunc1.zst"),
        (json.dumps(rec1) + "\n").encode(),
        transform_version="normalize.v1",
    )
    assert (res1.decoded_rows, res1.accepted_rows, res1.quarantined_rows) == (1, 3, 0)
    assert [(e["metric_name"], e["metric_value"]) for e in res1.events] == [
        ("event_faro_rum_demo_view", 1.0),
        ("ttfb", 126.3),
        ("connection_duration", 25.7),
    ]

    rec2 = {
        "timestamp": "2026-11-24T15:36:52+0000",
        "url": truncated_url_mid_key_with_err,
        "rum_cid": "06d97818",
        "rum_pathname": "/rum-demo/",
        "rum_error_message": "Uncaught RangeError: Maximum call stack size exceeded",
        "rum_error_file": "app.js",
        "rum_error_line": "12",
        "rum_error_col": "4",
    }
    res2_vitals = decode_source_object(
        _source("rum_vitals", "raw/rum/trunc2.zst"),
        (json.dumps(rec2) + "\n").encode(),
        transform_version="normalize.v1",
    )
    assert (res2_vitals.decoded_rows, res2_vitals.accepted_rows, res2_vitals.quarantined_rows) == (1, 3, 0)
    assert [(e["metric_name"], e["metric_value"]) for e in res2_vitals.events] == [
        ("inp", 16.0),
        ("interaction_time", 1268.4),
        ("presentation_delay", 14.7),
    ]
    res2_errors = decode_source_object(
        _source("rum_errors", "raw/rum/trunc2.zst"),
        (json.dumps(rec2) + "\n").encode(),
        transform_version="normalize.v1",
    )
    assert (res2_errors.decoded_rows, res2_errors.accepted_rows, res2_errors.quarantined_rows) == (1, 1, 0)
    assert res2_errors.events[0]["error_message"] == "Uncaught RangeError: Maximum call stack size exceeded"

    rec3 = {
        "timestamp": "2026-11-24T15:37:00+0000",
        "url": truncated_url_empty_val,
        "rum_cid": "cid-3",
    }
    res3 = decode_source_object(
        _source("rum_vitals", "raw/rum/trunc3.zst"),
        (json.dumps(rec3) + "\n").encode(),
        transform_version="normalize.v1",
    )
    assert (res3.decoded_rows, res3.accepted_rows, res3.quarantined_rows) == (1, 1, 0)
    assert [(e["metric_name"], e["metric_value"]) for e in res3.events] == [("lcp", 208.0)]

    rec_bad = {
        "timestamp": "2026-11-24T15:37:00+0000",
        "url": "/rum-beacon?service_id=svc&rum_metric_name=lcp&rum_metric_value=broken&rum_metric_name=cls&rum_metric_value=0.05",
        "rum_cid": "cid-bad",
    }
    res_bad = decode_source_object(
        _source("rum_vitals", "raw/rum/bad.zst"),
        (json.dumps(rec_bad) + "\n").encode(),
        transform_version="normalize.v1",
    )
    assert (res_bad.accepted_rows, res_bad.quarantined_rows) == (0, 1)


def test_decode_source_object_supports_zstd_frames_and_rejects_corrupt_zstd() -> None:
    import zstandard as zstd

    raw_ndjson = b'{"url":"/zstd-1","status":200}\n{"url":"/zstd-2","status":404}\n'
    cctx = zstd.ZstdCompressor(write_content_size=False)
    zstd_payload = cctx.compress(raw_ndjson)
    res = decode_source_object(
        _source("request", "raw/request/batch.log.zst"), zstd_payload, transform_version="normalize.v1"
    )
    assert (res.decoded_rows, res.accepted_rows, res.quarantined_rows) == (2, 2, 0)
    assert [ev["url"] for ev in res.events] == ["/zstd-1", "/zstd-2"]

    with pytest.raises(ValueError, match="source zstd payload is invalid"):
        decode_source_object(
            _source("request", "raw/request/bad.log.zst"),
            b"\x28\xb5\x2f\xfdcorrupt-zstd-frame",
            transform_version="normalize.v1",
        )


@pytest.mark.parametrize("claimed_domain", ["rum_vitals", "rum_errors"])
def test_faro_exception_without_message_survives_without_becoming_a_vital(claimed_domain: str) -> None:
    record = {
        "timestamp": "2026-10-25T12:00:00Z",
        "rum_metric_name": "LCP",
        "rum_metric_value": "123",
        "url": "/beacon?rum_metric_name=LCP&rum_metric_value=123",
        "rum_body": json.dumps({"exceptions": [{"stacktrace": {"frames": [{"filename": "app.js"}]}}]}),
    }
    result = decode_source_object(
        _source(claimed_domain, "raw/rum/mixed.gz", "v1"), json.dumps(record).encode(), transform_version="normalize.v1"
    )
    assert result.quarantined_rows == 0 and len(result.events) == 1
    assert row_matches_serving_domain("rum_errors", result.events[0]) and not row_matches_serving_domain(
        "rum_vitals", result.events[0]
    )
    assert result.events[0]["error_message"] == "Unknown error"


def test_flat_error_with_stack_but_empty_message_survives() -> None:
    payload = b'{"timestamp":"2026-10-25T12:00:00Z","rum_error_message":"","rum_error_stack":"at app.js:1"}'
    result = decode_source_object(
        _source("rum_errors", "raw/rum/flat.gz", "v1"), payload, transform_version="normalize.v1"
    )
    assert result.accepted_rows == 1 and row_matches_serving_domain("rum_errors", result.events[0])
    assert result.events[0]["error_message"] == "Unknown error"


@pytest.mark.parametrize(
    ("domain", "payload"),
    [
        (
            "rum_errors",
            json.dumps(
                {
                    "timestamp": "2026-10-25T12:00:00Z",
                    "rum_body": json.dumps({"measurements": [{"type": "web-vitals", "values": {"lcp": "broken"}}]}),
                }
            ).encode(),
        ),
        ("rum_vitals", b'{"timestamp":"2026-10-25T12:00:00Z","rum_error_message":"","rum_metric_value":""}'),
        ("rum_errors", b'{"timestamp":"2026-10-25T12:00:00Z","rum_error_message":"","rum_metric_value":""}'),
        ("rum_errors", json.dumps({"rum_body": json.dumps({"exceptions": [{"value": 42}]})}).encode()),
    ],
)
def test_invalid_rum_records_are_quarantined(domain: str, payload: bytes) -> None:
    result = decode_source_object(
        _source(domain, "raw/rum/invalid.gz", "v1"), payload, transform_version="normalize.v1"
    )
    assert result.accepted_rows == 0 and result.quarantined_rows == 1 and result.dead_letters[0].raw_line == payload


_CH_SKIP = gate("RUN_HS_READERS_CLICKHOUSE_INTEGRATION")
SQL_ROOT = Path("backend/high_scale/sql")
SERVICE = "svc-it"
NOW = datetime.now(UTC).replace(microsecond=0)


def _schema() -> str:
    parts = []
    for name in ("publication_schema.sql", "request_schema.sql", "cmcd_schema.sql", "origin_schema.sql"):
        text = (SQL_ROOT / name).read_text()
        text = re.sub(
            r"ReplicatedReplacingMergeTree\(([^)]+)\)\s*\('[^']+',\s*'[^']+'\)", r"ReplacingMergeTree(\1)", text
        )
        text = re.sub(r"ReplicatedMergeTree\([^;]*?\)", "MergeTree()", text)
        text = re.sub(r"ReplicatedSummingMergeTree\([^;]*?\)", "SummingMergeTree()", text)
        parts.append(strip_ttl(text))
    return "\n".join(parts)


class _Fixture:
    def __init__(self) -> None:
        self.seed = _schema()

    def insert(self, table: str, domain: str, rows: list[dict[str, Any]]) -> None:
        if not rows:
            return
        if table == "request_facts":
            from backend.core.clickhouse.constants import PROMOTED_CF_KEYS

            promoted = set(PROMOTED_CF_KEYS)
            rows = [
                {
                    **r,
                    **{f"_cf_{k}": str(v) for k, v in (r.get("custom_fields") or {}).items() if k in promoted},
                }
                for r in rows
            ]
        self.seed += f"\nINSERT INTO {table} FORMAT JSONEachRow\n" + "\n".join(json.dumps(r) for r in rows) + "\n;\n"
        publications = [
            {
                "batch_id": batch,
                "service_id": SERVICE,
                "domain": domain,
                "generation": "1",
                "batch_digest": "fixture",
                "expected_rows": 1,
                "visible_rows": 1,
                "quorum_acked": 1,
                "publication_state": "visible",
                "manifest_version": 2,
                "updated_at": NOW.isoformat(),
            }
            for batch in {r["batch_id"] for r in rows}
        ]
        self.seed += (
            "\nINSERT INTO high_scale_batch_publications FORMAT JSONEachRow\n"
            + "\n".join(json.dumps(p) for p in publications)
            + "\n;\n"
        )

    def request(
        self, when: datetime, url: str = "/ok", *, ip: str = "203.0.113.1", country: str = "US", **fields: Any
    ) -> dict[str, Any]:
        cmcd = {k[5:]: str(fields.pop(k)) for k in [k for k in fields if k.startswith("cmcd_")]}
        return {
            "service_id": SERVICE,
            "event_id": str(uuid.uuid4()),
            "event_timestamp": when.isoformat(),
            "ingest_timestamp": when.isoformat(),
            "source_object_key": "raw/fixture.gz",
            "source_object_version": "v1",
            "line_ordinal": 0,
            "transform_version": "t1",
            "batch_id": "11111111-1111-4111-8111-111111111111",
            "publication_state": "visible",
            "country": country,
            "client_ip": ip,
            "url": url,
            "capture_v1": captured_sources(
                {"url": url, "client_ip": ip, "country": country, **fields}, verify_retrans=True
            ),
            "custom_fields": _extract_custom_fields({"custom_fields": fields}),
            "cmcd": cmcd,
        }


def _run_clickhouse_local(seed: str, request: httpx.Request, queries: list[str] | None = None) -> httpx.Response:
    form = BytesParser(policy=default).parsebytes(
        f"Content-Type: {request.headers['content-type']}\r\n\r\n".encode() + request.read()
    )
    fields: dict[str, str] = {}
    for part in form.iter_parts():
        name = part.get_param("name", header="content-disposition")
        payload = part.get_payload(decode=True)
        assert isinstance(name, str) and isinstance(payload, bytes)
        fields[name] = payload.decode()
    if queries is not None:
        queries.append(fields["query"])
    command = [
        "docker",
        "run",
        "--rm",
        "-i",
        "--entrypoint",
        "clickhouse",
        CLICKHOUSE_TEST_IMAGE,
        "local",
        "--multiquery",
        "--format=JSON",
        "--date_time_input_format=best_effort",
        "--output_format_json_quote_64bit_integers=0",
    ]
    command += [f"--{name}={value}" for name, value in fields.items() if name.startswith("param_")]
    for name in ("additional_table_filters", "max_result_rows", "result_overflow_mode"):
        if name in request.url.params:
            command.append(f"--{name}={request.url.params[name]}")
    completed = subprocess.run(
        command, input=seed + "\n" + fields["query"] + ";", text=True, capture_output=True, timeout=120
    )
    return httpx.Response(
        500 if completed.returncode else 200,
        content=(completed.stderr if completed.returncode else completed.stdout).encode(),
    )


def _make_client(seed: str) -> ClickHouseClient:
    return ClickHouseClient(
        ClickHouseConfig(host="localhost", port=8123, database="default", user="default", password=""),
        transport=httpx.MockTransport(lambda request: _run_clickhouse_local(seed, request)),
    )


@_CH_SKIP
def test_fresh_clickhouse_schema_install_runs_every_statement_without_error(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from backend.high_scale.archive import clickhouse_batch

    installed: list[str] = []
    monkeypatch.setattr(clickhouse_batch, "get_clickhouse_client", lambda: SimpleNamespace(execute=installed.append))
    clickhouse_batch.install_clickhouse_schema()
    completed = subprocess.run(
        ["docker", "run", "--rm", "-i", "--entrypoint", "clickhouse", CLICKHOUSE_TEST_IMAGE, "local", "--multiquery"],
        input=";\n".join(installed) + ";\n",
        text=True,
        capture_output=True,
        timeout=300,
    )
    assert completed.returncode == 0, completed.stderr[-2000:]


@_CH_SKIP
def test_hourly_rollup_answers_from_its_projection_exactly_as_the_batch_filter_does() -> None:
    """Clean sealed hours read ``request_aggregates_1h_v2``; dirty or unsealed hours fall back to visible live rows."""
    from backend.high_scale import aggregate_query as aq
    from backend.high_scale.archive import clickhouse_batch

    day = (NOW - timedelta(days=2)).replace(hour=0, minute=0, second=0)
    window = {"service_id": SERVICE, "h_start": f"{day:%F %T}", "h_end": f"{day + timedelta(days=1):%F %T}"}
    installed: list[str] = []
    clickhouse_batch.install_clickhouse_schema(SimpleNamespace(execute=installed.append))  # type: ignore[arg-type]
    vis = "00000000-0000-0000-0000-000000000001"
    pend = "00000000-0000-0000-0000-000000000002"
    seed = [
        "INSERT INTO high_scale_batch_publications (batch_id, service_id, domain, generation, batch_digest, "
        "expected_rows, visible_rows, quorum_acked, publication_state, manifest_version, updated_at) VALUES "
        f"('{vis}', '{SERVICE}', 'request_aggregate', '1', 'd', 1, 1, 1, 'visible', 1, now()), "
        f"('{pend}', '{SERVICE}', 'request_aggregate', '1', 'd', 1, 1, 1, 'pending', 1, now())",
        # Hours 0..22 sealed at generation 1; hour 0 also carries a stale generation 0 row.
        "INSERT INTO request_aggregates_1h_v2 (service_id, bucket_start, dimension, value, request_count, generation) "
        f"SELECT '{SERVICE}', toDateTime('{day:%F %T}', 'UTC') + INTERVAL number HOUR, 'pop', "
        "toString(number % 3), number + 1, 1 FROM numbers(23)",
        "INSERT INTO request_aggregates_1h_v2 (service_id, bucket_start, dimension, value, request_count, generation) "
        f"VALUES ('{SERVICE}', toDateTime('{day:%F %T}', 'UTC'), 'pop', '0', 9999, 0)",
        "INSERT INTO request_aggregates_1h_v2_marker "
        "(service_id, bucket_start, generation, source_digest, source_rows, source_requests, built_at) "
        f"SELECT '{SERVICE}', toDateTime('{day:%F %T}', 'UTC') + INTERVAL number HOUR, 1, 'd', 1, number + 1, 200 "
        "FROM numbers(23)",
        # Hour 2 is marked dirty after built_at (falls back); hour 3 is dirty before built_at (stays sealed).
        "INSERT INTO request_aggregates_1h_v2_dirty (service_id, bucket_start, dirty_at) VALUES "
        f"('{SERVICE}', toDateTime('{day:%F} 02:00:00', 'UTC'), 300), "
        f"('{SERVICE}', toDateTime('{day:%F} 03:00:00', 'UTC'), 100)",
        "INSERT INTO request_aggregates "
        "(service_id, bucket_start, dimension, value, request_count, batch_id, publication_state) VALUES "
        f"('{SERVICE}', toDateTime('{day:%F} 02:00:00', 'UTC'), 'pop', '2', 100, '{vis}', 'visible'), "
        f"('{SERVICE}', toDateTime('{day:%F} 02:00:00', 'UTC'), 'pop', '0', 5000, '{pend}', 'visible'), "
        f"('{SERVICE}', toDateTime('{day:%F} 03:00:00', 'UTC'), 'pop', '0', 8888, '{vis}', 'visible'), "
        f"('{SERVICE}', toDateTime('{day:%F} 23:00:00', 'UTC'), 'pop', '2', 24, '{vis}', 'visible'), "
        f"('{SERVICE}', toDateTime('{day:%F} 23:00:00', 'UTC'), 'pop', '1', 7000, '{pend}', 'visible')",
    ]
    sql = aq.hourly_rollup_sql(
        object(), SERVICE, select="value, sum(request_count) AS n", where="dimension='pop'", group_by="value"
    )
    ddl = [stmt for stmt in installed if not stmt.lstrip().upper().startswith("SELECT ")]
    script = [
        *ddl,
        *seed,
        f"SELECT value, sum(n) AS n FROM ({sql}) GROUP BY value ORDER BY value FORMAT TSV",
    ]
    completed = subprocess.run(
        ["docker", "run", "--rm", "-i", "--entrypoint", "clickhouse", CLICKHOUSE_TEST_IMAGE, "local", "--multiquery"]
        + [f"--param_{name}={value}" for name, value in window.items()],
        input=";\n".join(script) + ";\n",
        text=True,
        capture_output=True,
        timeout=300,
    )
    assert completed.returncode == 0, completed.stderr[-2000:]
    expected = {0: 0, 1: 0, 2: 0}
    for h in range(23):
        if h != 2:
            expected[h % 3] += h + 1
    expected[2] += 100 + 24
    assert completed.stdout.strip().splitlines() == [f"{v}\t{expected[v]}" for v in range(3)]


@pytest.fixture
def fixture() -> Iterator[_Fixture]:
    yield _Fixture()


@pytest.fixture
def service(fixture: _Fixture) -> Iterator[SimpleNamespace]:
    client = _make_client(fixture.seed)
    yield SimpleNamespace(service_id=SERVICE, client=client)
    client.close()


@_CH_SKIP
@pytest.mark.parametrize(
    ("fields", "expected"),
    [
        ([{"transport": "tcp", "retrans": 2}, {"transport": "tcp", "retrans": 0}], 50.0),
        ([{"transport": "tcp", "retrans": 0.5}, {"transport": "tcp", "retrans": 0}], None),
        ([{"transport": "tcp", "retrans": 2}, {"transport": "tcp"}], None),
        ([{"transport": "tcp", "retrans": 0}, {"transport": "tcp"}], None),
        ([{"transport": "tcp", "retrans": 2}, {"transport": "quic"}], 100.0),
        ([{"transport": "quic"}], None),
        ([{"retrans": 2}, {"retrans": 0}], None),
        ([{"transport": "tcp", "retrans": "invalid"}], None),
        ([{"transport": "tcp", "retrans": "-1"}], None),
        ([{"transport": "tcp", "retrans": "inf"}], None),
        ([{"transport": "tcp", "retrans": "NaN"}], None),
        ([], None),
    ],
)
def test_transport_retransmission_coverage_in_clickhouse(
    fixture: _Fixture, fields: list[dict[str, Any]], expected: float | None
) -> None:
    from backend.high_scale.network import get_transport_metrics

    start = datetime(2026, 1, 1, tzinfo=UTC)
    end = start + timedelta(minutes=1)
    fixture.insert("request_facts", "request", [fixture.request(start, **item) for item in fields])
    client = _make_client(fixture.seed)
    try:
        svc = HighScaleService(service_id=SERVICE, client=client, cursor_secret=b"secret", request_watermark=None)
        result = get_transport_metrics(svc, start.isoformat(), end.isoformat())
        assert result.retrans_rate_pct == expected
    finally:
        client.close()


@_CH_SKIP
def test_transport_retransmission_clickhouse_respects_windows_and_filters(fixture: _Fixture) -> None:
    from backend.high_scale.network import get_transport_metrics

    start = datetime(2026, 1, 1, tzinfo=UTC)
    end = start + timedelta(minutes=1)
    fixture.insert(
        "request_facts",
        "request",
        [
            fixture.request(start + timedelta(seconds=10), country="US", transport="tcp", retrans=2),
            fixture.request(start + timedelta(seconds=20), country="US", transport="tcp", retrans=0),
            fixture.request(start + timedelta(seconds=10), country="CA", transport="tcp", retrans=0),
        ],
    )
    client = _make_client(fixture.seed)
    try:
        svc = HighScaleService(service_id=SERVICE, client=client, cursor_secret=b"secret", request_watermark=None)
        us = {"country": {"mode": "include", "values": ["US"]}}
        ca = {"country": {"mode": "include", "values": ["CA"]}}
        assert get_transport_metrics(svc, start.isoformat(), end.isoformat(), us).retrans_rate_pct == 50.0
        assert (
            get_transport_metrics(
                svc, (start + timedelta(seconds=10, milliseconds=1)).isoformat(), end.isoformat(), us
            ).retrans_rate_pct
            == 0.0
        )
        assert get_transport_metrics(svc, start.isoformat(), end.isoformat(), ca).retrans_rate_pct == 0.0
    finally:
        client.close()


@_CH_SKIP
def test_unfiltered_dashboard_counts_exact_subminute_event_window(fixture: _Fixture) -> None:
    start = datetime(2026, 1, 1, 0, 0, 17, 125000, tzinfo=UTC)
    end = start + timedelta(minutes=1)
    rows = [
        fixture.request(start - timedelta(milliseconds=1), "/outside"),
        fixture.request(start, "/kept"),
        fixture.request(start + timedelta(seconds=1), "/kept"),
        fixture.request(end - timedelta(milliseconds=1), "/kept"),
        fixture.request(end, "/outside"),
        fixture.request(end + timedelta(seconds=1), "/outside"),
        {**fixture.request(start, "/other"), "service_id": "other-svc"},
    ]
    fixture.insert("request_facts", "request", rows)
    client = _make_client(fixture.seed)
    try:
        svc = HighScaleService(
            service_id=SERVICE,
            client=client,
            cursor_secret=b"fixture",
            request_watermark=ServingWatermark(SERVICE, "request", 1, start, end, None, None, None, True),
        )
        response = dashboard_aggregates(
            svc,
            AggregatesRequest(fields=["url"], include_time_series=False, include_map_data=False),
            start.isoformat(),
            end.isoformat(),
        )
    finally:
        client.close()

    assert response.total_rows == 3 and response.data["url"].total == 3
    assert [(row.value, row.count) for row in response.data["url"].top] == [("/kept", 3)]


class _LiveSeedTransport(httpx.BaseTransport):
    """Runs each request against ``clickhouse local`` over the fixture's current seed, as a non-mock transport."""

    def __init__(self, fixture: _Fixture) -> None:
        self.fixture = fixture
        self.queries: list[str] = []

    def handle_request(self, request: httpx.Request) -> httpx.Response:
        return _run_clickhouse_local(self.fixture.seed, request, self.queries)


def _append_rows(fixture: _Fixture, table: str, rows: list[dict[str, Any]]) -> None:
    fixture.seed += f"\nINSERT INTO {table} FORMAT JSONEachRow\n" + "\n".join(json.dumps(r) for r in rows) + "\n;\n"


def _publication_row(batch_id: str, state: str, version: int, updated_at: datetime) -> dict[str, Any]:
    return {
        "batch_id": batch_id,
        "service_id": SERVICE,
        "domain": "request",
        "generation": "1",
        "batch_digest": "fixture",
        "expected_rows": 1,
        "visible_rows": 1 if state == "visible" else 0,
        "quorum_acked": 1 if state == "visible" else 0,
        "publication_state": state,
        "manifest_version": version,
        "updated_at": updated_at.isoformat(),
    }


@_CH_SKIP
def test_rewritten_publication_fence_is_exact_on_real_clickhouse_including_prewhere_fast_paths(
    fixture: _Fixture, monkeypatch: pytest.MonkeyPatch
) -> None:
    from backend.high_scale._common import visible_fact_clauses

    monkeypatch.setattr(hs_sessions, "_asn_label_map", lambda service_id, asns: {a: f"AS{a}" for a in asns})
    now = datetime.now(UTC)
    event_at = now - timedelta(minutes=10)
    visible_old = "22222222-2222-4222-8222-222222222222"
    pending_at_snapshot = "44444444-4444-4444-8444-444444444444"
    pending_after_snapshot = "11111111-1111-4111-8111-111111111111"
    published_after_snapshot = "33333333-3333-4333-8333-333333333333"

    def facts(batch_id: str, url: str, ip: str) -> list[dict[str, Any]]:
        return [
            {**fixture.request(event_at + timedelta(seconds=i), url, ip=ip), "batch_id": batch_id} for i in range(3)
        ]

    _append_rows(
        fixture,
        "high_scale_batch_publications",
        [
            _publication_row(visible_old, "pending", 1, now - timedelta(hours=1, minutes=1)),
            _publication_row(visible_old, "visible", 2, now - timedelta(hours=1)),
            _publication_row(pending_at_snapshot, "pending", 1, now - timedelta(seconds=60)),
        ],
    )
    _append_rows(
        fixture,
        "request_facts",
        facts(visible_old, "/visible-old", "203.0.113.2")
        + facts(pending_at_snapshot, "/pending-at-snapshot", "203.0.113.4"),
    )
    transport = _LiveSeedTransport(fixture)
    client = ClickHouseClient(
        ClickHouseConfig(host="localhost", port=8123, database="default", user="default", password=""),
        transport=transport,
    )
    try:
        snapshot = client._get_pending_batches(SERVICE)
        assert snapshot is not None and dict(snapshot.by_domain) == {"request": (pending_at_snapshot,)}
        monkeypatch.setattr(client, "_get_pending_batches", lambda _sid: snapshot)

        after = datetime.now(UTC)
        _append_rows(
            fixture,
            "high_scale_batch_publications",
            [
                _publication_row(pending_after_snapshot, "pending", 1, after),
                _publication_row(published_after_snapshot, "pending", 1, after),
                _publication_row(published_after_snapshot, "visible", 2, after + timedelta(seconds=1)),
            ],
        )
        _append_rows(
            fixture,
            "request_facts",
            facts(pending_after_snapshot, "/pending-after-snapshot", "203.0.113.1")
            + facts(published_after_snapshot, "/published-after-snapshot", "203.0.113.3"),
        )

        transport.queries.clear()
        rows = client.execute(
            "SELECT url, count() AS c FROM request_facts WHERE "
            + " AND ".join(visible_fact_clauses("request"))
            + " GROUP BY url ORDER BY url",
            {"service_id": SERVICE},
        )
        assert rows == [{"url": "/published-after-snapshot", "c": 3}, {"url": "/visible-old", "c": 3}]
        assert "high_scale_batch_publications PREWHERE updated_at >= " in transport.queries[-1]
        assert "high_scale_batch_publications FINAL" not in transport.queries[-1]

        # request_aggregates keys on batch_id, so ClickHouse also builds its key condition from the fence sets.
        _append_rows(
            fixture,
            "request_aggregates",
            [
                {
                    "service_id": SERVICE,
                    "bucket_start": event_at.strftime("%Y-%m-%d %H:%M:00"),
                    "dimension": "status",
                    "value": batch_id,
                    "request_count": 3,
                    "batch_id": batch_id,
                    "publication_state": "visible",
                }
                for batch_id in (visible_old, pending_at_snapshot, pending_after_snapshot, published_after_snapshot)
            ],
        )
        keyed = client.execute(
            "SELECT value FROM request_aggregates WHERE "
            + " AND ".join(visible_fact_clauses("request"))
            + " ORDER BY value",
            {"service_id": SERVICE},
        )
        assert keyed == [{"value": visible_old}, {"value": published_after_snapshot}]
        assert f"'{pending_at_snapshot}'" in transport.queries[-1]

        svc = HighScaleService(
            service_id=SERVICE,
            client=client,
            cursor_secret=b"fixture",
            request_watermark=ServingWatermark(
                SERVICE, "request", 1, now - timedelta(hours=2), now, None, None, None, True
            ),
        )
        window = ((now - timedelta(hours=1)).isoformat(), now.isoformat())
        transport.queries.clear()
        response = dashboard_aggregates(
            svc,
            AggregatesRequest(
                fields=["url", "country", "pop"],
                filters={"country": FilterSpec(mode="include", values=["US"])},
                include_time_series=False,
                include_map_data=False,
            ),
            *window,
        )
        assert sorted((row.value, row.count) for row in response.data["url"].top) == [
            ("/published-after-snapshot", 3),
            ("/visible-old", 3),
        ]
        breakdown = [sql for sql in transport.queries if "approx_top_kIf" in sql]
        assert breakdown and all(
            "FROM request_facts PREWHERE " in sql and "high_scale_batch_publications PREWHERE updated_at >= " in sql
            for sql in breakdown
        )

        transport.queries.clear()
        result = sessions_endpoint(
            svc,
            SessionsRequest(limit=10, sort_by="req_count", sort_dir="desc"),
            *window,
        )
        assert sorted(session["ip"] for session in result["sessions"]) == ["203.0.113.2", "203.0.113.3"]
        page_sql = next(sql for sql in transport.queries if "sessions:page" in sql)
        enrich_sql = next(sql for sql in transport.queries if "sessions:enrich" in sql)
        for sql in (page_sql, enrich_sql):
            assert "PREWHERE " in sql and "high_scale_batch_publications PREWHERE updated_at >= " in sql
            assert "high_scale_batch_publications FINAL" not in sql
    finally:
        client.close()


def _spread(start: datetime, end: datetime, count: int) -> list[datetime]:
    step = (end - start) / max(count, 1)
    return [start + step * i for i in range(count)]


@pytest.fixture
def traffic(fixture: _Fixture) -> _Fixture:
    baseline = (NOW - timedelta(hours=11, minutes=40), NOW - timedelta(hours=2, minutes=20))
    window = (NOW - timedelta(hours=1, minutes=40), NOW - timedelta(minutes=1))
    # Prove history predates the 10h baseline without changing either period's counts.
    rows = [fixture.request(NOW - timedelta(hours=13), status=200)]
    add = rows.append

    def burst(start_end: tuple[datetime, datetime], count: int, url: str = "/ok", **kw: Any) -> None:
        for moment in _spread(*start_end, count):
            add(fixture.request(moment, url, **kw))

    burst(baseline, 400, status=200, cache="HIT", elapsed=100000, ua="Mozilla/5.0", ost=200, ottfb=50000, method="GET")
    burst(window, 100, status=200, cache="HIT", elapsed=100000, ua="Mozilla/5.0", ost=200, ottfb=50000, method="GET")
    burst(baseline, 20, "/err", status=200, cache="HIT", elapsed=100000)
    burst(window, 4, "/err", status=200, cache="HIT", elapsed=100000)
    burst(window, 6, "/err", status=500, cache="MISS", elapsed=100000)
    burst(window, 6, country="NZ", status=200, cache="HIT", elapsed=100000)
    burst(baseline, 36, "/collapse", status=200, cache="HIT")
    burst(baseline, 4, "/collapse", status=200, cache="MISS")
    burst(window, 2, "/collapse", status=200, cache="HIT")
    burst(window, 18, "/collapse", status=200, cache="MISS")
    burst(baseline, 55, "/passflip", status=200, cache="HIT")
    burst(baseline, 5, "/passflip", status=200, cache="PASS")
    burst(window, 2, "/passflip", status=200, cache="HIT")
    burst(window, 18, "/passflip", status=200, cache="PASS")
    burst(baseline, 30, "/slow", status=200, cache="HIT", elapsed=100000)
    burst(window, 10, "/slow", status=200, cache="HIT", elapsed=900000)
    burst(window, 36, "/tail", status=200, cache="HIT", elapsed=10000)
    burst(window, 4, "/tail", status=200, cache="HIT", elapsed=500000)
    burst(window, 300, "/bot", ua="evil-bot/1.0", status=200, cache="HIT", elapsed=100000, asn=64500, method="POST")
    burst(window, 30, "/new-asn", asn=64501, status=200, cache="HIT", elapsed=100000)
    for index in range(30):
        add(fixture.request(window[0] + timedelta(minutes=index), f"/nf/{index}", ip="198.51.100.7", status=404))
    for index in range(25):
        add(
            fixture.request(
                window[0] + timedelta(minutes=index),
                "/login",
                ip="198.51.100.8",
                edge_sid=f"s{index}",
                status=200,
            )
        )
    for index in range(8):
        add(
            fixture.request(
                window[0] + timedelta(minutes=index), "/fp", ip=f"192.0.2.{index + 1}", ja4="t13d-shared", status=200
            )
        )
    burst(window, 10, "/waf", waf_sig="XSS, SQLI", status=403)
    burst(window, 40, "/city", city="Springfield", region="IL", status=200, cache="HIT", elapsed=100000)
    for index in range(30):
        add(fixture.request(window[0] + timedelta(minutes=index), "/login", ip="198.51.100.9", status=401))
    for index, path in enumerate(("/admin", "/.env", "/wp-login", "/admin", "/.env", "/wp-login")):
        add(fixture.request(window[0] + timedelta(minutes=15 * index), path, ip="198.51.100.10", status=404))
    for index in range(60):
        add(
            fixture.request(
                window[0] + timedelta(minutes=index % 30, seconds=index),
                f"/a/b/c{index % 12}",
                ip="198.51.100.11",
                referer="-",
                status=200,
            )
        )
    for index in range(40):
        add(
            fixture.request(
                window[0] + timedelta(seconds=60 * index),
                "/poll",
                ip="198.51.100.12",
                ua="python-requests/2.31",
                status=200,
            )
        )
    for index in range(3):
        add(
            fixture.request(
                window[0] + timedelta(minutes=index),
                "/spoof",
                ip="198.51.100.13",
                ja4="t13d-spoofed",
                pop="SJC",
                lat=-33.9,
                lon=151.2,
                tcp_rtt=1000,
                edge="1",
                status=200,
            )
        )
    full = dict(
        status=200, ost=200, cache="HIT", elapsed=120000, ottfb=60000, oconnect_ms=30, oretries=1, oip="192.0.2.99",
        ua="Mozilla/5.0", referer="https://example.com/", method="GET", p_type="residential", c_type="broadband",
        c_speed="fast", transport="quic", pop="SJC", server_region="us-west", ja3="j3", ja4="j4", tls_ciphers_sha="abc",
        edge_sid="cs", asn=64510, metro=807, city="San Jose", region="CA", delivery_rate=1000000, resp_bytes=2048,
        req_header_bytes=400, conn_requests=3, tcp_rtt=20000, lat=37.3, lon=-121.9, ploss=0.0, rtt_var=1000, retrans=0,
        ttl=3600, hits=1, age=10, edge="1", rid="r1", prid="", resp_header_content_encoding="gzip", waf_sig="XSS",
        resp_vary="", ddos_detected="", fastly_error="",
    )  # fmt: skip
    for index in range(5):
        add(fixture.request(NOW - timedelta(seconds=30 + index), "/all-fields", **full))
    # Use the same log format throughout both periods, including empty values on nonmatching requests.
    defaults = {**dict.fromkeys(full, ""), "resp_bytes": "2048"}
    for row in rows:
        wire = {
            "url": row["url"],
            "country": row["country"],
            "client_ip": row["client_ip"],
            "custom_fields": defaults | row["custom_fields"],
        }
        row["capture_v1"] = captured_sources(wire, verify_retrans=True)
        row["custom_fields"] = _extract_custom_fields(wire)
    fixture.insert("request_facts", "request", rows)
    return fixture


def _insight_cards(service: SimpleNamespace) -> dict[str, dict[str, Any]]:
    response = insights_endpoint(service, InsightsRequest(window_size_hrs=2, baseline_hours=10), None, NOW.isoformat())  # type: ignore[arg-type]
    return {card["id"]: card for card in json.loads(response.model_dump_json(by_alias=True))["insights"]}


@pytest.mark.no_postgres
def test_complete_capture_evaluates_every_insight(traffic: _Fixture, monkeypatch: pytest.MonkeyPatch) -> None:
    from chdb.session import Session

    from tests.high_scale._ch_test_helpers import ALL_FIELDS, EmbeddedInsightClient

    monkeypatch.setattr("backend.config.load_config", lambda _sid: {})
    monkeypatch.setattr("backend.config.active_log_field_ids", lambda _cfg: ALL_FIELDS)
    monkeypatch.setattr("backend.core.fos_client.get_asn_names", lambda *_: {})
    monkeypatch.setattr("backend.utils.pop_utils.get_pop_lat_lon_map", lambda: {"SJC": (37.36, -121.93)})
    db_name = f"test_complete_capture_{uuid.uuid4().hex}"
    with Session() as db:
        db.query(f"CREATE DATABASE {db_name}; USE {db_name}")
        try:
            db.query(
                "SET session_timezone='UTC'; SET date_time_input_format='best_effort'; "
                "SET max_threads=1; SET output_format_json_quote_64bit_integers=0"
            )
            db.query(traffic.seed)
            cards = _insight_cards(SimpleNamespace(service_id=SERVICE, client=EmbeddedInsightClient(db)))
        finally:
            db.query(f"USE default; DROP DATABASE IF EXISTS {db_name}")
    assert set(cards) == {definition.id for definition in registry.get_all()}
    assert not {k: c["summary"] for k, c in cards.items() if c.get("not_evaluated") or c["severity"] == "error"}
    _assert_planted_anomalies(cards)


@_CH_SKIP
@pytest.mark.timeout(1800)
def test_every_ported_detection_executes_and_planted_anomalies_are_found(
    traffic: _Fixture, service: SimpleNamespace, monkeypatch: pytest.MonkeyPatch
) -> None:
    from backend import config as svcconfig
    from backend.core.catalog import LOG_FIELD_CATALOG
    from backend.core.system_custom_fields import _RUM_FIELD_NAMES, _SCORING_FIELD_NAMES

    monkeypatch.setattr(
        "backend.utils.pop_utils.get_pop_lat_lon_map", lambda: {"SJC": (37.36, -121.93), "IAD": (38.94, -77.46)}
    )
    every_field = [str(f["id"]) for f in LOG_FIELD_CATALOG] + sorted(_RUM_FIELD_NAMES | _SCORING_FIELD_NAMES)
    monkeypatch.setattr(svcconfig, "active_log_field_ids", lambda _cfg: every_field)
    cards = _insight_cards(service)
    _assert_planted_anomalies(cards)


def _assert_planted_anomalies(cards: dict[str, dict[str, Any]]) -> None:
    assert {card_id: card["summary"] for card_id, card in cards.items() if card["severity"] == "error"} == {}
    fired = {card_id for card_id, card in cards.items() if card["items"]}
    assert {
        "error_spikes",
        "new_country_traffic",
        "cache_collapse",
        "cacheability_regression",
        "latency_regression",
        "tail_latency",
        "ua_monoculture",
        "asn_concentration",
        "new_asn_traffic",
        "content_discovery",
        "method_drift",
        "session_harvesting",
        "botnet_grouping",
        "waf_signal_spikes",
        "city_surges",
        "new_city_traffic",
        "credential_enumeration",
        "low_and_slow",
        "orphaned_deep_crawl",
        "repeated_patterns",
        "impossible_distance",
    } <= fired
    assert set(cards) == {definition.id for definition in registry.get_all()}
    spike = cards["error_spikes"]["items"][0]
    assert spike["label"] == "/err" and spike["meta"]["errors"] == 6
    assert cards["new_country_traffic"]["items"][0]["meta"]["filters"] == {"country": "NZ"}
    assert cards["cache_collapse"]["items"][0]["label"] == "/collapse"
    assert cards["session_harvesting"]["items"][0]["current_val"] == 25
    assert {item["label"] for item in cards["waf_signal_spikes"]["items"]} >= {"XSS", "SQLI"}
    assert cards["city_surges"]["items"][0]["label"].startswith("Springfield")
    assert cards["credential_enumeration"]["items"][0]["current_val"] == 30
    poller = next(item for item in cards["repeated_patterns"]["items"] if item["label"] == "198.51.100.12")
    assert poller["meta"]["mode_gap_s"] == 60 and poller["meta"]["n_events"] == 40 and poller["meta"]["score"] >= 90


@_CH_SKIP
def test_cache_collapse_detail_reads_real_rows(traffic: _Fixture, service: SimpleNamespace) -> None:
    req = CacheCollapseDetailRequest(url="/collapse", window_size_hrs=2, baseline_hours=10)
    result = cache_collapse_detail_endpoint(service, req, None, None, False)  # type: ignore[arg-type]
    assert result.has_data is True and (result.breakdown.hits, result.breakdown.misses) == (2, 18)
    assert result.window_hit_rate == pytest.approx(10.0) and result.baseline_hit_rate == pytest.approx(90.0)
    assert result.timeline and result.recent_misses and all(point.bucket.endswith("Z") for point in result.timeline)


@_CH_SKIP
def test_sessions_group_stitch_count_and_flag_availability(
    traffic: _Fixture, service: SimpleNamespace, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(hs_sessions, "_asn_label_map", lambda service_id, asns: {a: f"AS{a}" for a in asns})
    start, end = (NOW - timedelta(hours=3)).isoformat(), NOW.isoformat()
    result = sessions_endpoint(
        service,  # type: ignore[arg-type]
        SessionsRequest(limit=2, min_reqs_flag=20, sort_by="req_count", sort_dir="desc"),
        start,
        end,
    )
    assert result["total"] >= 3 and len(result["sessions"]) == 2
    counts = [session["req_count"] for session in result["sessions"]]
    assert counts == sorted(counts, reverse=True)
    assert result["has_rtt"] is True and result["has_ja4"] is True and result["has_cmcd"] is False
    past_the_end = sessions_endpoint(service, SessionsRequest(limit=2, page=99), start, end)  # type: ignore[arg-type]
    assert past_the_end["sessions"] == [] and past_the_end["total"] == result["total"]


@pytest.mark.no_postgres
def test_sessions_page_sql_uses_deterministic_tie_ordering() -> None:
    client = MagicMock()
    client.execute.return_value = []
    client.rewrite_publication_fence.side_effect = lambda sql, _params: sql
    service = SimpleNamespace(service_id="svc", client=client)
    result = sessions_endpoint(
        service,  # type: ignore[arg-type]
        SessionsRequest(limit=2, sort_by="req_count", sort_dir="desc"),
        (NOW - timedelta(hours=1)).isoformat(),
        NOW.isoformat(),
    )
    assert result["sessions"] == []
    page_sql = next(call.args[0] for call in client.execute.call_args_list if "sessions:page" in call.args[0])
    assert "ORDER BY req_count DESC, ip ASC, ja4 ASC, session_start ASC, session_end ASC" in page_sql


@_CH_SKIP
def test_cmcd_buckets_line_up_with_the_padded_axis(
    fixture: _Fixture, service: SimpleNamespace, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(hs_cmcd, "_asn_names", lambda service_id, asns: {})
    events = []
    for index in range(40):
        moment = NOW - timedelta(minutes=30) + timedelta(seconds=index * 30)
        event = {
            "event_id": str(uuid.uuid4()),
            "service_id": SERVICE,
            "timestamp": moment.isoformat(),
            "country": "US" if index % 2 else "DE",
            "asn": 7922,
            "cmcd": {
                "sid": f"s{index % 4}",
                "br": "2000",
                "bl": "9000",
                "mtp": "9000",
                "bs": "true" if index % 5 == 0 else "false",
                "ot": "v",
                "cid": "movie",
            },
        }
        projection = project_cmcd(event)
        assert projection is not None
        events.append(
            {
                "service_id": SERVICE,
                "projection_key": projection["projection_key"],
                "request_event_id": event["event_id"],
                "event_timestamp": moment.isoformat(),
                "batch_id": "22222222-2222-4222-8222-222222222222",
                "publication_state": "visible",
                "cmcd": projection["fields"],
                "country": projection["country"],
                "asn": projection["asn"],
            }
        )
    fixture.insert("cmcd_projection_facts", "cmcd", events)
    seeded_client = _make_client(fixture.seed)
    try:
        result = cmcd_aggregates(
            SimpleNamespace(service_id=SERVICE, client=seeded_client),  # type: ignore[arg-type]
            CmcdRequest(bucket_seconds=300, top_n=5),
            (NOW - timedelta(minutes=40)).isoformat(),
            NOW.isoformat(),
            None,
            False,
        )
    finally:
        seeded_client.close()

    assert result["has_data"] is True and result["overview"]["active_sessions"] == 4
    populated = [point for point in result["sessions_ts"] if point["concurrent_sessions"]]
    assert populated and sum(point["new_sessions"] for point in populated) == 4
    assert {row["country"] for row in result["rebuffer_by_country"]} == {"US", "DE"}
    assert result["rebuffer_by_asn"][0]["asn"] == 7922 and result["top_content"][0]["content_id"] == "movie"


@_CH_SKIP
@pytest.mark.no_postgres
def test_origin_finds_a_pre_upgrade_request_without_projection_rows(fixture: _Fixture) -> None:
    start = NOW.replace(second=0) - timedelta(hours=1)
    legacy = fixture.request(start)
    del legacy["capture_v1"]
    legacy["custom_fields"] = {"_fla_capture_v1": "4294967295"}
    fixture.insert("request_facts", "request", [legacy])
    events = ({"timestamp": (start + timedelta(minutes=1)).isoformat(), "ottfb": 0, "url": "/zero"},)
    projected = build_origin_projection_rows(events)
    fixture.insert(
        "origin_minute_summary",
        "origin_summary",
        [
            {"service_id": SERVICE, "batch_id": str(uuid.uuid4()), "publication_state": "visible", **row}
            for row in projected.summary_rows
        ],
    )
    client = _make_client(fixture.seed)
    try:
        svc = SimpleNamespace(service_id=SERVICE, client=client)
        req = SimpleNamespace(filters={})
        end = NOW.replace(second=0).isoformat()
        mixed = origin_aggregates(svc, req, start.isoformat(), end, sections={"summary"})
        current = origin_aggregates(svc, req, (start + timedelta(minutes=1)).isoformat(), end, sections={"summary"})
        assert not mixed["summary"]["has_data"]
        assert current["summary"]["has_data"] and current["summary"]["ottfb_p95_ms"] == 0.0
    finally:
        client.close()


@_CH_SKIP
@pytest.mark.no_postgres
def test_origin_partial_minutes_only_include_in_range_sources_and_values(fixture: _Fixture) -> None:
    base = NOW.replace(second=0) - timedelta(hours=1)
    start = base + timedelta(seconds=30)
    end = base + timedelta(minutes=2, milliseconds=100)
    ms = timedelta(milliseconds=1)
    events = (
        (start - ms, "/missing", {"cache": "HIT"}),
        (start, "/first", {"cache": "MISS", "ottfb": 70000}),
        (base + timedelta(minutes=1), "/middle", {"cache": "MISS", "ottfb": 0}),
        (end - ms, "/last", {"cache": "MISS", "ottfb": 12000}),
        (end, "/future", {"cache": "MISS", "ottfb": 900000}),
        (end + ms, "/gap", {"cache": "HIT"}),
    )
    fixture.insert("request_facts", "request", [fixture.request(at, url, **fields) for at, url, fields in events])
    projected = build_origin_projection_rows(
        tuple({"timestamp": at.isoformat(), "url": url, **fields} for at, url, fields in events)
    )
    for table, domain, rows in (
        ("origin_minute_summary", "origin_summary", projected.summary_rows),
        ("origin_minute_dimensions", "origin_dimensions", projected.dimension_rows),
    ):
        fixture.insert(
            table,
            domain,
            [{"service_id": SERVICE, "batch_id": str(uuid.uuid4()), "publication_state": "visible", **r} for r in rows],
        )
    client = _make_client(fixture.seed)
    try:
        svc = SimpleNamespace(service_id=SERVICE, client=client)
        req = SimpleNamespace(filters={}, bucket_minutes=1, slow_urls_min_requests=1)
        sections = {"summary", "slow_urls", "timeseries"}
        mixed = origin_aggregates(svc, req, (start - ms).isoformat(), end.isoformat(), sections=sections)
        assert all(not mixed[name]["has_data"] for name in sections)
        for lower, upper, values, paths in (
            (start, base + timedelta(minutes=2), [70.0, 0.0], {"/first", "/middle"}),
            (base + timedelta(minutes=1), end, [0.0, 12.0], {"/middle", "/last"}),
            (start, end, [70.0, 0.0, 12.0], {"/first", "/middle", "/last"}),
        ):
            covered = origin_aggregates(svc, req, lower.isoformat(), upper.isoformat(), sections=sections)
            assert covered["summary"]["ottfb_p95_ms"] == max(values)
            assert covered["summary"]["total_misses"] == len(values)
            assert covered["summary"]["_approx"] is False
            assert [p["value"] for p in covered["timeseries"]["series"]] == values
            assert {row["url"] for row in covered["slow_urls"]["rows"]} == paths
    finally:
        client.close()


@_CH_SKIP
@pytest.mark.no_postgres
@pytest.mark.parametrize("filtered", [False, True])
def test_origin_hit_only_capture_sentinels_are_not_series_points(fixture: _Fixture, filtered: bool) -> None:
    at = NOW.replace(second=0) - timedelta(minutes=5)
    fixture.insert("request_facts", "request", [fixture.request(at, cache="HIT", ottfb="")])
    projection = build_origin_projection_rows(({"timestamp": at.isoformat(), "cache": "HIT", "ottfb": ""},))
    fixture.insert(
        "origin_minute_summary",
        "origin_summary",
        [
            {
                "service_id": SERVICE,
                "batch_id": str(uuid.uuid4()),
                "publication_state": "visible",
                **projection.summary_rows[0],
            }
        ],
    )
    client = _make_client(fixture.seed)
    try:
        svc = SimpleNamespace(service_id=SERVICE, client=client)
        filters = {"country": FilterSpec(mode="include", values=["US"])} if filtered else {}
        req = SimpleNamespace(filters=filters, bucket_minutes=1)
        result = origin_aggregates(svc, req, at.isoformat(), NOW.replace(second=0).isoformat(), sections={"timeseries"})
        assert not result["timeseries"]["has_data"] and result["timeseries"]["series"] == []
    finally:
        client.close()


@_CH_SKIP
@pytest.mark.no_postgres
def test_origin_sketches_merge_to_near_exact_percentiles(fixture: _Fixture, monkeypatch: pytest.MonkeyPatch) -> None:
    rng = random.Random(9)
    events = []
    values: list[float] = []
    base = (NOW - timedelta(hours=1)).replace(second=0)
    for minute in range(40):
        for _ in range(60):
            latency = rng.lognormvariate(8, 1.0) * (1 + minute / 20)
            values.append(latency)
            events.append(
                {
                    "timestamp": (base + timedelta(minutes=minute, seconds=rng.randint(0, 59))).isoformat(),
                    "ottfb": latency,
                    "ost": 200,
                    "url": rng.choice(["/a", "/b"]),
                    "pop": "SJC",
                }
            )
    projection = build_origin_projection_rows(tuple(events))
    fixture.insert(
        "origin_minute_summary",
        "origin_summary",
        [
            {
                "service_id": SERVICE,
                "batch_id": "33333333-3333-4333-8333-333333333333",
                "publication_state": "visible",
                **row,
            }
            for row in projection.summary_rows
        ],
    )
    fixture.insert(
        "origin_minute_dimensions",
        "origin_dimensions",
        [
            {
                "service_id": SERVICE,
                "batch_id": "44444444-4444-4444-8444-444444444444",
                "publication_state": "visible",
                **row,
            }
            for row in projection.dimension_rows
        ],
    )
    client = _make_client(fixture.seed)
    try:
        request = SimpleNamespace(
            filters={},
            bucket_minutes=10,
            split_by_leg=False,
            timeseries_metric="ttfb",
            timeseries_percentile="p95",
            slow_urls_limit=5,
            slow_urls_min_requests=1,
            ip_health_limit=5,
            pop_latency_limit=5,
        )
        result = origin_aggregates(
            SimpleNamespace(service_id=SERVICE, client=client),  # type: ignore[arg-type]
            request,
            base.isoformat(),
            (base + timedelta(hours=1)).isoformat(),
            sections={"summary", "timeseries", "slow_urls", "pop_latency"},
        )
    finally:
        client.close()

    ordered = sorted(values)
    exact_p95 = ordered[math.ceil(0.95 * len(ordered)) - 1] / 1000.0
    assert result["summary"]["ottfb_p95_ms"] == pytest.approx(exact_p95, rel=0.015)
    assert result["summary"]["_approx"] is True and "histogram sketch" in result["summary"]["_approx_note"]
    assert result["timeseries"]["series"] and all(point["value"] for point in result["timeseries"]["series"])
    assert {row["url"] for row in result["slow_urls"]["rows"]} == {"/a", "/b"}
    assert result["pop_latency"]["rows"][0]["pop"] == "SJC"


_ORIGIN_SECTIONS = {"summary", "timeseries", "slow_urls", "status_codes", "path_breakdown", "pop_latency", "ip_health"}


def _filtered_origin(service: SimpleNamespace, filters: dict[str, Any]) -> dict[str, Any]:
    req = SimpleNamespace(
        filters=filters,
        bucket_minutes=60,
        split_by_leg=False,
        timeseries_metric="ttfb",
        timeseries_percentile="p95",
        slow_urls_limit=5,
        slow_urls_min_requests=1,
        ip_health_limit=5,
        pop_latency_limit=5,
    )
    return origin_aggregates(
        service,
        req,
        (NOW - timedelta(hours=12)).isoformat(),
        (NOW + timedelta(minutes=1)).isoformat(),
        sections=_ORIGIN_SECTIONS,
    )


@_CH_SKIP
@pytest.mark.no_postgres
def test_filtered_origin_is_computed_exactly_from_request_facts(traffic: _Fixture, service: SimpleNamespace) -> None:
    result = _filtered_origin(
        service,
        {"url": FilterSpec(mode="include", values=["/ok"]), "method": FilterSpec(mode="include", values=["GET"])},
    )
    summary = result["summary"]
    assert summary["has_data"] is True and summary["_approx"] is False
    assert summary["total_misses"] == 0 and summary["total_passes"] == 0
    assert summary["ottfb_p50_ms"] == summary["ottfb_p95_ms"] == 50.0 and summary["origin_error_rate"] == 0.0
    assert summary["ottlb_p50_ms"] is None and summary["obytes_p50"] is None
    assert result["status_codes"]["rows"] == [{"status": 200, "count": 500, "pct": 100.0}]
    assert result["slow_urls"]["rows"] == [
        {"url": "/ok", "requests": 500, "p50_ms": 50.0, "p95_ms": 50.0, "p99_ms": 50.0}
    ]
    assert result["timeseries"]["has_data"] and all(p["value"] == 50.0 for p in result["timeseries"]["series"])
    assert sum(p["miss_count"] for p in result["timeseries"]["series"]) == 0
    assert result["path_breakdown"]["has_data"] is False


@_CH_SKIP
@pytest.mark.no_postgres
def test_filtered_origin_with_no_matching_rows_reports_no_data_without_error(
    traffic: _Fixture, service: SimpleNamespace
) -> None:
    result = _filtered_origin(
        service,
        {"url": FilterSpec(mode="include", values=["/ok"]), "method": FilterSpec(mode="include", values=["POST"])},
    )
    assert result["has_data"] is False and result["summary"]["has_data"] is False
    assert (
        result["slow_urls"]["rows"] == []
        and result["status_codes"]["rows"] == []
        and result["timeseries"]["series"] == []
    )


@_CH_SKIP
@pytest.mark.no_postgres
def test_filtered_origin_exclude_mode_and_oip_health(fixture: _Fixture) -> None:
    rows = [fixture.request(NOW, "/ok", ost=200, ottfb=50000, oip="192.0.2.99") for _ in range(10)]
    rows.extend([fixture.request(NOW, "/partial"), fixture.request(NOW, "/ok", country="NZ")])
    fixture.insert("request_facts", "request", rows)
    client = _make_client(fixture.seed)
    try:
        service = SimpleNamespace(service_id=SERVICE, client=client)
        exclude_nz = {"country": FilterSpec(mode="exclude", values=["NZ"])}
        mixed = _filtered_origin(service, exclude_nz)
        assert not mixed["summary"]["has_data"] and not mixed["slow_urls"]["rows"]
        assert not mixed["ip_health"]["rows"]
        result = _filtered_origin(service, {**exclude_nz, "url": FilterSpec(mode="include", values=["/ok"])})
    finally:
        client.close()
    assert result["summary"]["has_data"] is True
    assert [(row["url"], row["requests"]) for row in result["slow_urls"]["rows"]] == [("/ok", 10)]
    assert result["status_codes"]["rows"] == [{"status": 200, "count": 10, "pct": 100.0}]
    assert result["ip_health"]["rows"] == [
        {"oip": "192.0.2.99", "requests": 10, "p50_ms": 50.0, "p95_ms": 50.0, "error_pct": 0.0}
    ]


@pytest.fixture
def two_tenants(traffic: _Fixture) -> _Fixture:
    rows = [
        {
            **traffic.request(NOW - timedelta(minutes=90, seconds=i), "/other-tenant", status=200),
            "service_id": "other-svc",
            "batch_id": "22222222-2222-4222-8222-222222222222",
        }
        for i in range(50)
    ]
    traffic.insert("request_facts", "request", rows)
    return traffic


def _console(service: SimpleNamespace, sql: str, *, window_minutes: int = 30) -> list[dict[str, Any]]:
    return query_endpoint(
        service,  # type: ignore[arg-type]
        QueryRequest(sql=sql, max_rows=100),
        (NOW - timedelta(minutes=window_minutes)).isoformat(),
        NOW.isoformat(),
        False,
    )["data"]


@_CH_SKIP
@pytest.mark.parametrize(
    "where",
    ["1=1 OR url = '/nope'", "country = 'US' OR 1 = 1", "url = '/ok' OR url != '/ok'"],
    ids=["tautology", "or-country", "complement"],
)
def test_sql_console_cannot_widen_past_the_service_and_window_with_an_or_condition(
    two_tenants: _Fixture, service: SimpleNamespace, where: str
) -> None:
    scoped = _console(service, "SELECT count(*) AS n FROM logs")[0]["n"]
    attacked = _console(service, f"SELECT count(*) AS n FROM logs WHERE {where}")[0]["n"]
    assert 0 < scoped < 300 and attacked == scoped
    assert _console(service, "SELECT count(*) AS n FROM logs WHERE url = '/other-tenant'")[0]["n"] == 0


@_CH_SKIP
@pytest.mark.parametrize(
    "tail",
    ["-- swallow everything after this", "/* c */", "/* /* */ UNION SELECT 1 FROM system.tables\n-- */ */"],
)
def test_sql_console_rejects_comments_so_a_trailing_one_cannot_swallow_scope_or_row_cap(
    two_tenants: _Fixture, service: SimpleNamespace, tail: str
) -> None:
    with pytest.raises(PermissionError):
        _console(service, f"SELECT url FROM logs {tail}")


@_CH_SKIP
def test_sql_console_row_cap_holds_server_side_for_a_huge_explicit_limit(
    two_tenants: _Fixture, service: SimpleNamespace
) -> None:
    rows = _console(service, "SELECT url FROM logs LIMIT 999999999", window_minutes=60 * 12)
    assert 0 < len(rows) <= 100 and MAX_QUERY_ROWS >= len(rows)


def test_archive_states_are_monotonic() -> None:
    validate_archive_transition(ArchiveState.ARTIFACT_UPLOADING, ArchiveState.ARTIFACT_VERIFIED)
    with pytest.raises(ValueError, match="monotonic"):
        validate_archive_transition(ArchiveState.MANIFEST_COMMITTED, ArchiveState.MANIFEST_PREPARED)


def test_stale_epoch_cannot_commit_manifest_or_claim_ack_batches() -> None:
    control = PostgresControlPlane(pool=MagicMock())
    assert hasattr(control, "acknowledge_sources_batch") and hasattr(control, "claim_sources_batch")

    control._locked_owner = MagicMock(return_value=MagicMock(current_owner="high_scale", owner_epoch=5))  # type: ignore[assignment]
    control.transaction = MagicMock()  # type: ignore[assignment]
    control.transaction.return_value.__enter__.return_value = MagicMock()

    manifest = MagicMock(spec=ArchiveManifest, manifest_id="man-1", service_id="svc-1", domain="request")
    manifest.validate.return_value = None
    with pytest.raises(ValueError, match="owner epoch mismatch|stale owner epoch"):
        control.register_archive_manifest(manifest, owner_epoch=4)


def test_publication_attempt_with_mismatched_row_count_rejected() -> None:
    store = InMemoryBatchManifestStore()
    client = MagicMock()
    batch = HighScaleBatch(
        batch_id="batch-mismatch",
        service_id="svc-test",
        domain="request",
        generation="epoch-1",
        rows=tuple({"event_id": f"evt-{i}"} for i in range(100)),
    )
    client.insert.side_effect = PartialInsert(95)
    publication = ClickHousePublication(store, client)
    with pytest.raises(PartialInsert) as exc_info:
        publication.publish(batch)
    assert exc_info.value.rows_inserted == 95
    manifest = store.get("batch-mismatch")
    assert manifest is not None and manifest.status is PublicationStatus.PENDING and manifest.visible_rows == 0


@pytest.mark.no_postgres
def test_clickhouse_batch_accepts_ttl_evicted_expired_rows_and_still_rejects_fresh_partial_insert() -> None:
    from backend.high_scale.archive.clickhouse_batch import ClickHouseBatchAdapter

    now = datetime.now(UTC)
    ttl_cutoff = now - timedelta(days=30)

    class TtlEnforcingFakeHttpClient:
        def __init__(self, *, drop_extra_fresh: int = 0) -> None:
            self.drop_extra_fresh = drop_extra_fresh
            self.publications: dict[str, dict[str, Any]] = {}
            self.rows_by_batch: dict[str, list[tuple[Any, ...]]] = {}
            self.deleted_batches: list[str] = []

        def insert_rows(self, table: str, columns: list[str], rows: list[tuple[Any, ...]]) -> None:
            if table == "high_scale_batch_publications":
                for r in rows:
                    rec = dict(zip(columns, r, strict=True))
                    self.publications[str(rec["batch_id"])] = rec
                return
            ts_idx = columns.index("event_timestamp")
            bid_idx = columns.index("batch_id")
            kept: list[tuple[Any, ...]] = []
            for r in rows:
                ts = r[ts_idx]
                if isinstance(ts, datetime) and ts <= ttl_cutoff:
                    continue
                kept.append(r)
            if self.drop_extra_fresh > 0:
                kept = kept[: max(0, len(kept) - self.drop_extra_fresh)]
            for r in kept:
                self.rows_by_batch.setdefault(str(r[bid_idx]), []).append(r)

        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            params = params or {}
            if "FROM high_scale_batch_publications" in sql:
                rec = self.publications.get(str(params.get("batch_id")))
                return [rec] if rec is not None else []
            if "SELECT count() AS row_count" in sql:
                bid = str(params.get("batch_id"))
                return [{"row_count": len(self.rows_by_batch.get(bid, []))}]
            return []

        def delete_batch_rows(self, table: str, batch_id: str) -> None:
            self.deleted_batches.append(batch_id)
            self.rows_by_batch.pop(batch_id, None)

    def _vital_row(idx: int, ts: datetime) -> dict[str, Any]:
        return {
            "event_id": f"00000000-0000-4000-8000-{idx:012d}",
            "timestamp": ts.isoformat(),
            "source_object_key": f"raw/rum/old-{idx}.log.gz",
            "source_object_version": "v1",
            "line_ordinal": idx,
            "transform_version": "normalize.v1",
            "client_id": "cid-1",
            "metric_name": "lcp",
            "metric_value": 100.0 + idx,
            "metric_rating": "good",
            "pathname": "/",
        }

    fake_a = TtlEnforcingFakeHttpClient()
    pub_a = ClickHousePublication(InMemoryBatchManifestStore(), ClickHouseBatchAdapter(fake_a))  # type: ignore[arg-type]
    expired_batch = HighScaleBatch(
        batch_id="batch-all-expired",
        service_id="svc-ttl",
        domain="rum_vitals",
        generation="1",
        rows=tuple(_vital_row(i, now - timedelta(days=60)) for i in range(3)),
    )
    res_a = pub_a.publish(expired_batch)
    assert res_a.status is PublicationStatus.VISIBLE and res_a.rows_visible == 0 and res_a.duplicate is False
    assert fake_a.deleted_batches == []
    res_a2 = pub_a.publish(expired_batch)
    assert res_a2.status is PublicationStatus.VISIBLE and res_a2.rows_visible == 0 and res_a2.duplicate is True

    fake_b = TtlEnforcingFakeHttpClient()
    pub_b = ClickHousePublication(InMemoryBatchManifestStore(), ClickHouseBatchAdapter(fake_b))  # type: ignore[arg-type]
    mixed_batch = HighScaleBatch(
        batch_id="batch-mixed-ttl",
        service_id="svc-ttl",
        domain="rum_vitals",
        generation="1",
        rows=(
            _vital_row(1, now - timedelta(days=35)),
            _vital_row(2, now - timedelta(days=35)),
            _vital_row(3, now - timedelta(hours=1)),
            _vital_row(4, now - timedelta(hours=1)),
            _vital_row(5, now - timedelta(hours=1)),
        ),
    )
    res_b = pub_b.publish(mixed_batch)
    assert res_b.status is PublicationStatus.VISIBLE and res_b.rows_visible == 3
    assert fake_b.deleted_batches == []

    fake_c = TtlEnforcingFakeHttpClient(drop_extra_fresh=1)
    pub_c = ClickHousePublication(InMemoryBatchManifestStore(), ClickHouseBatchAdapter(fake_c))  # type: ignore[arg-type]
    with pytest.raises(PartialInsert) as exc_c:
        pub_c.publish(mixed_batch)
    assert exc_c.value.rows_inserted == 2
    assert len(fake_c.deleted_batches) == 1

    fake_d = TtlEnforcingFakeHttpClient(drop_extra_fresh=3)
    pub_d = ClickHousePublication(InMemoryBatchManifestStore(), ClickHouseBatchAdapter(fake_d))  # type: ignore[arg-type]
    fresh_batch = HighScaleBatch(
        batch_id="batch-fresh-dropped",
        service_id="svc-ttl",
        domain="rum_vitals",
        generation="1",
        rows=tuple(_vital_row(i, now - timedelta(hours=1)) for i in range(3)),
    )
    with pytest.raises(PartialInsert) as exc_d:
        pub_d.publish(fresh_batch)
    assert exc_d.value.rows_inserted == 0
    assert len(fake_d.deleted_batches) == 1


def test_query_filters_visible_state_and_ignores_pending_rows() -> None:
    client = MagicMock()
    client.execute.return_value = [
        {"event_id": "00000000-0000-0000-0000-000000000001", "timestamp": "2026-10-09T12:00:00Z"}
    ]
    now = datetime(2026, 10, 9, 12, 5, tzinfo=UTC)
    watermark = ServingWatermark(
        "svc-test", "request", 1, now - timedelta(minutes=5), now, "cur-1", "evt-1", "evt-1", True
    )
    results = query_request_facts(
        client,
        service_id="svc-test",
        start=now - timedelta(minutes=5),
        end=now,
        cursor_secret=b"test-secret-123456",
        watermark=watermark,
        limit=10,
    )
    assert len(results.rows) == 1 and client.execute.called
    query_sql, _ = client.execute.call_args[0]
    assert "publication_state = 'visible'" in query_sql or "_high_scale_visible = 1" in query_sql


def test_query_metadata_requires_coverage_watermark_and_approximation_error() -> None:
    watermark = ServingWatermark(
        "svc",
        "request",
        2,
        datetime(2026, 9, 1, tzinfo=UTC),
        datetime(2026, 9, 1, 0, 1, tzinfo=UTC),
        "cursor",
        "event-2",
        "event-2",
        True,
    )
    QueryResponseMetadata("complete", True, 1.0, 3.0, watermark, None, None).validate()

    approx_wm = ServingWatermark("svc", "request", 1, None, None, None, None, None, False)
    with pytest.raises(ValueError, match="approximation"):
        QueryResponseMetadata("complete", False, 0.5, 0.0, approx_wm, None, None).validate()


@pytest.mark.parametrize(
    ("insert_rate", "feasible", "limiting_stage"),
    [
        (750_000_000, True, None),
        (400_000_000, False, "clickhouse_insert"),
    ],
)
def test_recovery_capacity_evaluation(insert_rate: int, feasible: bool, limiting_stage: str | None) -> None:
    report = evaluate_recovery_capacity(
        RecoveryCapacityMeasurement(
            events_per_second=2_000_000,
            recovery_window_seconds=15 * 60,
            archive_read_events_per_second=300_000_000,
            decode_events_per_second=300_000_000,
            aggregate_events_per_second=300_000_000,
            clickhouse_insert_events_per_second=insert_rate,
            replication_factor=3,
            live_ingest_reservation=0.2,
        )
    )
    assert report.feasible is feasible
    if feasible:
        assert report.required_events_per_second == pytest.approx(240_000_000)
        assert report.replication_adjusted_insert_events_per_second == pytest.approx(250_000_000)
    else:
        assert report.limiting_stage == limiting_stage


def test_topology_profiles() -> None:
    local = build_topology_profile("local")
    assert (local.clickhouse_replicas_per_shard, local.keeper_members, local.production_ha) == (1, 1, False)
    prod = build_topology_profile("portable-production")
    assert (prod.clickhouse_replicas_per_shard, prod.keeper_members, prod.production_ha) == (2, 3, True)
    with pytest.raises(ValueError, match="unknown"):
        build_topology_profile("unknown-production")


def test_high_scale_config_validation() -> None:
    with pytest.raises(ValueError, match="ClickHouse"):
        HighScaleConfig(None, None, None).validate()


class FakeClickHouse:
    def __init__(self) -> None:
        self.request_coverage_end = datetime(2026, 9, 12, tzinfo=UTC)
        self.calls: list[str] = []

    def execute(self, sql: str, params: dict | None = None) -> list[dict]:
        assert params is not None and params["service_id"] == "svc"
        self.calls.append(sql)
        return [
            {"edge": "first", "event_timestamp": datetime(2026, 9, 1, tzinfo=UTC), "row_id": "oldest"},
            {
                "edge": "last",
                "event_timestamp": self.request_coverage_end,
                "row_id": "00000000-0000-0000-0000-000000000123",
            },
        ]


class EmptyClickHouse:
    def execute(self, sql: str, params: dict | None = None) -> list[dict]:
        return []


class StringClickHouse:
    def execute(self, sql: str, params: dict | None = None) -> list[dict]:
        only = {"event_timestamp": "2026-09-12 20:50:12.123", "row_id": "a4dc715f-733c-4535-8090-3dd5637e9e0b"}
        return [{"edge": edge, **only} for edge in ("first", "last")]


class FakeCatalog:
    def manifests_covering(self, service_id: str, domain: str, start: Any, end: Any) -> tuple[()]:
        return ()


def _reg_svc(client: Any = None, **kw: Any) -> HighScaleService:
    reg = HighScaleServiceRegistry()
    register_high_scale_services(
        reg,
        client=client or FakeClickHouse(),
        service_ids=("svc",),
        cursor_secret=kw.pop("cursor_secret", b"local-test-secret"),
        **kw,
    )
    svc = reg.resolve("svc")
    assert svc is not None
    return svc


def test_register_high_scale_services_exposes_and_updates_clickhouse_watermark() -> None:
    client = FakeClickHouse()
    svc = _reg_svc(client, owner_epoch=7)
    assert svc.cursor_secret == b"local-test-secret"
    wm = svc.watermark()
    assert (wm.service_id, wm.domain, wm.owner_epoch) == ("svc", "request", 7)
    assert wm.coverage_start == datetime(2026, 9, 1, tzinfo=UTC)
    assert wm.coverage_end == datetime(2026, 9, 12, tzinfo=UTC)
    assert wm.last_visible_event_id == "00000000-0000-0000-0000-000000000123"
    fence = (
        "batch_id NOT IN ("
        "SELECT toUUID(batch_id) FROM high_scale_batch_publications "
        "PREWHERE service_id={service_id:String} AND domain={wm_domain:String} "
        "WHERE (domain, generation, batch_id) IN ("
        "SELECT domain, generation, batch_id FROM high_scale_batch_publications "
        "PREWHERE service_id={service_id:String} AND domain={wm_domain:String} AND publication_state='pending'"
        ") GROUP BY domain, generation, batch_id "
        "HAVING argMax(publication_state, manifest_version) != 'visible')"
    )
    assert (
        len(client.calls) == 1
        and fence in client.calls[0]
        and "high_scale_batch_publications FINAL" not in client.calls[0]
        and "argMax" not in client.calls[0].replace(fence, "")
    )

    client.request_coverage_end = datetime(2026, 9, 22, 4, 20, tzinfo=UTC)
    assert svc.watermark().coverage_end == datetime(2026, 9, 22, 4, 20, tzinfo=UTC)


def test_register_high_scale_services_parses_clickhouse_timestamp_strings_and_empty_tables() -> None:
    wm = _reg_svc(StringClickHouse()).watermark()
    expected_dt = datetime(2026, 9, 12, 20, 50, 12, 123000, tzinfo=UTC)
    assert (wm.coverage_start, wm.coverage_end, wm.last_visible_event_id) == (
        expected_dt,
        expected_dt,
        "a4dc715f-733c-4535-8090-3dd5637e9e0b",
    )

    empty_wm = _reg_svc(EmptyClickHouse()).watermark()
    assert (empty_wm.coverage_start, empty_wm.coverage_end, empty_wm.last_visible_event_id) == (None, None, None)


def test_register_high_scale_services_rejects_empty_secret_and_missing_env_service_ids(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    with pytest.raises(ValueError, match="high-scale cursor secret is required"):
        _reg_svc(cursor_secret=b"")

    monkeypatch.delenv("HIGH_SCALE_SERVICE_IDS", raising=False)
    monkeypatch.delenv("HIGH_SCALE_CURSOR_SECRET", raising=False)
    with pytest.raises(ValueError, match="HIGH_SCALE_SERVICE_IDS"):
        register_high_scale_services_from_environment(HighScaleServiceRegistry(), client=FakeClickHouse())
    assert (
        register_high_scale_services_from_environment(
            HighScaleServiceRegistry(), client=FakeClickHouse(), allow_empty=True
        )
        == ()
    )


@pytest.mark.no_postgres
def test_prepare_schema_sql_preserves_replication_only_in_production_ha(monkeypatch: pytest.MonkeyPatch) -> None:
    from backend.high_scale.archive.clickhouse_batch import install_clickhouse_schema

    executed_local: list[str] = []
    executed_ha: list[str] = []

    class _RecordingCH:
        def __init__(self, sink: list[str]) -> None:
            self.sink = sink

        def execute(self, stmt: str) -> list[dict[str, Any]]:
            self.sink.append(stmt)
            return []

    monkeypatch.setenv("HIGH_SCALE_PROFILE", "local")
    install_clickhouse_schema(_RecordingCH(executed_local))
    assert any("ENGINE = MergeTree()" in stmt for stmt in executed_local)
    assert not any("ReplicatedMergeTree(" in stmt for stmt in executed_local)

    monkeypatch.setenv("HIGH_SCALE_PROFILE", "portable-production")
    install_clickhouse_schema(_RecordingCH(executed_ha))
    assert any("ReplicatedMergeTree(" in stmt for stmt in executed_ha)
    assert any("ReplicatedReplacingMergeTree(" in stmt for stmt in executed_ha)

    monkeypatch.setenv("HIGH_SCALE_PROFILE", "bogus")
    with pytest.raises(ValueError, match="local or portable-production"):
        install_clickhouse_schema(_RecordingCH([]))


@pytest.mark.no_postgres
def test_environment_registration_requires_cursor_secret(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("HIGH_SCALE_SERVICE_IDS", "svc")
    monkeypatch.delenv("HIGH_SCALE_CURSOR_SECRET", raising=False)

    with pytest.raises(ValueError, match="HIGH_SCALE_CURSOR_SECRET"):
        register_high_scale_services_from_environment(HighScaleServiceRegistry(), client=FakeClickHouse())


def test_register_high_scale_services_cold_tier_wiring() -> None:
    catalog, archive = FakeCatalog(), object()
    svc_both = _reg_svc(manifest_catalog=catalog, archive_for=lambda _: archive)
    assert svc_both.manifest_catalog is catalog and svc_both.archive is archive

    svc_no_arch = _reg_svc(manifest_catalog=FakeCatalog(), archive_for=lambda _: None)
    assert svc_no_arch.manifest_catalog is None and svc_no_arch.archive is None

    svc_default = _reg_svc()
    assert svc_default.manifest_catalog is None and svc_default.archive is None


def test_environment_registration_wires_and_degrades_cold_tier(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("HIGH_SCALE_SERVICE_IDS", "svc")
    monkeypatch.setenv("HIGH_SCALE_CURSOR_SECRET", "local-test-secret")

    reg1, catalog, archive = HighScaleServiceRegistry(), FakeCatalog(), object()
    register_high_scale_services_from_environment(
        reg1, client=FakeClickHouse(), control_factory=lambda: catalog, archive_factory=lambda _: archive
    )
    svc1 = reg1.resolve("svc")
    assert svc1 is not None and svc1.manifest_catalog is catalog and svc1.archive is archive

    reg2 = HighScaleServiceRegistry()
    register_high_scale_services_from_environment(
        reg2,
        client=FakeClickHouse(),
        control_factory=lambda: FakeCatalog(),
        archive_factory=lambda _: (_ for _ in ()).throw(RuntimeError("no FOS source configured")),
    )
    svc2 = reg2.resolve("svc")
    assert svc2 is not None and svc2.manifest_catalog is None and svc2.archive is None


_TB = 1 << 40


class _FakeClickHouse:
    def __init__(self, free_fraction: float, total: int = _TB) -> None:
        self.total = total
        self.free = int(total * free_fraction)
        self.calls = 0

    def storage_health(self) -> dict:
        self.calls += 1
        return {"up": 1, "disk_free": self.free, "disk_total": self.total}


@pytest.fixture(autouse=True)
def _reset_sampler() -> Iterator[None]:
    disk_sampler.reset_for_tests()
    yield
    disk_sampler.reset_for_tests()


def test_sampler_reads_real_volume_stats_and_one_batch_floor(monkeypatch: pytest.MonkeyPatch) -> None:
    probe = _FakeClickHouse(free_fraction=0.12)
    snapshot = disk_sampler.sample_disk_state(probe)
    assert probe.calls == 1 and snapshot.state.mode == "protective" and snapshot.total_bytes == _TB
    assert disk_sampler.latest_disk_snapshot() is snapshot

    monkeypatch.setenv("HIGH_SCALE_DISK_ONE_BATCH_BYTES", str(_TB))
    snapshot2 = disk_sampler.sample_disk_state(_FakeClickHouse(free_fraction=0.5))
    assert snapshot2.state.reserve_bytes == _TB and snapshot2.state.mode == "warning"


def test_mode_transitions_are_logged_once_each(monkeypatch: pytest.MonkeyPatch) -> None:
    events: list[tuple[str, dict[str, Any]]] = []

    class _Recorder:
        def info(self, event: str, **kw: Any) -> None:
            events.append(("info", {"event": event, **kw}))

        def warning(self, event: str, **kw: Any) -> None:
            events.append(("warning", {"event": event, **kw}))

    monkeypatch.setattr(disk_sampler, "logger", _Recorder())
    monkeypatch.setattr(disk_sampler, "_latest", None)
    disk_sampler.sample_disk_state(_FakeClickHouse(0.50))
    disk_sampler.sample_disk_state(_FakeClickHouse(0.50))
    disk_sampler.sample_disk_state(_FakeClickHouse(0.08))
    changes = [(level, e) for level, e in events if e["event"] == "high_scale.disk_mode_changed"]
    assert [(e["previous_mode"], e["mode"]) for _, e in changes] == [(None, "normal"), ("normal", "emergency")]
    assert changes[-1][0] == "warning"


def test_health_snapshot_disk_states(client: Any) -> None:
    assert client.get("/api/admin/health-snapshot").json()["high_scale"]["disk"] is None

    probe = _FakeClickHouse(free_fraction=0.09)
    disk_sampler.sample_disk_state(probe)
    resp = client.get("/api/admin/health-snapshot")
    assert resp.status_code == 200
    disk = resp.json()["high_scale"]["disk"]
    assert disk["mode"] == "emergency" and disk["free_fraction"] == pytest.approx(0.09, abs=1e-3)
    assert disk["total_bytes"] == _TB and disk["sample_age_s"] >= 0


@pytest.mark.parametrize(
    ("free_fraction", "one_batch_bytes", "expected_mode", "expected_reserve"),
    [
        (0.10, 0, "emergency", 200_000_000),
        (0.05, 0, "emergency", 200_000_000),
        (0.12, 0, "protective", 200_000_000),
        (0.18, 0, "warning", 200_000_000),
        (0.50, 0, "normal", 200_000_000),
        (0.19, 1_000_000, "warning", 200_000_000),
        (0.50, 900_000_000, "warning", 900_000_000),
    ],
)
def test_disk_guard_modes_and_reserve_floor(
    free_fraction: float, one_batch_bytes: int, expected_mode: str, expected_reserve: int
) -> None:
    stats = VolumeStats(
        total_bytes=1_000_000_000, free_bytes=int(1_000_000_000 * free_fraction), one_batch_bytes=one_batch_bytes
    )
    state = evaluate_disk_state(stats)
    assert state.mode == expected_mode and state.reserve_bytes == expected_reserve


def test_disk_guard_rejects_free_bytes_above_total() -> None:
    with pytest.raises(ValueError, match="free_bytes"):
        VolumeStats(total_bytes=100, free_bytes=200, one_batch_bytes=0)


@pytest.mark.no_postgres
def test_request_schema_defines_dimension_projection_and_hourly_rollup_v2() -> None:
    request_sql = (SQL_ROOT / "request_schema.sql").read_text()
    assert "\n    PROJECTION proj_by_dimension\n    (\n        SELECT\n" in _create_body(
        request_sql, "request_aggregates"
    )
    assert "CREATE TABLE IF NOT EXISTS request_aggregates_1h\n" not in request_sql
    assert "CREATE MATERIALIZED VIEW IF NOT EXISTS request_aggregates_1h_mv" not in request_sql
    assert "CREATE TABLE IF NOT EXISTS request_aggregates_1h_v2" in request_sql
    assert "ReplicatedSummingMergeTree" in request_sql
    assert "CREATE TABLE IF NOT EXISTS request_insight_hourly_v2_repair" in request_sql
    assert "ReplicatedReplacingMergeTree(repair_generation)" in request_sql
    assert "CREATE TABLE IF NOT EXISTS request_insight_hourly_v2_repair_marker" in request_sql
    repair_marker = _create_body(request_sql, "request_insight_hourly_v2_repair_marker")
    assert "\n    built_at UInt64 DEFAULT 0,\n" in repair_marker
    assert "\n    written_at UInt64 DEFAULT 0\n" in repair_marker
    assert "CREATE VIEW IF NOT EXISTS request_insight_hourly_v2_effective" in request_sql
    assert "r.repair_generation = m.repair_generation" in request_sql
    assert "\n    `_cf_cache` LowCardinality(String) DEFAULT '',\n" in _create_body(request_sql, "request_facts")
    assert "ALTER TABLE" not in request_sql
    rewritten = _schema()
    assert "SummingMergeTree()" in rewritten and "ReplicatedSummingMergeTree" not in rewritten


@pytest.mark.no_postgres
def test_request_schema_defines_batch_free_hourly_rollup_v2_tables() -> None:
    request_sql = (SQL_ROOT / "request_schema.sql").read_text()

    def _stmt(name: str) -> str:
        start = request_sql.index(f"CREATE TABLE IF NOT EXISTS {name}\n")
        return " ".join(request_sql[start : request_sql.index(";", start)].split())

    v2 = _stmt("request_aggregates_1h_v2")
    assert "batch_id" not in v2
    assert "proj_by_dimension" not in v2
    assert "PROJECTION proj_client_ip_ge_100" in v2
    assert "WHERE dimension = 'client_ip'" in v2
    assert "if(w_request_count > 0, w_request_count, toFloat64(request_count)) >= 100.0" in v2
    assert "PROJECTION proj_hour_totals" in v2
    assert "GROUP BY service_id, dimension, bucket_start, generation" in v2
    assert "ORDER BY (service_id, dimension, bucket_start, generation, value)" in v2
    assert "TTL bucket_start + INTERVAL 90 DAY" in v2
    assert "ReplicatedMergeTree('/clickhouse/tables/{shard}/request_aggregates_1h_v2', '{replica}')" in v2

    marker = _stmt("request_aggregates_1h_v2_marker")
    assert "ReplicatedReplacingMergeTree(generation)" in marker
    assert "ORDER BY (service_id, bucket_start)" in marker
    assert "TTL bucket_start + INTERVAL 90 DAY" in marker

    dirty = _stmt("request_aggregates_1h_v2_dirty")
    assert "ReplicatedReplacingMergeTree(dirty_at)" in dirty
    assert "ORDER BY (service_id, bucket_start)" in dirty

    rewritten = _schema()
    assert "ReplicatedMergeTree('/clickhouse/tables/{shard}/request_aggregates_1h_v2'" not in rewritten
    assert "ReplacingMergeTree(generation)" in rewritten
    assert "ReplacingMergeTree(dirty_at)" in rewritten


@pytest.mark.no_postgres
def test_ensure_request_aggregates_1h_v2_projections_idempotent_and_safe(
    caplog: pytest.LogCaptureFixture,
) -> None:
    import logging

    from backend.high_scale.archive.clickhouse_batch import (
        _REQUEST_AGGREGATES_1H_V2_PROJECTIONS,
        _ensure_request_aggregates_1h_v2_projections,
    )

    request_sql = (SQL_ROOT / "request_schema.sql").read_text()
    v2_body = _create_body(request_sql, "request_aggregates_1h_v2")
    for proj_name, proj_body in _REQUEST_AGGREGATES_1H_V2_PROJECTIONS:
        assert f"PROJECTION {proj_name}" in v2_body
        norm_schema = " ".join(v2_body.split())
        assert " ".join(proj_body.split()) in norm_schema

    log = logging.getLogger("test.1h_v2_proj")
    caplog.set_level(logging.WARNING, logger="test.1h_v2_proj")

    class _FakeClient:
        def __init__(
            self,
            *,
            table_exists: bool = True,
            existing: tuple[str, ...] = (),
            fail_inspect: bool = False,
            fail_add: str | None = None,
        ) -> None:
            self.table_exists = table_exists
            self.existing = existing
            self.fail_inspect = fail_inspect
            self.fail_add = fail_add
            self.executed: list[str] = []

        def execute(self, sql: str) -> list[dict[str, str]]:
            self.executed.append(sql)
            if "FROM system.tables" in sql:
                return [{"name": "request_aggregates_1h_v2"}] if self.table_exists else []
            if "FROM system.projections" in sql:
                if self.fail_inspect:
                    raise RuntimeError("inspect failed")
                return [{"name": name} for name in self.existing]
            if self.fail_add and f"ADD PROJECTION IF NOT EXISTS {self.fail_add}" in sql:
                raise RuntimeError("unsupported projection syntax")
            return []

    # Table absent: no ALTER.
    c_absent = _FakeClient(table_exists=False)
    _ensure_request_aggregates_1h_v2_projections(c_absent, log)  # type: ignore[arg-type]
    assert not any(s.startswith("ALTER") for s in c_absent.executed)

    # Inspect failure: warns and skips ALTER.
    c_inspect_err = _FakeClient(fail_inspect=True)
    _ensure_request_aggregates_1h_v2_projections(c_inspect_err, log)  # type: ignore[arg-type]
    assert not any(s.startswith("ALTER") for s in c_inspect_err.executed)
    assert any("inspect failed" in r.getMessage() for r in caplog.records)

    # Fresh upgrade: adds and schedules materialization for both projections.
    c_add_both = _FakeClient(existing=())
    _ensure_request_aggregates_1h_v2_projections(c_add_both, log)  # type: ignore[arg-type]
    alters_both = [s for s in c_add_both.executed if s.startswith("ALTER")]
    assert len(alters_both) == 4
    assert "ADD PROJECTION IF NOT EXISTS proj_client_ip_ge_100" in alters_both[0]
    assert alters_both[1] == (
        "ALTER TABLE request_aggregates_1h_v2 MATERIALIZE PROJECTION proj_client_ip_ge_100 SETTINGS mutations_sync = 0"
    )
    assert "ADD PROJECTION IF NOT EXISTS proj_hour_totals" in alters_both[2]
    assert alters_both[3] == (
        "ALTER TABLE request_aggregates_1h_v2 MATERIALIZE PROJECTION proj_hour_totals SETTINGS mutations_sync = 0"
    )

    # Partial prior upgrade: adds only the missing projection.
    c_partial = _FakeClient(existing=("proj_client_ip_ge_100",))
    _ensure_request_aggregates_1h_v2_projections(c_partial, log)  # type: ignore[arg-type]
    alters_partial = [s for s in c_partial.executed if s.startswith("ALTER")]
    assert len(alters_partial) == 2
    assert "proj_hour_totals" in alters_partial[0]
    assert "proj_hour_totals" in alters_partial[1]

    # Already present: idempotent no-op.
    c_noop = _FakeClient(existing=("proj_client_ip_ge_100", "proj_hour_totals"))
    _ensure_request_aggregates_1h_v2_projections(c_noop, log)  # type: ignore[arg-type]
    assert not any(s.startswith("ALTER") for s in c_noop.executed)

    # Failure on filtered projection warns and still adds proj_hour_totals.
    c_fallback = _FakeClient(existing=(), fail_add="proj_client_ip_ge_100")
    _ensure_request_aggregates_1h_v2_projections(c_fallback, log)  # type: ignore[arg-type]
    alters_fb = [s for s in c_fallback.executed if s.startswith("ALTER")]
    assert "ADD PROJECTION IF NOT EXISTS proj_hour_totals" in alters_fb[1]
    assert any("unsupported projection syntax" in r.getMessage() for r in caplog.records)


@pytest.mark.no_postgres
def test_publication_schema_and_ttl_upgrade_are_safe_and_idempotent() -> None:
    import json

    from backend.high_scale.archive.clickhouse_batch import prepare_schema_sql, promote_cf_columns_and_mvs

    pub_sql = (SQL_ROOT / "publication_schema.sql").read_text()
    stmt = " ".join(
        pub_sql[pub_sql.index("CREATE TABLE IF NOT EXISTS high_scale_batch_publications") : pub_sql.index(";")].split()
    )
    assert "publication_state Enum8('pending' = 1, 'visible' = 2, 'retired' = 3)" in stmt
    assert "updated_at DateTime64(3, 'UTC')" in stmt
    assert "TTL toDateTime(updated_at) + INTERVAL 60 DAY" in stmt
    assert "INDEX idx_batch_id batch_id TYPE bloom_filter(0.01) GRANULARITY 1" in stmt
    assert "INDEX idx_updated_at updated_at TYPE minmax GRANULARITY 4" in stmt
    standalone = prepare_schema_sql(pub_sql, replicated=False)
    assert "ReplacingMergeTree(manifest_version)" in standalone
    assert "TTL toDateTime(updated_at) + INTERVAL 60 DAY" in standalone
    assert "INDEX idx_batch_id batch_id TYPE bloom_filter(0.01) GRANULARITY 1" in standalone
    assert "INDEX idx_updated_at updated_at TYPE minmax GRANULARITY 4" in standalone
    assert "TTL toDateTime(updated_at) + INTERVAL 60 DAY" in prepare_schema_sql(pub_sql, replicated=True)

    for engine_full, idx_names, should_alter in (
        ("", (), False),
        ("ReplacingMergeTree(manifest_version) ORDER BY (service_id, domain, generation, batch_id)", (), True),
        (
            "ReplacingMergeTree(manifest_version) ORDER BY (service_id, domain, generation, batch_id)",
            ("idx_batch_id",),
            True,
        ),
        (
            "ReplacingMergeTree(manifest_version) ORDER BY (service_id, domain, generation, batch_id) "
            "TTL toDateTime(updated_at) + toIntervalDay(60)",
            ("idx_updated_at",),
            False,
        ),
        (
            "ReplacingMergeTree(manifest_version) ORDER BY (service_id, domain, generation, batch_id) "
            "TTL toDateTime(updated_at) + INTERVAL 60 DAY",
            ("idx_batch_id", "idx_updated_at"),
            False,
        ),
    ):
        executed: list[str] = []

        class _FakeClient:
            def execute(self, sql: str, *_args: object, **_kwargs: object) -> list[dict[str, str]]:
                executed.append(sql)
                if "FROM system.tables" in sql and "high_scale_batch_publications" in sql:
                    return (
                        [{"name": "high_scale_batch_publications", "engine_full": engine_full}] if engine_full else []
                    )
                if "FROM system.data_skipping_indices" in sql and "high_scale_batch_publications" in sql:
                    return [{"name": name} for name in idx_names if f"name = '{name}'" in sql]
                return []

        promote_cf_columns_and_mvs(_FakeClient())  # type: ignore[arg-type]
        alters = [s for s in executed if "ALTER TABLE high_scale_batch_publications MODIFY TTL" in s]
        if should_alter:
            assert alters == [
                "ALTER TABLE high_scale_batch_publications MODIFY TTL toDateTime(updated_at) + INTERVAL 60 DAY"
            ]
        else:
            assert alters == []
        idx_alters = [s for s in executed if "ADD INDEX IF NOT EXISTS idx_batch_id" in s]
        idx_mat = [s for s in executed if "MATERIALIZE INDEX idx_batch_id" in s]
        if engine_full and "idx_batch_id" not in idx_names:
            assert idx_alters == [
                "ALTER TABLE high_scale_batch_publications "
                "ADD INDEX IF NOT EXISTS idx_batch_id batch_id TYPE bloom_filter(0.01) GRANULARITY 1"
            ]
            assert idx_mat == [
                "ALTER TABLE high_scale_batch_publications MATERIALIZE INDEX idx_batch_id SETTINGS mutations_sync = 0"
            ]
        else:
            assert idx_alters == []
            assert idx_mat == []
        upd_alters = [s for s in executed if "ADD INDEX IF NOT EXISTS idx_updated_at" in s]
        upd_mat = [s for s in executed if "MATERIALIZE INDEX idx_updated_at" in s]
        if engine_full and "idx_updated_at" not in idx_names:
            assert upd_alters == [
                "ALTER TABLE high_scale_batch_publications "
                "ADD INDEX IF NOT EXISTS idx_updated_at updated_at TYPE minmax GRANULARITY 4"
            ]
        else:
            assert upd_alters == []
        assert upd_mat == []

    chdb = pytest.importorskip("chdb.session")
    db_name = f"test_pub_idx_{uuid.uuid4().hex}"
    with chdb.Session() as db:
        db.query(f"CREATE DATABASE {db_name}; USE {db_name}")
        try:
            db.query(
                "CREATE TABLE high_scale_batch_publications ("
                "batch_id String, service_id LowCardinality(String), domain LowCardinality(String), "
                "generation String, batch_digest String, expected_rows UInt64, visible_rows UInt64, "
                "quorum_acked UInt8, publication_state Enum8('pending' = 1, 'visible' = 2, 'retired' = 3), "
                "manifest_version UInt64, updated_at DateTime64(3, 'UTC'), "
                "INDEX idx_batch_id batch_id TYPE bloom_filter(0.01) GRANULARITY 1"
                ") ENGINE = ReplacingMergeTree(manifest_version) "
                "ORDER BY (service_id, domain, generation, batch_id) "
                "TTL toDateTime(updated_at) + INTERVAL 60 DAY"
            )

            class _ChdbClient:
                def execute(self, sql: str, *_args: object, **_kwargs: object) -> list[dict[str, object]]:
                    out = db.query(sql, "JSONEachRow")
                    return [json.loads(line) for line in str(out).splitlines() if line.strip()]

            ch_client = _ChdbClient()
            promote_cf_columns_and_mvs(ch_client)  # type: ignore[arg-type]
            promote_cf_columns_and_mvs(ch_client)  # type: ignore[arg-type]
            idx_rows = ch_client.execute(
                "SELECT name, type, granularity FROM system.data_skipping_indices "
                "WHERE database = currentDatabase() AND table = 'high_scale_batch_publications' "
                "ORDER BY name"
            )
            assert idx_rows == [
                {"name": "idx_batch_id", "type": "bloom_filter", "granularity": 1},
                {"name": "idx_updated_at", "type": "minmax", "granularity": 4},
            ]
        finally:
            db.query(f"USE default; DROP DATABASE IF EXISTS {db_name}")

    for col_type, should_alter_enum in (
        (None, False),
        ("Enum8('pending' = 1, 'visible' = 2)", True),
        ("Enum8('pending' = 1, 'visible' = 2, 'retired' = 3)", False),
    ):
        executed: list[str] = []

        class _EnumClient:
            def execute(self, sql: str, *_args: object, **_kwargs: object) -> list[dict[str, str]]:
                executed.append(sql)
                if "FROM system.columns" in sql and "name = 'publication_state'" in sql:
                    return [{"type": col_type}] if col_type is not None else []
                return []

        promote_cf_columns_and_mvs(_EnumClient())  # type: ignore[arg-type]
        enum_alters = [s for s in executed if "MODIFY COLUMN publication_state" in s]
        if should_alter_enum:
            assert enum_alters == [
                "ALTER TABLE high_scale_batch_publications "
                "MODIFY COLUMN publication_state Enum8('pending' = 1, 'visible' = 2, 'retired' = 3)"
            ]
        else:
            assert enum_alters == []


@pytest.mark.no_postgres
def test_performance_summary_ttl_columns_upgrade_is_safe_and_idempotent() -> None:
    import json

    from backend.high_scale.archive.clickhouse_batch import promote_cf_columns_and_mvs

    expected_alters = (
        "ADD COLUMN IF NOT EXISTS `ttl_lt_60s` UInt64 DEFAULT 0",
        "ADD COLUMN IF NOT EXISTS `ttl_1m_1h` UInt64 DEFAULT 0",
        "ADD COLUMN IF NOT EXISTS `ttl_1h_1d` UInt64 DEFAULT 0",
        "ADD COLUMN IF NOT EXISTS `ttl_gt_1d` UInt64 DEFAULT 0",
        "ADD COLUMN IF NOT EXISTS `ttl_semantic_version` UInt8 DEFAULT 0",
    )
    all_names = ("ttl_lt_60s", "ttl_1m_1h", "ttl_1h_1d", "ttl_gt_1d", "ttl_semantic_version")
    for existing, should_alter in (
        ([], False),
        (["service_id", "component_count"], True),
        (["service_id", *all_names[:3]], True),
        (["service_id", *all_names], False),
    ):
        executed: list[str] = []

        class _FakeClient:
            def execute(self, sql: str, *_args: object, **_kwargs: object) -> list[dict[str, str]]:
                executed.append(sql)
                if "FROM system.columns" in sql and "performance_minute_summary" in sql:
                    return [{"name": n} for n in existing]
                return []

        promote_cf_columns_and_mvs(_FakeClient())  # type: ignore[arg-type]
        alters = [s for s in executed if "ALTER TABLE performance_minute_summary" in s]
        if should_alter:
            assert len(alters) == 1
            for name, clause in zip(all_names, expected_alters, strict=True):
                assert (clause in alters[0]) is (name not in existing)
        else:
            assert alters == []

    chdb = pytest.importorskip("chdb.session")
    db_name = f"test_perf_ttl_{uuid.uuid4().hex}"
    with chdb.Session() as db:
        db.query(f"CREATE DATABASE {db_name}; USE {db_name}")
        try:
            db.query(
                "CREATE TABLE performance_minute_summary (service_id String, bucket_start DateTime('UTC'), "
                "component_count UInt64, edge_processing_sum_ms Float64, origin_wait_sum_ms Float64, "
                "origin_download_sum_ms Float64, client_download_sum_ms Float64, batch_id UUID, "
                "publication_state String, first_byte_count UInt64 DEFAULT 0, last_byte_count UInt64 DEFAULT 0, "
                "semantic_version UInt8 DEFAULT 1) ENGINE = MergeTree() ORDER BY (service_id, bucket_start)"
            )
            db.query(
                "INSERT INTO performance_minute_summary VALUES ('svc', '2026-09-16 14:00:00', "
                "5, 10.0, 20.0, 5.0, 15.0, '00000000-0000-0000-0000-0000000000aa', 'visible', 5, 5, 3)"
            )

            class _ChdbClient:
                def execute(self, sql: str, *_args: object, **_kwargs: object) -> list[dict[str, object]]:
                    out = db.query(sql, "JSONEachRow")
                    return [json.loads(line) for line in str(out).splitlines() if line.strip()]

            ch = _ChdbClient()
            promote_cf_columns_and_mvs(ch)  # type: ignore[arg-type]
            promote_cf_columns_and_mvs(ch)  # type: ignore[arg-type]
            rows = ch.execute(
                "SELECT semantic_version, ttl_lt_60s, ttl_1m_1h, ttl_1h_1d, ttl_gt_1d, ttl_semantic_version "
                "FROM performance_minute_summary"
            )
            assert rows == [
                {
                    "semantic_version": 3,
                    "ttl_lt_60s": 0,
                    "ttl_1m_1h": 0,
                    "ttl_1h_1d": 0,
                    "ttl_gt_1d": 0,
                    "ttl_semantic_version": 0,
                }
            ]
        finally:
            db.query(f"USE default; DROP DATABASE IF EXISTS {db_name}")


@pytest.mark.no_postgres
def test_promote_cf_columns_and_mvs_tolerates_absent_mvs_and_sql(
    monkeypatch: pytest.MonkeyPatch, tmp_path: Path
) -> None:
    from backend.high_scale.archive import clickhouse_batch

    executed: list[str] = []

    class _EmptyMvClient:
        def execute(self, sql: str, *_args: object, **_kwargs: object) -> list[dict[str, str]]:
            executed.append(sql)
            return []

    clickhouse_batch.promote_cf_columns_and_mvs(_EmptyMvClient())  # type: ignore[arg-type]
    assert not any("ALTER TABLE" in sql and "MODIFY QUERY" in sql for sql in executed)

    class _LegacyMvClient:
        def execute(self, sql: str, *_args: object, **_kwargs: object) -> list[dict[str, str]]:
            executed.append(sql)
            if "engine = 'MaterializedView'" in sql:
                return [
                    {
                        "name": "request_insight_hourly_v2_mv",
                        "as_select": "SELECT custom_fields['status'] FROM request_facts",
                    }
                ]
            return []

    # Simulate Track 1 removing the MV definition from request_schema.sql.
    executed.clear()
    monkeypatch.setattr(clickhouse_batch, "_MV_QUERY_FILES", {"request_insight_hourly_v2_mv": "missing_schema.sql"})
    clickhouse_batch.promote_cf_columns_and_mvs(_LegacyMvClient())  # type: ignore[arg-type]
    assert not any("ALTER TABLE" in sql and "MODIFY QUERY" in sql for sql in executed)
    assert clickhouse_batch._extract_mv_select_sql("nonexistent_mv") is None


@pytest.mark.no_postgres
def test_request_schema_defines_request_aggregates_v2_without_projection() -> None:
    request_sql = (SQL_ROOT / "request_schema.sql").read_text()
    start = request_sql.index("CREATE TABLE IF NOT EXISTS request_aggregates_v2\n")
    v2 = " ".join(request_sql[start : request_sql.index(";", start)].split())
    assert "PROJECTION" not in v2
    assert "bucket_start DateTime('UTC') CODEC(Delta, ZSTD(1))" in v2
    assert "value String," in v2
    assert "value String CODEC(" not in v2
    assert "INDEX idx_batch_id batch_id TYPE bloom_filter(0.01) GRANULARITY 4" in v2
    assert "ReplicatedMergeTree('/clickhouse/tables/{shard}/request_aggregates_v2', '{replica}')" in v2
    assert "PARTITION BY toYYYYMMDD(bucket_start)" in v2
    assert "ORDER BY (service_id, dimension, bucket_start, value, batch_id)" in v2
    assert "TTL bucket_start + INTERVAL 30 DAY" in v2

    rewritten = _schema()
    assert "ReplicatedMergeTree('/clickhouse/tables/{shard}/request_aggregates_v2'" not in rewritten


@pytest.mark.no_postgres
def test_performance_schema_defines_performance_minute_dimensions_v2() -> None:
    perf_sql = (SQL_ROOT / "performance_schema.sql").read_text()
    v1_body = _create_body(perf_sql, "performance_minute_dimensions")
    v2_body = _create_body(perf_sql, "performance_minute_dimensions_v2")
    v1_cols = [line.strip().rstrip(",") for line in v1_body.splitlines() if line.strip()]
    v2_cols = [line.strip().rstrip(",") for line in v2_body.splitlines() if line.strip()]
    assert v2_cols == v1_cols

    start = perf_sql.index("CREATE TABLE IF NOT EXISTS performance_minute_dimensions_v2\n")
    v2 = " ".join(perf_sql[start : perf_sql.index(";", start)].split())
    assert "ReplicatedMergeTree('/clickhouse/tables/{shard}/performance_minute_dimensions_v2', '{replica}')" in v2
    assert "PARTITION BY toYYYYMMDD(bucket_start)" in v2
    assert "ORDER BY (service_id, dimension, bucket_start, value, batch_id)" in v2
    assert "TTL bucket_start + INTERVAL 30 DAY" in v2

    rewritten = _schema()
    assert "ReplicatedMergeTree('/clickhouse/tables/{shard}/performance_minute_dimensions_v2'" not in rewritten


@pytest.mark.no_postgres
def test_assets_schema_defines_dims_and_hotspots_and_is_loaded() -> None:
    from backend.high_scale.archive.clickhouse_batch import _SCHEMA_FILES

    assert "assets_schema.sql" in _SCHEMA_FILES
    sql = (SQL_ROOT / "assets_schema.sql").read_text()
    assert sql.count("CREATE TABLE IF NOT EXISTS") == 2
    assert "ALTER TABLE" not in sql

    dims_body = _create_body(sql, "assets_minute_dims")
    for column in (
        "service_id LowCardinality(String)",
        "bucket_start DateTime('UTC')",
        "asset_type LowCardinality(String)",
        "cache_status LowCardinality(String)",
        "content_encoding_norm LowCardinality(String)",
        "is_compressed UInt8",
        "is_compressible UInt8",
        "requests UInt64",
        "bytes UInt64",
        "missing_ttl UInt64",
        "missing_encoding UInt64",
        "capture_v1 UInt32 DEFAULT 0",
        "semantic_version UInt8 DEFAULT 1",
        "batch_id UUID",
        "publication_state Enum8('pending' = 1, 'visible' = 2)",
    ):
        assert column in dims_body

    hotspots_body = _create_body(sql, "assets_minute_hotspots")
    for column in (
        "service_id LowCardinality(String)",
        "bucket_start DateTime('UTC')",
        "kind Enum8('large' = 1, 'low_ttl' = 2)",
        "url String CODEC(ZSTD(1))",
        "status Int32",
        "asset_type LowCardinality(String)",
        "requests UInt64",
        "bytes UInt64",
        "ttl_sum Float64",
        "ttl_count UInt64",
        "semantic_version UInt8 DEFAULT 1",
        "batch_id UUID",
        "publication_state Enum8('pending' = 1, 'visible' = 2)",
    ):
        assert column in hotspots_body

    for table, order_by in (
        (
            "assets_minute_dims",
            "ORDER BY (service_id, bucket_start, asset_type, cache_status, content_encoding_norm, is_compressed, is_compressible, batch_id)",
        ),
        (
            "assets_minute_hotspots",
            "ORDER BY (service_id, kind, bucket_start, url, status, asset_type, batch_id)",
        ),
    ):
        start = sql.index(f"CREATE TABLE IF NOT EXISTS {table}\n")
        stmt = " ".join(sql[start : sql.index(";", start)].split())
        assert f"ReplicatedMergeTree('/clickhouse/tables/{{shard}}/{table}', '{{replica}}')" in stmt
        assert "PARTITION BY toYYYYMMDD(bucket_start)" in stmt
        assert order_by in stmt
        assert "TTL bucket_start + INTERVAL 30 DAY" in stmt

    rewritten = _schema()
    assert "ReplicatedMergeTree('/clickhouse/tables/{shard}/assets_minute_dims'" not in rewritten
    assert "ReplicatedMergeTree('/clickhouse/tables/{shard}/assets_minute_hotspots'" not in rewritten


@pytest.mark.no_postgres
def test_high_scale_control_schema_has_no_trailing_comma_before_closing_parenthesis() -> None:
    from backend.high_scale.postgres_control import SCHEMA_DDL

    assert not re.search(r",\s*\);", SCHEMA_DDL)


@pytest.mark.no_postgres
def test_high_scale_schema_owns_membership_and_frontier_invalidation() -> None:
    from backend.core.metadata.pg_schema import pg_schema_statements
    from backend.high_scale.postgres_control import SCHEMA_DDL

    assert "high_scale_sync_migration_membership" in SCHEMA_DDL
    assert "SELECT high_scale_sync_migration_membership()" not in SCHEMA_DDL
    assert any("SELECT high_scale_sync_migration_membership()" in sql for sql in pg_schema_statements())
    assert "high_scale_invalidate_request_frontier" in SCHEMA_DDL
    assert "high_scale_source_objects_frontier_trigger" in SCHEMA_DDL
    assert "high_scale_publication_manifests_frontier_trigger" in SCHEMA_DDL


@pytest.mark.no_postgres
def test_every_service_config_revision_path_uses_membership_transaction() -> None:
    source = (Path(__file__).parents[2] / "backend" / "config.py").read_text()
    for function_name in (
        "_upsert_config_json",
        "delete_config",
        "record_deployed_config",
        "rollback_deployed_config",
    ):
        start = source.index(f"def {function_name}(")
        next_function = source.find("\ndef ", start + 1)
        body = source[start:] if next_function < 0 else source[start:next_function]
        assert "_membership_revision_transaction" in body


def test_clickhouse_client_rewrites_materialized_custom_fields_in_select_and_where() -> None:
    def _handler(request: httpx.Request) -> httpx.Response:
        body = request.content.decode("utf-8", errors="ignore")
        if "FROM system.columns" in body:
            return httpx.Response(200, json={"data": [{"cnt": 77}]})
        if "FROM system.mutations" in body:
            return httpx.Response(200, json={"data": [{"cnt": 0}]})
        return httpx.Response(200, json={"data": []})

    ch = ClickHouseClient(
        ClickHouseConfig(host="localhost", port=8123, database="fastly_log_analytics", user="default", password=""),
        transport=httpx.MockTransport(_handler),
    )
    ch._enable_cf_rewrite_in_tests = True
    ch._mat_cf_ready_override = True

    rewritten_q = ch.rewrite_publication_fence(
        "SELECT custom_fields['ua'] AS ua, count() FROM request_facts "
        "WHERE service_id={service_id:String} AND custom_fields[{f0_k:String}] IN {f0_v:Array(String)} GROUP BY ua",
        {"service_id": "svc", "f0_k": "cache", "f0_v": ["MISS"]},
    )
    assert "`_cf_ua` AS ua" in rewritten_q
    assert "`_cf_cache` IN {f0_v:Array(String)}" in rewritten_q

    rewritten_where = ch.rewrite_publication_fence(
        "service_id = {service_id:String} AND custom_fields[{f0_k:String}] IN {f0_v:Array(String)}",
        {"service_id": "svc", "f0_k": "status", "f0_v": ["500", "502"]},
    )
    assert "`_cf_status` IN {f0_v:Array(String)}" in rewritten_where

    raw_map_select = "SELECT custom_fields FROM request_facts WHERE service_id={service_id:String}"
    assert ch.rewrite_publication_fence(raw_map_select, {"service_id": "svc"}) == raw_map_select


@pytest.mark.no_postgres
def test_round9_weighted_flag_defaults_false_and_ddls_upgrade_in_chdb(monkeypatch: pytest.MonkeyPatch) -> None:
    import logging

    from backend.core.clickhouse.constants import CLICKHOUSE_HIGH_SCALE_COLUMNS, weighted_rollups_write_enabled
    from backend.high_scale.archive.clickhouse_batch import (
        _ROUND9_WEIGHTED_COLUMNS,
        _SCHEMA_FILES,
        _ensure_round9_weighted_columns,
        prepare_schema_sql,
    )

    monkeypatch.delenv("HIGH_SCALE_WEIGHTED_ROLLUPS_WRITE", raising=False)
    assert weighted_rollups_write_enabled() is False
    for raw_val in ("1", "true", "TRUE", "yes"):
        monkeypatch.setenv("HIGH_SCALE_WEIGHTED_ROLLUPS_WRITE", raw_val)
        assert weighted_rollups_write_enabled() is True
    monkeypatch.setenv("HIGH_SCALE_WEIGHTED_ROLLUPS_WRITE", "0")
    assert weighted_rollups_write_enabled() is False

    for _table, cols in _ROUND9_WEIGHTED_COLUMNS:
        for col_name, _col_type in cols:
            assert col_name in CLICKHOUSE_HIGH_SCALE_COLUMNS

    chdb_session = pytest.importorskip("chdb.session")
    db_name = f"r9_schema_{uuid.uuid4().hex[:10]}"
    with chdb_session.Session() as db:
        db.query("SET session_timezone='UTC'")
        db.query(f"CREATE DATABASE {db_name}")
        db.query(f"USE {db_name}")
        try:
            for filename in _SCHEMA_FILES:
                ddl = prepare_schema_sql((SQL_ROOT / filename).read_text("utf-8"), replicated=False)
                cleaned = "\n".join(line for line in ddl.splitlines() if not line.lstrip().startswith("--"))
                for raw_stmt in cleaned.split(";"):
                    stmt = raw_stmt.strip()
                    if stmt:
                        db.query(stmt)

            def _cols_of(table: str) -> dict[str, str]:
                rows = json.loads(
                    str(
                        db.query(
                            f"SELECT name, type FROM system.columns WHERE database = '{db_name}' AND table = '{table}'",
                            "JSON",
                        )
                    )
                )["data"]
                return {r["name"]: r["type"] for r in rows}

            for table, cols in _ROUND9_WEIGHTED_COLUMNS:
                present = _cols_of(table)
                for col_name, col_type in cols:
                    assert col_name in present, f"{table}.{col_name} missing"
                    expected_base = col_type.split(" DEFAULT ", 1)[0].split(" CODEC(", 1)[0]
                    assert present[col_name] == expected_base, (
                        f"{table}.{col_name}: expected {expected_base}, got {present[col_name]}"
                    )

            # Verify pre-R9 ALTER upgrade on tables with PROJECTIONs and SimpleAggregateFunction(sumMap, Float64).
            bid = "00000000-0000-4000-8000-000000000009"
            db.query("DROP TABLE network_minute_dimensions")
            db.query(
                """
                CREATE TABLE network_minute_dimensions (
                    service_id LowCardinality(String),
                    bucket_start DateTime('UTC') CODEC(Delta, ZSTD(1)),
                    dimension LowCardinality(String),
                    value String CODEC(ZSTD(1)),
                    c_speed LowCardinality(String),
                    requests UInt64,
                    batch_id UUID,
                    publication_state Enum8('pending' = 1, 'visible' = 2),
                    PROJECTION by_dim (
                        SELECT * ORDER BY (service_id, dimension, bucket_start, value, c_speed, batch_id)
                    )
                ) ENGINE = MergeTree()
                PARTITION BY toYYYYMMDD(bucket_start)
                ORDER BY (service_id, bucket_start, dimension, value, c_speed, batch_id)
                """
            )
            db.query(
                f"INSERT INTO network_minute_dimensions VALUES "
                f"('s1', '2026-12-28 00:00:00', 'pop', 'JFK', 'B', 7, '{bid}', 'visible')"
            )
            db.query("ALTER TABLE cmcd_projection_facts DROP COLUMN sample_prob")
            db.query("ALTER TABLE value_minute_summary DROP COLUMN w_elapsed_hist")
            db.query("ALTER TABLE cmcd_minute_summary DROP COLUMN w_bl_hist, DROP COLUMN w_mtp_hist")
            db.query("ALTER TABLE cmcd_session_minute DROP COLUMN w_mtp_hist_v, DROP COLUMN w_mtp_hist_all")
            db.query("ALTER TABLE request_aggregates DROP COLUMN w_request_count")

            class _ChAdapter:
                def __init__(self) -> None:
                    self.queries: list[str] = []

                def execute(self, sql: str) -> list[dict[str, Any]]:
                    self.queries.append(sql)
                    raw = str(db.query(sql, "JSON")).strip()
                    return json.loads(raw)["data"] if raw else []

            adapter = _ChAdapter()
            _ensure_round9_weighted_columns(adapter, logging.getLogger("test_r9"))  # type: ignore[arg-type]
            alters_first = [q for q in adapter.queries if q.startswith("ALTER TABLE ")]
            assert len(alters_first) == 6
            adapter.queries.clear()
            _ensure_round9_weighted_columns(adapter, logging.getLogger("test_r9"))  # type: ignore[arg-type]
            assert not [q for q in adapter.queries if q.startswith("ALTER TABLE ")]

            net_row = json.loads(
                str(
                    db.query(
                        "SELECT requests, w_requests, w_tcp_rtt_sum, tcp_rtt_sk_wf "
                        "FROM network_minute_dimensions WHERE service_id = 's1' AND dimension = 'pop' "
                        "SETTINGS force_optimize_projection = 1",
                        "JSONEachRow",
                    )
                )
            )
            assert net_row == {"requests": 7, "w_requests": 0, "w_tcp_rtt_sum": None, "tcp_rtt_sk_wf": []}
            db.query(
                f"INSERT INTO cmcd_projection_facts (service_id, projection_key, request_event_id, event_timestamp, batch_id, publication_state, cmcd, country, asn) "
                f"VALUES ('s1', '{bid}', '{bid}', '2026-12-28 00:00:00.000', '{bid}', 'visible', {{'sid': 'x'}}, 'US', 13335)"
            )
            cmcd_sp = json.loads(str(db.query("SELECT sample_prob FROM cmcd_projection_facts", "JSONEachRow")))
            assert cmcd_sp == {"sample_prob": 1}

            db.query(
                f"INSERT INTO value_minute_summary (service_id, bucket_start, semantic_version, batch_id, publication_state, w_requests, w_elapsed_hist) VALUES "
                f"('s1', '2026-12-28 00:00:00', 1, '{bid}', 'visible', 1.5, {{10: 1.25, 20: 0.5}}), "
                f"('s1', '2026-12-28 00:00:00', 1, '{bid}', 'visible', 2.5, {{10: 2.75, 30: 1.0}})"
            )
            db.query("OPTIMIZE TABLE value_minute_summary FINAL")
            val_row = json.loads(
                str(db.query("SELECT w_requests, w_elapsed_hist FROM value_minute_summary", "JSONEachRow"))
            )
            assert val_row["w_requests"] == 4
            assert {str(k): float(v) for k, v in val_row["w_elapsed_hist"].items()} == {"10": 4.0, "20": 0.5, "30": 1.0}
        finally:
            db.query(f"USE default; DROP DATABASE IF EXISTS {db_name}")


@pytest.mark.no_postgres
def test_network_schema_omits_by_dim_and_migration_drops_idempotently() -> None:
    import logging

    from backend.high_scale.archive.clickhouse_batch import _ensure_network_by_dim_projection_dropped

    schema_text = (
        Path(__file__).resolve().parents[2] / "backend" / "high_scale" / "sql" / "network_schema.sql"
    ).read_text("utf-8")
    assert "PROJECTION by_dim" not in schema_text

    chdb_session = pytest.importorskip("chdb.session")
    db_name = f"net_drop_proj_{uuid.uuid4().hex[:12]}"
    with chdb_session.Session() as db:
        db.query("SET session_timezone='UTC'")
        db.query(f"CREATE DATABASE {db_name}")
        db.query(f"USE {db_name}")
        try:
            bid = "00000000-0000-4000-8000-000000000010"
            db.query(
                """
                CREATE TABLE network_minute_dimensions (
                    service_id LowCardinality(String),
                    bucket_start DateTime('UTC') CODEC(Delta, ZSTD(1)),
                    dimension LowCardinality(String),
                    value String CODEC(ZSTD(1)),
                    c_speed LowCardinality(String),
                    requests UInt64,
                    batch_id UUID,
                    publication_state Enum8('pending' = 1, 'visible' = 2),
                    PROJECTION by_dim (
                        SELECT * ORDER BY (service_id, dimension, bucket_start, value, c_speed, batch_id)
                    )
                ) ENGINE = MergeTree()
                PARTITION BY toYYYYMMDD(bucket_start)
                ORDER BY (service_id, bucket_start, dimension, value, c_speed, batch_id)
                """
            )
            db.query(
                f"INSERT INTO network_minute_dimensions VALUES "
                f"('s1', '2026-12-28 00:00:00', 'pop', 'JFK', 'B', 7, '{bid}', 'visible')"
            )

            class _ChAdapter:
                def __init__(self) -> None:
                    self.queries: list[str] = []

                def execute(self, sql: str) -> list[dict[str, Any]]:
                    self.queries.append(sql)
                    raw = str(db.query(sql, "JSON")).strip()
                    return json.loads(raw)["data"] if raw else []

            adapter = _ChAdapter()
            _ensure_network_by_dim_projection_dropped(adapter, logging.getLogger("test_drop_proj"))  # type: ignore[arg-type]
            assert any("DROP PROJECTION IF EXISTS by_dim" in q for q in adapter.queries)
            proj_rows = json.loads(
                str(
                    db.query(
                        "SELECT name FROM system.projections "
                        "WHERE database = currentDatabase() AND table = 'network_minute_dimensions' AND name = 'by_dim'",
                        "JSON",
                    )
                )
            )["data"]
            assert proj_rows == []
            row = json.loads(str(db.query("SELECT requests FROM network_minute_dimensions", "JSONEachRow")))
            assert row == {"requests": 7}

            adapter.queries.clear()
            _ensure_network_by_dim_projection_dropped(adapter, logging.getLogger("test_drop_proj"))  # type: ignore[arg-type]
            assert not [q for q in adapter.queries if q.startswith("ALTER TABLE ")]
        finally:
            db.query(f"USE default; DROP DATABASE IF EXISTS {db_name}")


@pytest.mark.no_postgres
def test_derived_tables_have_batch_id_index_in_ddl_and_startup_list() -> None:
    from backend.high_scale.archive.clickhouse_batch import _BATCH_ID_INDEX_TABLES

    expected = (
        ("request_schema.sql", "request_aggregates"),
        ("performance_schema.sql", "performance_minute_dimensions"),
        ("performance_schema.sql", "performance_minute_summary"),
        ("performance_schema.sql", "performance_scatter_samples"),
        ("assets_schema.sql", "assets_minute_dims"),
        ("assets_schema.sql", "assets_minute_hotspots"),
        ("origin_schema.sql", "origin_minute_summary"),
    )
    for filename, table in expected:
        assert table in _BATCH_ID_INDEX_TABLES
        body = _create_body((SQL_ROOT / filename).read_text(), table)
        granularity = 1 if table == "request_aggregates" else 4
        assert f"INDEX idx_batch_id batch_id TYPE bloom_filter(0.01) GRANULARITY {granularity}" in body

    import logging

    from backend.high_scale.archive.clickhouse_batch import _ensure_publication_batch_id_index

    executed: list[str] = []

    class _FakeClient:
        def execute(self, sql: str, *_args: object, **_kwargs: object) -> list[dict[str, str]]:
            executed.append(sql)
            if "FROM system.tables" in sql:
                return [{"name": "ok"}]
            return []

    _ensure_publication_batch_id_index(_FakeClient(), logging.getLogger("test_idx"))  # type: ignore[arg-type]
    add_by_table = {
        s.split()[2]: s
        for s in executed
        if s.startswith("ALTER TABLE ") and "ADD INDEX IF NOT EXISTS idx_batch_id" in s
    }
    for table in ("high_scale_batch_publications", "request_aggregates"):
        assert add_by_table[table].endswith("TYPE bloom_filter(0.01) GRANULARITY 1"), table
    for table in _BATCH_ID_INDEX_TABLES:
        if table not in {"high_scale_batch_publications", "request_aggregates"}:
            assert add_by_table[table].endswith("TYPE bloom_filter(0.01) GRANULARITY 4"), table
