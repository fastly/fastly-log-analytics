"""TDD regression suite for overnight security & DoS audit fixes."""

from __future__ import annotations

import gzip
import importlib
import io
import json
from datetime import UTC, datetime, timedelta
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import patch

import pyarrow.parquet as pq
import pytest
from fastapi import FastAPI
from fastapi.testclient import TestClient

from backend.core.oauth import OAuthProvider, OIDCError
from backend.core.request_context import RequestContext, build_request_context
from backend.core.request_telemetry import RequestTelemetry
from backend.high_scale import _common as hs_common
from backend.high_scale import cmcd as hs_cmcd
from backend.high_scale import dashboard as hs_dashboard
from backend.high_scale import security as hs_security
from backend.high_scale.archive import (
    ArchiveArtifact,
    ArchiveManifest,
    ArchivePublication,
    ArchiveSourceObject,
    ClickHousePublication,
    InMemoryBatchManifestStore,
    InMemoryObjectStore,
    InsertReceipt,
    S3ObjectStore,
    _read_manifest_rows,
    write_batch_archive_checkpoint,
)
from backend.high_scale.ingest_controller import (
    HighScaleIngestController,
    HighScaleWorkerCoordinator,
    S3SourceObjectReader,
    SourceObjectDescriptor,
    SourceObjectPage,
)
from backend.models.analytics import (
    AggregatesRequest,
    CmcdRequest,
    SecurityAggregatesRequest,
)
from backend.provision import fastly_api
from backend.routers.security import router as security_router
from backend.routers.session_scoring import scoring_analytics as scoring_mod
from backend.utils.remote_access import _is_blocked_path
from backend.utils.terraform_gen import generate_cloud_terraform
from tests.high_scale.conftest import (
    HighScaleLedger,
    OwnershipStore,
)

pytestmark = [pytest.mark.no_postgres, pytest.mark.security_regression]


def _make_analyst_session(session_id: str = "sess-1", service_id: str = "svc-test") -> SimpleNamespace:
    return SimpleNamespace(
        session_id=session_id,
        invite_id=f"inv-{session_id}",
        service_ids=[service_id],
        pii_policy={"mask_ips": True},
        mask_ips=True,
        query_start_time=None,
        query_end_time=None,
        query_window_hours=None,
    )


# ── 1. CMCD bucket_seconds clamping ──────────────────────────────────────────


def test_cmcd_aggregates_clamps_bucket_seconds_for_large_window() -> None:
    hs_cmcd._memo.cache.clear()
    captured_params: list[dict[str, Any]] = []

    class _Client:
        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            captured_params.append(dict(params or {}))
            if "/* cmcd:probe */" in sql:
                return [{"events": 0, "sessions": 0}]
            return []

    svc = SimpleNamespace(service_id="svc-cmcd-clamp", client=_Client())
    req = CmcdRequest(bucket_seconds=1, top_n=10)
    res = hs_cmcd.cmcd_aggregates(
        svc,  # type: ignore[arg-type]
        req,
        "2026-11-01T00:00:00Z",
        "2026-12-01T00:00:00Z",
        {"overview"},
        False,
    )
    assert res["has_data"] is False
    assert captured_params and captured_params[0]["bucket_seconds"] == 300

    # Small window preserves 1s granularity.
    captured_params.clear()
    hs_cmcd._memo.cache.clear()
    hs_cmcd.cmcd_aggregates(
        svc,  # type: ignore[arg-type]
        CmcdRequest(bucket_seconds=1, top_n=10),
        "2026-11-01T00:00:00Z",
        "2026-11-01T01:00:00Z",
        {"overview"},
        False,
    )
    assert captured_params and captured_params[0]["bucket_seconds"] == 1


def test_cmcd_aggregates_compute_clamps_bucket_seconds_and_pad() -> None:
    captured_params: list[dict[str, Any]] = []

    class _Client:
        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            captured_params.append(dict(params or {}))
            if "/* cmcd:probe */" in sql:
                return [
                    {
                        "events": 1,
                        "sessions": 1,
                        "has_bl": 0,
                        "has_br": 0,
                        "has_bs": 0,
                        "has_mtp": 0,
                        "has_ot": 0,
                        "has_sf": 0,
                        "has_st": 0,
                        "has_su": 1,
                        "has_tb": 0,
                        "has_cid": 0,
                        "has_country": 0,
                        "has_asn": 0,
                    }
                ]
            if "/* cmcd:timeseries */" in sql:
                return [{"bucket": "2026-11-01T00:00:00Z", "startup_ratio": 0.0}]
            return []

    svc = SimpleNamespace(service_id="svc-cmcd-pad", client=_Client())
    res = hs_cmcd._cmcd_aggregates_compute(
        svc,  # type: ignore[arg-type]
        CmcdRequest(bucket_seconds=1, top_n=10),
        "2026-11-01T00:00:00Z",
        "2026-12-01T00:00:00Z",
        {"startup_ts"},
        False,
    )
    assert captured_params[0]["bucket_seconds"] == 300
    assert len(res["startup_ts"]) == 8640


# ── 2. Security bucket_seconds validation & clamping ─────────────────────────


def test_security_request_model_and_bundle_get_enforce_bucket_seconds() -> None:
    assert SecurityAggregatesRequest(bucket_seconds=0).bucket_seconds == 1
    assert SecurityAggregatesRequest(bucket_seconds=99999).bucket_seconds == 14400

    app = FastAPI()
    app.include_router(security_router)
    app.dependency_overrides[build_request_context] = lambda: RequestContext(
        service_id="svc-sec",
        source={},
        telemetry=RequestTelemetry("GET", "/api/security/bundle"),
        analyst_session=None,
    )
    with TestClient(app) as client:
        r_low = client.get("/api/security/bundle?bucket_seconds=0")
        r_high = client.get("/api/security/bundle?bucket_seconds=14401")
    assert r_low.status_code == 422
    assert r_high.status_code == 422


def test_high_scale_security_aggregates_clamps_bucket_seconds() -> None:
    hs_security._security_memo.cache.clear()
    captured_sql: list[str] = []

    class _Client:
        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            captured_sql.append(sql)
            return []

    svc = SimpleNamespace(service_id="svc-sec-clamp", client=_Client())
    hs_security.security_aggregates(
        svc,  # type: ignore[arg-type]
        SecurityAggregatesRequest(bucket_seconds=1, sections=["verified_bots_ts"]),
        "2026-11-01T00:00:00Z",
        "2026-12-01T00:00:00Z",
        sections={"verified_bots_ts"},
    )
    assert captured_sql and ", 300) * 300" in captured_sql[0]
    # Clamped memo_key hits cache when requesting bucket_seconds=300 for the same 30d window.
    res_cached = hs_security.security_aggregates(
        svc,  # type: ignore[arg-type]
        SecurityAggregatesRequest(bucket_seconds=300, sections=["verified_bots_ts"]),
        "2026-11-01T00:00:00Z",
        "2026-12-01T00:00:00Z",
        sections={"verified_bots_ts"},
    )
    assert res_cached.is_cached is True
    assert len(captured_sql) == 1


# ── 3. Dashboard header TTL & 1s interval coarsening ─────────────────────────


def test_dashboard_header_metrics_default_ttl_is_15(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.delenv("HS_HEADER_METRICS_CACHE_TTL_SECONDS", raising=False)
    reloaded = importlib.reload(hs_dashboard)
    assert reloaded._HS_HEADER_METRICS_CACHE_TTL == 15.0


def test_dashboard_1s_interval_coarsening_in_aggregates_and_filtered(monkeypatch: pytest.MonkeyPatch) -> None:
    hs_dashboard._dashboard_memo.cache.clear()
    monkeypatch.setattr(
        hs_dashboard,
        "_aggregates_batch",
        lambda *_a, **kw: {f: SimpleNamespace(top_values=(), request_count=0) for f in (kw.get("fields") or ("url",))},
    )
    monkeypatch.setattr(hs_dashboard, "_time_series", lambda *a, **kw: [])

    class _Client:
        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            return []

    wm = SimpleNamespace(coverage_start=None, coverage_end=None, last_visible_event_id=None)
    svc = SimpleNamespace(service_id="svc-dash-1s", client=_Client(), watermark_for=lambda _d: wm)

    # >= 24h -> 1 hour
    req_24h = AggregatesRequest(chart_interval="1 second", include_map_data=False)
    res_24h = hs_dashboard.dashboard_aggregates(svc, req_24h, "2026-11-01T00:00:00Z", "2026-11-02T00:00:00Z")
    assert res_24h.interval == "1 hour"

    # > 6h and < 24h -> 1 minute (in both dashboard_aggregates and _filtered_aggregates)
    req_12h = AggregatesRequest(chart_interval="1 second", include_map_data=False)
    res_12h = hs_dashboard.dashboard_aggregates(svc, req_12h, "2026-11-01T00:00:00Z", "2026-11-01T12:00:00Z")
    assert res_12h.interval == "1 minute"

    res_12h_filt = hs_dashboard._filtered_aggregates(svc, req_12h, "2026-11-01T00:00:00Z", "2026-11-01T12:00:00Z")
    assert res_12h_filt.interval == "1 minute"

    res_24h_filt = hs_dashboard._filtered_aggregates(svc, req_24h, "2026-11-01T00:00:00Z", "2026-11-02T00:00:00Z")
    assert res_24h_filt.interval == "1 hour"

    # <= 6h preserves 1 second
    req_6h = AggregatesRequest(chart_interval="1 second", include_map_data=False)
    res_6h = hs_dashboard.dashboard_aggregates(svc, req_6h, "2026-11-01T00:00:00Z", "2026-11-01T06:00:00Z")
    assert res_6h.interval == "1 second"


# ── 5. Scoring RBAC ─────────────────────────────────────────────────────────


def test_scoring_evaluation_and_curves_blocked_for_analysts() -> None:
    assert _is_blocked_path("/api/services/svc-1/scoring/evaluation") is True
    assert _is_blocked_path("/api/services/svc-1/scoring/curves") is True

    app = FastAPI()
    app.include_router(scoring_mod.router, prefix="/api/services")
    analyst_session = _make_analyst_session("sess-eval", "svc-1")

    @app.middleware("http")
    async def _attach_analyst(request, call_next):
        request.state.analyst_session = analyst_session
        return await call_next(request)

    with TestClient(app) as client:
        r_eval = client.get("/api/services/svc-1/scoring/evaluation")
        r_curves = client.get("/api/services/svc-1/scoring/curves")
    assert r_eval.status_code == 403 and r_eval.json()["detail"]["error"] == "admin_only"
    assert r_curves.status_code == 403 and r_curves.json()["detail"]["error"] == "admin_only"


# ── 6. Bounded S3 reads, batch decoded byte cap, run_page isolation, Parquet ──


class _TrackingStreamBody:
    def __init__(self, payload: bytes) -> None:
        self._buf = io.BytesIO(payload)
        self.closed = False

    def read(self, amt: int = -1) -> bytes:
        return self._buf.read(amt)

    def close(self) -> None:
        self.closed = True


def test_s3_readers_bound_stream_size_and_close_on_exceed() -> None:
    body1 = _TrackingStreamBody(b"x" * 2048)
    s3_client1 = SimpleNamespace(get_object=lambda **_kw: {"Body": body1})
    reader = S3SourceObjectReader(s3_client1, bucket="bkt")
    with pytest.raises(ValueError, match="exceeds"):
        reader.read_source_object("svc", "request", "raw/request/huge.gz", max_bytes=1024)
    assert body1.closed is True

    body2 = _TrackingStreamBody(b"y" * 2048)
    s3_client2 = SimpleNamespace(get_object=lambda **_kw: {"Body": body2})
    store = S3ObjectStore(s3_client2, bucket="bkt")
    with pytest.raises(ValueError, match="exceeds"):
        store.get("archive/huge.parquet", max_bytes=1024)
    assert body2.closed is True


def test_ingest_batch_and_flush_snapshot_cap_cumulative_decoded_bytes(monkeypatch: pytest.MonkeyPatch) -> None:
    from backend.high_scale.ingest_controller import coordinator as coord_mod

    ownership = OwnershipStore()
    ownership.initialize("svc-cap", owner="high_scale", source_cursor="cursor-0")
    ledger = HighScaleLedger()
    archive = ArchivePublication(InMemoryObjectStore())
    serving = ClickHousePublication(
        InMemoryBatchManifestStore(),
        SimpleNamespace(
            execute=lambda *a, **kw: [], insert_rows=lambda *a, **kw: None, delete_batch_rows=lambda *a, **kw: None
        ),
    )
    ctrl = HighScaleIngestController(
        ownership=ownership, ledger=ledger, archive=archive, serving=serving, worker_id="w1"
    )

    line = b'{"timestamp":"2026-11-25T00:00:00Z","url":"/a","status":200}\n'
    gz1 = gzip.compress(line * 40)
    gz2 = gzip.compress(line * 40)
    d1 = SourceObjectDescriptor("raw/request/1.gz", "sha256:1", len(gz1), "v1")
    d2 = SourceObjectDescriptor("raw/request/2.gz", "sha256:2", len(gz2), "v1")

    monkeypatch.setattr(coord_mod, "HIGH_SCALE_BATCH_DECODED_MAX_BYTES", len(line) * 50)
    with pytest.raises(ValueError, match="exceeds"):
        ctrl.ingest_batch(service_id="svc-cap", domain="request", sources_payloads=[(d1, gz1), (d2, gz2)])

    # Also verify flush_archive_snapshot caps per-batch decoded bytes without livelocking multi-object queues.
    ledger.discover("svc-cap", "request", d1.object_key, d1.checksum, size_bytes=len(gz1), version="v1")
    ledger.claim("svc-cap", d1.object_key, "w1")
    ledger.mark_appended("svc-cap", d1.object_key, 1)
    ledger.discover("svc-cap", "request", d2.object_key, d2.checksum, size_bytes=len(gz2), version="v1")
    ledger.claim("svc-cap", d2.object_key, "w1")
    ledger.mark_appended("svc-cap", d2.object_key, 1)
    reader = SimpleNamespace(read_source_object=lambda _s, _d, k: gz1 if k == d1.object_key else gz2)
    flush1 = ctrl.flush_archive_snapshot(service_id="svc-cap", domain="request", reader=reader, force=True)  # type: ignore[arg-type]
    assert flush1.sources_flushed == 1
    assert ledger.source("svc-cap", d1.object_key).status == "acknowledged"
    assert ledger.source("svc-cap", d2.object_key).status == "appended"
    flush2 = ctrl.flush_archive_snapshot(service_id="svc-cap", domain="request", reader=reader, force=True)  # type: ignore[arg-type]
    assert flush2.sources_flushed == 1
    assert ledger.source("svc-cap", d2.object_key).status == "acknowledged"

    # Single source exceeding HIGH_SCALE_BATCH_DECODED_MAX_BYTES still raises ValueError.
    d_big = SourceObjectDescriptor("raw/request/big.gz", "sha256:big", len(gz1), "v1")
    monkeypatch.setattr(coord_mod, "HIGH_SCALE_BATCH_DECODED_MAX_BYTES", 10)
    ledger.discover("svc-cap", "request", d_big.object_key, d_big.checksum, size_bytes=len(gz1), version="v1")
    ledger.claim("svc-cap", d_big.object_key, "w1")
    ledger.mark_appended("svc-cap", d_big.object_key, 1)
    with pytest.raises(ValueError, match="exceeds"):
        ctrl.flush_archive_snapshot(service_id="svc-cap", domain="request", reader=reader, force=True)  # type: ignore[arg-type]


def test_ingest_batch_rum_sibling_shares_decoded_byte_budget(monkeypatch: pytest.MonkeyPatch) -> None:
    from backend.high_scale.ingest_controller import coordinator as coord_mod

    ownership = OwnershipStore()
    ownership.initialize("svc-rum-cap", owner="high_scale", source_cursor="cursor-0")
    ledger = HighScaleLedger()
    archive = ArchivePublication(InMemoryObjectStore())
    serving = ClickHousePublication(
        InMemoryBatchManifestStore(),
        SimpleNamespace(
            execute=lambda *a, **kw: [], insert_rows=lambda *a, **kw: None, delete_batch_rows=lambda *a, **kw: None
        ),
    )
    ctrl = HighScaleIngestController(
        ownership=ownership, ledger=ledger, archive=archive, serving=serving, worker_id="w1"
    )
    rum_line = b'{"timestamp":"2026-11-25T00:00:00Z","rum_metric_name":"LCP","rum_metric_value":120}\n'
    gz_rum = gzip.compress(rum_line * 4)
    d_rum = SourceObjectDescriptor("raw/rum/1.gz", "sha256:r1", len(gz_rum), "v1")
    # Primary decode consumes ~len(rum_line)*4; 1.5x that budget must allow primary but block sibling double-spend.
    monkeypatch.setattr(coord_mod, "HIGH_SCALE_BATCH_DECODED_MAX_BYTES", int(len(rum_line) * 6))
    with pytest.raises(ValueError, match="exceeds"):
        ctrl.ingest_batch(service_id="svc-rum-cap", domain="rum_vitals", sources_payloads=[(d_rum, gz_rum)])


def test_iter_bounded_parquet_rows_meters_decoded_batches_even_if_footer_understates(
    tmp_path: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    events = [
        {
            "event_id": f"e-{i}",
            "service_id": "svc-pq2",
            "domain": "request",
            "timestamp": "2026-11-25T00:00:00Z",
            "source_object_key": "raw/request/1.gz",
            "source_object_version": "v1",
            "line_ordinal": i,
            "transform_version": "normalize.v1",
            "url": "/p",
            "_record_kind": "event",
        }
        for i in range(6)
    ]
    src = ArchiveSourceObject("svc-pq2", "request", "raw/request/1.gz", "sha256:1", 100, "v1")
    now = datetime(2026, 11, 25, 1, 0, tzinfo=UTC)
    local_manifest = write_batch_archive_checkpoint(
        tmp_path,
        service_id="svc-pq2",
        domain="request",
        source_batches=[(src, events)],
        archive_epoch=1,
        schema_version="archive.v1",
        transform_version="normalize.v1",
        coverage_start=now - timedelta(hours=1),
        coverage_end=now,
    )
    artifact_bytes = Path(local_manifest.artifact.uri.removeprefix("file://")).read_bytes()

    real_pf = pq.ParquetFile

    class _SpoofedFooterFile:
        def __init__(self, buf: Any) -> None:
            self._inner = real_pf(buf)
            self.metadata = SimpleNamespace(
                num_rows=1,
                num_row_groups=1,
                row_group=lambda _i: SimpleNamespace(total_byte_size=1),
            )

        def iter_batches(self, **kw: Any):
            return self._inner.iter_batches(**kw)

    monkeypatch.setattr(hs_common.pq, "ParquetFile", _SpoofedFooterFile)
    with pytest.raises(ValueError, match="decoded row count"):
        list(hs_common.iter_bounded_parquet_rows(artifact_bytes, max_rows=3, max_bytes=10_000_000))
    with pytest.raises(ValueError, match="decoded size"):
        list(hs_common.iter_bounded_parquet_rows(artifact_bytes, max_rows=100, max_bytes=16))


def test_run_page_isolates_corrupt_source_without_wedging_next_cursor() -> None:
    ownership = OwnershipStore()
    ownership.initialize("svc-iso", owner="high_scale", source_cursor="cursor-0")
    ledger = HighScaleLedger()
    archive = ArchivePublication(InMemoryObjectStore())

    class _FakeCH:
        def __init__(self) -> None:
            self.batches: list[Any] = []

        def insert(self, batch: Any) -> InsertReceipt:
            self.batches.append(batch)
            return InsertReceipt(batch.batch_id, len(batch.rows), batch.digest)

    ch = _FakeCH()
    ctrl = HighScaleIngestController(
        ownership=ownership,
        ledger=ledger,
        archive=archive,
        serving=ClickHousePublication(InMemoryBatchManifestStore(), ch),
        worker_id="w-iso",
    )
    ok_payload = gzip.compress(b'{"timestamp":"2026-11-25T00:00:00Z","url":"/ok","status":200}\n')
    bad_payload = b"\x1f\x8bnot-a-valid-gzip-stream"

    ok_desc = SourceObjectDescriptor("raw/request/ok.gz", "sha256:ok", len(ok_payload), "v1")
    bad_desc = SourceObjectDescriptor("raw/request/bad.gz", "sha256:bad", len(bad_payload), "v1")
    page = SourceObjectPage((ok_desc, bad_desc), next_cursor="cursor-1")
    lister = SimpleNamespace(list_source_objects=lambda *a, **kw: page)
    reader = SimpleNamespace(
        read_source_object=lambda _s, _d, key: ok_payload if key == ok_desc.object_key else bad_payload
    )

    coordinator = HighScaleWorkerCoordinator(
        lister=lister,  # type: ignore[arg-type]
        reader=reader,  # type: ignore[arg-type]
        controller=ctrl,
        ownership=ownership,
        ledger=ledger,
        worker_id="w-iso",
        page_size=10,
    )
    res1 = coordinator.run_page(service_id="svc-iso", domain="request")
    assert res1.processed == 1
    assert ledger.source("svc-iso", ok_desc.object_key).status == "acknowledged"
    # Second run (if bad object was retried alone) must permanently park bad object and never wedge cursor.
    res2 = coordinator.run_page(service_id="svc-iso", domain="request")
    assert ownership.source_cursor_for("svc-iso", "request") == "cursor-1"
    assert res2.failed <= 1


def test_parquet_metadata_caps_in_read_manifest_rows(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    events = [
        {
            "event_id": f"e-{i}",
            "service_id": "svc-pq",
            "domain": "request",
            "timestamp": "2026-11-25T00:00:00Z",
            "source_object_key": "raw/request/1.gz",
            "source_object_version": "v1",
            "line_ordinal": i,
            "transform_version": "normalize.v1",
            "url": "/p",
            "_record_kind": "event",
        }
        for i in range(5)
    ]
    src = ArchiveSourceObject("svc-pq", "request", "raw/request/1.gz", "sha256:1", 100, "v1")
    now = datetime(2026, 11, 25, 1, 0, tzinfo=UTC)
    local_manifest = write_batch_archive_checkpoint(
        tmp_path,
        service_id="svc-pq",
        domain="request",
        source_batches=[(src, events)],
        archive_epoch=1,
        schema_version="archive.v1",
        transform_version="normalize.v1",
        coverage_start=now - timedelta(hours=1),
        coverage_end=now,
    )
    artifact_bytes = Path(local_manifest.artifact.uri.removeprefix("file://")).read_bytes()
    store = InMemoryObjectStore()
    archive = ArchivePublication(store)
    manifest = ArchiveManifest(
        manifest_id=local_manifest.manifest_id,
        service_id="svc-pq",
        domain="request",
        sources=local_manifest.sources,
        artifact=ArchiveArtifact(
            uri=f"s3://archive/{local_manifest.manifest_id}.parquet",
            checksum=local_manifest.artifact.checksum,
            size_bytes=local_manifest.artifact.size_bytes,
            row_count=local_manifest.artifact.row_count,
            byte_count=local_manifest.artifact.byte_count,
            canonical_digest=local_manifest.artifact.canonical_digest,
            schema_version=local_manifest.artifact.schema_version,
            transform_version=local_manifest.artifact.transform_version,
        ),
        coverage_start=local_manifest.coverage_start,
        coverage_end=local_manifest.coverage_end,
        retention_deadline=local_manifest.retention_deadline,
        deletion_authorization_deadline=local_manifest.deletion_authorization_deadline,
        archive_epoch=1,
    )
    archive.publish(manifest, artifact_bytes)

    # Normal read succeeds via iter_batches (not read_table).
    with patch.object(pq, "read_table", side_effect=AssertionError("pq.read_table must not be called")):
        rows = _read_manifest_rows(manifest, archive)
        assert len(rows) == 5

    # Exceeding row cap raises ValueError.
    from backend.high_scale.archive import jobs as jobs_mod

    monkeypatch.setattr(jobs_mod, "MAX_PARQUET_ARTIFACT_ROWS", 3, raising=False)
    monkeypatch.setattr(hs_common, "MAX_PARQUET_ARTIFACT_ROWS", 3, raising=False)
    with pytest.raises(ValueError, match="row"):
        _read_manifest_rows(manifest, archive)


# ── 7. Terraform template escape for cloud domains ───────────────────────────


def test_terraform_gen_escapes_cloud_domains() -> None:
    cfg = {
        "logging_service_id": "SU3xxxxxxxxxxxxxx0000",
        "install_name": "flp-test",
        "cloud_compute_domain": "a.${var.leak}.edgecompute.app",
        "cloud_worker_domain": "b.%{if true}x%{endif}.edgecompute.app",
        "cloud_front_domain": "c.${local.secret}.global.ssl.fastly.net",
    }
    out = generate_cloud_terraform(cfg, "AKIATEST", "secrettest")
    parsed = json.loads(out["cloud_compute.tf.json"])
    assert parsed["resource"]["fastly_service_compute"]["flp"]["domain"][0]["name"] == "a.$${var.leak}.edgecompute.app"
    assert (
        parsed["resource"]["fastly_service_compute"]["flp_worker"]["domain"][0]["name"]
        == "b.%%{if true}x%%{endif}.edgecompute.app"
    )
    assert (
        parsed["resource"]["fastly_service_vcl"]["flp_front"]["domain"][0]["name"]
        == "c.$${local.secret}.global.ssl.fastly.net"
    )


# ── 8. OAuth OIDC URL validation & exemptions ────────────────────────────────


def test_oauth_oidc_url_validation_and_exemptions(monkeypatch: pytest.MonkeyPatch) -> None:
    from backend.core import oauth as oauth_mod

    oauth_mod.set_test_transport(None)
    monkeypatch.delenv("OAUTH_MOCK_IDP", raising=False)

    fetch_called = False

    def _boom_fetch(_url: str) -> dict[str, Any]:
        nonlocal fetch_called
        fetch_called = True
        return {}

    monkeypatch.setattr(oauth_mod, "_fetch_json", _boom_fetch)

    for bad_discovery in (
        "http://accounts.example.com/.well-known/openid-configuration",
        "https://127.0.0.1/.well-known/openid-configuration",
        "https://169.254.169.254/latest/meta-data",
        "https://10.0.0.5/.well-known/openid-configuration",
        "https://[::1]/.well-known/openid-configuration",
        "https://240.0.0.1/.well-known/openid-configuration",
    ):
        prov = OAuthProvider(
            id="bad",
            display_name="Bad",
            discovery_url=bad_discovery,
            client_id="cid",
            client_secret="csec",
        )
        oauth_mod.reset_caches_for_tests()
        with pytest.raises(OIDCError) as exc_info:
            oauth_mod.get_metadata(prov)
        assert exc_info.value.reason == "idp_unavailable"
        assert fetch_called is False

    # Discovery returning an unsafe endpoint URL must also be rejected.
    good_prov = OAuthProvider(
        id="good",
        display_name="Good",
        discovery_url="https://idp.example.com/.well-known/openid-configuration",
        client_id="cid",
        client_secret="csec",
    )
    bad_meta = {
        "issuer": "https://idp.example.com",
        "authorization_endpoint": "https://idp.example.com/auth",
        "token_endpoint": "https://169.254.169.254/token",
        "jwks_uri": "https://idp.example.com/jwks",
    }
    monkeypatch.setattr(oauth_mod, "_fetch_json", lambda _url: dict(bad_meta))
    oauth_mod.reset_caches_for_tests()
    with pytest.raises(OIDCError) as exc_info:
        oauth_mod.get_metadata(good_prov)
    assert exc_info.value.reason == "idp_unavailable"

    # Exemption: OAUTH_MOCK_IDP=1 allows http://127.0.0.1
    monkeypatch.setenv("OAUTH_MOCK_IDP", "1")
    mock_prov = OAuthProvider(
        id="mock",
        display_name="Mock",
        discovery_url="http://127.0.0.1:18004/mock-idp/.well-known/openid-configuration",
        client_id="cid",
        client_secret="csec",
    )
    mock_meta = {
        "issuer": "http://127.0.0.1:18004/mock-idp",
        "authorization_endpoint": "http://127.0.0.1:18004/mock-idp/authorize",
        "token_endpoint": "http://127.0.0.1:18004/mock-idp/token",
        "jwks_uri": "http://127.0.0.1:18004/mock-idp/jwks",
    }
    monkeypatch.setattr(oauth_mod, "_fetch_json", lambda _url: dict(mock_meta))
    oauth_mod.reset_caches_for_tests()
    assert oauth_mod.get_metadata(mock_prov)["issuer"] == "http://127.0.0.1:18004/mock-idp"


# ── 9. _SCRUB_HEADERS includes x-req-id & x-skip-rum-logging ─────────────────


def test_fastly_api_scrub_headers_include_req_id_and_skip_rum_logging() -> None:
    assert "x-req-id" in fastly_api._SCRUB_HEADERS
    assert "x-skip-rum-logging" in fastly_api._SCRUB_HEADERS
    assert fastly_api._SCRUB_HEADERS[-1] == "X-FOS-Request"
    stmts = fastly_api.get_scrub_vcl_statements(None)
    assert "unset req.http.x-req-id;" in stmts
    assert "unset req.http.x-skip-rum-logging;" in stmts


def test_declarative_vcl_scrubs_req_id_when_logging_disabled_and_rum_enabled() -> None:
    from backend.provision.declarative.models import FeatureState
    from backend.provision.declarative.vcl_builder import generate_consolidated_snippet

    state = FeatureState(
        service_id="svc-rum-only",
        log_period=10,
        sample_rate=100,
        edge_only=False,
        custom_condition="",
        fos_prefix="",
        fos_endpoint="",
        logging_enabled=False,
        rum_enabled=True,
    )
    vcl_recv = generate_consolidated_snippet(state, "vcl_recv")
    assert "unset req.http.x-req-id;" in vcl_recv
    assert "unset req.http.x-skip-rum-logging;" in vcl_recv
    assert "unset req.http.X-FOS-Request;" in vcl_recv


def test_cmcd_aggregates_clamps_consistently_with_end_time_none() -> None:
    hs_cmcd._memo.cache.clear()
    captured_params: list[dict[str, Any]] = []

    class _Client:
        def execute(self, sql: str, params: dict[str, Any] | None = None) -> list[dict[str, Any]]:
            captured_params.append(dict(params or {}))
            if "/* cmcd:probe */" in sql:
                return [{"events": 0, "sessions": 0}]
            return []

    svc = SimpleNamespace(service_id="svc-cmcd-none-end", client=_Client())
    old_start = (datetime.now(UTC) - timedelta(days=30)).replace(second=0, microsecond=0).strftime("%Y-%m-%dT%H:%M:%SZ")
    res1 = hs_cmcd.cmcd_aggregates(svc, CmcdRequest(bucket_seconds=1, top_n=10), old_start, None, {"overview"}, False)  # type: ignore[arg-type]
    assert res1["is_cached"] is False
    assert captured_params and captured_params[0]["bucket_seconds"] > 1
    calls_after_first = len(captured_params)
    res2 = hs_cmcd.cmcd_aggregates(
        svc,  # type: ignore[arg-type]
        CmcdRequest(bucket_seconds=captured_params[0]["bucket_seconds"], top_n=10),
        old_start,
        None,
        {"overview"},
        False,
    )
    assert res2["is_cached"] is True
    assert len(captured_params) == calls_after_first


def test_oauth_oidc_blocks_internal_dns_and_pins_public_resolved_ip(monkeypatch: pytest.MonkeyPatch) -> None:
    import socket as _socket

    import httpcore

    from backend.core import oauth as oauth_mod

    oauth_mod.set_test_transport(None)
    monkeypatch.delenv("OAUTH_MOCK_IDP", raising=False)

    for internal_url in (
        "https://clickhouse/jwks",
        "https://metadata.google.internal/.well-known/openid-configuration",
        "https://backend.default.svc.cluster.local/.well-known/openid-configuration",
        "https://[::ffff:127.0.0.1]/.well-known/openid-configuration",
    ):
        with pytest.raises(OIDCError) as exc_info:
            oauth_mod._validate_oidc_url(internal_url, field="discovery_url")
        assert exc_info.value.reason == "idp_unavailable"

    backend = oauth_mod._PublicOnlySyncBackend()
    monkeypatch.setattr(
        _socket,
        "getaddrinfo",
        lambda *_a, **_kw: [
            (_socket.AF_INET, _socket.SOCK_STREAM, 6, "", ("93.184.216.34", 443)),
            (_socket.AF_INET, _socket.SOCK_STREAM, 6, "", ("169.254.169.254", 443)),
        ],
    )
    with pytest.raises(httpcore.ConnectError, match="non-public IP"):
        backend.connect_tcp("rebind.example.com", 443)

    dialed_hosts: list[str] = []
    monkeypatch.setattr(
        _socket,
        "getaddrinfo",
        lambda *_a, **_kw: [(_socket.AF_INET, _socket.SOCK_STREAM, 6, "", ("93.184.216.34", 443))],
    )

    def _fake_connect(self, host, port, **_kw):
        dialed_hosts.append(host)
        return SimpleNamespace(close=lambda: None)

    monkeypatch.setattr(httpcore.SyncBackend, "connect_tcp", _fake_connect)
    backend.connect_tcp("idp.example.com", 443)
    assert dialed_hosts == ["93.184.216.34"]


def test_security_proxies_export_neutralizes_csv_formula_cells(monkeypatch: pytest.MonkeyPatch) -> None:
    from backend.routers import security as sec_router_mod

    monkeypatch.setattr(
        sec_router_mod,
        "hs_proxies",
        lambda *_a, **_kw: {"active_clients": [{"ip": "=cmd|'/C calc'!A0", "risk_level": "High"}]},
    )
    app = FastAPI()
    app.include_router(security_router)
    svc = SimpleNamespace(service_id="svc-csv")
    app.dependency_overrides[build_request_context] = lambda: SimpleNamespace(
        service_id="svc-csv",
        source={},
        analyst_session=None,
        high_scale=svc,
        clamp=lambda s, e: (s or "2026-11-01T00:00:00Z", e or "2026-11-02T00:00:00Z"),
    )
    with TestClient(app) as client:
        resp = client.get(
            "/api/security/proxies/export?start_time=2026-11-01T00:00:00Z&end_time=2026-11-02T00:00:00Z&format=csv"
        )
    assert resp.status_code == 200
    assert resp.text.splitlines()[1].startswith("'=cmd")


def test_oauth_mock_idp_rejected_when_fla_production_enabled(monkeypatch: pytest.MonkeyPatch) -> None:
    from backend.core import oauth as oauth_mod

    oauth_mod.set_test_transport(None)
    monkeypatch.setenv("OAUTH_MOCK_IDP", "1")
    monkeypatch.setenv("FLA_PRODUCTION", "1")

    with pytest.raises(RuntimeError, match="OAUTH_MOCK_IDP"):
        oauth_mod._is_oidc_url_validation_exempt()
    with pytest.raises(RuntimeError, match="OAUTH_MOCK_IDP"):
        oauth_mod._validate_oidc_url("http://127.0.0.1:18004/mock-idp", field="discovery_url")
