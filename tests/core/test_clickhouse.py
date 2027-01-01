from __future__ import annotations

import asyncio
import contextvars
import json
import threading
import time
import traceback
from concurrent.futures import ThreadPoolExecutor
from dataclasses import asdict, replace
from datetime import UTC, datetime, timedelta
from email.parser import BytesParser
from email.policy import default
from hashlib import sha256
from http.server import BaseHTTPRequestHandler, ThreadingHTTPServer
from unittest.mock import MagicMock, patch
from uuid import UUID, uuid4

import httpx
import pytest
from psycopg_pool import ConnectionPool
from tests._helpers.sources import TinyFos

import backend.core.clickhouse as ch
import backend.core.clickhouse as clickhouse_metrics
import backend.core.clickhouse as metrics
import backend.core.clickhouse as observer
import backend.core.clickhouse as schema
from backend import config
from backend.core.clickhouse import (
    CLICKHOUSE_FACT_COLUMNS,
    CLICKHOUSE_SCHEMA_VERSION,
    PAYLOAD_COLUMNS,
    Artifact,
    ClickHouseClient,
    ClickHouseError,
    Dataset,
    DurableBatch,
    FosArtifacts,
    PgManifest,
    build_batch_id,
    canonical_bytes,
    canonical_row,
    digest_rows,
    full_rebuild,
    publish_batch,
    replay_unpublished,
    verify_generation,
)
from backend.core.metadata import usage_log
from backend.core.metadata.base import pg_schema_statements
from backend.core.request_telemetry import Attribution, HighScaleSections, current_attribution, current_clickhouse_scope
from backend.high_scale.archive import ArchiveArtifact, ArchiveManifest, ArchiveSourceObject, ArchiveState
from backend.high_scale.ingest_controller import INITIAL_SOURCE_CURSOR
from backend.high_scale.postgres_control import PostgresControlPlane
from backend.models.common import DebugQuery
from backend.utils import telemetry
from scripts import clickhouse_replay
from scripts.clickhouse_replay import parser, run
from tests.gates import require_gate


def row(ordinal=0):
    return ("raw/fixture.gz", ordinal, "2026-09-01 00:00:00.000000", "US", "192.0.2.1", "/", 1)


def fixture_manifest(service="TestPrototype", rows=None):
    rows = rows or (row(), row(1))
    dataset = Dataset(
        service,
        "dataset",
        "catalog",
        "logs_fixture",
        4,
        datetime(2026, 9, 1, tzinfo=UTC),
        datetime(2026, 9, 2, tzinfo=UTC),
        datetime.now(UTC) + timedelta(hours=1),
        len(rows),
        digest_rows(rows),
    )
    content_hash = sha256(b"immutable parquet").hexdigest()
    artifact = Artifact(
        service,
        dataset.dataset_id,
        build_batch_id(service, dataset.dataset_id, content_hash),
        "s3://test-bucket/clickhouse-prototype/fixture.parquet",
        content_hash,
        digest_rows(rows),
        100,
        0,
        len(rows),
    )
    return dataset, artifact, DurableBatch(artifact, rows)


def test_canonical_and_deterministic_identity_and_sqlite_rejection(monkeypatch):
    assert digest_rows((row(),)) != digest_rows((row(), row(1)))
    assert canonical_bytes(row()) != canonical_bytes((*row()[:3], None, *row()[4:]))
    cols = ("source_identity", "row_ordinal", "timestamp", "country", "ip", "url", "conn_requests")
    assert canonical_row(dict(zip(cols, row(), strict=True))) == row()
    assert build_batch_id("a", "d", "c") == build_batch_id("a", "d", "c")
    assert build_batch_id("a", "d", "c") != build_batch_id("b", "d", "c")
    assert build_batch_id("a", "d", "c") != build_batch_id("a", "e", "c")
    monkeypatch.delenv("METADATA_DSN", raising=False)
    with pytest.raises(RuntimeError, match="Postgres"):
        PgManifest()


def test_canonical_bytes_and_identities_are_stable_across_json_backends():
    # Batch ids and artifact digests are persisted; these bytes must never drift.
    r = ('src/é \x01"\\', 7, "2026-01-02 03:04:05.000006", None, "2001:db8::1", "/p?q=\U0001f600", -(2**63))
    assert canonical_bytes(r) == (
        b'["src/\xc3\xa9\xe2\x80\xa8\\u0001\\"\\\\",7,"2026-01-02 03:04:05.000006",null,'
        b'"2001:db8::1","/p?q=\xf0\x9f\x98\x80",-9223372036854775808]\n'
    )
    assert build_batch_id("svc", "src", "c0ffee") == "6aa0c044a32c65535ae9ce9ab1bcd42c6c7573aefba5dce761d9ebf120b33c28"
    assert digest_rows((r, r)) == "2888b9092d91e79fbc6c3b8668bfb0d9f854acf0ac6bf1956f7abe86625e6734"


@pytest.mark.parametrize("value", [2**64, -(2**63) - 1, float("nan"), float("inf"), "\ud800"])
def test_canonical_bytes_rejects_values_outside_the_json_contract(value):
    with pytest.raises((TypeError, ValueError)):
        canonical_bytes(("src", value))


@pytest.mark.parametrize("bad_rows", [(row(),), (row(), row(3))])
def test_bad_or_conflicting_payload_never_claims_or_inserts(bad_rows):
    dataset, artifact, batch = fixture_manifest()
    store, client = MagicMock(), MagicMock()
    store.artifact.return_value = artifact
    with pytest.raises(ValueError, match="payload"):
        publish_batch(dataset.service_id, replace(batch, rows=bad_rows), generation="g", store=store, client=client)
    store.claim.assert_not_called()
    client.insert_rows.assert_not_called()


def test_insert_failure_records_sanitized_failure_and_raises(monkeypatch):
    dataset, artifact, batch = fixture_manifest()
    store, client = MagicMock(), MagicMock()
    store.artifact.return_value = artifact
    store.claim.return_value = 1
    store.generation.return_value = {"target_identity": "target"}
    monkeypatch.setattr("backend.core.clickhouse.target_identity", lambda c: "target")
    client.insert_rows.side_effect = RuntimeError("credentials must not escape")
    with pytest.raises(RuntimeError, match="publication failed: RuntimeError"):
        publish_batch(dataset.service_id, batch, generation="g", store=store, client=client)
    assert store.finish.call_args.kwargs["error"] == "RuntimeError" and store.finish.call_args.kwargs["digest"] is None


@pytest.fixture
def published_fixture(monkeypatch):
    dataset, artifact, batch = fixture_manifest()
    store, client = MagicMock(), MagicMock()
    store.artifact.return_value = artifact
    store.artifacts.return_value = [artifact]
    store.dataset.return_value = dataset
    store.generation.return_value = {"target_identity": "target", "dataset_id": dataset.dataset_id}
    store.claim.return_value = 1
    store.finish.return_value = True
    store.activate.return_value = True
    store.selected.return_value = {"dataset_id": dataset.dataset_id, "generation": "g"}
    monkeypatch.setattr("backend.core.clickhouse.target_identity", lambda c: "target")

    def execute(sql, params):
        assert "log_facts FINAL" in sql and params["service"] == dataset.service_id
        if "SELECT count()" in sql:
            return [{"n": len(batch.rows)}]
        return [dict(zip(PAYLOAD_COLUMNS, r, strict=True)) for r in batch.rows]

    client.execute.side_effect = execute
    return dataset, artifact, batch, store, client


def test_successful_publication_checks_actual_ordered_payload(published_fixture):
    dataset, artifact, batch, store, client = published_fixture
    result = publish_batch(dataset.service_id, batch, generation="g", store=store, client=client)
    assert result.status == "published" and result.row_count == 2 and result.fence == 1
    assert store.finish.call_args.kwargs["digest"] == artifact.canonical_digest
    client.insert_rows.assert_called_once()
    store.claim.return_value = None
    assert publish_batch(dataset.service_id, batch, generation="g", store=store, client=client).status == "not_claimed"
    client.insert_rows.assert_called_once()


@pytest.mark.parametrize("outcome", ["published", "stale", "not_claimed", "failed"])
def test_publication_metric_includes_preclaim_errors(published_fixture, monkeypatch, outcome):
    dataset, _, batch, store, client = published_fixture
    record = MagicMock()
    monkeypatch.setattr("backend.core.clickhouse.record_publication", record)
    if outcome == "not_claimed":
        store.claim.return_value = None
    elif outcome == "stale":
        store.finish.return_value = False
    elif outcome == "failed":
        store.artifact.side_effect = ValueError("manifest unavailable")
        with pytest.raises(ValueError, match="manifest unavailable"):
            publish_batch(dataset.service_id, batch, generation="g", store=store, client=client)
        store.claim.assert_not_called()
    if outcome != "failed":
        assert publish_batch(dataset.service_id, batch, generation="g", store=store, client=client).status == outcome
    record.assert_called_once_with(outcome)


def test_publication_telemetry_verification_and_rebuild(published_fixture, monkeypatch):
    dataset, artifact, batch, store, client = published_fixture
    monkeypatch.setattr("backend.core.clickhouse.record_publication", MagicMock(side_effect=RuntimeError("telemetry")))
    monkeypatch.setattr("backend.core.clickhouse.logger.info", MagicMock(side_effect=RuntimeError("log")))
    assert publish_batch(dataset.service_id, batch, generation="g", store=store, client=client).status == "published"
    client.insert_rows.side_effect = ValueError("original")
    store.finish.side_effect = RuntimeError("manifest unavailable")
    with pytest.raises(RuntimeError, match="publication failed: ValueError"):
        publish_batch(dataset.service_id, batch, generation="g", store=store, client=client)

    client.insert_rows.side_effect = None
    store.finish.side_effect = None
    assert verify_generation(dataset.service_id, "g", store=store, client=client) == dataset
    store.artifacts.return_value = [replace(artifact, ordinal_start=1)]
    with pytest.raises(ValueError, match="coverage"):
        verify_generation(dataset.service_id, "g", store=store, client=client)
    store.artifacts.return_value = [artifact]
    store.dataset.return_value = replace(dataset, canonical_digest="wrong")
    with pytest.raises(ValueError, match="digest"):
        verify_generation(dataset.service_id, "g", store=store, client=client)

    store.dataset.return_value = dataset
    store.begin_generation.return_value = "new-generation"
    store.pending.side_effect = [[artifact.batch_id], []]
    result = full_rebuild(dataset.service_id, dataset.dataset_id, loader=lambda a: batch, store=store, client=client)
    assert result.generation == "new-generation" and result.activated and result.published == 1
    store.begin_generation.assert_called_once_with(dataset.service_id, dataset.dataset_id, "target")
    store.pending.side_effect = [[artifact.batch_id], ["later"]]
    assert not replay_unpublished(
        dataset.service_id, generation="g", loader=lambda a: batch, store=store, client=client
    ).activated
    with pytest.raises(ValueError, match="limit"):
        full_rebuild(
            dataset.service_id, dataset.dataset_id, loader=lambda a: batch, limit=0, store=store, client=client
        )


@pytest.fixture
def settings():
    return config.ClickHouseConfig(
        host="localhost",
        port=8123,
        database="analytics",
        user="default",
        password="",
        secure=False,
        pool_max_size=1,
        pool_timeout_s=0.05,
    )


@pytest.fixture
def clients(settings):
    opened = []

    def build(handler):
        c = ch.ClickHouseClient(settings, transport=httpx.MockTransport(handler))
        opened.append(c)
        return c

    yield build
    for c in opened:
        c.close()


def response(rows=None):
    return httpx.Response(
        200,
        json={"data": rows if rows is not None else [{"ok": 1}], "statistics": {"rows_read": 7, "bytes_read": 81}},
    )


@pytest.mark.no_postgres
def test_allowlisted_tables_and_columns():
    for table in (
        "origin_minute_summary",
        "origin_minute_dimensions",
        "performance_minute_summary",
        "performance_scatter_samples",
    ):
        assert table in ch.CLICKHOUSE_HIGH_SCALE_TABLES
    for column in (
        "requests",
        "misses",
        "passes",
        "origin_5xx",
        "origin_bytes",
        "latency_count",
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
        "ttlb_sk_w",
        "overhead_sk_v",
        "overhead_sk_w",
        "origin_bytes_sk_v",
        "origin_bytes_sk_w",
        "component_count",
        "edge_processing_sum_ms",
        "origin_wait_sum_ms",
        "origin_download_sum_ms",
        "client_download_sum_ms",
        "ttl_lt_60s",
        "ttl_1m_1h",
        "ttl_1h_1d",
        "ttl_gt_1d",
        "ttl_semantic_version",
        "sample_key",
        "origin_ms",
        "edge_ms",
        "cache",
        "semantic_version",
        "sample_prob",
        "w_request_count",
        "source_w_requests",
        "w_requests",
        "w_latency_count",
        "w_latency_sum_ms",
        "latency_sk_wf",
        "w_elapsed_hist",
        "w_bl_hist",
        "w_mtp_hist",
        "w_mtp_hist_v",
        "w_mtp_hist_all",
        "w_b_reqs",
        "w_event_count",
        "w_value_sum",
        "w_error_count",
    ):
        assert column in ch.CLICKHOUSE_HIGH_SCALE_COLUMNS
    assert {"country", "asn", "cmcd", "sample_prob"} <= ch.CLICKHOUSE_TABLE_COLUMNS["cmcd_projection_facts"]
    environment = {"browser", "os", "device", "city", "region", "pop", "tls", "ttfb", "country", "edge_sid", "trace_id"}
    assert environment <= ch.CLICKHOUSE_TABLE_COLUMNS["rum_vitals_facts"]
    assert environment | {"error_line", "error_col"} <= ch.CLICKHOUSE_TABLE_COLUMNS["rum_error_facts"]

    from backend.high_scale.archive.clickhouse_batch import (
        _DOMAIN_COLUMNS,
        _DOMAIN_TABLES,
        _PUBLICATION_COLUMNS,
        _PUBLICATION_TABLE,
    )
    from backend.high_scale.ingest_controller.service import _ORIGIN_COLUMNS

    assert set(_PUBLICATION_COLUMNS) <= ch.CLICKHOUSE_TABLE_COLUMNS[_PUBLICATION_TABLE]
    for domain, cols in _DOMAIN_COLUMNS.items():
        assert set(cols) <= ch.CLICKHOUSE_TABLE_COLUMNS[_DOMAIN_TABLES[domain]]
    for table_name, cols in _ORIGIN_COLUMNS.values():
        assert set(cols) <= ch.CLICKHOUSE_TABLE_COLUMNS[table_name]


def query_form(request):
    assert request.headers["content-type"].startswith("multipart/form-data;")
    message = BytesParser(policy=default).parsebytes(
        b"Content-Type: " + request.headers["content-type"].encode() + b"\r\n\r\n" + request.content
    )
    return {
        part.get_param("name", header="content-disposition"): [part.get_payload(decode=True).decode()]
        for part in message.iter_parts()
    }


def test_disabled_never_constructs_http_client(monkeypatch):
    monkeypatch.delenv("CLICKHOUSE_ENABLED", raising=False)
    monkeypatch.setattr(ch.httpx, "Client", lambda **_: pytest.fail("opened HTTP client"))
    assert ch.get_clickhouse_client() is None


def test_parameters_are_bound_not_interpolated_or_in_url(clients):
    value = "x' OR 1=1 --\n\t\\N"
    sql = "SELECT {country:String} AS country, {limit:UInt64} AS n"
    seen = []

    def handler(request):
        seen.append(request)
        form = query_form(request)
        assert form["query"] == [sql]
        assert form["param_country"] == ["x' OR 1=1 --\\n\\t\\\\N"] and form["param_limit"] == ["2"]
        assert "param_country" not in request.url.params and value not in str(request.url)
        assert request.url.params["default_format"] == "JSON" and float(request.url.params["max_execution_time"]) > 0
        assert request.url.params["wait_end_of_query"] == "1" and request.url.params["max_memory_usage"] == "1073741824"
        assert request.url.params["max_threads"] == "2"
        assert request.url.params["max_bytes_before_external_group_by"] == "134217728"
        assert request.url.params["max_bytes_before_external_sort"] == "134217728"
        UUID(request.url.params["query_id"])
        return response([{"country": value, "n": 2}])

    c = clients(handler)
    assert c.execute(sql, {"country": value, "limit": 2}) == [{"country": value, "n": 2}]
    c.execute(sql, {"country": value, "limit": 2})
    assert seen[0].url.params["query_id"] != seen[1].url.params["query_id"]


@pytest.mark.no_postgres
def test_non_mock_insert_defaults_to_single_thread_and_respects_env_overrides(clients, monkeypatch):
    seen: list[tuple[str | None, str | None]] = []

    class _StubTransport(httpx.BaseTransport):
        def handle_request(self, request: httpx.Request) -> httpx.Response:
            seen.append((request.url.params.get("max_threads"), request.url.params.get("max_insert_threads")))
            return httpx.Response(200)

    monkeypatch.delenv("CLICKHOUSE_INSERT_MAX_THREADS", raising=False)
    monkeypatch.delenv("CLICKHOUSE_INSERT_THREADS", raising=False)
    client = clients(lambda _req: httpx.Response(200))
    client._http._transport = _StubTransport()
    client.insert_rows(ch.CLICKHOUSE_FACT_TABLE, ["country"], [("US",)])
    assert seen == [("1", "1")]

    seen.clear()
    monkeypatch.setenv("CLICKHOUSE_INSERT_MAX_THREADS", "2")
    monkeypatch.setenv("CLICKHOUSE_INSERT_THREADS", "3")
    client.insert_rows(ch.CLICKHOUSE_FACT_TABLE, ["country"], [("US",)])
    assert seen == [("2", "3")]


@pytest.mark.no_postgres
def test_internal_ddl_and_insert_and_delete(clients, settings):
    sql = f"CREATE TABLE IF NOT EXISTS {ch.CLICKHOUSE_FACT_TABLE} (service_id String) ENGINE = Memory"
    assert (
        clients(lambda req: httpx.Response(200, content=b"") if query_form(req)["query"] == [sql] else None).execute(
            sql
        )
        == []
    )
    columns = [
        "service_id",
        "batch_id",
        "row_ordinal",
        "generation",
        "timestamp",
        "country",
        "ip",
        "url",
        "conn_requests",
    ]
    r = (
        "test-service",
        "batch-1",
        0,
        1,
        datetime(2026, 9, 7, tzinfo=UTC),
        "US",
        "192.0.2.1",
        "'; DROP TABLE logs; --\n",
        3,
    )

    def handler(request):
        assert request.url.params["query"] == (
            f"INSERT INTO `{ch.CLICKHOUSE_FACT_TABLE}` ({', '.join(f'`{c}`' for c in columns)}) FORMAT JSONCompactEachRow"
        )
        assert request.url.params["async_insert"] == "0" and request.url.params["wait_end_of_query"] == "1"
        assert float(request.url.params["max_execution_time"]) == settings.insert_timeout_s
        assert request.url.params["max_memory_usage"] == "536870912" and request.url.params["max_threads"] == "2"
        assert request.url.params["max_insert_threads"] == "1" and request.url.params["max_block_size"] == "2048"
        body = json.loads(request.content)
        assert body[:4] == list(r[:4]) and body[4] == "2026-09-07 00:00:00.000000" and body[5:] == list(r[5:])
        return httpx.Response(200)

    assert clients(handler).insert_rows(ch.CLICKHOUSE_FACT_TABLE, columns, [r]) is None
    clients(lambda _: pytest.fail("HTTP called for empty batch")).insert_rows(ch.CLICKHOUSE_FACT_TABLE, ["country"], [])

    seen: list[dict] = []

    def delete_handler(req):
        form = query_form(req)
        assert "system.tables" not in form["query"][0]
        if "SELECT DISTINCT service_id" in form["query"][0]:
            return httpx.Response(200, json={"data": []})
        seen.append(form)
        return httpx.Response(200, content=b"")

    def deleted(table: str) -> list[str]:
        seen.clear()
        client.delete_batch_rows(table, "123e4567-e89b-12d3-a456-426614174000")
        assert all(form["param_batch_id"] == ["123e4567-e89b-12d3-a456-426614174000"] for form in seen)
        return [form["query"][0].split("`")[1] for form in seen]

    client = clients(delete_handler)
    assert deleted("request_facts") == [
        "request_facts",
        "request_insight_hourly_v2",
        "request_insight_hourly_v2_repair",
        "request_insight_hourly_v2_repair_marker",
        "slo_burn_5m",
        "slo_burn_hourly",
    ]
    assert deleted("request_aggregates") == ["request_aggregates"]
    assert deleted("rum_vitals_facts") == ["rum_vitals_facts"]
    assert all(
        form["query"][0].endswith("DELETE WHERE batch_id={batch_id:UUID} SETTINGS mutations_sync=2") for form in seen
    )


def test_a_batch_delete_that_times_out_on_one_table_still_reaches_the_others(clients) -> None:
    reached: list[str] = []

    def handler(req):
        sql = query_form(req)["query"][0]
        if "SELECT DISTINCT service_id" in sql:
            return httpx.Response(200, json={"data": []})
        reached.append(sql.split("`")[1])
        if len(reached) == 1:
            raise httpx.ReadTimeout("mutation outlived the query timeout", request=req)
        return httpx.Response(200, content=b"")

    with pytest.raises(ch.ClickHouseError):
        clients(handler).delete_batch_rows("request_facts", "123e4567-e89b-12d3-a456-426614174000")
    assert reached == [
        "request_facts",
        "request_insight_hourly_v2",
        "request_insight_hourly_v2_repair",
        "request_insight_hourly_v2_repair_marker",
        "slo_burn_5m",
        "slo_burn_hourly",
    ]


def test_high_scale_tables_are_exactly_the_fresh_install_tables(monkeypatch: pytest.MonkeyPatch) -> None:
    import re

    from backend.high_scale.archive.clickhouse_batch import install_clickhouse_schema

    monkeypatch.setenv("HIGH_SCALE_PROFILE", "local")
    statements: list[str] = []

    class _Recorder:
        def execute(self, sql: str, *_args: object, **_kwargs: object) -> list[dict]:
            statements.append(sql)
            return []

    install_clickhouse_schema(_Recorder())  # type: ignore[arg-type]
    created = {m.group(1) for s in statements if (m := re.match(r"CREATE TABLE IF NOT EXISTS (\w+)", s))}
    assert len(created) > 20
    assert ch.CLICKHOUSE_HIGH_SCALE_TABLES == created


@pytest.mark.parametrize("table", ["arbitrary_table", "system.users", "logs; DROP TABLE logs", "`logs`", ""])
def test_insert_rejects_non_allowlisted_tables(clients, table):
    with pytest.raises(ValueError, match="table"):
        clients(lambda _: pytest.fail("HTTP called")).insert_rows(table, ["country"], [("US",)])


@pytest.mark.parametrize(
    "columns,rows",
    [
        (["not_internal"], [("US",)]),
        (["country); DROP TABLE logs"], [("US",)]),
        ([], [()]),
        (["country", "country"], [("US", "US")]),
        (["country"], [("US", 1)]),
        (["conn_requests"], [(float("nan"),)]),
        (["conn_requests"], [(2**64,)]),
        (["conn_requests"], [(-(2**63) - 1,)]),
        (["country"], [("\ud800",)]),
        (["country"], [({1},)]),
        (["country"], [(b"US",)]),
    ],
)
def test_invalid_insert_never_reaches_transport(clients, columns, rows):
    with pytest.raises(ValueError):
        clients(lambda _: pytest.fail("HTTP called")).insert_rows(ch.CLICKHOUSE_FACT_TABLE, columns, rows)


@pytest.mark.parametrize("failure", ["timeout", "connect", "server", "redirect", "invalid_json"])
def test_errors_are_explicit_sanitized_and_never_retried(clients, failure, caplog):
    calls = []
    secret = "FAKE_PASSWORD raw SQL private parameter"

    def handler(request):
        calls.append(request)
        if failure == "timeout":
            raise httpx.ReadTimeout(secret, request=request)
        if failure == "connect":
            raise httpx.ConnectError(secret, request=request)
        if failure == "server":
            return httpx.Response(503, text=secret)
        if failure == "redirect":
            return httpx.Response(307, headers={"location": "https://example.com/"}, text=secret)
        return httpx.Response(200, text=secret)

    with pytest.raises(ch.ClickHouseError) as error:
        clients(handler).execute("SELECT 1")
    assert len(calls) == 1
    assert secret not in "".join(traceback.format_exception(error.value)) and secret not in caplog.text
    assert error.value.query_id
    if failure == "server":
        assert error.value.status_code == 503


def test_insert_timeout_and_health_and_storage_health(clients):
    calls = []

    def timeout_handler(req):
        calls.append(req)
        raise httpx.ReadTimeout("ambiguous write", request=req)

    with pytest.raises(ch.ClickHouseError, match="timeout"):
        clients(timeout_handler).insert_rows(ch.CLICKHOUSE_FACT_TABLE, ["country"], [("US",)])
    assert len(calls) == 1

    assert clients(lambda _: response()).health()["ok"] is True
    with pytest.raises(ch.ClickHouseError):
        clients(lambda _: httpx.Response(503)).health()

    def disk_handler(request):
        sql = query_form(request)["query"][0]
        assert (
            "system.disks" in sql
            and "name = 'default'" in sql
            and request.headers["authorization"].startswith("Basic ")
        )
        return response([{"free_space": 40, "total_space": 100}])

    assert clients(disk_handler).storage_health() == {"up": 1, "disk_free": 40, "disk_total": 100}
    with pytest.raises(ch.ClickHouseError):
        clients(lambda _: httpx.Response(503)).storage_health()
    with pytest.raises(ValueError):
        clients(lambda _: response([])).storage_health()


def test_active_query_monitor_pool_acquisition_and_close(clients):
    from backend.core.request_telemetry import query_registry

    active = []

    def handler(_):
        entries = [q for q in query_registry._queries.values() if q.db_type == "ClickHouse"]
        assert len(entries) == 1 and entries[0]._con_id is None and "PRIVATE" not in entries[0].sql
        active.append(entries[0].query_id)
        return response()

    clients(handler).execute("SELECT {secret:String}", {"secret": "PRIVATE"})
    assert active and active[0] not in query_registry._queries

    entered, release = threading.Event(), threading.Event()
    c = clients(lambda _: (entered.set(), release.wait(3), response())[2])
    with ThreadPoolExecutor(max_workers=1) as executor:
        future = executor.submit(c.execute, "SELECT 1")
        try:
            assert entered.wait(3)
            with pytest.raises(ch.ClickHouseError, match="pool"):
                c.execute("SELECT 1")
        finally:
            release.set()
        assert future.result() == [{"ok": 1}]
    assert c.execute("SELECT 1") == [{"ok": 1}]

    c.close()
    c.close()
    with pytest.raises(ch.ClickHouseError, match="closed"):
        c.execute("SELECT 1")


@pytest.mark.no_postgres
def test_statistics_and_client_phases_and_section_identity(clients, monkeypatch):
    events = []
    monkeypatch.setattr(ch.logger, "info", lambda event, **kw: events.append((event, kw)))
    telemetry.start_call_tracking()
    assert clients(lambda _: response()).execute("SELECT {secret:String}", {"secret": "PRIVATE"}) == [{"ok": 1}]
    event, stats = events[-1]
    assert event == "clickhouse.operation" and stats["rows_read"] == 7 and stats["bytes_read"] == 81
    assert "PRIVATE" not in str(events) and telemetry.get_tracked_calls()[-1]["service"] == "ClickHouse"

    clock, captured, registered, transmitted = [0.0], [], [], []
    monkeypatch.setattr(ch.time, "perf_counter", lambda: clock[0])
    monkeypatch.setattr(ch, "_record_operation", lambda **s: captured.append(s))
    monkeypatch.setattr(ch.query_registry, "register", lambda *a, **kw: registered.append(kw) or -1)

    class Slots:
        def acquire(self, **kwargs):
            clock[0] += 0.02
            return True

        def release(self):
            pass

    def handler(request):
        transmitted.append(request.url.params["query_id"])
        clock[0] += 0.05
        res = response()
        decode = res.json

        def json_body():
            clock[0] += 0.03
            payload = decode()
            payload["statistics"]["elapsed"] = 0.004
            return payload

        res.json = json_body
        return res

    c = clients(handler)
    c._slots = Slots()
    token = current_attribution.set(Attribution(kind="admin", request_id="request-test"))
    try:
        sections = HighScaleSections("service-test", "dashboard")
        res = sections.run("summary", lambda: c.execute("SELECT 1"), source="projection")
    finally:
        current_attribution.reset(token)
    assert res == [{"ok": 1}]
    st = captured[0]
    assert st["service_id"] == registered[0]["service_id"] == "service-test"
    assert st["request_id"] == "request-test" and st["section"] == "dashboard.summary"
    assert st["admission_wait_ms"] == pytest.approx(20) and st["network_ms"] == pytest.approx(50)
    assert st["decode_ms"] == pytest.approx(30) and st["client_elapsed_ms"] == pytest.approx(100)
    assert st["server_elapsed_ms"] == pytest.approx(4) and st["query_id"] == transmitted[0]
    obs = DebugQuery.model_validate(telemetry.get_queries()[-1]).clickhouse
    assert obs.query_id == transmitted[0] and obs.server_elapsed_ms == pytest.approx(4)


@pytest.mark.no_postgres
def test_clickhouse_operation_logs_ch_code_without_secrets(clients, monkeypatch):
    events = []
    monkeypatch.setattr(ch.logger, "info", lambda event, **kw: events.append((event, kw)))
    with pytest.raises(ch.ClickHouseError):
        clients(
            lambda _: httpx.Response(
                500,
                headers={"X-ClickHouse-Exception-Code": "241"},
                text="Code: 241, DB::Exception: SECRET_VALUE",
            )
        ).execute("SELECT {s:String}", {"s": "SECRET_VALUE"})
    event, stats = events[-1]
    assert event == "clickhouse.operation"
    assert stats["status_code"] == 500 and stats["ch_code"] == 241
    assert "SECRET_VALUE" not in str(events)

    with pytest.raises(ch.ClickHouseError):
        clients(lambda _: httpx.Response(500, text="Code: 159, SECRET_BODY")).execute("SELECT 1")
    event, stats = events[-1]
    assert event == "clickhouse.operation"
    assert stats["status_code"] == 500 and stats["ch_code"] == 159
    assert "SECRET_BODY" not in str(events)

    with pytest.raises(ch.ClickHouseError):
        clients(lambda _: httpx.Response(200, headers={"X-ClickHouse-Exception-Code": "159"})).execute("SELECT 1")
    event, stats = events[-1]
    assert event == "clickhouse.operation"
    assert stats["status_code"] == 200 and stats["ch_code"] == 159

    with pytest.raises(ch.ClickHouseError):
        clients(lambda _: httpx.Response(413, text="Request Entity Too Large")).execute("SELECT 1")
    event, stats = events[-1]
    assert event == "clickhouse.operation"
    assert stats["status_code"] == 413 and stats["ch_code"] is None


@pytest.mark.parametrize("value", [None, True, "1", -1, float("nan"), float("inf"), 10**500])
def test_server_elapsed_validation(value):
    assert ch._server_elapsed_ms(value) is None
    assert ch._server_elapsed_ms(0) == 0 and ch._server_elapsed_ms(0.005) == pytest.approx(5)


def test_pool_rejection_and_telemetry_resilience(clients, monkeypatch):
    clock, captured = [0.0], []
    monkeypatch.setattr(ch.time, "perf_counter", lambda: clock[0])
    monkeypatch.setattr(ch, "_record_operation", lambda **s: captured.append(s))

    class Slots:
        def acquire(self, **kwargs):
            clock[0] += 0.02
            return False

        def release(self):
            raise AssertionError("unacquired slot must not be released")

    c = clients(lambda req: pytest.fail("network must not be attempted"))
    c._slots = Slots()
    with pytest.raises(ch.ClickHouseError, match="timeout"):
        c.execute("SELECT 1")
    assert captured[0]["admission_wait_ms"] == pytest.approx(20) and captured[0]["network_ms"] is None

    monkeypatch.setattr(ch, "_record_operation", MagicMock(side_effect=RuntimeError("telemetry failed")))
    assert clients(lambda _: response()).execute("SELECT 1") == [{"ok": 1}]


@pytest.mark.parametrize("body", [b"", b'{"data": {}}', b'{"data": [1]}', b'{"data": []}\nCode: 1, secret'])
def test_invalid_select_response_and_exception_header_and_identifier_binding(clients, body):
    with pytest.raises(ch.ClickHouseError):
        clients(lambda _: httpx.Response(200, content=body)).execute("SELECT 1")
    with pytest.raises(ch.ClickHouseError, match="server error"):
        clients(lambda _: httpx.Response(200, headers={"X-ClickHouse-Exception-Code": "159"})).execute("SELECT 1")
    with pytest.raises(ValueError, match="identifier"):
        clients(lambda _: pytest.fail("request attempted")).execute(
            "SELECT * FROM {table:Identifier}", {"table": ch.CLICKHOUSE_FACT_TABLE}
        )


@pytest.mark.parametrize(
    "value,encoded",
    [
        (None, r"\N"),
        (r"\N", r"\\N"),
        (True, "1"),
        (datetime(2026, 9, 7, tzinfo=UTC), "2026-09-07 00:00:00.000000"),
        ("ü\n", "ü\\n"),
    ],
)
def test_typed_scalar_parameters(clients, value, encoded):
    clients(lambda req: response() if query_form(req)["param_value"] == [encoded] else None).execute(
        "SELECT {value:Nullable(String)}", {"value": value}
    )


def test_pool_config_close_during_request_and_singleton(settings, monkeypatch):
    constructor = MagicMock()
    with patch.object(ch.httpx, "Client", constructor):
        c = ch.ClickHouseClient(settings)
        kw = constructor.call_args.kwargs
        assert (
            kw["limits"].max_connections == settings.pool_max_size
            and not kw["follow_redirects"]
            and not kw["trust_env"]
        )
        c.close()

    entered, release = threading.Event(), threading.Event()

    class Transport(httpx.MockTransport):
        closed = False

        def close(self):
            self.closed = True

    transport = Transport(lambda _: (entered.set(), release.wait(3), response())[2])
    c2 = ch.ClickHouseClient(settings, transport=transport)
    with ThreadPoolExecutor(max_workers=1) as executor:
        future = executor.submit(c2.execute, "SELECT 1")
        try:
            assert entered.wait(3)
            c2.close()
            assert not transport.closed
            with pytest.raises(ch.ClickHouseError, match="closed"):
                c2.execute("SELECT 1")
        finally:
            release.set()
        assert future.result() == [{"ok": 1}]
    assert transport.closed

    monkeypatch.setattr(ch, "_client", None)
    monkeypatch.setattr(ch.config, "load_clickhouse_config", lambda: settings)
    ctor = MagicMock(return_value=MagicMock())
    monkeypatch.setattr(ch, "ClickHouseClient", ctor)
    with ThreadPoolExecutor(max_workers=4) as executor:
        instances = list(executor.map(lambda _: ch.get_clickhouse_client(), range(8)))
    assert all(i is instances[0] for i in instances) and ctor.call_count == 1
    ch.close_clickhouse_client()
    instances[0].close.assert_called_once()
    assert ch._client is None


@pytest.mark.parametrize("failure", [None, "health", "startup", "serving"])
def test_app_lifecycle_initializes_probes_and_always_closes(monkeypatch, failure):
    from backend import main

    c = MagicMock()
    if failure == "health":
        c.health.side_effect = ch.ClickHouseError("server error", query_id="test")
    monkeypatch.setattr(ch, "_client", None)
    with (
        patch("backend.main._enforce_data_dir_mounted"),
        patch("backend.main._enforce_proxy_headers_configured"),
        patch("backend.core.metadata.base.ensure_pg_schema"),
        patch(
            "backend.main.register_high_scale_services_from_environment",
            side_effect=RuntimeError("startup") if failure == "startup" else None,
            return_value=(),
        ),
        patch("backend.utils.tunnel.get_tunnel_manager"),
        patch("backend.main._bounded_scheduler_shutdown"),
        patch("backend.core.clickhouse.get_clickhouse_client", return_value=c) as initialize,
        patch("backend.core.clickhouse.close_clickhouse_client") as close,
    ):

        async def run_lifespan():
            async with main.lifespan(main.app):
                initialize.assert_called_once()
                c.health.assert_called_once()
                if failure == "serving":
                    raise RuntimeError("serving failure")

        if failure:
            with pytest.raises((RuntimeError, ch.ClickHouseError)):
                asyncio.run(run_lifespan())
        else:
            asyncio.run(run_lifespan())
        close.assert_called_once()


def test_close_wraps_transport_failure_and_otel_metrics(settings, clients, monkeypatch):
    class Transport(httpx.MockTransport):
        def close(self):
            raise httpx.CloseError("FAKE_PASSWORD in raw close error")

    c = ch.ClickHouseClient(settings, transport=Transport(lambda _: response()))
    with pytest.raises(ch.ClickHouseError, match="close") as error:
        c.close()
    assert "FAKE_PASSWORD" not in "".join(traceback.format_exception(error.value))
    c.close()

    clickhouse_metrics._instrument.cache_clear()
    meter = MagicMock()
    inst = {}
    meter.create_histogram.side_effect = lambda name, **kw: inst.setdefault(name, MagicMock())
    monkeypatch.setattr(clickhouse_metrics, "get_meter", lambda: meter)
    try:
        cl = clients(lambda _: response())
        cl.execute("SELECT 1")
        cl.execute("SELECT 1")
        assert meter.create_histogram.call_count == 4
        assert set(inst) == {
            "app.clickhouse_query_duration_ms",
            "app.clickhouse_admission_wait_ms",
            "app.clickhouse_network_ms",
            "app.clickhouse_decode_ms",
        }
    finally:
        clickhouse_metrics._instrument.cache_clear()


def test_real_http_transport_posts_multipart_with_auth_and_json_insert(settings):
    observed = []

    class Handler(BaseHTTPRequestHandler):
        def log_message(self, *args):
            pass

        def do_POST(self):
            observed.append(
                {
                    "path": self.path,
                    "headers": dict(self.headers),
                    "body": self.rfile.read(int(self.headers["Content-Length"])),
                }
            )
            body = b'{"data":[{"ok":1}]}' if len(observed) == 1 else b""
            self.send_response(200)
            self.send_header("Content-Length", str(len(body)))
            self.end_headers()
            self.wfile.write(body)

    server = ThreadingHTTPServer(("127.0.0.1", 0), Handler)
    worker = threading.Thread(target=server.serve_forever, daemon=True)
    worker.start()
    c = ch.ClickHouseClient(replace(settings, host="127.0.0.1", port=server.server_port))
    try:
        assert c.execute("SELECT {value:UInt8} AS ok", {"value": 1}) == [{"ok": 1}]
        c.insert_rows(ch.CLICKHOUSE_FACT_TABLE, ["country"], [("US",)])
        assert observed[0]["headers"]["Content-Type"].startswith("multipart/form-data;")
        assert observed[0]["headers"]["Authorization"].startswith("Basic ")
        assert b'name="param_value"' in observed[0]["body"] and "param_value" not in observed[0]["path"]
        assert json.loads(observed[1]["body"]) == ["US"]
    finally:
        c.close()
        server.shutdown()
        server.server_close()
        worker.join(timeout=3)
    assert not worker.is_alive()


@pytest.mark.parametrize("operation", ["execute", "insert"])
def test_per_operation_timeouts_and_server_deadline(settings, operation):
    settings = replace(settings, connect_timeout_s=2, query_timeout_s=4, insert_timeout_s=8)
    expected = 8 if operation == "insert" else 4

    def handler(request):
        assert request.extensions["timeout"] == {"connect": 2, "pool": 0.05, "read": expected, "write": expected}
        assert float(request.url.params["max_execution_time"]) == expected
        return httpx.Response(200) if operation == "insert" else response()

    c = ch.ClickHouseClient(settings, transport=httpx.MockTransport(handler))
    try:
        if operation == "insert":
            c.insert_rows(ch.CLICKHOUSE_FACT_TABLE, ["country"], [("US",)])
        else:
            c.execute("SELECT 1")
    finally:
        c.close()


@pytest.mark.no_postgres
@pytest.mark.parametrize(
    ("query_timeout_s", "max_exec", "expected_http"),
    [
        (10, "1", 10.0),
        (4, "1", 6.0),
        (4, "120", 125.0),
        (4, "300", 300.0),
    ],
)
def test_max_execution_time_setting_extends_http_timeout_bounded(settings, query_timeout_s, max_exec, expected_http):
    settings = replace(settings, connect_timeout_s=2, query_timeout_s=query_timeout_s, insert_timeout_s=8)
    seen: list[httpx.Request] = []

    def handler(request):
        seen.append(request)
        return response()

    c = ch.ClickHouseClient(settings, transport=httpx.MockTransport(handler))
    try:
        c.execute(
            "SELECT 1",
            settings={"max_execution_time": max_exec},
        )
    finally:
        c.close()

    assert len(seen) == 1
    assert seen[0].url.params["max_execution_time"] == max_exec
    assert seen[0].extensions["timeout"] == {
        "connect": 2,
        "pool": 0.05,
        "read": expected_http,
        "write": expected_http,
    }


@pytest.mark.no_postgres
def test_max_block_size_setting_allowlisted_and_validated(settings):
    seen: list[httpx.Request] = []

    def handler(request):
        seen.append(request)
        return response()

    c = ch.ClickHouseClient(settings, transport=httpx.MockTransport(handler))
    try:
        c.execute("SELECT 1", settings={"max_threads": "1", "max_block_size": "8192"})
        assert seen[0].url.params["max_block_size"] == "8192"
        for bad in ("0", "-1", "1.5", "abc", "65537"):
            with pytest.raises(ValueError, match="max_block_size"):
                c.execute("SELECT 1", settings={"max_block_size": bad})
    finally:
        c.close()


@pytest.mark.no_postgres
def test_max_bytes_before_external_group_by_setting_allowlisted_and_validated(settings):
    seen: list[httpx.Request] = []

    def handler(request):
        seen.append(request)
        return response()

    c = ch.ClickHouseClient(settings, transport=httpx.MockTransport(handler))
    try:
        c.execute(
            "SELECT 1",
            settings={"max_execution_time": "120", "max_bytes_before_external_group_by": "1073741824"},
        )
        assert seen[0].url.params["max_bytes_before_external_group_by"] == "1073741824"
        for bad in ("-1", "1.5", "abc", str(64 * 1024 * 1024 * 1024 + 1)):
            with pytest.raises(ValueError, match="max_bytes_before_external_group_by"):
                c.execute("SELECT 1", settings={"max_bytes_before_external_group_by": bad})
    finally:
        c.close()


@pytest.mark.no_postgres
def test_max_execution_time_extends_retry_timeout_and_direct_request_ignores_invalid(settings):
    settings = replace(settings, connect_timeout_s=2, query_timeout_s=4, insert_timeout_s=8)
    seen: list[httpx.Request] = []
    retry_next = True

    class _RetryTransport(httpx.BaseTransport):
        def handle_request(self, request: httpx.Request) -> httpx.Response:
            nonlocal retry_next
            seen.append(request)
            if retry_next:
                retry_next = False
                return httpx.Response(
                    500,
                    headers={"X-ClickHouse-Exception-Code": "452"},
                    text="enable_analyzer required",
                )
            return response()

    c = ch.ClickHouseClient(settings, transport=_RetryTransport())
    try:
        c.execute(
            "SELECT 1",
            settings={
                "max_execution_time": "120",
                "additional_table_filters": "{'request_facts': 'service_id IN (SELECT 1)'}",
            },
        )
        assert len(seen) == 2
        for req in seen:
            assert req.url.params["max_execution_time"] == "120"
            assert req.extensions["timeout"] == {"connect": 2, "pool": 0.05, "read": 125.0, "write": 125.0}

        seen.clear()
        c._request("execute", data={"query": "SELECT 1"}, settings={"max_execution_time": "0"})
        assert seen[0].extensions["timeout"] == {"connect": 2, "pool": 0.05, "read": 4.0, "write": 4.0}
    finally:
        c.close()


@pytest.mark.parametrize("header", ['{"read_rows":"10","read_bytes":"100"}', "invalid", "null"])
def test_summary_headers_and_settings_and_credential_redaction(clients, monkeypatch, header):
    recorded = []
    monkeypatch.setattr(ch, "_record_operation", lambda **stats: recorded.append(stats))
    clients(lambda _: httpx.Response(200, headers={"X-ClickHouse-Summary": header})).insert_rows(
        ch.CLICKHOUSE_FACT_TABLE, ["country"], [("US",)]
    )
    assert recorded[-1]["rows_written"] == 1
    if header.startswith("{"):
        assert recorded[-1]["rows_read"] == 10 and recorded[-1]["bytes_read"] == 100


@pytest.mark.no_postgres
def test_query_settings_and_credential_redaction(clients):
    filters = "{'request_facts': 'service_id = \\'svc\\''}"
    seen = []
    clients(lambda req: (seen.append(req), response([{"n": 1}]))[1]).execute(
        "SELECT 1 AS n",
        settings={
            "additional_table_filters": filters,
            "max_result_rows": "11",
            "result_overflow_mode": "break",
            "insert_deduplication_token": "repair-token",
        },
    )
    params = seen[0].url.params
    assert params["additional_table_filters"] == filters and params["max_result_rows"] == "11"
    assert params["insert_deduplication_token"] == "repair-token"

    for name in ("readonly", "max_memory_usage", "query_id", "database", "not_a_setting"):
        with pytest.raises(ValueError, match="setting"):
            clients(lambda req: pytest.fail("rejected")).execute("SELECT 1", settings={name: "1"})

    for bad_timeout in ("0", "-1", "300.1", "301", "nan", "inf", "-inf", "abc", "1_00", " 120 ", "1e2"):
        with pytest.raises(ValueError, match="max_execution_time"):
            clients(lambda req: pytest.fail("rejected")).execute(
                "SELECT 1", settings={"max_execution_time": bad_timeout}
            )

    token = telemetry._QUERIES.set([])
    try:
        clients(lambda req: httpx.Response(200, content=b"")).execute(
            "ALTER USER `u` IDENTIFIED WITH sha256_password BY 'hunter2-super-secret' DEFAULT DATABASE `d`"
        )
        recorded = " ".join(q["sql"] for q in telemetry.get_queries())
    finally:
        telemetry._QUERIES.reset(token)
    assert "hunter2-super-secret" not in recorded and "BY '[REDACTED]'" in recorded


@pytest.mark.no_postgres
def test_tracked_queries_are_capped_per_context(clients, monkeypatch):
    recorded_telemetry: list[str] = []
    monkeypatch.setattr(
        telemetry, "record_telemetry_query", lambda _engine, sql, *_a, **_kw: recorded_telemetry.append(sql)
    )
    token = telemetry._QUERIES.set([])
    try:
        c = clients(lambda _req: response())
        for i in range(telemetry.MAX_TRACKED_QUERIES + 25):
            c.execute(f"SELECT {i}")
        tracked = [q["sql"] for q in telemetry.get_queries()]
    finally:
        telemetry._QUERIES.reset(token)
    assert len(tracked) == telemetry.MAX_TRACKED_QUERIES
    assert tracked[0] == "SELECT 0" and tracked[-1] == f"SELECT {telemetry.MAX_TRACKED_QUERIES - 1}"
    assert len(recorded_telemetry) == telemetry.MAX_TRACKED_QUERIES + 25


@pytest.mark.no_postgres
def test_query_registry_receives_normalized_redacted_sql_without_query_id(clients, monkeypatch):
    registered: list[tuple[str, str, str | None]] = []
    monkeypatch.setattr(
        ch.query_registry,
        "register",
        lambda db_type, sql, *, service_id=None, con=None, pool_slot=None: (
            (registered.append((db_type, sql, service_id)) if db_type == "ClickHouse" else None) or 1
        ),
    )
    monkeypatch.setattr(ch.query_registry, "deregister", lambda qid, **kw: None)

    c = clients(lambda _req: response([{"ok": 1}]))
    c.execute("  SELECT count() FROM request_facts WHERE service_id = {service_id:String}  ", {"service_id": "svc-1"})
    c.execute("ALTER USER `u` IDENTIFIED WITH sha256_password BY 'top-secret-pw' DEFAULT DATABASE `d`")
    c.insert_rows(ch.CLICKHOUSE_FACT_TABLE, ["country"], [("US",)])

    assert len(registered) == 3
    assert registered[0][0] == "ClickHouse"
    assert registered[0][1] == "SELECT count() FROM request_facts WHERE service_id = {service_id:String}"
    assert "query_id=" not in registered[0][1]
    assert "top-secret-pw" not in registered[1][1] and "BY '[REDACTED]'" in registered[1][1]
    assert "query_id=" not in registered[1][1]
    assert registered[2][1].startswith("INSERT INTO `log_facts`") and "query_id=" not in registered[2][1]

    analyzer_seen: list[httpx.Request] = []

    class AnalyzerTransport(httpx.BaseTransport):
        def handle_request(self, req: httpx.Request) -> httpx.Response:
            analyzer_seen.append(req)
            if "enable_analyzer" in req.url.params:
                return httpx.Response(
                    500,
                    headers={"X-ClickHouse-Exception-Code": "452"},
                    text="Code: 452. DB::Exception: Setting 'enable_analyzer' cannot be disabled",
                )
            return response([{"n": 1}])

    subquery_filter = "{'request_facts': 'batch_id IN (SELECT batch_id FROM pub)'}"
    ch_client = ch.ClickHouseClient(
        ch.config.ClickHouseConfig(
            host="localhost", port=8123, database="analytics", user="default", password="", secure=False
        ),
        transport=AnalyzerTransport(),
    )
    try:
        assert ch_client.execute("SELECT 1 AS n", settings={"additional_table_filters": subquery_filter}) == [{"n": 1}]
        assert ch_client.execute("SELECT 1 AS n", settings={"additional_table_filters": subquery_filter}) == [{"n": 1}]
    finally:
        ch_client.close()
    assert len(analyzer_seen) == 3
    assert "enable_analyzer" in analyzer_seen[0].url.params
    assert "enable_analyzer" not in analyzer_seen[1].url.params
    assert "enable_analyzer" not in analyzer_seen[2].url.params


@pytest.fixture
def instruments(monkeypatch):
    metrics._instrument.cache_clear()
    meter, found = MagicMock(), {}

    def create(name, **kwargs):
        found[name] = (MagicMock(), kwargs)
        return found[name][0]

    meter.create_counter.side_effect = create
    meter.create_histogram.side_effect = create
    monkeypatch.setattr(metrics, "get_meter", lambda: meter)
    yield found
    metrics._instrument.cache_clear()


def client(handler):
    return ClickHouseClient(
        config.ClickHouseConfig(
            host="localhost", port=8123, database="analytics", user="default", password="", secure=False
        ),
        transport=httpx.MockTransport(handler),
    )


def test_lazy_query_and_insert_instruments_and_timeout(instruments, monkeypatch):
    con = client(lambda _: httpx.Response(200, json={"data": [], "statistics": {"bytes_read": 81}}))
    try:
        con.execute("SELECT {value:String}", {"value": "PRIVATE"})
    finally:
        con.close()
    assert "app.clickhouse_queries_total" in instruments and "PRIVATE" not in str(instruments)
    instruments["app.clickhouse_bytes_read"][0].add.assert_called_once_with(81)

    replies = iter([httpx.Response(200), httpx.Response(200), httpx.Response(503)])
    con2 = client(lambda _: next(replies))
    try:
        for _ in range(2):
            con2.insert_rows("log_facts", ["country"], [("US",), ("US",)])
        with pytest.raises(ClickHouseError):
            con2.insert_rows("log_facts", ["country"], [("US",)])
    finally:
        con2.close()
    assert [c.args for c in instruments["app.clickhouse_rows_inserted_total"][0].add.call_args_list] == [(2,), (2,)]

    con3 = client(lambda _: pytest.fail("admission failed"))
    con3._slots = MagicMock()
    con3._slots.acquire.return_value = False
    try:
        with pytest.raises(ClickHouseError, match="pool"):
            con3.execute("SELECT 1")
    finally:
        con3.close()
    instruments["app.clickhouse_queries_total"][0].add.assert_any_call(1, {"outcome": "timeout"})

    monkeypatch.setattr(metrics, "_instrument", MagicMock(side_effect=RuntimeError("telemetry broken")))
    con4 = client(lambda _: httpx.Response(503))
    try:
        with pytest.raises(ClickHouseError, match="server error"):
            con4.execute("SELECT 1")
    finally:
        con4.close()


def test_observer_gauges_errors_and_stop(monkeypatch):
    cl, store, meter = MagicMock(), MagicMock(), MagicMock()
    cl.storage_health.return_value = {"up": 1, "disk_free": 40, "disk_total": 100}
    store.publication_lag_seconds.return_value = 12.5
    monkeypatch.setattr(observer, "get_meter", lambda: meter)
    monkeypatch.setattr(observer, "PgManifest", lambda: store)
    sampler = observer.ClickHouseObserver()
    sampler.start(cl)
    try:
        assert sampler.observe("up")[0].value == 1 and sampler.observe("disk_free")[0].value == 40
        assert sampler.observe("lag")[0].value == 12.5
        cl.storage_health.assert_called_once_with()

        cl.storage_health.side_effect = RuntimeError("PRIVATE")
        store.publication_lag_seconds.side_effect = RuntimeError("PRIVATE")
        sampler._sampled_at = 0
        assert (
            sampler.observe("up")[0].value == 0 and sampler.observe("disk_free") == [] and sampler.observe("lag") == []
        )

        sampler.stop()
        sampler.stop()
        assert sampler.observe("up") == []
        cl.close.assert_called_once_with()
    finally:
        sampler.stop()

    monkeypatch.setattr(observer.config, "load_clickhouse_config", lambda: None)
    make = MagicMock(side_effect=AssertionError("opened disabled client"))
    monkeypatch.setattr(observer, "ClickHouseClient", make)
    observer.start_clickhouse_observer()
    make.assert_not_called()


def _rows_from_fixture(rows_data: list[dict]) -> list[tuple]:
    out = []
    for idx, r in enumerate(rows_data):
        row_copy = dict(r)
        row_copy["row_ordinal"] = idx
        out.append(canonical_row(row_copy))
    return out


@pytest.fixture
def fixture():
    source = {"service_id": "TestPrototype", "name": "TestPrototype", "bucket": "test-bucket", "prefix": "logs"}
    fos = TinyFos()
    objects = FosArtifacts(source, client=fos)
    dataset = Dataset(
        source["service_id"],
        "test-dataset",
        "test-catalog",
        "logs_fixture",
        1,
        datetime(2026, 9, 1, tzinfo=UTC),
        datetime(2026, 9, 2, tzinfo=UTC),
        datetime.now(UTC) + timedelta(hours=1),
        0,
        digest_rows(()),
    )
    rows_data = [
        {
            "source_identity": "source",
            "timestamp": datetime(2026, 9, 1, 0, 0, 0),
            "country": None,
            "ip": "192.0.2.1",
            "url": "/",
            "conn_requests": 1,
        }
        for _ in range(5)
    ]
    yield dataset, objects, fos, rows_data


def test_fos_artifacts_roundtrip_corrupt_and_head_mismatch(fixture):
    dataset, objects, fos, rows_data = fixture
    all_rows = _rows_from_fixture(rows_data)
    artifacts = [objects.put(dataset, tuple(all_rows[i : i + 2])) for i in range(0, len(all_rows), 2)]
    rows = tuple(r for a in artifacts for r in objects.load(a).rows)
    assert [r[1] for r in rows] == list(range(5)) and digest_rows(rows) == digest_rows(tuple(all_rows))
    assert len(artifacts) == 3 and fos.puts == 3

    artifact = artifacts[0]
    with pytest.raises(ValueError, match="bucket"):
        objects.load(replace(artifact, artifact_uri=artifact.artifact_uri.replace("test-bucket", "other-bucket")))
    key = next(iter(fos.objects))
    payload, metadata = fos.objects[key]
    fos.objects[key] = (b"x" + payload[1:], metadata)
    with pytest.raises(ValueError, match="hash"):
        objects.load(artifact)

    fos.head_object = lambda **kw: {"ContentLength": 0, "Metadata": {}}
    with pytest.raises(ValueError, match="HEAD"):
        objects.put(dataset, tuple(all_rows))


@pytest.mark.parametrize(
    "mode",
    [
        ["--export", "--start", "2026-09-01", "--end", "2026-09-02"],
        ["--rebuild", "dataset"],
        ["--resume", "generation"],
    ],
)
def test_cli_dryrun_and_validation_and_flush(monkeypatch, mode):
    no_storage = MagicMock(side_effect=AssertionError("must not open storage"))
    for name in ("PgManifest", "FosArtifacts"):
        monkeypatch.setattr(f"scripts.clickhouse_replay.{name}", no_storage)
    assert run(parser().parse_args(["--service-id", "TestPrototype", *mode]))["dry_run"]
    for extra in (["--limit", "0"], ["--max-rows", "1000001"], ["--ttl-hours", "nan"]):
        with pytest.raises(ValueError):
            run(
                parser().parse_args(
                    [
                        "--service-id",
                        "TestPrototype",
                        "--export",
                        "--start",
                        "2026-09-01",
                        "--end",
                        "2026-09-02",
                        *extra,
                    ]
                )
            )
    events = []
    monkeypatch.setattr("sys.argv", ["replay", "--service-id", "TestPrototype", "--rebuild", "fixture"])
    monkeypatch.setattr(clickhouse_replay, "force_flush", lambda: events.append("flush"))
    monkeypatch.setattr(clickhouse_replay, "close_clickhouse_client", lambda: events.append("close"))
    monkeypatch.setattr(clickhouse_replay, "run", lambda args: {"dry_run": True})
    assert clickhouse_replay.main() == 0 and events == ["flush", "close"]
    events.clear()
    monkeypatch.setattr(clickhouse_replay, "run", MagicMock(side_effect=ValueError("PRIVATE")))
    assert clickhouse_replay.main() == 1 and events == ["flush", "close"]


@pytest.fixture
def manifest(monkeypatch):
    monkeypatch.setenv("METADATA_DSN", "postgresql://placeholder")
    pool, con = MagicMock(), MagicMock()
    pool.connection.return_value.__enter__.return_value = con
    monkeypatch.setattr("backend.core.clickhouse.get_pg_pool", lambda: pool)
    return PgManifest(), con


def result(con, row=None, rows=None, count=1):
    cursor = MagicMock()
    cursor.fetchone.return_value = row
    cursor.fetchall.return_value = rows or []
    cursor.rowcount = count
    con.execute.return_value = cursor


def test_admin_manifest_transactions_and_status(manifest):
    store, con = manifest
    store.bounded = True
    with store.transaction():
        pass
    store.pool.connection.assert_called_once_with(timeout=2)
    assert [c.args[0] for c in con.execute.call_args_list] == [
        "SET LOCAL statement_timeout = '2s'",
        "SET LOCAL lock_timeout = '2s'",
    ]
    now = datetime.now(UTC)
    rows = iter(
        [
            {"schema_version": 1},
            {"pending_age": 23, "last_published_at": now},
            {
                "generation": "g",
                "dataset_id": "d",
                "target_identity": "old-target",
                "coverage_start": now,
                "coverage_end": now,
                "expires_at": now,
                "expired": True,
                "coverage_age_seconds": 25,
            },
            {"n": 1},
        ]
    )
    con.execute.return_value.fetchone.side_effect = lambda: next(rows)
    con.execute.return_value.fetchall.return_value = [{"status": "failed", "n": 2}]
    status = store.admin_status("service", "target")
    assert status["schema_version"] == 1 and status["publication_counts"]["failed"] == 2
    assert status["active_generation"]["expired"] is True and "target_identity" not in status["active_generation"]


@pytest.mark.parametrize("generation", [None, "g"])
def test_replay_preview_only_reads_and_checks_service_references(manifest, generation):
    store, con = manifest
    dataset, _, _ = fixture_manifest()
    rows = (
        [{"dataset_id": "dataset", "status": "building", "target_identity": "target", "current_revision": True}]
        if generation
        else []
    )
    rows.extend([{"expires_at": dataset.expires_at, "schema_version": CLICKHOUSE_SCHEMA_VERSION}, {"n": 3}])
    if generation:
        rows.append({"n": 2})
    con.execute.return_value.fetchone.side_effect = rows
    assert store.replay_preview(
        "service", dataset_id=None if generation else "dataset", generation=generation, target="target", limit=1
    ) == {"dataset_id": "dataset", "artifact_count": 3, "planned_artifacts": 1}


@pytest.mark.parametrize("case", ["missing", "expired", "schema", "oversized", "retired", "superseded", "target"])
def test_replay_preview_rejects_unreplayable_references(manifest, case):
    store, con = manifest
    dataset, _, _ = fixture_manifest()
    generation = "g" if case in ("retired", "superseded", "target") else None
    if generation:
        rows = [
            {
                "dataset_id": "dataset",
                "status": "retired" if case == "retired" else "building",
                "current_revision": case != "superseded",
                "target_identity": "other" if case == "target" else "target",
            }
        ]
    elif case == "missing":
        rows = [None]
    else:
        rows = [
            {
                "expires_at": datetime.now(UTC) - timedelta(seconds=1) if case == "expired" else dataset.expires_at,
                "schema_version": 99 if case == "schema" else CLICKHOUSE_SCHEMA_VERSION,
            },
            {"n": 101},
        ]
    con.execute.return_value.fetchone.side_effect = rows
    with pytest.raises(LookupError if case == "missing" else ValueError):
        store.replay_preview(
            "service", dataset_id=None if generation else "dataset", generation=generation, target="target", limit=100
        )


def test_manifest_lag_dataset_generation_claim_and_pending(manifest, monkeypatch):
    store, con = manifest
    result(con, {"lag_seconds": 42.5})
    assert store.publication_lag_seconds() == 42.5
    result(con, {"lag_seconds": None})
    assert store.publication_lag_seconds() == 0
    dataset, artifact, _ = fixture_manifest()
    result(con, asdict(dataset))
    assert store.dataset(dataset.service_id, dataset.dataset_id) == dataset
    result(con)
    with pytest.raises(ValueError, match="not found"):
        store.dataset(dataset.service_id, dataset.dataset_id)
    result(con, asdict(replace(dataset, expires_at=datetime.now(UTC) - timedelta(seconds=1))))
    with pytest.raises(ValueError, match="expired"):
        store.dataset(dataset.service_id, dataset.dataset_id)
    result(con, asdict(replace(dataset, schema_version=99)))
    with pytest.raises(ValueError, match="unsupported"):
        store.dataset(dataset.service_id, dataset.dataset_id)
    result(con, {"dataset_id": dataset.dataset_id})
    assert store.generation(dataset.service_id, "generation") == {"dataset_id": dataset.dataset_id}
    monkeypatch.setattr(store, "generation", lambda *a: {"dataset_id": dataset.dataset_id})
    monkeypatch.setattr(store, "dataset", lambda *a: dataset)
    result(con, asdict(artifact))
    assert store.artifact(dataset.service_id, "generation", artifact.batch_id) == artifact
    result(con, rows=[asdict(artifact)])
    assert store.artifacts(dataset.service_id, dataset.dataset_id) == [artifact]
    result(con, {"revision": 4})
    assert len(store.begin_generation(dataset.service_id, dataset.dataset_id, "target")) == 32
    result(con, {"lease_fence": 3})
    assert store.claim("service", "generation", "batch") == 3
    with pytest.raises(ValueError):
        store.claim("service", "generation", "batch", lease_seconds=301)
    assert store.finish("service", "generation", "batch", 3, digest="digest")
    result(con, count=0)
    assert not store.finish("service", "generation", "batch", 2, digest=None, error="TimeoutError")
    result(con, rows=[{"batch_id": "b"}])
    assert store.pending("s", "g", 1) == ["b"]
    with pytest.raises(ValueError):
        store.pending("s", "g", 1001)
    result(con)
    assert store.selected("s") is None


@pytest.mark.parametrize(
    "scenario,activated", [("valid", True), ("missing", False), ("revision", False), ("pending", False)]
)
def test_activation_requires_complete_membership_locked_revision_and_live_target(manifest, scenario, activated):
    store, con = manifest
    dataset, _, _ = fixture_manifest()
    gen = {
        "status": "building",
        "target_identity": "target",
        "selection_revision": 2 if scenario == "revision" else 3,
        "expires_at": dataset.expires_at,
        "dataset_id": dataset.dataset_id,
    }
    rows = [None if scenario == "missing" else {"revision": 3}, gen, {"n": int(scenario == "pending")}]
    con.execute.side_effect = lambda sql, params: MagicMock(
        fetchone=MagicMock(return_value=rows.pop(0) if sql.startswith("SELECT") else None)
    )
    assert store.activate(dataset.service_id, "generation", "target") is activated


def test_schema_ddl_postgres_manifest_and_validation(monkeypatch):
    ddl = schema.CLICKHOUSE_FACT_DDL
    assert "ReplacingMergeTree" in ddl and "PARTITION BY (service_id, generation)" in ddl
    assert "ORDER BY (service_id, generation, batch_id, row_ordinal)" in ddl and "TTL" not in ddl
    assert all(f"    {col} " in ddl for col in CLICKHOUSE_FACT_COLUMNS)

    statements = pg_schema_statements()
    for name in ("datasets", "artifacts", "generations", "publications", "service_selection", "schema_state"):
        assert any(f"CREATE TABLE IF NOT EXISTS clickhouse_{name} (" in s for s in statements)

    monkeypatch.setenv("METADATA_DSN", "postgresql://placeholder")
    all_system_tables = [{"name": tbl, "engine_full": ""} for tbl in (*schema._SYSTEM_LOG_TTL_TABLES, "metric_log")]
    cl2 = MagicMock()
    cl2.execute.side_effect = lambda sql: all_system_tables if "FROM system.tables" in sql else []
    schema.maintain_clickhouse_system_tables(cl2)
    assert cl2.execute.call_count == 14  # 1 system.tables read + 3 truncates + 10 TTL alters (metric_log skipped)
    cl_trunc_only = MagicMock()
    cl_trunc_only.execute.side_effect = lambda sql: all_system_tables if "FROM system.tables" in sql else []
    schema.maintain_clickhouse_system_tables(cl_trunc_only, apply_ttl=False)
    assert cl_trunc_only.execute.call_count == 4  # 1 system.tables read + 3 truncates

    cl = MagicMock()
    with (
        patch.object(schema, "target_identity", lambda c: "target"),
        patch.object(schema, "_record_schema", MagicMock()),
        patch.object(schema, "maintain_clickhouse_system_tables", MagicMock()),
    ):
        schema.create_clickhouse_schema(cl)
        cl.execute.assert_called_with(schema.CLICKHOUSE_FACT_DDL)

    monkeypatch.delenv("METADATA_DSN", raising=False)
    with pytest.raises(RuntimeError, match="Postgres"):
        schema.create_clickhouse_schema(MagicMock())

    cl3 = MagicMock()
    cl3.execute.return_value = [{"uuid": "target", "engine": "MergeTree"}]
    with pytest.raises(RuntimeError, match="schema"):
        schema.target_identity(cl3)

    tables = [
        {
            "uuid": "target",
            "engine": "ReplacingMergeTree",
            "sorting_key": "service_id, generation, batch_id, row_ordinal",
            "partition_key": "(service_id, generation)",
        }
    ]
    columns = [{"name": name, "type": kind} for name, kind in schema.FACT_TYPES]
    cl3.execute.side_effect = [tables, columns]
    assert schema.target_identity(cl3) == "target"
    cl3.execute.side_effect = [tables, columns[:-1]]
    with pytest.raises(RuntimeError, match="columns mismatch"):
        schema.target_identity(cl3)

    monkeypatch.setenv("METADATA_DSN", "postgresql://placeholder")
    pool, con = MagicMock(), MagicMock()
    pool.connection.return_value.__enter__.return_value = con
    monkeypatch.setattr(schema.pg_connection, "get_pg_pool", lambda: pool)
    schema._record_schema("target")
    con.transaction.assert_called_once()

    monkeypatch.setattr(schema, "get_clickhouse_client", lambda: None)
    with pytest.raises(RuntimeError, match="disabled"):
        schema.main()
    cl4, pool2 = MagicMock(), MagicMock()
    monkeypatch.setattr(schema, "get_clickhouse_client", lambda: cl4)
    monkeypatch.setattr(schema, "create_clickhouse_schema", lambda c: None)
    monkeypatch.setattr(schema.pg_connection, "is_postgres", lambda: True)
    monkeypatch.setattr(schema.pg_connection, "get_pg_pool", lambda: pool2)
    schema.main()
    cl4.close.assert_called_once()
    pool2.close.assert_called_once()


@pytest.mark.no_postgres
def test_maintain_clickhouse_system_tables_ttls_and_orphans():
    table_rows = [
        {"name": "asynchronous_metric_log", "engine_full": "MergeTree ORDER BY event_date"},
        {"name": "text_log", "engine_full": "MergeTree ORDER BY event_date"},
        {"name": "query_log", "engine_full": "MergeTree ORDER BY event_date"},
        {"name": "part_log", "engine_full": "MergeTree ORDER BY event_date"},
        {"name": "error_log", "engine_full": "MergeTree ORDER BY event_date TTL event_date + INTERVAL 1 DAY"},
        {"name": "trace_log", "engine_full": "MergeTree ORDER BY event_date"},
        {"name": "metric_log", "engine_full": "MergeTree ORDER BY event_date TTL event_date + toIntervalDay(1)"},
        {"name": "query_views_log", "engine_full": "MergeTree ORDER BY event_date"},
        {"name": "background_schedule_pool_log", "engine_full": "MergeTree ORDER BY event_date"},
        {"name": "query_log_0", "engine_full": "MergeTree ORDER BY event_date"},
        {"name": "background_schedule_pool_log_2", "engine_full": "MergeTree ORDER BY event_date"},
        {"name": "users_0", "engine_full": "MergeTree ORDER BY name"},
        {"name": "query_log_0; DROP TABLE users", "engine_full": "MergeTree ORDER BY event_date"},
    ]
    cl = MagicMock()
    cl.execute.side_effect = lambda sql: (
        table_rows if sql == "SELECT name, engine_full FROM system.tables WHERE database = 'system'" else []
    )
    schema.maintain_clickhouse_system_tables(cl)
    executed = [call.args[0] for call in cl.execute.call_args_list]
    assert executed.count("SELECT name, engine_full FROM system.tables WHERE database = 'system'") == 1
    truncated = [sql for sql in executed if sql.startswith("TRUNCATE TABLE")]
    assert truncated == [
        "TRUNCATE TABLE IF EXISTS system.trace_log",
        "TRUNCATE TABLE IF EXISTS system.metric_log",
    ]
    altered = [sql for sql in executed if sql.startswith("ALTER TABLE")]
    for tbl in (
        "asynchronous_metric_log",
        "text_log",
        "query_log",
        "part_log",
        "trace_log",
        "query_views_log",
        "background_schedule_pool_log",
    ):
        assert f"ALTER TABLE system.{tbl} MODIFY TTL event_date + INTERVAL 1 DAY" in altered
    for skipped_tbl in ("metric_log", "error_log", "processors_profile_log", "query_metric_log"):
        assert f"ALTER TABLE system.{skipped_tbl} MODIFY TTL event_date + INTERVAL 1 DAY" not in altered
    dropped = [sql for sql in executed if sql.startswith("DROP TABLE")]
    assert dropped == [
        "DROP TABLE IF EXISTS system.query_log_0",
        "DROP TABLE IF EXISTS system.background_schedule_pool_log_2",
    ]

    cl_trunc_only = MagicMock()
    cl_trunc_only.execute.side_effect = lambda sql: (
        table_rows if sql == "SELECT name, engine_full FROM system.tables WHERE database = 'system'" else []
    )
    schema.maintain_clickhouse_system_tables(cl_trunc_only, apply_ttl=False)
    trunc_only_sql = [call.args[0] for call in cl_trunc_only.execute.call_args_list]
    assert trunc_only_sql == [
        "SELECT name, engine_full FROM system.tables WHERE database = 'system'",
        "TRUNCATE TABLE IF EXISTS system.trace_log",
        "TRUNCATE TABLE IF EXISTS system.metric_log",
    ]


def _fake_store() -> tuple[PostgresControlPlane, MagicMock, MagicMock]:
    pool, connection = MagicMock(), MagicMock()
    pool.connection.return_value.__enter__.return_value = connection
    connection.transaction.return_value.__enter__.return_value = connection
    return PostgresControlPlane(pool=pool), pool, connection


def _owner_row(
    *,
    service_id: str = "svc",
    epoch: int = 1,
    owner: str = "standard",
    previous: str | None = None,
    cursor: str = "cursor-1",
    drained: bool = False,
    committed: bool = False,
    rollback_allowed: bool = False,
) -> dict[str, object]:
    return {
        "service_id": service_id,
        "owner_epoch": epoch,
        "current_owner": owner,
        "previous_owner": previous,
        "source_cursor": cursor,
        "drain_complete": drained,
        "cutover_committed": committed,
        "rollback_allowed": rollback_allowed,
    }


def _source_row(
    *,
    object_id: str = "object-1",
    service_id: str = "svc",
    object_key: str = "raw/one.gz",
    status: str = "discovered",
    lease_until: datetime | None = None,
    generation: int = 0,
    owner_epoch: int | None = None,
    last_error: str | None = None,
) -> dict[str, object]:
    return {
        "object_id": object_id,
        "service_id": service_id,
        "domain": "request",
        "object_key": object_key,
        "checksum": "sha256:source",
        "size_bytes": 12,
        "version": "v1",
        "status": status,
        "owner": None,
        "lease_until": lease_until,
        "lease_generation": generation,
        "archive_manifest_id": None,
        "owner_epoch": owner_epoch,
        "malformed_rows": 0,
        "accepted_rows": 3,
        "last_error": last_error,
    }


def _archive_row(
    *,
    manifest_id: str = "manifest-1",
    service_id: str = "svc",
    state: str = "manifest_prepared",
    owner_epoch: int = 1,
) -> dict[str, object]:
    start = datetime(2026, 9, 1, tzinfo=UTC)
    return {
        "manifest_id": manifest_id,
        "service_id": service_id,
        "domain": "request",
        "source_key": "raw/one.gz",
        "source_checksum": "sha256:source",
        "source_size": 12,
        "source_version": "v1",
        "artifact_uri": "s3://archive/manifest-1.parquet",
        "artifact_checksum": "sha256:artifact",
        "artifact_size": 128,
        "row_count": 3,
        "byte_count": 256,
        "canonical_digest": "digest",
        "schema_version": "archive.v1",
        "transform_version": "normalize.v1",
        "coverage_start": start,
        "coverage_end": start + timedelta(minutes=1),
        "retention_deadline": start + timedelta(days=1),
        "deletion_authorization_deadline": start + timedelta(days=2),
        "archive_epoch": 1,
        "owner_epoch": owner_epoch,
        "state": state,
    }


def test_schema_and_operational_snapshot_and_db_errors() -> None:
    store, pool, connection = _fake_store()
    store.create_schema()
    # The schema transaction commits first; the reaper index then builds on its own autocommit connection.
    assert pool.connection.call_count == 2
    connection.transaction.assert_called_once_with()
    statements = [c.args[0] for c in connection.execute.call_args_list]
    ddl = next(s for s in statements if "CREATE TABLE IF NOT EXISTS" in s)
    assert statements.index(ddl) < statements.index("SELECT pg_try_advisory_lock(%s)")
    for tbl in (
        "high_scale_ownership",
        "high_scale_source_objects",
        "high_scale_archive_manifests",
        "high_scale_batch_claims",
        "high_scale_deletion_authorizations",
        "high_scale_migration_state",
        "high_scale_migration_desired_membership",
    ):
        assert f"CREATE TABLE IF NOT EXISTS {tbl}" in ddl

    store2, _, con2 = _fake_store()
    con2.execute.side_effect = [
        MagicMock(),
        MagicMock(fetchall=MagicMock(return_value=[("request", "claimed", 4)])),
        MagicMock(fetchall=MagicMock(return_value=[("request", 9.5)])),
        MagicMock(fetchall=MagicMock(return_value=[("request", 2, 120, 3.25)])),
    ]
    assert store2.operational_snapshot("svc") == {
        "source_objects": [{"domain": "request", "status": "claimed", "count": 4}],
        "source_age": [{"domain": "request", "age_seconds": 9.5}],
        "publications": [{"domain": "request", "pending": 2, "published_rows": 120, "lag_seconds": 3.25}],
    }
    assert con2.execute.call_count == 4

    store3, _, con3 = _fake_store()
    con3.execute.side_effect = RuntimeError("database unavailable")
    with pytest.raises(RuntimeError, match="database unavailable"):
        store3.create_schema()


def test_discover_and_claim_source_fencing() -> None:
    store, _, connection = _fake_store()
    c0, c1 = MagicMock(), MagicMock()
    c0.fetchone.return_value = _owner_row(owner="high_scale", epoch=1)
    c1.fetchone.return_value = _source_row(status="discovered")
    connection.execute.side_effect = [c0, c1]
    res = store.discover_source(
        "svc",
        "rum_errors",
        "raw/one.gz",
        "sha256:source",
        size_bytes=12,
        version="v1",
        expected_owner="high_scale",
        expected_owner_epoch=1,
    )
    assert res.object_id == "object-1" and len(connection.execute.call_args_list) == 2

    connection.execute.side_effect = [c0, c1]
    with pytest.raises(ValueError, match="identity changed"):
        store.discover_source(
            "svc",
            "request",
            "raw/one.gz",
            "sha256:different",
            size_bytes=12,
            version="v1",
            expected_owner="high_scale",
            expected_owner_epoch=1,
        )

    now = datetime(2026, 9, 11, tzinfo=UTC)
    c_own = MagicMock(fetchone=MagicMock(return_value=_owner_row()))
    c_src = MagicMock(
        fetchone=MagicMock(return_value=_source_row(lease_until=now + timedelta(seconds=30), generation=4))
    )
    connection.execute.side_effect = [c_own, c_src]
    res2 = store.claim_source(
        "svc", "raw/one.gz", "worker-2", expected_owner="standard", expected_owner_epoch=1, now=now
    )
    assert res2.object_id == "object-1" and res2.claimed is False and res2.lease_generation == 4

    src_w1 = _source_row(lease_until=now + timedelta(seconds=30), generation=4)
    src_w1["owner"] = "worker-1"
    connection.execute.side_effect = [c_own, MagicMock(fetchone=MagicMock(return_value=src_w1))]
    res3 = store.claim_source(
        "svc", "raw/one.gz", "worker-1", expected_owner="standard", expected_owner_epoch=1, now=now
    )
    assert res3.object_id == "object-1" and res3.claimed is True and res3.lease_generation == 4

    connection.execute.reset_mock()
    connection.execute.side_effect = None
    connection.execute.return_value.fetchone.return_value = _owner_row(epoch=2)
    with pytest.raises(ValueError, match="owner epoch"):
        store.claim_source("svc", "raw/one.gz", "worker-1", expected_owner="standard", expected_owner_epoch=1)
    assert len(connection.execute.call_args_list) == 1


def test_mark_source_missing_and_cursors() -> None:
    store, _, connection = _fake_store()
    source = _source_row(status="claimed", owner_epoch=1)
    c_own = MagicMock(fetchone=MagicMock(return_value=_owner_row(owner="high_scale", epoch=1)))
    connection.execute.side_effect = [c_own, MagicMock(fetchone=MagicMock(return_value=source)), MagicMock()]
    store.mark_source_missing(
        "svc",
        "raw/one.gz",
        expected_owner="high_scale",
        expected_owner_epoch=1,
        error="source object is missing from storage: raw/one.gz",
    )
    update_sql, update_params = connection.execute.call_args_list[2].args
    assert "status='source_missing'" in update_sql and update_params[-1] == source["object_id"]

    connection.execute.reset_mock()
    connection.execute.side_effect = [
        c_own,
        MagicMock(fetchone=MagicMock(return_value=_source_row(status="source_missing", owner_epoch=1))),
    ]
    store.mark_source_missing("svc", "raw/one.gz", expected_owner="high_scale", expected_owner_epoch=1, error="retry")
    assert len(connection.execute.call_args_list) == 2

    connection.execute.side_effect = [
        c_own,
        MagicMock(fetchone=MagicMock(return_value=_source_row(status="acknowledged", owner_epoch=1))),
    ]
    with pytest.raises(ValueError, match="durably archived"):
        store.mark_source_missing(
            "svc", "raw/one.gz", expected_owner="high_scale", expected_owner_epoch=1, error="missing"
        )

    connection.execute.reset_mock()
    connection.execute.side_effect = None
    connection.execute.return_value.fetchone.return_value = _owner_row(owner="high_scale", epoch=2)
    with pytest.raises(ValueError, match="owner epoch"):
        store.mark_source_missing(
            "svc", "raw/one.gz", expected_owner="high_scale", expected_owner_epoch=1, error="missing"
        )

    connection.execute.reset_mock()
    connection.execute.side_effect = [
        MagicMock(fetchone=MagicMock(return_value=_owner_row(owner="high_scale", epoch=4, cursor="cursor-1"))),
        MagicMock(),
        MagicMock(fetchone=MagicMock(return_value=_owner_row(owner="high_scale", epoch=4, cursor="cursor-2"))),
    ]
    res = store.advance_source_cursor("svc", "cursor-2", expected_owner="high_scale", expected_owner_epoch=4)
    assert res.source_cursor == "cursor-2"
    assert connection.execute.call_args_list[1].args[1] == ("cursor-2", "svc", 4, "high_scale")

    connection.execute.reset_mock()
    connection.execute.side_effect = None
    connection.execute.return_value = MagicMock(fetchone=MagicMock(return_value=None))
    assert store.source_cursor_for("svc", "rum_vitals") == INITIAL_SOURCE_CURSOR
    assert not any("high_scale_ownership" in c.args[0] for c in connection.execute.call_args_list)

    connection.execute.return_value = MagicMock(fetchone=MagicMock(return_value=("__terminal__:raw/rum/a.gz",)))
    assert store.source_cursor_for("svc", "rum_vitals") == "__terminal__:raw/rum/a.gz"


def test_archive_transitions_deletion_and_manifests_covering() -> None:
    store, _, connection = _fake_store()
    current, updated = _archive_row(), _archive_row(state="manifest_committed")
    connection.execute.side_effect = [
        MagicMock(fetchone=MagicMock(return_value=current)),
        MagicMock(),
        MagicMock(fetchone=MagicMock(return_value=updated)),
    ]
    res = store.transition_archive_manifest(
        "manifest-1",
        expected_state=ArchiveState.MANIFEST_PREPARED,
        next_state=ArchiveState.MANIFEST_COMMITTED,
        expected_owner_epoch=1,
    )
    assert res.state is ArchiveState.MANIFEST_COMMITTED
    assert connection.execute.call_args_list[1].args[1] == ("manifest_committed", "manifest-1", 1, "manifest_prepared")

    connection.execute.reset_mock()
    connection.execute.side_effect = [MagicMock(fetchone=MagicMock(return_value=current))]
    with pytest.raises(ValueError, match="owner epoch"):
        store.transition_archive_manifest(
            "manifest-1",
            expected_state=ArchiveState.MANIFEST_PREPARED,
            next_state=ArchiveState.MANIFEST_COMMITTED,
            expected_owner_epoch=2,
        )

    connection.execute.reset_mock()
    with pytest.raises(ValueError, match="active replay lease"):
        store.authorize_source_delete(
            "svc", "raw/one.gz", manifest_id="manifest-1", expected_owner_epoch=1, replay_lease_active=True
        )
    connection.execute.assert_not_called()

    connection.execute.side_effect = None
    connection.execute.return_value = MagicMock(
        fetchall=MagicMock(return_value=[_source_row(status="acknowledged"), _source_row(status="archived")])
    )
    res_del = store.deletable_sources("svc", limit=2)
    assert len(res_del) == 2 and all(r.object_id == "object-1" for r in res_del)
    sql, params = connection.execute.call_args.args
    assert "high_scale_source_objects" in sql and "high_scale_archive_manifests" in sql and params == ("svc", 2)
    with pytest.raises(ValueError, match="limit"):
        store.deletable_sources("svc", limit=0)

    connection.execute.return_value = MagicMock(
        fetchall=MagicMock(return_value=[_archive_row(manifest_id="m1"), _archive_row(manifest_id="m2")])
    )
    start, end = datetime(2026, 9, 1, tzinfo=UTC), datetime(2026, 9, 1, 1, tzinfo=UTC)
    res_cov = store.manifests_covering("svc", "request", start, end)
    assert [m.manifest_id for m in res_cov] == ["m1", "m2"]
    with pytest.raises(ValueError, match="range"):
        store.manifests_covering("svc", "request", start, start - timedelta(minutes=1))


def _manifest(*, service_id: str = "svc", manifest_id: str = "manifest-1") -> ArchiveManifest:
    start = datetime(2026, 9, 1, tzinfo=UTC)
    source = ArchiveSourceObject(service_id, "request", "raw/one.gz", "sha256:source", 12, "v1")
    artifact = ArchiveArtifact(
        "s3://archive/manifest-1.parquet", "sha256:artifact", 128, 3, 256, "digest", "archive.v1", "normalize.v1"
    )
    return ArchiveManifest(
        manifest_id,
        source,
        artifact,
        start,
        start + timedelta(minutes=1),
        start + timedelta(days=1),
        start + timedelta(days=2),
        1,
    )


@pytest.mark.postgres_integration
def test_postgres_control_plane_end_to_end() -> None:
    dsn = require_gate("HIGH_SCALE_POSTGRES_TEST_DSN")

    service_id = f"test-high-scale-{uuid4()}"
    pool = ConnectionPool(conninfo=dsn, kwargs={"autocommit": False}, min_size=1, max_size=2, timeout=5)
    store = PostgresControlPlane(pool=pool, pool_timeout=5)
    manifest = _manifest(service_id=service_id)
    try:
        pool.open(wait=True)
        store.create_schema()
        owner = store.initialize_owner(service_id, owner="standard", source_cursor="cursor-0")
        source = store.discover_source(
            service_id,
            "request",
            "raw/one.gz",
            "sha256:source",
            size_bytes=12,
            version="v1",
            expected_owner="standard",
            expected_owner_epoch=owner.owner_epoch,
        )
        store.claim_source(
            service_id,
            source.object_key,
            "worker-1",
            expected_owner="standard",
            expected_owner_epoch=owner.owner_epoch,
        )
        store.register_archive_manifest(manifest, owner_epoch=owner.owner_epoch)
        for current, next_state in (
            (ArchiveState.ARTIFACT_UPLOADING, ArchiveState.ARTIFACT_VERIFIED),
            (ArchiveState.ARTIFACT_VERIFIED, ArchiveState.MANIFEST_PREPARED),
            (ArchiveState.MANIFEST_PREPARED, ArchiveState.MANIFEST_COMMITTED),
        ):
            store.transition_archive_manifest(
                manifest.manifest_id,
                expected_state=current,
                next_state=next_state,
                expected_owner_epoch=owner.owner_epoch,
            )
        store.acknowledge_sources_batch(
            service_id,
            [source.object_key],
            manifest_id=manifest.manifest_id,
            expected_owner_epoch=owner.owner_epoch,
            claim_tokens=(store.source(service_id, source.object_key).claim_token,),
        )
        store.transition_archive_manifest(
            manifest.manifest_id,
            expected_state=ArchiveState.MANIFEST_COMMITTED,
            next_state=ArchiveState.DELETION_ELIGIBLE,
            expected_owner_epoch=owner.owner_epoch,
        )
        store.authorize_source_delete(
            service_id,
            source.object_key,
            manifest_id=manifest.manifest_id,
            expected_owner_epoch=owner.owner_epoch,
            now=manifest.deletion_authorization_deadline + timedelta(seconds=1),
        )
        store.mark_source_deleted(
            service_id, source.object_key, manifest_id=manifest.manifest_id, expected_owner_epoch=owner.owner_epoch
        )
        assert store.archive_manifest(manifest.manifest_id).state is ArchiveState.SOURCE_DELETED
    finally:
        try:
            with pool.connection(timeout=5) as connection, connection.transaction():
                connection.execute(
                    "DELETE FROM high_scale_deletion_authorizations WHERE object_id IN "
                    "(SELECT object_id FROM high_scale_source_objects WHERE service_id=%s)",
                    (service_id,),
                )
                for tbl in ("high_scale_source_objects", "high_scale_archive_manifests", "high_scale_ownership"):
                    connection.execute(f"DELETE FROM {tbl} WHERE service_id=%s", (service_id,))
        finally:
            pool.close()


def test_sections_propagation_queue_wait_persistence_and_nesting(monkeypatch) -> None:
    trace = HighScaleSections("service-test", "security")
    token = current_attribution.set(Attribution(kind="admin", request_id="request-test"))
    try:
        with ThreadPoolExecutor(max_workers=2) as pool:
            futures = [
                pool.submit(contextvars.copy_context().run, trace.run, name, current_clickhouse_scope, source="fact")
                for name in ("tls", "bots")
            ]
            rows = [future.result() for future in futures]
    finally:
        current_attribution.reset(token)
    assert {r["service_id"] for r in rows} == {"service-test"} and {r["request_id"] for r in rows} == {"request-test"}
    assert {r["section"] for r in rows} == {"security.tls", "security.bots"}
    assert len({r["section_id"] for r in rows}) == 2 and len(trace.timings()) == 2
    assert all(r["source"] == "fact" and r["current_execution"] is True for r in trace.timings())
    assert current_clickhouse_scope()["service_id"] is None

    clock = [0.0]
    monkeypatch.setattr("backend.core.request_telemetry.time.perf_counter", lambda: clock[0])
    trace2 = HighScaleSections("service-test", "network")
    ready, release = threading.Event(), threading.Event()
    with ThreadPoolExecutor(max_workers=1) as pool:
        blocker = pool.submit(lambda: (ready.set(), release.wait(3)))
        assert ready.wait(3)
        future = trace2.submit(
            pool, "heatmap", lambda: (clock.__setitem__(0, clock[0] + 0.05), "result")[1], source="fact"
        )
        clock[0] = 0.02
        release.set()
        assert future.result(timeout=3) == "result"
        blocker.result(timeout=3)
    obs = trace2.timings()[0]
    assert obs["executor_dispatch"] == "thread_pool" and obs["executor_wait_ms"] == pytest.approx(20)
    assert obs["time_ms"] == pytest.approx(50)

    active, persist = MagicMock(return_value="wrong-active-service"), MagicMock()
    monkeypatch.setattr(config, "get_active_service_id", active)
    monkeypatch.setattr(usage_log, "log_telemetry_query", persist)
    t_page = telemetry._PAGE_LOAD_ID.set("page-test")
    try:
        telemetry.record_telemetry_query("clickhouse", "SELECT 1", 2, allow_active_service_fallback=False)
        assert active.call_count == persist.call_count == 0
        telemetry.record_telemetry_query(
            "clickhouse",
            "SELECT 1",
            2,
            service_id="service-test",
            request_id="request-test",
            allow_active_service_fallback=False,
        )
    finally:
        telemetry._PAGE_LOAD_ID.reset(t_page)
    assert active.call_count == 0 and persist.call_args.kwargs["service_id"] == "service-test"
    assert persist.call_args.kwargs["request_id"] == "request-test"

    parent, child, scopes = (
        HighScaleSections("service-parent", "network"),
        HighScaleSections("service-child", "cmcd"),
        [],
    )

    def fails():
        scopes.append(current_clickhouse_scope())
        raise ValueError("private-value")

    def outer():
        scopes.append(current_clickhouse_scope())
        with pytest.raises(ValueError, match="private-value"):
            child.run("overview", fails, source="projected_fact")
        scopes.append(current_clickhouse_scope())

    parent.run("health", outer, source="fact")
    assert [r["service_id"] for r in scopes] == ["service-parent", "service-child", "service-parent"]
    assert scopes[1]["parent_section_id"] == scopes[0]["section_id"] and child.timings()[0]["outcome"] == "error"
    assert "private-value" not in str(child.timings()) and current_clickhouse_scope()["section_id"] is None


@pytest.mark.no_postgres
def test_rewrite_publication_fence_skips_cf_literal_rewrite_on_console_wrapper_and_star_subqueries(
    settings, monkeypatch
) -> None:
    c = ch.ClickHouseClient(settings, transport=httpx.MockTransport(lambda _r: response([])))
    try:
        c._enable_cf_rewrite_in_tests = True
        monkeypatch.setattr(c, "_get_pending_batches", lambda _sid: _snapshot({"request": (_BATCH_A,)}))

        direct_sql = "SELECT custom_fields['pop'] FROM request_facts WHERE service_id = {service_id:String}"
        assert "`_cf_pop`" in c.rewrite_publication_fence(direct_sql, {"service_id": "svc_alpha"})

        for console_or_star_sql in (
            "SELECT * FROM (\nSELECT url, custom_fields['pop'], custom_fields['status'] FROM request_facts\n) LIMIT 51",
            "WITH q AS (SELECT * FROM request_facts) SELECT q.url, q.custom_fields['pop'] FROM q WHERE q.custom_fields['status'] = '200'",
            "SELECT sub.url, sub.custom_fields['pop'] FROM (SELECT a.* FROM request_facts AS a) AS sub WHERE sub.custom_fields['status'] = '200'",
        ):
            out = c.rewrite_publication_fence(console_or_star_sql, {"service_id": "svc_alpha"})
            assert "`_cf_" not in out, f"Unexpected _cf_ rewrite in: {out}"
            assert "custom_fields['pop']" in out

        # Explicit rewrite_cf=False skips `_cf_*` while preserving publication fence:
        fenced_sql = (
            "SELECT custom_fields['pop'] FROM request_facts WHERE service_id = {service_id:String} "
            "AND batch_id IN (SELECT batch_id FROM high_scale_batch_publications FINAL "
            "WHERE domain = 'request' AND service_id = {service_id:String})"
        )
        out_no_cf = c.rewrite_publication_fence(fenced_sql, {"service_id": "svc_alpha"}, rewrite_cf=False)
        assert "`_cf_pop`" not in out_no_cf
        assert "custom_fields['pop']" in out_no_cf
        assert (
            f"(batch_id NOT IN (toUUID('{_BATCH_A}')) AND batch_id NOT IN (SELECT toUUID(batch_id) "
            "FROM high_scale_batch_publications " in out_no_cf
        )

        regex_literal_sql = (
            "SELECT 'impossible_distance' AS _q, formatRow('JSONEachRow', *) AS _r FROM ("
            "WITH base AS (SELECT custom_fields['ja4'] AS ja4 FROM request_facts WHERE service_id = {service_id:String}) "
            "SELECT ja4 FROM base"
            ") UNION ALL "
            "SELECT 'crawler_disparity' AS _q, formatRow('JSONEachRow', *) AS _r FROM ("
            "WITH base AS (SELECT custom_fields['ua'] AS ua FROM request_facts WHERE service_id = {service_id:String}) "
            "SELECT replaceRegexpOne(ua, '(bot).*$', '') FROM base"
            ")"
        )
        out_regex = c.rewrite_publication_fence(regex_literal_sql, {"service_id": "svc_alpha"})
        assert "custom_fields[" not in out_regex
        assert "`_cf_ja4`" in out_regex
        assert "`_cf_ua`" in out_regex
    finally:
        c.close()


@pytest.mark.no_postgres
def test_filter_empty_stale_batches_uses_array_uuid_prewhere_for_large_uuid_sets(settings, monkeypatch) -> None:
    calls: list[tuple[str, dict]] = []
    stale_bids = [str(UUID(int=i + 1)) for i in range(5001)]
    non_empty_bids = {stale_bids[0], stale_bids[1500], stale_bids[5000]}

    def _fake_request(_op: str, *, data=None, settings=None):  # noqa: ARG001
        calls.append((data["query"], dict(data)))
        chunk_ids = json.loads(data["param_batch_ids"].replace("'", '"'))
        return [{"batch_id": bid} for bid in chunk_ids if bid in non_empty_bids]

    c = ch.ClickHouseClient(settings, transport=httpx.MockTransport(lambda _r: response([])))
    try:
        monkeypatch.setattr(c, "_request", _fake_request)
        versions = dict.fromkeys([*stale_bids, "not-a-uuid"], 1)
        empty = c._filter_empty_stale_batches("svc_alpha", "request", versions)
        assert len(calls) == 3
        seen_ids: list[str] = []
        for sql, data in calls:
            assert "stale_bid" not in sql
            assert "high_scale_batch_publications" not in sql
            assert "param_domain" not in data
            assert data["param_service_id"] == "svc_alpha"
            assert len(data["param_batch_ids"]) <= 131_072
            assert (
                "FROM `request_facts` PREWHERE service_id = {service_id:String} AND batch_id IN {batch_ids:Array(UUID)}"
                in sql
            )
            assert "not-a-uuid" not in data["param_batch_ids"]
            seen_ids.extend(json.loads(data["param_batch_ids"].replace("'", '"')))
        assert len(seen_ids) == 5001
        assert set(seen_ids) == set(stale_bids)
        assert empty == set(stale_bids) - non_empty_bids
        assert c.known_empty_stale_batches("svc_alpha", "request", versions) == empty
        assert all(("svc_alpha", "request", bid) in c._non_empty_stale_batches for bid in non_empty_bids)
        assert ("svc_alpha", "request", "not-a-uuid") in c._non_empty_stale_batches
        assert all(("svc_alpha", "request", bid, 1) in c._empty_stale_batches for bid in empty)
        assert c._filter_empty_stale_batches("svc_alpha", "request", versions) == empty
        assert len(calls) == 3
        assert c.known_empty_stale_batches("svc_alpha", "request", {stale_bids[1]: 2}) == set()
    finally:
        c.close()


@pytest.mark.no_postgres
def test_filter_empty_stale_batches_direct_probe_threshold_and_subquery_failure(settings, monkeypatch) -> None:
    direct_bids = [str(UUID(int=i + 1)) for i in range(25)]
    direct_non_empty = {direct_bids[0], direct_bids[24]}
    direct_calls: list[tuple[str, dict]] = []

    def _direct_request(_op: str, *, data=None, settings=None):  # noqa: ARG001
        direct_calls.append((data["query"], dict(data)))
        chunk_ids = json.loads(data["param_batch_ids"].replace("'", '"'))
        return [{"batch_id": bid} for bid in chunk_ids if bid in direct_non_empty]

    c = ch.ClickHouseClient(settings, transport=httpx.MockTransport(lambda _r: response([])))
    try:
        monkeypatch.setattr(c, "_request", _direct_request)
        assert c._empty_stale_batches.maxsize == 262_144
        assert c._non_empty_stale_batches.maxsize == 262_144
        empty = c._filter_empty_stale_batches("svc_alpha", "rum_vitals", dict.fromkeys(direct_bids, 1))
        assert len(direct_calls) == 1
        sql, data = direct_calls[0]
        assert "PREWHERE service_id = {service_id:String} AND batch_id IN {batch_ids:Array(UUID)}" in sql
        assert "param_domain" not in data
        assert len(json.loads(data["param_batch_ids"].replace("'", '"'))) == 25
        assert empty == set(direct_bids) - direct_non_empty
    finally:
        c.close()

    boundary_bids = [str(UUID(int=i + 1)) for i in range(26)]
    boundary_calls: list[tuple[str, dict]] = []

    def _boundary_request(_op: str, *, data=None, settings=None):  # noqa: ARG001
        boundary_calls.append((data["query"], dict(data)))
        return []

    monkeypatch.setattr(
        ch,
        "_DOMAIN_TABLES",
        {**ch._DOMAIN_TABLES, "request_aggregate": ("request_aggregates", "request_aggregates_v2")},
    )
    c_agg = ch.ClickHouseClient(settings, transport=httpx.MockTransport(lambda _r: response([])))
    try:
        monkeypatch.setattr(c_agg, "_request", _boundary_request)
        agg_versions = dict.fromkeys(boundary_bids, 1)
        assert c_agg._filter_empty_stale_batches("svc_alpha", "request_aggregate", agg_versions) == set()
        assert c_agg._has_uncached_stale_batches("svc_alpha", "request_aggregate", agg_versions) is False
        assert [c for c in boundary_calls if "system.data_skipping_indices" not in c[0]] == []
        boundary_calls.clear()
        assert all(
            ("svc_alpha", "request_aggregate", bid, 1) not in c_agg._empty_stale_batches for bid in boundary_bids
        )
        assert all(
            ("svc_alpha", "request_aggregate", bid) not in c_agg._non_empty_stale_batches for bid in boundary_bids
        )

        # At the threshold (25 uncached UUIDs), derived domains still probe directly.
        direct_agg_bids = boundary_bids[:25]
        direct_agg_non_empty = {direct_agg_bids[10], direct_agg_bids[24]}

        def _direct_agg_request(_op: str, *, data=None, settings=None):  # noqa: ARG001
            boundary_calls.append((data["query"], dict(data)))
            return [{"batch_id": bid} for bid in sorted(direct_agg_non_empty)]

        monkeypatch.setattr(c_agg, "_request", _direct_agg_request)
        empty_25 = c_agg._filter_empty_stale_batches(
            "svc_alpha", "request_aggregate", dict.fromkeys(direct_agg_bids, 1)
        )
        assert len(boundary_calls) == 2
        for tbl, (agg_sql, agg_data) in zip(
            ("request_aggregates", "request_aggregates_v2"), boundary_calls, strict=True
        ):
            assert (
                f"FROM `{tbl}` PREWHERE service_id = {{service_id:String}} AND dimension IN {ch.ROLLUP_HOUR_DIMENSIONS} "
                "AND batch_id IN {batch_ids:Array(UUID)}"
            ) in agg_sql
            assert "stale_bid" not in agg_sql
            assert "param_domain" not in agg_data
            assert len(json.loads(agg_data["param_batch_ids"].replace("'", '"'))) == 25
        assert empty_25 == set(direct_agg_bids) - direct_agg_non_empty
    finally:
        c_agg.close()

    large_bids = [str(UUID(int=i + 1)) for i in range(1250)]
    large_non_empty = {large_bids[10], large_bids[520], large_bids[1249]}
    versions = dict.fromkeys(large_bids, 1)
    warnings: list[tuple[str, dict]] = []

    class _FakeLogger:
        def warning(self, event: str, **kwargs) -> None:
            warnings.append((event, kwargs))

    retry_calls: list[dict] = []
    fail_once = True

    def _flaky_request(_op: str, *, data=None, settings=None):  # noqa: ARG001
        nonlocal fail_once
        retry_calls.append(dict(data))
        if fail_once:
            fail_once = False
            raise ClickHouseError("server error", query_id="qid-subq", status_code=500, ch_code=1000)
        return [{"batch_id": bid} for bid in sorted(large_non_empty)]

    c2 = ch.ClickHouseClient(settings, transport=httpx.MockTransport(lambda _r: response([])))
    try:
        monkeypatch.setattr(c2, "_request", _flaky_request)
        monkeypatch.setattr(ch.structlog, "get_logger", lambda _name=None: _FakeLogger())
        first = c2._filter_empty_stale_batches("svc_alpha", "rum_vitals", versions)
        assert len(retry_calls) == 1
        assert "param_batch_ids" in retry_calls[0]
        assert "stale_bid" not in retry_calls[0]["query"]
        assert first == set()
        assert all(("svc_alpha", "rum_vitals", bid, 1) not in c2._empty_stale_batches for bid in large_bids)
        assert all(("svc_alpha", "rum_vitals", bid) not in c2._non_empty_stale_batches for bid in large_bids)
        assert len(warnings) == 1
        assert warnings[0][0] == "clickhouse_empty_stale_batch_probe_failed"
        assert warnings[0][1]["ch_code"] == 1000
        assert warnings[0][1]["chunk_size"] == 1250

        second = c2._filter_empty_stale_batches("svc_alpha", "rum_vitals", versions)
        assert len(retry_calls) == 2
        assert second == set(large_bids) - large_non_empty
        assert all(("svc_alpha", "rum_vitals", bid) in c2._non_empty_stale_batches for bid in large_non_empty)
    finally:
        c2.close()


@pytest.mark.no_postgres
def test_request_aggregates_v2_uses_dimension_prewhere_and_dirty_marks(settings, monkeypatch) -> None:
    bid = "123e4567-e89b-12d3-a456-426614174000"
    probe_sqls: list[str] = []

    def _fake_request(_op: str, *, data=None, settings=None):  # noqa: ARG001
        probe_sqls.append(data["query"])
        return []

    monkeypatch.setattr(
        ch,
        "_DOMAIN_TABLES",
        {**ch._DOMAIN_TABLES, "request_aggregate": ("request_aggregates", "request_aggregates_v2")},
    )
    c = ch.ClickHouseClient(settings, transport=httpx.MockTransport(lambda _r: response([])))
    try:
        monkeypatch.setattr(c, "_request", _fake_request)
        assert c._filter_empty_stale_batches("svc_alpha", "request_aggregate", {bid: 1}) == {bid}
    finally:
        c.close()

    assert len(probe_sqls) == 2
    assert all(
        f"PREWHERE service_id = {{service_id:String}} AND dimension IN {ch.ROLLUP_HOUR_DIMENSIONS} AND batch_id IN {{batch_ids:Array(UUID)}}"
        in sql
        for sql in probe_sqls
    )
    assert any("FROM `request_aggregates` " in sql for sql in probe_sqls)
    assert any("FROM `request_aggregates_v2` " in sql for sql in probe_sqls)

    seen: list[str] = []
    recent_hour = datetime.now(UTC).replace(minute=0, second=0, microsecond=0).strftime("%Y-%m-%d %H:%M:%S")

    def _delete_handler(req: httpx.Request) -> httpx.Response:
        sql = req.url.params.get("query") or query_form(req)["query"][0]
        if "SELECT DISTINCT service_id" in sql:
            assert "FROM request_aggregates_v2 " in sql
            seen.append("select_hours_v2")
            return httpx.Response(200, json={"data": [{"service_id": "svc-1", "hour": recent_hour}]})
        if "INSERT INTO" in sql and "request_aggregates_1h_v2_dirty" in sql:
            seen.append("mark_dirty")
            return httpx.Response(200, content=b"")
        if "DELETE WHERE" in sql:
            seen.append(f"delete:{sql.split('`')[1]}")
            return httpx.Response(200, content=b"")
        return httpx.Response(200, content=b"")

    del_client = ch.ClickHouseClient(settings, transport=httpx.MockTransport(_delete_handler))
    try:
        del_client.delete_batch_rows("request_aggregates_v2", bid)
    finally:
        del_client.close()

    assert seen == ["select_hours_v2", "mark_dirty", "delete:request_aggregates_v2"]


@pytest.mark.no_postgres
def test_filter_empty_stale_batches_subquery_timeout_and_backoff(settings, monkeypatch) -> None:
    stale_bids = [str(UUID(int=i + 1)) for i in range(30)]
    versions = dict.fromkeys(stale_bids, 1)
    seen_settings: list[object] = []
    now = 100.0
    monkeypatch.setattr(ch.time, "monotonic", lambda: now)
    timeout_once = True

    def _timeout_then_ok(_op: str, *, data=None, settings=None):  # noqa: ARG001
        nonlocal timeout_once
        seen_settings.append(settings)
        if timeout_once:
            timeout_once = False
            raise ClickHouseError("timeout", query_id="qid-to", status_code=500, ch_code=159)
        return [{"batch_id": stale_bids[0]}]

    c = ch.ClickHouseClient(settings, transport=httpx.MockTransport(lambda _r: response([])))
    try:
        monkeypatch.setattr(c, "_request", _timeout_then_ok)
        assert c._filter_empty_stale_batches("svc_alpha", "request", versions) == set()
        assert int(c._STALE_BATCH_SUBQUERY_TIMEOUT_S) <= 15
        assert seen_settings == [{"max_execution_time": "10"}]

        # Within backoff window: does not fire another subquery scan.
        now = 150.0
        assert c._filter_empty_stale_batches("svc_alpha", "request", versions) == set()
        assert len(seen_settings) == 1

        # After backoff expires: retries with 10s timeout and caches empty results.
        now = 221.0
        empty = c._filter_empty_stale_batches("svc_alpha", "request", versions)
        assert len(seen_settings) == 2
        assert seen_settings[1] == {"max_execution_time": "10"}
        assert empty == set(stale_bids[1:])
        assert ("svc_alpha", "request") not in c._stale_probe_retry_after

        # Direct probes (<=25) keep default settings (None).
        direct_settings: list[object] = []

        def _direct(_op: str, *, data=None, settings=None):  # noqa: ARG001
            direct_settings.append(settings)
            return []

        monkeypatch.setattr(c, "_request", _direct)
        c._filter_empty_stale_batches("svc_alpha", "rum_vitals", {str(UUID(int=999)): 1})
        assert direct_settings == [None]
    finally:
        c.close()


@pytest.mark.no_postgres
def test_filter_empty_stale_batches_caches_completed_chunk_when_later_chunk_fails(settings, monkeypatch) -> None:
    stale_bids = [str(UUID(int=i + 1)) for i in range(2500)]
    versions = dict.fromkeys(stale_bids, 1)
    chunk_calls: list[tuple[str, int]] = []
    fail_second_chunk = True
    now = 100.0
    monkeypatch.setattr(ch.time, "monotonic", lambda: now)

    def _fail_chunk_two(_op: str, *, data=None, settings=None):  # noqa: ARG001
        nonlocal fail_second_chunk
        sql = data["query"]
        tbl = sql.split("`")[1]
        chunk_ids = json.loads(data["param_batch_ids"].replace("'", '"'))
        chunk_calls.append((tbl, len(chunk_ids)))
        if fail_second_chunk and len(chunk_ids) == 500:
            fail_second_chunk = False
            raise ClickHouseError("timeout", query_id="qid-c2", status_code=500, ch_code=159)
        return []

    monkeypatch.setattr(
        ch,
        "_DOMAIN_TABLES",
        {**ch._DOMAIN_TABLES, "request": ("request_facts", "request_facts_v2")},
    )
    c = ch.ClickHouseClient(settings, transport=httpx.MockTransport(lambda _r: response([])))
    try:
        monkeypatch.setattr(c, "_request", _fail_chunk_two)
        first = c._filter_empty_stale_batches("svc_alpha", "request", versions)
        assert first == set(stale_bids[:2000])
        assert chunk_calls == [
            ("request_facts", 2000),
            ("request_facts_v2", 2000),
            ("request_facts", 500),
        ]

        # Backoff blocks retry of the failed second chunk while preserving cached chunk 1 results.
        now = 150.0
        assert c._filter_empty_stale_batches("svc_alpha", "request", versions) == set(stale_bids[:2000])
        assert len(chunk_calls) == 3

        # After backoff expires, only the uncached 500 UUIDs are probed.
        now = 221.0
        second = c._filter_empty_stale_batches("svc_alpha", "request", versions)
        assert second == set(stale_bids)
        assert chunk_calls[3:] == [("request_facts", 500), ("request_facts_v2", 500)]
    finally:
        c.close()


@pytest.mark.no_postgres
@pytest.mark.parametrize(
    ("dual_write", "read_v2", "expected_tables"),
    [
        (None, None, ("request_aggregates",)),
        ("1", None, ("request_aggregates", "request_aggregates_v2")),
        (None, "1", ("request_aggregates", "request_aggregates_v2")),
        ("1", "1", ("request_aggregates", "request_aggregates_v2")),
    ],
)
def test_stale_batch_probe_includes_agg_v2_when_flag_enabled(
    settings,
    monkeypatch,
    dual_write: str | None,
    read_v2: str | None,
    expected_tables: tuple[str, ...],
) -> None:
    bid = "123e4567-e89b-12d3-a456-426614174000"
    if dual_write is None:
        monkeypatch.delenv("HIGH_SCALE_AGG_V2_DUAL_WRITE", raising=False)
    else:
        monkeypatch.setenv("HIGH_SCALE_AGG_V2_DUAL_WRITE", dual_write)
    if read_v2 is None:
        monkeypatch.delenv("HIGH_SCALE_AGG_V2_READ", raising=False)
    else:
        monkeypatch.setenv("HIGH_SCALE_AGG_V2_READ", read_v2)

    probe_sqls: list[str] = []

    def _fake_request(_op: str, *, data=None, settings=None):  # noqa: ARG001
        probe_sqls.append(data["query"])
        return []

    c = ch.ClickHouseClient(settings, transport=httpx.MockTransport(lambda _r: response([])))
    try:
        monkeypatch.setattr(c, "_request", _fake_request)
        assert c._filter_empty_stale_batches("svc_alpha", "request_aggregate", {bid: 1}) == {bid}
    finally:
        c.close()

    assert len(probe_sqls) == len(expected_tables)
    for table, sql in zip(expected_tables, probe_sqls, strict=True):
        assert f"FROM `{table}` " in sql
        assert (
            f"PREWHERE service_id = {{service_id:String}} AND dimension IN {ch.ROLLUP_HOUR_DIMENSIONS} AND batch_id IN {{batch_ids:Array(UUID)}}"
            in sql
        )


@pytest.mark.no_postgres
def test_request_aggregates_v2_dual_write_delete_and_derived_cleanup(settings, monkeypatch) -> None:
    bid = "123e4567-e89b-12d3-a456-426614174000"
    recent_hour = datetime.now(UTC).replace(minute=0, second=0, microsecond=0).strftime("%Y-%m-%d %H:%M:%S")
    seen: list[str] = []
    v2_present = False

    def _handler(req: httpx.Request) -> httpx.Response:
        sql = req.url.params.get("query") or query_form(req)["query"][0]
        if "SELECT DISTINCT service_id" in sql:
            seen.append("select_hours")
            return httpx.Response(200, json={"data": [{"service_id": "svc-1", "hour": recent_hour}]})
        if "SELECT 1 AS found FROM `request_aggregates_v2`" in sql:
            seen.append("probe:request_aggregates_v2")
            return httpx.Response(200, json={"data": [{"found": 1}] if v2_present else []})
        if "INSERT INTO" in sql and "request_aggregates_1h_v2_dirty" in sql:
            seen.append("mark_dirty")
            return httpx.Response(200, content=b"")
        if "DELETE WHERE" in sql:
            seen.append(f"delete:{sql.split('`')[1]}")
            return httpx.Response(200, content=b"")
        return httpx.Response(200, content=b"")

    client = ch.ClickHouseClient(settings, transport=httpx.MockTransport(_handler))
    try:
        monkeypatch.delenv("HIGH_SCALE_AGG_V2_DUAL_WRITE", raising=False)
        client.delete_derived_batch_rows("request_aggregates", bid, service_id="svc-1")
        assert seen == []
        client.delete_batch_rows("request_aggregates", bid)
        assert seen == ["select_hours", "mark_dirty", "delete:request_aggregates"]

        seen.clear()
        monkeypatch.setenv("HIGH_SCALE_AGG_V2_DUAL_WRITE", "1")
        client.delete_derived_batch_rows("request_aggregates", bid, service_id="svc-1")
        assert seen == ["probe:request_aggregates_v2"]

        seen.clear()
        v2_present = True
        client.delete_derived_batch_rows("request_aggregates", bid, service_id="svc-1")
        assert seen == ["probe:request_aggregates_v2", "delete:request_aggregates_v2"]

        seen.clear()
        client.delete_batch_rows("request_aggregates", bid)
        assert seen == ["select_hours", "mark_dirty", "delete:request_aggregates", "delete:request_aggregates_v2"]
    finally:
        client.close()


@pytest.mark.no_postgres
@pytest.mark.parametrize(
    ("dual_write", "read_v2", "expected_tables"),
    [
        (None, None, ("performance_minute_dimensions",)),
        ("1", None, ("performance_minute_dimensions", "performance_minute_dimensions_v2")),
        (None, "1", ("performance_minute_dimensions", "performance_minute_dimensions_v2")),
        ("1", "1", ("performance_minute_dimensions", "performance_minute_dimensions_v2")),
    ],
)
def test_domain_tables_and_stale_batch_probe_include_perf_dims_v2_when_flag_enabled(
    settings,
    monkeypatch,
    dual_write: str | None,
    read_v2: str | None,
    expected_tables: tuple[str, ...],
) -> None:
    bid = "123e4567-e89b-12d3-a456-426614174000"
    if dual_write is None:
        monkeypatch.delenv("HIGH_SCALE_PERF_DIMS_V2_DUAL_WRITE", raising=False)
    else:
        monkeypatch.setenv("HIGH_SCALE_PERF_DIMS_V2_DUAL_WRITE", dual_write)
    if read_v2 is None:
        monkeypatch.delenv("HIGH_SCALE_PERF_DIMS_V2_READ", raising=False)
    else:
        monkeypatch.setenv("HIGH_SCALE_PERF_DIMS_V2_READ", read_v2)

    assert ch._domain_tables("performance_dimensions") == expected_tables

    probe_sqls: list[str] = []

    def _fake_request(_op: str, *, data=None, settings=None):  # noqa: ARG001
        probe_sqls.append(data["query"])
        return []

    c = ch.ClickHouseClient(settings, transport=httpx.MockTransport(lambda _r: response([])))
    try:
        monkeypatch.setattr(c, "_request", _fake_request)
        assert c._filter_empty_stale_batches("svc_alpha", "performance_dimensions", {bid: 1}) == {bid}
    finally:
        c.close()

    assert len(probe_sqls) == len(expected_tables)
    for table, sql in zip(expected_tables, probe_sqls, strict=True):
        assert f"FROM `{table}` " in sql
        assert "PREWHERE service_id = {service_id:String} AND batch_id IN {batch_ids:Array(UUID)}" in sql
        assert "dimension = 'status'" not in sql


@pytest.mark.no_postgres
def test_domain_tables_and_derived_cleanup_include_request_facts_v2_when_flag_enabled(settings, monkeypatch) -> None:
    bid = "123e4567-e89b-12d3-a456-426614174000"
    recent_hour = datetime.now(UTC).replace(minute=0, second=0, microsecond=0).strftime("%Y-%m-%d %H:%M:%S")
    seen: list[str] = []
    v2_present = False

    def _handler(req: httpx.Request) -> httpx.Response:
        sql = req.url.params.get("query") or query_form(req)["query"][0]
        if "SELECT DISTINCT service_id" in sql:
            seen.append("select_hours")
            return httpx.Response(200, json={"data": [{"service_id": "svc-1", "hour": recent_hour}]})
        if "SELECT 1 AS found FROM `request_facts_v2`" in sql:
            seen.append("probe:request_facts_v2")
            return httpx.Response(200, json={"data": [{"found": 1}] if v2_present else []})
        if "SELECT 1 AS found FROM `" in sql:
            return httpx.Response(200, json={"data": []})
        if "INSERT INTO" in sql and "request_insight_hourly_settled_v1_dirty" in sql:
            seen.append("mark_dirty")
            return httpx.Response(200, content=b"")
        if "DELETE WHERE" in sql:
            seen.append(f"delete:{sql.split('`')[1]}")
            return httpx.Response(200, content=b"")
        return httpx.Response(200, content=b"")

    client = ch.ClickHouseClient(settings, transport=httpx.MockTransport(_handler))
    try:
        monkeypatch.delenv("HIGH_SCALE_REQUEST_FACTS_V2_DUAL_WRITE", raising=False)
        assert ch.request_facts_v2_dual_write_enabled() is False
        assert ch._domain_tables("request") == ("request_facts",)
        assert "request_facts_v2" not in ch._batch_derived_tables("request_facts")
        client.delete_derived_batch_rows("request_facts", bid, service_id="svc-1")
        assert seen == []

        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_DUAL_WRITE", "1")
        assert ch.request_facts_v2_dual_write_enabled() is True
        assert ch._domain_tables("request") == ("request_facts_v2", "request_facts")
        assert ch._batch_derived_tables("request_facts")[-1] == "request_facts_v2"

        client.delete_derived_batch_rows("request_facts", bid, service_id="svc-1")
        assert seen == ["probe:request_facts_v2"]

        seen.clear()
        v2_present = True
        client.delete_derived_batch_rows("request_facts", bid, service_id="svc-1")
        assert seen == ["probe:request_facts_v2", "delete:request_facts_v2"]

        seen.clear()
        client.delete_batch_rows("request_facts", bid)
        assert seen == [
            "select_hours",
            "mark_dirty",
            "delete:request_facts",
            "delete:request_insight_hourly_v2",
            "delete:request_insight_hourly_v2_repair",
            "delete:request_insight_hourly_v2_repair_marker",
            "delete:slo_burn_5m",
            "delete:slo_burn_hourly",
            "delete:request_facts_v2",
        ]
    finally:
        client.close()


@pytest.mark.no_postgres
def test_performance_minute_dimensions_v2_dual_write_delete_and_derived_cleanup(settings, monkeypatch) -> None:
    bid = "123e4567-e89b-12d3-a456-426614174000"
    recent_hour = datetime.now(UTC).replace(minute=0, second=0, microsecond=0).strftime("%Y-%m-%d %H:%M:%S")
    seen: list[str] = []
    v2_present = False

    def _handler(req: httpx.Request) -> httpx.Response:
        sql = req.url.params.get("query") or query_form(req)["query"][0]
        if "SELECT DISTINCT service_id" in sql:
            seen.append("select_hours")
            return httpx.Response(200, json={"data": [{"service_id": "svc-1", "hour": recent_hour}]})
        if "SELECT 1 AS found FROM `performance_minute_dimensions_v2`" in sql:
            seen.append("probe:performance_minute_dimensions_v2")
            return httpx.Response(200, json={"data": [{"found": 1}] if v2_present else []})
        if "INSERT INTO" in sql and "performance_hourly_dimensions_v1_dirty" in sql:
            seen.append("mark_dirty")
            return httpx.Response(200, content=b"")
        if "DELETE WHERE" in sql:
            seen.append(f"delete:{sql.split('`')[1]}")
            return httpx.Response(200, content=b"")
        return httpx.Response(200, content=b"")

    client = ch.ClickHouseClient(settings, transport=httpx.MockTransport(_handler))
    try:
        monkeypatch.delenv("HIGH_SCALE_PERF_DIMS_V2_DUAL_WRITE", raising=False)
        client.delete_derived_batch_rows("performance_minute_dimensions", bid, service_id="svc-1")
        assert seen == []
        client.delete_batch_rows("performance_minute_dimensions", bid)
        assert seen == ["select_hours", "mark_dirty", "delete:performance_minute_dimensions"]

        seen.clear()
        monkeypatch.setenv("HIGH_SCALE_PERF_DIMS_V2_DUAL_WRITE", "1")
        client.delete_derived_batch_rows("performance_minute_dimensions", bid, service_id="svc-1")
        assert seen == ["probe:performance_minute_dimensions_v2"]

        seen.clear()
        v2_present = True
        client.delete_derived_batch_rows("performance_minute_dimensions", bid, service_id="svc-1")
        assert seen == ["probe:performance_minute_dimensions_v2", "delete:performance_minute_dimensions_v2"]

        seen.clear()
        client.delete_batch_rows("performance_minute_dimensions", bid)
        assert seen == [
            "select_hours",
            "mark_dirty",
            "delete:performance_minute_dimensions",
            "delete:performance_minute_dimensions_v2",
        ]
    finally:
        client.close()


@pytest.mark.no_postgres
def test_delete_batch_rows_marks_origin_hours_dirty(settings) -> None:
    bid = "123e4567-e89b-12d3-a456-426614174000"
    recent_hour = datetime.now(UTC).replace(minute=0, second=0, microsecond=0).strftime("%Y-%m-%d %H:%M:%S")
    seen: list[str] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        sql = request.url.params.get("query") or query_form(request)["query"][0]
        if "SELECT DISTINCT service_id" in sql and "origin_minute_dimensions" in sql:
            seen.append("select_hours")
            return httpx.Response(200, json={"data": [{"service_id": "svc-1", "hour": recent_hour}]})
        if "INSERT INTO" in sql and "origin_hourly_dimensions_v1_dirty" in sql:
            seen.append("mark_dirty")
            return httpx.Response(200, content=b"")
        if "DELETE WHERE" in sql:
            seen.append(f"delete:{sql.split('`')[1]}")
            return httpx.Response(200, content=b"")
        return httpx.Response(200, content=b"")

    client = ch.ClickHouseClient(settings, transport=httpx.MockTransport(_handler))
    try:
        client.delete_batch_rows("origin_minute_dimensions", bid)
        assert seen == ["select_hours", "mark_dirty", "delete:origin_minute_dimensions"]
    finally:
        client.close()


_FENCE_SNAPSHOT_AT = datetime(2026, 12, 14, 10, 0, 0, 250000, tzinfo=UTC)
_BATCH_A = str(UUID(int=1))
_BATCH_B = str(UUID(int=2))
_REQUEST_FENCE = (
    "batch_id IN (SELECT batch_id FROM high_scale_batch_publications "
    "WHERE service_id={service_id:String} AND domain='request' "
    "GROUP BY generation, batch_id HAVING argMax(publication_state, manifest_version) = 'visible')"
)
_REQUEST_FENCE_FINAL = (
    "batch_id IN (SELECT batch_id FROM high_scale_batch_publications FINAL "
    "WHERE service_id={service_id:String} AND domain='request' AND publication_state='visible')"
)
_REQUEST_DELTA = (
    "batch_id NOT IN (SELECT toUUID(batch_id) FROM high_scale_batch_publications "
    "PREWHERE updated_at >= toDateTime64('2026-12-14 09:58:00.250', 3, 'UTC') "
    "WHERE service_id={service_id:String} AND domain='request' "
    "GROUP BY batch_id HAVING argMax(publication_state, manifest_version) != 'visible')"
)


def _fenced(fence: str = _REQUEST_FENCE) -> str:
    return f"SELECT count() FROM request_facts WHERE publication_state='visible' AND {fence}"


@pytest.fixture
def fence_client(settings, monkeypatch):
    opened = []

    def build(snapshot):
        c = ch.ClickHouseClient(settings, transport=httpx.MockTransport(lambda _r: response([])))
        monkeypatch.setattr(c, "_get_pending_batches", lambda _sid: snapshot)
        opened.append(c)
        return c

    yield build
    for c in opened:
        c.close()


def _snapshot(by_domain=None, taken_at=_FENCE_SNAPSHOT_AT):
    return ch.client.PendingBatchSnapshot(taken_at=taken_at, by_domain=by_domain or {})


@pytest.mark.no_postgres
def test_publication_fence_rewrite_with_empty_snapshot_keeps_a_delta_check_instead_of_1_eq_1(fence_client) -> None:
    out = fence_client(_snapshot()).rewrite_publication_fence(_fenced(), {"service_id": "svc_alpha"})
    assert "1=1" not in out
    assert out == _fenced(f"({_REQUEST_DELTA})")


@pytest.mark.no_postgres
def test_publication_fence_rewrite_combines_cached_ids_with_delta_since_snapshot_minus_margin(fence_client) -> None:
    snapshot = _snapshot({"request": (_BATCH_A, _BATCH_B), "rum": (str(UUID(int=3)),)})
    out = fence_client(snapshot).rewrite_publication_fence(_fenced(), {"service_id": "svc_alpha"})
    assert out == _fenced(f"(batch_id NOT IN (toUUID('{_BATCH_A}'), toUUID('{_BATCH_B}')) AND {_REQUEST_DELTA})")
    cutoff = _FENCE_SNAPSHOT_AT - timedelta(seconds=ch.client._PUB_FENCE_DELTA_MARGIN_S)
    assert ch.client._PUB_FENCE_DELTA_MARGIN_S == 120
    assert f"updated_at >= toDateTime64('{cutoff:%Y-%m-%d %H:%M:%S}.250', 3, 'UTC')" in out


@pytest.mark.no_postgres
def test_non_publication_subquery_detection_ignores_only_the_generated_delta(fence_client) -> None:
    rewritten = fence_client(_snapshot({"request": (_BATCH_A,)})).rewrite_publication_fence(
        _fenced(), {"service_id": "svc_alpha"}
    )
    assert "SELECT" in rewritten.removeprefix("SELECT count() FROM request_facts WHERE")
    assert ch.client.has_non_publication_subquery(rewritten.split(" WHERE ", 1)[1]) is False
    assert ch.client.has_non_publication_subquery(_REQUEST_FENCE) is True
    other = "client_ip IN (SELECT ip FROM blocked) AND " + rewritten.split(" WHERE ", 1)[1]
    assert ch.client.has_non_publication_subquery(other) is True


@pytest.mark.no_postgres
@pytest.mark.parametrize(
    ("insert_timeout_s", "pool_timeout_s", "expected_stale_s"),
    [(30.0, 30.0, 300), (300.0, 60.0, 480)],
)
def test_pending_snapshot_stale_threshold_outlasts_the_slowest_chunk_insert(
    settings, monkeypatch, insert_timeout_s, pool_timeout_s, expected_stale_s
) -> None:
    c = ch.ClickHouseClient(
        replace(settings, insert_timeout_s=insert_timeout_s, pool_timeout_s=pool_timeout_s),
        transport=_NoNetworkTransport(),
    )
    queries: list[str] = []

    def _fake_request(_op: str, *, data=None, settings=None):  # noqa: ARG001
        if "LIMIT 251" in data["query"]:
            return [{"batch_id": "00000000-0000-4000-8000-000000000001"}]
        queries.append(data["query"])
        return []

    try:
        monkeypatch.setattr(c, "_request", _fake_request)
        assert c._compute_pending_batches("svc_alpha") is not None
        assert f"now() - INTERVAL {expected_stale_s} SECOND) AS is_stale" in queries[0]
    finally:
        c.close()


@pytest.mark.no_postgres
def test_pending_batches_are_the_keys_whose_latest_version_is_not_visible_on_chdb(settings, monkeypatch) -> None:
    from pathlib import Path

    from chdb.session import Session

    from backend.high_scale.archive.clickhouse_batch import prepare_schema_sql

    pending, landed, reopened, shared, always_visible, foreign = (str(UUID(int=i + 1)) for i in range(6))
    publications = [
        ("svc_alpha", "request", "1", pending, "pending", 1),
        ("svc_alpha", "request", "1", landed, "pending", 1),
        ("svc_alpha", "request", "1", landed, "visible", 2),
        ("svc_alpha", "request", "1", reopened, "visible", 1),
        ("svc_alpha", "request", "1", reopened, "pending", 2),
        ("svc_alpha", "request", "1", shared, "visible", 1),
        ("svc_alpha", "rum", "1", shared, "pending", 1),
        ("svc_alpha", "rum", "2", shared, "visible", 1),
        ("svc_alpha", "request", "1", always_visible, "visible", 1),
        ("svc_beta", "request", "1", foreign, "pending", 1),
        ("svc_beta", "request", "1", always_visible, "pending", 1),
    ]
    db_name = f"test_pending_{uuid4().hex[:12]}"
    ddl = prepare_schema_sql(
        Path("backend/high_scale/sql/publication_schema.sql").read_text(encoding="utf-8"), replicated=False
    )
    queries: list[str] = []
    c = ch.ClickHouseClient(settings, transport=_NoNetworkTransport())
    with Session() as db:
        db.query(f"CREATE DATABASE {db_name}")
        try:
            db.query(f"USE {db_name}")
            for statement in filter(str.strip, ddl.split(";")):
                db.query(statement)
            for service_id, domain, generation, batch_id, state, version in publications:
                db.query(
                    "INSERT INTO high_scale_batch_publications "
                    "(batch_id, service_id, domain, generation, batch_digest, expected_rows, visible_rows, "
                    "quorum_acked, publication_state, manifest_version, updated_at) VALUES "
                    f"('{batch_id}', '{service_id}', '{domain}', '{generation}', 'd', 1, 1, 1, '{state}', "
                    f"{version}, now64(3))"
                )

            def _chdb_request(_op: str, *, data=None, settings=None):  # noqa: ARG001
                queries.append(data["query"])
                sql = data["query"].replace("{service_id:String}", f"'{data['param_service_id']}'")
                if "param_batch_ids" in data:
                    sql = sql.replace("{batch_ids:Array(String)}", data["param_batch_ids"])
                return json.loads(str(db.query(sql, "JSON")))["data"]

            monkeypatch.setattr(c, "_request", _chdb_request)
            snapshot = c._compute_pending_batches("svc_alpha")
        finally:
            c.close()
            db.query("USE default")
            db.query(f"DROP DATABASE IF EXISTS {db_name}")

    assert snapshot is not None
    assert {domain: set(ids) for domain, ids in snapshot.by_domain.items()} == {
        "request": {pending, reopened},
        "rum": {shared},
    }
    # Matching on batch_id alone keeps the probe bounded; HAVING drops any other key that shares the id.
    assert len(queries) == 2
    assert "LIMIT 251" in queries[0]
    assert "PREWHERE batch_id IN (SELECT" not in queries[1]
    assert "batch_id IN {batch_ids:Array(String)}" in queries[1]


@pytest.mark.no_postgres
def test_pending_batches_use_final_above_probe_limit_on_chdb(settings, monkeypatch) -> None:
    from pathlib import Path

    from chdb.session import Session

    from backend.high_scale.archive.clickhouse_batch import prepare_schema_sql

    pending_ids = [str(UUID(int=i + 1)) for i in range(260)]
    landed_id = str(UUID(int=1001))
    reopened_id = str(UUID(int=1002))
    foreign_id = str(UUID(int=1003))
    shared_id = str(UUID(int=1004))
    db_name = f"test_pending_final_{uuid4().hex[:12]}"
    ddl = prepare_schema_sql(
        Path("backend/high_scale/sql/publication_schema.sql").read_text(encoding="utf-8"), replicated=False
    )
    queries: list[str] = []
    c = ch.ClickHouseClient(settings, transport=_NoNetworkTransport())
    with Session() as db:
        db.query(f"CREATE DATABASE {db_name}")
        try:
            db.query(f"USE {db_name}")
            for statement in filter(str.strip, ddl.split(";")):
                db.query(statement)
            values = [
                f"('{bid}', 'svc_alpha', 'request', '1', 'd', 1, 1, 1, 'pending', 1, now64(3))" for bid in pending_ids
            ] + [
                f"('{landed_id}', 'svc_alpha', 'request', '1', 'd', 1, 1, 1, 'pending', 1, now64(3))",
                f"('{landed_id}', 'svc_alpha', 'request', '1', 'd', 1, 1, 1, 'visible', 2, now64(3))",
                f"('{reopened_id}', 'svc_alpha', 'request', '1', 'd', 1, 1, 1, 'visible', 1, now64(3))",
                f"('{reopened_id}', 'svc_alpha', 'request', '1', 'd', 1, 1, 1, 'pending', 2, now64(3))",
                f"('{shared_id}', 'svc_alpha', 'request', '1', 'd', 1, 1, 1, 'visible', 1, now64(3))",
                f"('{shared_id}', 'svc_alpha', 'rum', '1', 'd', 1, 1, 1, 'pending', 1, now64(3))",
                f"('{shared_id}', 'svc_alpha', 'rum', '2', 'd', 1, 1, 1, 'visible', 1, now64(3))",
                f"('{foreign_id}', 'svc_beta', 'request', '1', 'd', 1, 1, 1, 'pending', 1, now64(3))",
            ]
            db.query(
                "INSERT INTO high_scale_batch_publications "
                "(batch_id, service_id, domain, generation, batch_digest, expected_rows, visible_rows, "
                "quorum_acked, publication_state, manifest_version, updated_at) VALUES " + ", ".join(values)
            )

            def _chdb_request(_op: str, *, data=None, settings=None):  # noqa: ARG001
                queries.append(data["query"])
                sql = data["query"].replace("{service_id:String}", f"'{data['param_service_id']}'")
                if "param_batch_ids" in data:
                    sql = sql.replace("{batch_ids:Array(String)}", data["param_batch_ids"])
                return json.loads(str(db.query(sql, "JSON")))["data"]

            monkeypatch.setattr(c, "_request", _chdb_request)
            snapshot = c._compute_pending_batches("svc_alpha")
        finally:
            c.close()
            db.query("USE default")
            db.query(f"DROP DATABASE IF EXISTS {db_name}")

    assert snapshot is not None
    assert {dom: set(ids) for dom, ids in snapshot.by_domain.items()} == {
        "request": {*pending_ids, reopened_id},
        "rum": {shared_id},
    }
    assert len(queries) == 2
    assert "PREWHERE service_id = {service_id:String} AND publication_state = 'pending'" in queries[0]
    assert "LIMIT 251" in queries[0]
    assert "FINAL" not in queries[1]
    assert "GROUP BY domain, generation, batch_id" in queries[1]
    assert "HAVING argMax(publication_state, manifest_version) = 'pending'" in queries[1]
    assert "PREWHERE batch_id IN" not in queries[1]


@pytest.mark.no_postgres
def test_query_non_visible_batches_stale_unmerged_rows_avoid_final_and_filter_domains_on_chdb(
    settings, monkeypatch
) -> None:
    from pathlib import Path

    from chdb.session import Session

    from backend.high_scale.archive.clickhouse_batch import prepare_schema_sql

    stale_vis_ids = [str(UUID(int=i + 1)) for i in range(150)]
    stale_ret_ids = [str(UUID(int=1000 + i)) for i in range(150)]
    live_req_id = str(UUID(int=2001))
    live_rum_id = str(UUID(int=2002))
    db_name = f"test_nonvis_stale_{uuid4().hex[:12]}"
    ddl = prepare_schema_sql(
        Path("backend/high_scale/sql/publication_schema.sql").read_text(encoding="utf-8"), replicated=False
    )
    queries: list[str] = []
    c = ch.ClickHouseClient(settings, transport=_NoNetworkTransport())
    with Session() as db:
        db.query(f"CREATE DATABASE {db_name}")
        try:
            db.query(f"USE {db_name}")
            for statement in filter(str.strip, ddl.split(";")):
                db.query(statement)
            v1_rows = [
                f"('{bid}', 'svc_alpha', 'request', '1', 'd', 1, 0, 0, 'pending', 1, now64(3))"
                for bid in (*stale_vis_ids, *stale_ret_ids, live_req_id)
            ] + [f"('{live_rum_id}', 'svc_alpha', 'rum', '1', 'd', 1, 0, 0, 'pending', 1, now64(3))"]
            v2_rows = [
                f"('{bid}', 'svc_alpha', 'request', '1', 'd', 1, 1, 1, 'visible', 2, now64(3))" for bid in stale_vis_ids
            ] + [
                f"('{bid}', 'svc_alpha', 'request', '1', 'd', 1, 0, 0, 'retired', 2, now64(3))" for bid in stale_ret_ids
            ]
            cols = (
                "(batch_id, service_id, domain, generation, batch_digest, expected_rows, visible_rows, "
                "quorum_acked, publication_state, manifest_version, updated_at)"
            )
            # Two separate INSERTs keep v1 'pending' and v2 'visible'/'retired' unmerged in separate parts.
            db.query(f"INSERT INTO high_scale_batch_publications {cols} VALUES " + ", ".join(v1_rows))
            db.query(f"INSERT INTO high_scale_batch_publications {cols} VALUES " + ", ".join(v2_rows))

            def _chdb_request(_op: str, *, data=None, settings=None):  # noqa: ARG001
                queries.append(data["query"])
                sql = data["query"]
                for key, val in data.items():
                    if not key.startswith("param_") or key == "param_batch_ids":
                        continue
                    param_name = key.removeprefix("param_")
                    sql = sql.replace(f"{{{param_name}:String}}", f"'{val}'")
                if "param_batch_ids" in data:
                    sql = sql.replace("{batch_ids:Array(String)}", data["param_batch_ids"])
                return json.loads(str(db.query(sql, "JSON")))["data"]

            monkeypatch.setattr(c, "_request", _chdb_request)
            all_res = c.query_non_visible_batches("svc_alpha")
            assert {(r["domain"], r["batch_id"]) for r in all_res} == {
                ("request", live_req_id),
                ("rum", live_rum_id),
            }
            req_res = c.query_non_visible_batches("svc_alpha", domains=["request"])
            assert {(r["domain"], r["batch_id"]) for r in req_res} == {("request", live_req_id)}
            assert all("FINAL" not in q for q in queries)
            assert all("PREWHERE service_id = {service_id:String}" in q for q in queries)
            assert all("WHERE batch_id IN (" not in q for q in queries)
        finally:
            c.close()
            db.query("USE default")
            db.query(f"DROP DATABASE IF EXISTS {db_name}")


@pytest.mark.no_postgres
def test_pending_batches_zero_non_visible_short_circuits_on_probe(settings, monkeypatch) -> None:
    queries: list[str] = []

    def _fake_request(_op: str, *, data=None, settings=None):  # noqa: ARG001
        queries.append(data["query"])
        return []

    c = ch.ClickHouseClient(settings, transport=_NoNetworkTransport())
    try:
        monkeypatch.setattr(c, "_request", _fake_request)
        snapshot = c._compute_pending_batches("svc_alpha")
    finally:
        c.close()

    assert snapshot is not None and snapshot.by_domain == {}
    assert len(queries) == 1
    assert "LIMIT 251" in queries[0]
    assert "FINAL" not in queries[0]


@pytest.mark.no_postgres
def test_get_non_visible_batches_reuses_snapshot_and_merges_delta_exactness(settings, monkeypatch) -> None:
    bid_stay = str(UUID(int=1))
    bid_landed = str(UUID(int=2))
    bid_new = str(UUID(int=3))
    bid_gen = str(UUID(int=4))
    bid_late_lower_ver = str(UUID(int=5))
    calls: list[dict] = []
    delta_rows: list[dict] = []
    taken_at = datetime(2026, 12, 30, 12, 0, tzinfo=UTC)

    c = ch.ClickHouseClient(settings, transport=_NoNetworkTransport())
    try:

        def _fake_request(_op: str, *, data=None, settings=None):  # noqa: ARG001
            calls.append(dict(data))
            sql = data["query"]
            if "PREWHERE updated_at >=" in sql:
                return delta_rows
            if "LIMIT 251" in sql:
                return [{"batch_id": bid} for bid in (bid_stay, bid_landed, bid_gen, bid_late_lower_ver)]
            return [
                {"domain": "request", "generation": "1", "batch_id": bid_stay, "latest_version": 1, "is_stale": 1},
                {"domain": "request", "generation": "1", "batch_id": bid_landed, "latest_version": 1, "is_stale": 0},
                {"domain": "request", "generation": "1", "batch_id": bid_gen, "latest_version": 1, "is_stale": 1},
                {
                    "domain": "request",
                    "generation": "1",
                    "batch_id": bid_late_lower_ver,
                    "latest_version": 3,
                    "is_stale": 1,
                },
                {"domain": "rum", "generation": "1", "batch_id": bid_stay, "latest_version": 2, "is_stale": 0},
            ]

        monkeypatch.setattr(c, "_request", _fake_request)
        monkeypatch.setattr(
            c,
            "_get_pending_batches",
            lambda _sid: (
                c._pub_fence_raw_non_visible.__setitem__(
                    "svc_alpha",
                    (
                        taken_at - timedelta(seconds=5),
                        {
                            ("request", "1", bid_stay): (1, True),
                            ("request", "1", bid_landed): (1, False),
                            ("request", "1", bid_gen): (1, True),
                            ("request", "1", bid_late_lower_ver): (3, True),
                            ("rum", "1", bid_stay): (2, False),
                        },
                    ),
                )
                or ch.PendingBatchSnapshot(taken_at - timedelta(seconds=5), {})
            ),
        )
        # Delta marks bid_landed visible, adds bid_new pending, marks gen=2 of bid_gen visible (must keep gen=1!),
        # and reports a stale lower-version visible row for bid_late_lower_ver (must keep v3 pending!).
        delta_rows.extend(
            [
                {
                    "domain": "request",
                    "generation": "1",
                    "batch_id": bid_landed,
                    "state": "visible",
                    "latest_version": 2,
                    "is_stale": 0,
                },
                {
                    "domain": "request",
                    "generation": "1",
                    "batch_id": bid_new,
                    "state": "pending",
                    "latest_version": 1,
                    "is_stale": 0,
                },
                {
                    "domain": "request",
                    "generation": "2",
                    "batch_id": bid_gen,
                    "state": "visible",
                    "latest_version": 5,
                    "is_stale": 0,
                },
                {
                    "domain": "request",
                    "generation": "1",
                    "batch_id": bid_late_lower_ver,
                    "state": "visible",
                    "latest_version": 2,
                    "is_stale": 0,
                },
            ]
        )
        merged = c.get_non_visible_batches("svc_alpha", ["request"])
    finally:
        c.close()

    assert len(calls) == 1
    assert "PREWHERE updated_at >=" in calls[0]["query"]
    assert "HAVING" not in calls[0]["query"]
    assert merged == {
        "request": {
            bid_stay: (1, True),
            bid_new: (1, False),
            bid_gen: (1, True),
            bid_late_lower_ver: (3, True),
        }
    }


@pytest.mark.no_postgres
def test_publication_insert_keeps_the_pending_snapshot_cache(settings) -> None:
    c = ch.ClickHouseClient(settings, transport=httpx.MockTransport(lambda _r: response([])))
    try:
        snapshot = _snapshot({"request": ("ab-1",)})
        c._pub_fence_cache["svc_alpha"] = (1.0, snapshot)
        publication = {
            "batch_id": "ab-1",
            "service_id": "svc_alpha",
            "domain": "request",
            "generation": "1",
            "batch_digest": "d",
            "expected_rows": 1,
            "visible_rows": 0,
            "quorum_acked": 0,
            "publication_state": "pending",
            "manifest_version": 2,
            "updated_at": _FENCE_SNAPSHOT_AT,
        }
        columns, row = list(publication), tuple(publication.values())
        c.insert_rows("high_scale_batch_publications", columns, [row])
        assert c._pub_fence_cache.get("svc_alpha") == (1.0, snapshot)
    finally:
        c.close()


@pytest.mark.no_postgres
@pytest.mark.parametrize(
    ("replica_rows", "rewritten"),
    [([{"replicas": 2}], False), ([{"replicas": 1}], True), ([{"replicas": 0}], True), (RuntimeError("denied"), True)],
)
def test_publication_fence_rewrite_detects_replicated_publication_table_once_per_client(
    settings, monkeypatch, replica_rows, rewritten
) -> None:
    c = ch.ClickHouseClient(settings, transport=_NoNetworkTransport())
    replica_queries: list[str] = []

    def _fake_request(_op: str, *, data=None, settings=None):  # noqa: ARG001
        replica_queries.append(data["query"])
        if isinstance(replica_rows, Exception):
            raise replica_rows
        return replica_rows

    try:
        monkeypatch.setattr(c, "_request", _fake_request)
        monkeypatch.setattr(c, "_get_pending_batches", lambda _sid: _snapshot())
        for _ in range(2):
            out = c.rewrite_publication_fence(_fenced(), {"service_id": "svc_alpha"})
            assert (out != _fenced()) is rewritten
        assert len(replica_queries) == 1
        assert "FROM system.replicas" in replica_queries[0]
        assert "table = 'high_scale_batch_publications'" in replica_queries[0]
    finally:
        c.close()


@pytest.mark.no_postgres
def test_publication_fence_rewrite_keeps_original_fence_without_snapshot_or_over_limit(fence_client) -> None:
    sql = _fenced()
    assert fence_client(None).rewrite_publication_fence(sql, {"service_id": "svc_alpha"}) == sql
    too_many = tuple(str(UUID(int=i)) for i in range(251))
    over = fence_client(_snapshot({"request": too_many}))
    assert over.rewrite_publication_fence(sql, {"service_id": "svc_alpha"}) == sql
    for invalid in ("ab-1", "x') OR 1=1 --"):
        bad_id = fence_client(_snapshot({"request": (_BATCH_A, invalid)}))
        assert bad_id.rewrite_publication_fence(sql, {"service_id": "svc_alpha"}) == sql


@pytest.mark.no_postgres
def test_publication_fence_rewrite_keeps_occurrences_without_domain_or_service_predicate(fence_client) -> None:
    from backend.high_scale._common import VISIBLE_PUBLICATION_FENCE_SQL

    c = fence_client(_snapshot({"request": (_BATCH_A,)}))
    no_domain = f"SELECT count() FROM request_facts WHERE {VISIBLE_PUBLICATION_FENCE_SQL}"
    assert c.rewrite_publication_fence(no_domain, {"service_id": "svc_alpha"}) == no_domain
    no_service = _fenced(
        "batch_id IN (SELECT batch_id FROM high_scale_batch_publications FINAL "
        "WHERE domain='request' AND publication_state='visible')"
    )
    assert c.rewrite_publication_fence(no_service, {"service_id": "svc_alpha"}) == no_service
    mixed = f"{_fenced()} UNION ALL {no_domain}"
    rewritten = _fenced(f"(batch_id NOT IN (toUUID('{_BATCH_A}')) AND {_REQUEST_DELTA})")
    assert c.rewrite_publication_fence(mixed, {"service_id": "svc_alpha"}) == f"{rewritten} UNION ALL {no_domain}"


@pytest.mark.no_postgres
def test_publication_fence_rewrite_copies_literal_service_predicate_into_delta(fence_client) -> None:
    from backend.high_scale._common import (
        unpublished_batch_fence_sql,
        visible_literal_publication_fence_sql,
        visible_rollup_publication_fence_sql,
    )

    c = fence_client(_snapshot({"request": (_BATCH_A,)}))
    literal_fence = visible_literal_publication_fence_sql("svc_alpha", "request")
    out = c.rewrite_publication_fence(_fenced(literal_fence), {"service_id": "svc_alpha"})
    assert "PREWHERE updated_at >= toDateTime64('2026-12-14 09:58:00.250', 3, 'UTC') " in out
    assert (
        "WHERE service_id = 'svc_alpha' AND domain = 'request' "
        "GROUP BY batch_id HAVING argMax(publication_state, manifest_version) != 'visible')" in out
    )
    assert f"batch_id NOT IN (toUUID('{_BATCH_A}')) AND " in out
    assert "high_scale_batch_publications FINAL" not in literal_fence
    other_service = visible_literal_publication_fence_sql("svc_beta", "request")
    assert c.rewrite_publication_fence(_fenced(other_service), {"service_id": "svc_alpha"}) == _fenced(other_service)
    quoted_fence = visible_literal_publication_fence_sql("svc'alpha", "request")
    quoted_out = c.rewrite_publication_fence(_fenced(quoted_fence), {"service_id": "svc'alpha"})
    assert "WHERE service_id = 'svc\\'alpha' AND domain = 'request' " in quoted_out
    assert f"batch_id NOT IN (toUUID('{_BATCH_A}')) AND " in quoted_out

    rollup_fence = visible_rollup_publication_fence_sql("request")
    assert c.rewrite_publication_fence(_fenced(rollup_fence), {"service_id": "svc_alpha"}) == _fenced(
        f"(batch_id NOT IN (toUUID('{_BATCH_A}')) AND {_REQUEST_DELTA})"
    )

    unpub_fence = _fenced(unpublished_batch_fence_sql("domain_0"))
    assert c.rewrite_publication_fence(unpub_fence, {"service_id": "svc_alpha", "domain_0": "request"}) == unpub_fence

    legacy_literal = (
        "batch_id IN (SELECT batch_id FROM high_scale_batch_publications FINAL "
        "WHERE service_id = 'svc_alpha' AND domain = 'request' AND publication_state = 'visible')"
    )
    assert c.rewrite_publication_fence(_fenced(legacy_literal), {"service_id": "svc_alpha"}) == out


@pytest.mark.no_postgres
def test_publication_fence_rewrite_handles_both_argmax_and_legacy_final_forms(fence_client) -> None:
    c = fence_client(_snapshot({"request": (_BATCH_A,)}))
    expected = _fenced(f"(batch_id NOT IN (toUUID('{_BATCH_A}')) AND {_REQUEST_DELTA})")
    assert c.rewrite_publication_fence(_fenced(_REQUEST_FENCE), {"service_id": "svc_alpha"}) == expected
    assert c.rewrite_publication_fence(_fenced(_REQUEST_FENCE_FINAL), {"service_id": "svc_alpha"}) == expected
    assert ch.client.has_non_publication_subquery(expected.split(" WHERE ", 1)[1]) is False


@pytest.mark.no_postgres
@pytest.mark.parametrize("profile", ["portable-production", "not-a-profile"])
def test_publication_fence_rewrite_keeps_original_fence_on_replicated_or_unknown_topology(
    settings, monkeypatch, profile
) -> None:
    monkeypatch.setenv("HIGH_SCALE_PROFILE", profile)
    c = ch.ClickHouseClient(settings, transport=httpx.MockTransport(lambda _r: response([])))
    try:

        def _no_snapshot(_sid):
            raise AssertionError("replicated topology must not consult the pending snapshot")

        monkeypatch.setattr(c, "_get_pending_batches", _no_snapshot)
        assert c.rewrite_publication_fence(_fenced(), {"service_id": "svc_alpha"}) == _fenced()
    finally:
        c.close()


class _NoNetworkTransport(httpx.BaseTransport):
    def handle_request(self, request: httpx.Request) -> httpx.Response:
        raise AssertionError("no network expected")


@pytest.mark.no_postgres
def test_pending_snapshot_query_runs_outside_the_fence_lock_and_is_single_flight(settings, monkeypatch) -> None:
    c = ch.ClickHouseClient(settings, transport=_NoNetworkTransport())
    started, release = threading.Event(), threading.Event()
    queries: list[str] = []
    lock_held: list[bool] = []

    def _fake_request(_op: str, *, data=None, settings=None):  # noqa: ARG001
        queries.append(data["query"])
        lock_held.append(c._pub_fence_lock.locked())
        started.set()
        assert release.wait(5)
        return [{"domain": "request", "batch_id": "ab-1", "is_stale": 0, "latest_version": 1}]

    try:
        monkeypatch.setattr(c, "_request", _fake_request)
        with ThreadPoolExecutor(max_workers=4) as pool:
            futures = [pool.submit(c._get_pending_batches, "svc_alpha") for _ in range(4)]
            assert started.wait(5)
            assert c._pub_fence_lock.acquire(timeout=2)
            c._pub_fence_lock.release()
            release.set()
            results = [f.result(timeout=5) for f in futures]
        assert len(queries) == 2 and lock_held == [False, False]
        assert "LIMIT 251" in queries[0]
        assert "HAVING argMax(publication_state, manifest_version) = 'pending'" in queries[1]
        assert all(r is results[0] for r in results)
        assert dict(results[0].by_domain) == {"request": ("ab-1",)}
        assert results[0].taken_at.tzinfo is not None
    finally:
        release.set()
        c.close()


@pytest.mark.no_postgres
@pytest.mark.parametrize(("age_s", "first_answer"), [(60, "cached"), (3600, "fresh")])
def test_pending_snapshot_from_before_a_quiet_spell_is_replaced_before_it_is_used(
    settings, monkeypatch, age_s, first_answer
) -> None:
    c = ch.ClickHouseClient(settings, transport=_NoNetworkTransport())
    snapshots = {
        "cached": ch.PendingBatchSnapshot(datetime.now(UTC), {}),
        "fresh": ch.PendingBatchSnapshot(datetime.now(UTC), {"request": ("bb-2",)}),
    }
    try:
        monkeypatch.setattr(c, "_compute_pending_batches", lambda _sid: snapshots["fresh"])
        c._pub_fence_cache["svc_alpha"] = (time.monotonic() - age_s, snapshots["cached"])
        assert c._get_pending_batches("svc_alpha") is snapshots[first_answer]
    finally:
        c.close()


@pytest.mark.no_postgres
def test_empty_pending_snapshot_keeps_30s_swr_without_early_refresh(settings, monkeypatch) -> None:
    c = ch.ClickHouseClient(settings, transport=_NoNetworkTransport())
    empty = ch.PendingBatchSnapshot(datetime.now(UTC), {})
    bg_calls: list[str] = []
    try:
        monkeypatch.setattr(c, "_refresh_pending_batches_bg", bg_calls.append)
        monkeypatch.setattr(
            c, "_compute_pending_batches", lambda _sid: (_ for _ in ()).throw(AssertionError("unexpected refresh"))
        )
        c._pub_fence_cache["svc_alpha"] = (time.monotonic() - 15.0, empty)
        assert c._get_pending_batches("svc_alpha") is empty
        assert bg_calls == []
    finally:
        c.close()


@pytest.mark.no_postgres
def test_non_empty_pending_snapshot_refreshes_in_bg_at_short_ttl_and_sync_at_cutoff(settings, monkeypatch) -> None:
    c = ch.ClickHouseClient(settings, transport=_NoNetworkTransport())
    stale_pending = ch.PendingBatchSnapshot(datetime.now(UTC), {"request": ("aa-1",)})
    fresh_empty = ch.PendingBatchSnapshot(datetime.now(UTC), {})
    calls = 0
    bg_done = threading.Event()
    orig_bg = c._refresh_pending_batches_bg

    def _fake_compute(_sid: str) -> ch.PendingBatchSnapshot:
        nonlocal calls
        calls += 1
        return fresh_empty

    def _wrapped_bg(service_id: str) -> None:
        try:
            orig_bg(service_id)
        finally:
            bg_done.set()

    try:
        monkeypatch.setattr(c, "_compute_pending_batches", _fake_compute)
        monkeypatch.setattr(c, "_refresh_pending_batches_bg", _wrapped_bg)

        # Fresh (< 30s): serves cached snapshot without spawning a refresh.
        c._pub_fence_cache["svc_alpha"] = (time.monotonic() - 15.0, stale_pending)
        assert c._get_pending_batches("svc_alpha") is stale_pending
        assert calls == 0

        # Between pending refresh TTL (30s) and sync cutoff (120s): SWR refreshes in background.
        c._pub_fence_cache["svc_alpha"] = (time.monotonic() - 31.0, stale_pending)
        assert c._get_pending_batches("svc_alpha") is stale_pending
        assert bg_done.wait(timeout=5.0)
        assert calls == 1
        assert c._get_pending_batches("svc_alpha") is fresh_empty

        # Past sync cutoff (>= 120s): refreshes synchronously so newly-visible rows are not hidden.
        calls = 0
        c._pub_fence_cache["svc_alpha"] = (time.monotonic() - 120.5, stale_pending)
        assert c._get_pending_batches("svc_alpha") is fresh_empty
        assert calls == 1
    finally:
        c.close()


@pytest.mark.no_postgres
def test_overdue_non_empty_pending_snapshot_coalesces_concurrent_callers_and_skips_stale_bg_write(
    settings, monkeypatch
) -> None:
    c = ch.ClickHouseClient(settings, transport=_NoNetworkTransport())
    old_pending = ch.PendingBatchSnapshot(datetime.now(UTC), {"request": ("aa-1",)})
    newer_empty = ch.PendingBatchSnapshot(datetime.now(UTC), {})
    bg_started, bg_release = threading.Event(), threading.Event()
    sync_started, sync_release = threading.Event(), threading.Event()
    sync_calls = 0
    bg_done = threading.Event()
    orig_bg = c._refresh_pending_batches_bg

    def _fake_compute(_sid: str) -> ch.PendingBatchSnapshot:
        nonlocal sync_calls
        if getattr(ch.client._PENDING_BATCHES_TLS, "background", False):
            bg_started.set()
            assert bg_release.wait(5)
            return old_pending
        sync_calls += 1
        sync_started.set()
        assert sync_release.wait(5)
        return newer_empty

    def _wrapped_bg(service_id: str) -> None:
        try:
            orig_bg(service_id)
        finally:
            bg_done.set()

    try:
        monkeypatch.setattr(c, "_compute_pending_batches", _fake_compute)
        monkeypatch.setattr(c, "_refresh_pending_batches_bg", _wrapped_bg)

        c._pub_fence_cache["svc_alpha"] = (time.monotonic() - 31.0, old_pending)
        assert c._get_pending_batches("svc_alpha") is old_pending
        assert bg_started.wait(5)

        # Even while the slower bg refresh is still running, an overdue pending snapshot refreshes once synchronously.
        c._pub_fence_cache["svc_alpha"] = (time.monotonic() - 121.0, old_pending)
        with ThreadPoolExecutor(max_workers=4) as pool:
            futures = [pool.submit(c._get_pending_batches, "svc_alpha") for _ in range(4)]
            assert sync_started.wait(5)
            assert c._pub_fence_lock.acquire(timeout=2)
            c._pub_fence_lock.release()
            sync_release.set()
            results = [f.result(timeout=5) for f in futures]
        assert sync_calls == 1
        assert all(r is newer_empty for r in results)

        # Older bg refresh finishing later must not clobber the newer snapshot.
        bg_release.set()
        assert bg_done.wait(5)
        assert c._pub_fence_cache["svc_alpha"][1] is newer_empty
    finally:
        sync_release.set()
        bg_release.set()
        c.close()


@pytest.mark.no_postgres
def test_overdue_pending_follower_falls_back_to_none_when_wait_times_out(settings, monkeypatch) -> None:
    c = ch.ClickHouseClient(settings, transport=_NoNetworkTransport())
    old_pending = ch.PendingBatchSnapshot(datetime.now(UTC), {"request": ("aa-1",)})
    flight = threading.Event()
    try:
        monkeypatch.setattr(ch.client, "_PUB_FENCE_PENDING_WAIT_TIMEOUT_S", 0.05)
        c._pub_fence_cache["svc_alpha"] = (time.monotonic() - 121.0, old_pending)
        c._pub_fence_inflight["svc_alpha"] = flight
        assert c._get_pending_batches("svc_alpha") is None
    finally:
        flight.set()
        c.close()


@pytest.mark.no_postgres
def test_pending_snapshot_skips_early_requery_and_delta_covers_taken_at_to_now(settings, monkeypatch) -> None:
    c = ch.ClickHouseClient(settings, transport=_NoNetworkTransport())
    c._pub_fence_table_replicated = False
    now = datetime.now(UTC)
    fresh_taken_at = now - timedelta(seconds=15)
    aged_taken_at = now - timedelta(seconds=100)
    fresh_pending = ch.PendingBatchSnapshot(fresh_taken_at, {"request": (_BATCH_A,)})
    aged_pending = ch.PendingBatchSnapshot(aged_taken_at, {"request": (_BATCH_A,)})
    bg_calls: list[str] = []
    bg_done = threading.Event()

    def _record_bg(service_id: str) -> None:
        bg_calls.append(service_id)
        bg_done.set()

    try:
        monkeypatch.setattr(c, "_replicated_profile", lambda: False)
        monkeypatch.setattr(c, "_refresh_pending_batches_bg", _record_bg)
        monkeypatch.setattr(
            c,
            "query_non_visible_batches",
            lambda *_a, **_kw: (_ for _ in ()).throw(AssertionError("unexpected high_scale_batch_publications query")),
        )

        # Younger than refresh age (15s < 30s): no bg or sync re-query, delta still anchors at taken_at - margin.
        c._pub_fence_cache["svc_alpha"] = (time.monotonic() - 15.0, fresh_pending)
        fresh_out = c.rewrite_publication_fence(_fenced(), {"service_id": "svc_alpha"})
        fresh_cutoff = fresh_taken_at - timedelta(seconds=ch.client._PUB_FENCE_DELTA_MARGIN_S)
        assert bg_calls == []
        assert f"toUUID('{_BATCH_A}')" in fresh_out
        assert (
            f"PREWHERE updated_at >= toDateTime64('{fresh_cutoff:%Y-%m-%d %H:%M:%S}.{fresh_cutoff.microsecond // 1000:03d}', 3, 'UTC')"
            in fresh_out
        )

        # Aged below max age (100s < 120s): serves cached snapshot without sync re-query; delta covers [taken_at - margin, now].
        c._pub_fence_cache["svc_alpha"] = (time.monotonic() - 100.0, aged_pending)
        aged_out = c.rewrite_publication_fence(_fenced(), {"service_id": "svc_alpha"})
        aged_cutoff = aged_taken_at - timedelta(seconds=ch.client._PUB_FENCE_DELTA_MARGIN_S)
        assert bg_done.wait(timeout=5.0)
        assert bg_calls == ["svc_alpha"]
        assert aged_cutoff <= now - timedelta(seconds=100 + ch.client._PUB_FENCE_DELTA_MARGIN_S)
        assert f"toUUID('{_BATCH_A}')" in aged_out
        assert (
            f"PREWHERE updated_at >= toDateTime64('{aged_cutoff:%Y-%m-%d %H:%M:%S}.{aged_cutoff.microsecond // 1000:03d}', 3, 'UTC')"
            in aged_out
        )
    finally:
        c.close()


def _cf_probe_rows(sql: str) -> list[dict]:
    keys = sorted(ch._MATERIALIZED_CF_KEYS)
    if "system.columns" in sql:
        return [{"name": f"_cf_{k}"} for k in keys]
    if "system.mutations" in sql:
        return [{"command": f"MATERIALIZE COLUMN _cf_{keys[0]}"}]
    if "system.parts_columns" in sql:
        return [{"column": f"_cf_{k}", "with_col": 2} for k in keys[1:]] + [
            {"column": f"_cf_{keys[1]}_x", "with_col": 1}
        ]
    return [{"active_parts": 2}]


@pytest.mark.no_postgres
@pytest.mark.parametrize("expression", ["custom_fields['_fla_insight_capture_v1']", "custom_fields['other']"])
def test_mixed_parts_use_only_the_verified_insight_capture_expression(settings, monkeypatch, expression: str) -> None:
    c = ch.ClickHouseClient(settings, transport=_NoNetworkTransport())
    c._enable_cf_rewrite_in_tests = True
    marker = "_cf__fla_insight_capture_v1"

    def request(_op: str, *, data, settings):
        sql = data["query"]
        if "system.columns" in sql:
            return [
                {"name": marker, "default_kind": "MATERIALIZED", "default_expression": expression},
                {"name": "_cf_method"},
            ]
        if "system.parts_columns" in sql:
            return [{"column": name, "with_col": 1} for name in (marker, "_cf_method")]
        if "system.mutations" in sql:
            return []
        return [{"active_parts": 2}]

    monkeypatch.setattr(c, "_request", request)
    try:
        sql = c.rewrite_publication_fence(
            "SELECT custom_fields['_fla_insight_capture_v1'], custom_fields['method'] FROM request_facts"
        )
        assert (marker in sql) == (expression == "custom_fields['_fla_insight_capture_v1']")
        assert "custom_fields['method']" in sql
    finally:
        c.close()


@pytest.mark.no_postgres
def test_materialized_cf_probe_is_cached_shared_by_concurrent_callers_and_fails_closed(settings, monkeypatch) -> None:
    c = ch.ClickHouseClient(settings, transport=_NoNetworkTransport())
    c._enable_cf_rewrite_in_tests = True
    queries: list[str] = []
    fail = False

    def _fake_request(_op: str, *, data=None, settings=None):  # noqa: ARG001
        queries.append(data["query"])
        if fail:
            raise RuntimeError("clickhouse down")
        return _cf_probe_rows(data["query"])

    expected = frozenset(sorted(ch._MATERIALIZED_CF_KEYS)[1:])
    try:
        monkeypatch.setattr(c, "_request", _fake_request)
        with ThreadPoolExecutor(max_workers=4) as pool:
            results = [f.result(timeout=5) for f in [pool.submit(c._ready_materialized_cf_keys) for _ in range(4)]]
        assert results == [expected] * 4
        assert len(queries) == 4
        assert c._ready_materialized_cf_keys() == expected and len(queries) == 4
        assert c._has_materialized_cf_columns() is False

        cached_at, _ = c._cf_materialized_cache
        c._cf_materialized_cache = (cached_at - 61.0, expected)
        fail = True
        refreshed = threading.Event()
        real_refresh = c._refresh_materialized_cf_keys_bg

        def _signal_refresh(table: str = ch.REQUEST_FACTS_TABLE) -> None:
            try:
                real_refresh(table)
            finally:
                refreshed.set()

        monkeypatch.setattr(c, "_refresh_materialized_cf_keys_bg", _signal_refresh)
        assert c._ready_materialized_cf_keys() == expected
        assert refreshed.wait(timeout=5.0)
        assert len(queries) == 5
        assert c._ready_materialized_cf_keys() == frozenset() and len(queries) == 5
    finally:
        c.close()


@pytest.mark.no_postgres
def test_unpublished_batch_clause_avoids_final_subquery(settings, monkeypatch) -> None:
    c = ch.ClickHouseClient(settings, transport=_NoNetworkTransport())
    try:
        snapshot = ch.PendingBatchSnapshot(
            datetime(2026, 12, 17, 12, 0, tzinfo=UTC),
            {"request": ("00000000-0000-4000-8000-000000000001",)},
        )
        monkeypatch.setattr(c, "_replicated_profile", lambda: False)
        monkeypatch.setattr(c, "_publication_table_replicated", lambda: False)
        monkeypatch.setattr(c, "_get_pending_batches", lambda _sid: snapshot)

        with_pending = c.unpublished_batch_clause("svc-1", "request", "domain_0")
        assert with_pending is not None
        assert "toUUID('00000000-0000-4000-8000-000000000001')" in with_pending
        assert "high_scale_batch_publications PREWHERE updated_at >= " in with_pending
        assert "high_scale_batch_publications FINAL" not in with_pending

        empty_clause = c.unpublished_batch_clause("svc-1", "rum_vitals", "domain_1")
        assert empty_clause is not None
        assert empty_clause.startswith("batch_id IN (SELECT toUUID(batch_id) FROM high_scale_batch_publications ")
        assert "FINAL" not in empty_clause
    finally:
        c.close()


@pytest.mark.no_postgres
def test_materialized_cf_probe_runs_outside_the_fence_lock_and_is_single_flight(settings, monkeypatch) -> None:
    c = ch.ClickHouseClient(settings, transport=_NoNetworkTransport())
    c._enable_cf_rewrite_in_tests = True
    started, release = threading.Event(), threading.Event()
    queries: list[str] = []
    lock_held: list[bool] = []

    def _fake_request(_op: str, *, data=None, settings=None):  # noqa: ARG001
        queries.append(data["query"])
        lock_held.append(c._pub_fence_lock.locked())
        started.set()
        assert release.wait(5)
        return _cf_probe_rows(data["query"])

    try:
        monkeypatch.setattr(c, "_request", _fake_request)
        with ThreadPoolExecutor(max_workers=4) as pool:
            futures = [pool.submit(c._ready_materialized_cf_keys) for _ in range(4)]
            assert started.wait(5)
            acquired = c._pub_fence_lock.acquire(timeout=2)
            if acquired:
                c._pub_fence_lock.release()
            release.set()
            results = [f.result(timeout=5) for f in futures]
        assert acquired
        assert len(queries) == 4 and lock_held == [False] * 4
        assert results == [frozenset(sorted(ch._MATERIALIZED_CF_KEYS)[1:])] * 4
    finally:
        release.set()
        c.close()


@pytest.mark.no_postgres
def test_empty_stale_verdict_is_reprobed_when_the_batch_gets_a_newer_publication_version(settings, monkeypatch) -> None:
    stale_bids = [str(UUID(int=i + 1)) for i in range(51)]
    retried = stale_bids[7]
    versions = dict.fromkeys(stale_bids, 1)
    landed: set[str] = set()
    probes: list[str] = []

    def _fake_request(_op: str, *, data=None, settings=None):  # noqa: ARG001
        sql = data["query"]
        if "FROM `request_facts`" in sql:
            raw = data.get("param_batch_ids", "")
            probes.append(raw)
            return [{"batch_id": bid} for bid in landed if f"'{bid}'" in raw]
        return [
            {"domain": "request", "batch_id": bid, "is_stale": 1, "latest_version": versions[bid]} for bid in stale_bids
        ]

    c = ch.ClickHouseClient(settings, transport=_NoNetworkTransport())
    try:
        monkeypatch.setattr(c, "_request", _fake_request)
        first = c._compute_pending_batches("svc_alpha")
        assert first is not None and first.by_domain == {}
        assert len(probes) == 1

        versions[retried] = 2
        landed.add(retried)
        second = c._compute_pending_batches("svc_alpha")
        assert second is not None
        assert second.by_domain == {"request": (retried,)}
        assert len(probes) == 2 and f"'{retried}'" in probes[1]
        assert all(f"'{bid}'" not in probes[1] for bid in stale_bids if bid != retried)
    finally:
        c.close()


@pytest.mark.no_postgres
def test_probe_materialized_cmcd_cols_excludes_missing_non_materialized_and_mutating(settings, monkeypatch) -> None:
    cols = sorted(ch.MATERIALIZED_CMCD_COLS)
    state: dict[str, object] = {
        "cols": [{"name": name, "default_kind": "MATERIALIZED"} for name in cols],
        "muts": [],
    }

    def _fake_request(_op: str, *, data=None, settings=None):  # noqa: ARG001
        sql = data["query"]
        if "FROM system.columns" in sql:
            return state["cols"]
        if "FROM system.mutations" in sql:
            return state["muts"]
        raise AssertionError(f"unexpected probe query: {sql}")

    c = ch.ClickHouseClient(settings, transport=_NoNetworkTransport())
    try:
        monkeypatch.setattr(c, "_request", _fake_request)
        assert c._probe_materialized_cmcd_cols() == ch.MATERIALIZED_CMCD_COLS

        state["cols"] = [
            {
                "name": name,
                "default_kind": "DEFAULT"
                if name == "_cmcd_sid"
                else "ALIAS"
                if name == "_cmcd_cid"
                else "MATERIALIZED",
            }
            for name in cols[1:]
        ]
        state["muts"] = [{"command": "MATERIALIZE COLUMN `_cmcd_ot`"}]
        got = c._probe_materialized_cmcd_cols()
        assert "_cmcd_sid" in got
        assert "_cmcd_cid" not in got
        assert cols[0] not in got
        assert "_cmcd_ot" not in got
        assert "_cmcd_has_event" in got
    finally:
        c.close()


@pytest.mark.no_postgres
def test_request_facts_v2_read_flag_and_domain_tables(settings, monkeypatch) -> None:
    from backend.core.clickhouse import constants as ch_const

    monkeypatch.delenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", raising=False)
    monkeypatch.delenv("HIGH_SCALE_REQUEST_FACTS_V2_DUAL_WRITE", raising=False)
    assert ch_const.request_facts_v2_read_enabled() is False
    assert ch_const.request_facts_read_table() == ch_const.REQUEST_FACTS_TABLE
    assert ch._domain_tables("request") == ("request_facts",)
    assert "request_facts_v2" not in ch._batch_derived_tables("request_facts")

    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "true")
    assert ch_const.request_facts_v2_read_enabled() is True
    assert ch_const.request_facts_read_table() == ch_const.REQUEST_FACTS_V2_TABLE
    assert ch._domain_tables("request") == ("request_facts_v2", "request_facts")
    assert "request_facts_v2" not in ch._batch_derived_tables("request_facts")

    assert ch._REQUEST_FACTS_WORD_RE.search("SELECT 1 FROM request_facts")
    assert ch._REQUEST_FACTS_WORD_RE.search("SELECT 1 FROM request_facts_v2")
    assert not ch._REQUEST_FACTS_WORD_RE.search("SELECT 1 FROM request_facts_v2_backup")
    assert not ch._REQUEST_FACTS_WORD_RE.search("SELECT 1 FROM my_request_facts")

    c = ch.ClickHouseClient(settings, transport=_NoNetworkTransport())
    try:
        with pytest.raises(ValueError, match="unsupported request facts table"):
            c._ready_materialized_cf_keys(table="other_table")
        with pytest.raises(ValueError, match="unsupported request facts table"):
            c._probe_materialized_cf_keys(table="other_table")
    finally:
        c.close()


@pytest.mark.no_postgres
def test_request_facts_v2_string_cf_keys_match_schema_exactly() -> None:
    import re
    from pathlib import Path

    from backend.core.clickhouse import constants as ch_const

    v2_sql = (
        Path(__file__).resolve().parents[2] / "backend" / "high_scale" / "sql" / "request_facts_v2_schema.sql"
    ).read_text("utf-8")
    schema_str_keys: set[str] = set()
    schema_non_str_keys: set[str] = set()
    for line in v2_sql.splitlines():
        stripped = line.strip().rstrip(",")
        m = re.match(r"^`(_cf_[A-Za-z0-9_]+)`\s+(.+?)(?:\s+DEFAULT\b|\s+CODEC\b|$)", stripped)
        if not m:
            continue
        key = m.group(1).removeprefix("_cf_")
        col_type = m.group(2).strip()
        if col_type in {"String", "LowCardinality(String)"}:
            schema_str_keys.add(key)
        else:
            schema_non_str_keys.add(key)

    assert len(schema_str_keys) == 48
    assert ch_const.REQUEST_FACTS_V2_STRING_CF_KEYS == frozenset(schema_str_keys)
    assert ch_const.REQUEST_FACTS_V2_STRING_CF_KEYS.isdisjoint(schema_non_str_keys)
    for forbidden in (
        "status",
        "sample_prob",
        "is_bot",
        "retrans",
        "ts_ms",
        "_fla_insight_capture_v1",
        "_fla_encoding_captured_v1",
    ):
        assert forbidden not in ch_const.REQUEST_FACTS_V2_STRING_CF_KEYS


@pytest.mark.no_postgres
def test_rewrite_materialized_cf_preserves_string_semantics_on_request_facts_v2(settings, monkeypatch) -> None:
    class _OverriddenCheckerClient(ch.ClickHouseClient):
        def _has_materialized_cf_columns(self) -> bool:  # type: ignore[override]
            return True

    sample_sql = (
        "SELECT custom_fields['rid'], custom_fields['pop'], custom_fields['status'], "
        "custom_fields['sample_prob'], custom_fields['ts_ms'], custom_fields['is_bot'], "
        "custom_fields['_fla_insight_capture_v1'], custom_fields['_fla_encoding_captured_v1'], "
        "custom_fields[{{k_str:String}}], custom_fields[{{k_num:String}}] "
        "FROM {tbl}"
    )
    params = {"service_id": "svc_alpha", "k_str": "ua", "k_num": "status"}

    monkeypatch.delenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", raising=False)
    v1_out = ch.rewrite_materialized_cf_sql(sample_sql.format(tbl="request_facts"), params)
    assert "`_cf_rid`" in v1_out and "`_cf_pop`" in v1_out and "`_cf_ua`" in v1_out
    assert "`_cf_status`" in v1_out and "`_cf_sample_prob`" in v1_out and "`_cf_ts_ms`" in v1_out
    assert "`_cf_is_bot`" in v1_out

    # V2 protection applies even when HIGH_SCALE_REQUEST_FACTS_V2_READ is false.
    v2_out = ch.rewrite_materialized_cf_sql(sample_sql.format(tbl="request_facts_v2"), params)
    assert "`_cf_rid`" in v2_out and "`_cf_pop`" in v2_out and "`_cf_ua`" in v2_out
    for untouched in (
        "status",
        "sample_prob",
        "ts_ms",
        "is_bot",
        "_fla_insight_capture_v1",
        "_fla_encoding_captured_v1",
    ):
        assert f"`_cf_{untouched}`" not in v2_out
        assert f"custom_fields['{untouched}']" in v2_out
    assert "custom_fields[{k_num:String}]" in v2_out

    # Mixed SQL referencing both v1 and v2 fails safe to v2 String-only allowlist.
    mixed_sql = (
        "SELECT custom_fields['pop'], custom_fields['status'] FROM request_facts_v2 "
        "UNION ALL SELECT custom_fields['pop'], custom_fields['status'] FROM request_facts"
    )
    mixed_out = ch.rewrite_materialized_cf_sql(mixed_sql)
    assert "`_cf_pop`" in mixed_out and "custom_fields['status']" in mixed_out and "`_cf_status`" not in mixed_out

    # String literal 'request_facts' must not bypass v2 protection; literal 'request_facts_v2' must not mask v1.
    lit_v2 = "SELECT custom_fields['pop'], custom_fields['status'], 'request_facts' FROM request_facts_v2"
    lit_v2_out = ch.rewrite_materialized_cf_sql(lit_v2)
    assert "`_cf_pop`" in lit_v2_out and "custom_fields['status']" in lit_v2_out
    lit_v1 = "SELECT custom_fields['pop'], custom_fields['status'], 'request_facts_v2' FROM request_facts"
    lit_v1_out = ch.rewrite_materialized_cf_sql(lit_v1)
    assert "`_cf_pop`" in lit_v1_out and "`_cf_status`" in lit_v1_out

    # Table-less WHERE fragment respects flag.
    frag = "custom_fields['pop'] = 'SJC' AND custom_fields['status'] = '200'"
    assert "`_cf_status`" in ch.rewrite_materialized_cf_sql(frag)
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
    frag_v2 = ch.rewrite_materialized_cf_sql(frag)
    assert "`_cf_pop`" in frag_v2 and "custom_fields['status']" in frag_v2 and "`_cf_status`" not in frag_v2
    frag_bypass = ch.rewrite_materialized_cf_sql(f"{frag} AND url = 'request_facts'")
    assert "`_cf_pop`" in frag_bypass and "custom_fields['status']" in frag_bypass

    c = ch.ClickHouseClient(settings, transport=httpx.MockTransport(lambda _r: response([])))
    oc = _OverriddenCheckerClient(settings, transport=httpx.MockTransport(lambda _r: response([])))
    try:
        c._enable_cf_rewrite_in_tests = True
        assert "`_cf_rid`" in c.rewrite_publication_fence(sample_sql.format(tbl="request_facts_v2"), params)
        v2_fence_out = c.rewrite_publication_fence(sample_sql.format(tbl="request_facts_v2"), params)
        assert "`_cf_status`" not in v2_fence_out and "custom_fields['sample_prob']" in v2_fence_out
        assert "custom_fields['status']" in c.rewrite_publication_fence(frag, params)
        assert "`_cf_pop`" in c.rewrite_publication_fence(frag, params)

        # Even a subclass overriding _has_materialized_cf_columns() -> True cannot leak typed _cf_* onto v2.
        oc_out = oc.rewrite_publication_fence(sample_sql.format(tbl="request_facts_v2"), params)
        assert "`_cf_rid`" in oc_out and "`_cf_pop`" in oc_out
        assert "`_cf_status`" not in oc_out and "custom_fields['sample_prob']" in oc_out
    finally:
        c.close()
        oc.close()


@pytest.mark.no_postgres
def test_probe_materialized_cf_keys_isolates_v1_v2_and_filters_non_string_v2_types(settings, monkeypatch) -> None:
    from backend.core.clickhouse import constants as ch_const

    seen_queries: list[str] = []

    def _fake_request(_op: str, *, data=None, settings=None):  # noqa: ARG001
        sql = data["query"]
        seen_queries.append(sql)
        if "table = 'request_facts_v2'" in sql:
            if "system.columns" in sql:
                assert "SELECT name, type, default_kind, default_expression" in sql
                return [
                    {"name": "_cf_rid", "type": "String", "default_kind": "", "default_expression": ""},
                    {
                        "name": "_cf_pop",
                        "type": "LowCardinality(String)",
                        "default_kind": "DEFAULT",
                        "default_expression": "''",
                    },
                    {"name": "_cf_ua", "type": "String", "default_kind": "", "default_expression": ""},
                    {
                        "name": "_cf_method",
                        "type": "LowCardinality(String)",
                        "default_kind": "DEFAULT",
                        "default_expression": "''",
                    },
                    {"name": "_cf_city", "type": "Int64", "default_kind": "", "default_expression": ""},
                    {"name": "_cf_region", "default_kind": "", "default_expression": ""},
                    {"name": "_cf_status", "type": "Nullable(UInt16)", "default_kind": "", "default_expression": ""},
                    {"name": "_cf_ts_ms", "type": "String", "default_kind": "", "default_expression": ""},
                    {
                        "name": "_cf__fla_insight_capture_v1",
                        "type": "UInt32",
                        "default_kind": "MATERIALIZED",
                        "default_expression": "custom_fields['_fla_insight_capture_v1']",
                    },
                ]
            if "system.mutations" in sql:
                return [{"command": "MATERIALIZE COLUMN _cf_ua"}]
            if "system.parts_columns" in sql:
                return [
                    {"column": "_cf_rid", "with_col": 2},
                    {"column": "_cf_ua", "with_col": 2},
                    {"column": "_cf_city", "with_col": 2},
                    {"column": "_cf_status", "with_col": 2},
                    {"column": "_cf_ts_ms", "with_col": 2},
                    {"column": "_cf__fla_insight_capture_v1", "with_col": 1},
                ]
            return [{"active_parts": 2}]
        return _cf_probe_rows(sql)

    c = ch.ClickHouseClient(settings, transport=_NoNetworkTransport())
    c._enable_cf_rewrite_in_tests = True
    try:
        monkeypatch.setattr(c, "_request", _fake_request)
        monkeypatch.delenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", raising=False)
        v1_keys = c._ready_materialized_cf_keys()
        assert v1_keys == frozenset(sorted(ch._MATERIALIZED_CF_KEYS)[1:])

        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
        v2_keys = c._ready_materialized_cf_keys()
        assert v2_keys == frozenset({"rid", "pop", "method"})
        assert "city" not in v2_keys
        assert "region" not in v2_keys
        assert "ua" not in v2_keys
        assert "status" not in v2_keys
        assert "ts_ms" not in v2_keys
        assert "_fla_insight_capture_v1" not in v2_keys

        # Caches stay separate per table.
        assert c._cf_materialized_cache[1] == v1_keys
        assert c._cf_materialized_v2_cache[1] == v2_keys
        assert c._has_materialized_cf_columns(table="request_facts_v2") is False
        assert v2_keys < ch_const.REQUEST_FACTS_V2_STRING_CF_KEYS

        # v1 query still hits cached v1 keys; v2 query still hits cached v2 keys without re-probing.
        assert len(seen_queries) == 8
        assert c._ready_materialized_cf_keys(table="request_facts") == v1_keys
        assert c._ready_materialized_cf_keys(table="request_facts_v2") == v2_keys
        assert len(seen_queries) == 8
    finally:
        c.close()


@pytest.mark.no_postgres
def test_large_execute_sql_uses_raw_post_body_with_url_params(settings) -> None:
    padding = " " * (ch._MULTIPART_QUERY_LIMIT_BYTES + 1024)
    large_sql = f"SELECT {{service_id:String}} AS sid{padding}"
    captured: list[httpx.Request] = []

    def _handler(req: httpx.Request) -> httpx.Response:
        captured.append(req)
        return httpx.Response(200, json={"data": [{"sid": "svc-1"}]})

    client = ch.ClickHouseClient(settings, transport=httpx.MockTransport(_handler))
    try:
        assert client.execute(large_sql, {"service_id": "svc-1"}) == [{"sid": "svc-1"}]
        assert len(captured) == 1
        req = captured[0]
        assert req.headers["content-type"] == "text/plain; charset=utf-8"
        assert req.url.params["param_service_id"] == "svc-1"
        assert req.content == large_sql.encode("utf-8")
    finally:
        client.close()

    def _empty_handler(req: httpx.Request) -> httpx.Response:
        return httpx.Response(200, content=b"")

    empty_client = ch.ClickHouseClient(settings, transport=httpx.MockTransport(_empty_handler))
    try:
        with pytest.raises(ch.ClickHouseError, match="invalid response"):
            empty_client.execute(large_sql, {"service_id": "svc-1"})
    finally:
        empty_client.close()


@pytest.mark.no_postgres
def test_join_algorithm_and_external_join_settings_allowlisted_and_validated() -> None:
    from backend.core.clickhouse import constants as ch_const

    assert "join_algorithm" in ch_const._QUERY_SETTINGS
    assert "max_bytes_before_external_join" in ch_const._QUERY_SETTINGS
    for alg in ("full_sorting_merge", "grace_hash", "hash", "partial_merge", "auto", "default"):
        assert ch_const._validate_join_algorithm(alg) == alg
    for bad_alg in ("", "full_sorting_merge,hash", "HASH", "direct", "hash; DROP TABLE x", 123):
        with pytest.raises(ValueError, match="join_algorithm"):
            ch_const._validate_join_algorithm(bad_alg)  # type: ignore[arg-type]

    assert ch_const._validate_max_bytes_before_external_join("0") == 0
    assert ch_const._validate_max_bytes_before_external_join("134217728") == 134217728
    max_allowed = 64 * 1024 * 1024 * 1024
    assert ch_const._validate_max_bytes_before_external_join(str(max_allowed)) == max_allowed
    for bad_bytes in ("", "-1", "1.5", "abc", str(max_allowed + 1), 1024):
        with pytest.raises(ValueError, match="max_bytes_before_external_join"):
            ch_const._validate_max_bytes_before_external_join(bad_bytes)  # type: ignore[arg-type]


@pytest.mark.no_postgres
def test_validate_insert_target_rejects_bad_tables_and_columns() -> None:
    from backend.core.clickhouse.client import validate_insert_target

    validate_insert_target("request_facts_v2", ("service_id", "batch_id"))
    with pytest.raises(ValueError, match="ClickHouse table is not internally allowlisted"):
        validate_insert_target("not_a_table", ("service_id",))
    with pytest.raises(ValueError, match="ClickHouse columns must be unique internal identifiers"):
        validate_insert_target("request_facts_v2", ())
    with pytest.raises(ValueError, match="ClickHouse columns must be unique internal identifiers"):
        validate_insert_target("request_facts_v2", ("service_id", "service_id"))
    with pytest.raises(ValueError, match="ClickHouse columns must be unique internal identifiers"):
        validate_insert_target("request_facts_v2", ("service_id", "unallowlisted_col"))


@pytest.mark.no_postgres
def test_filter_empty_stale_batches_short_circuits_above_max_kept(settings, monkeypatch) -> None:
    stale_bids = [str(UUID(int=i + 1)) for i in range(2500)]
    non_empty_bids = set(stale_bids[:300])
    calls: list[tuple[str, int]] = []

    def _fake_request(_op: str, *, data=None, settings=None):  # noqa: ARG001
        tbl = data["query"].split("`")[1]
        chunk_ids = json.loads(data["param_batch_ids"].replace("'", '"'))
        calls.append((tbl, len(chunk_ids)))
        return [{"batch_id": bid} for bid in chunk_ids if bid in non_empty_bids]

    monkeypatch.setattr(
        ch,
        "_DOMAIN_TABLES",
        {**ch._DOMAIN_TABLES, "request": ("request_facts", "request_facts_v2")},
    )
    c = ch.ClickHouseClient(settings, transport=httpx.MockTransport(lambda _r: response([])))
    try:
        monkeypatch.setattr(c, "_request", _fake_request)
        versions = dict.fromkeys(stale_bids, 1)
        empty = c._filter_empty_stale_batches(
            "svc_alpha", "request", versions, non_stale_count=0, max_kept=ch.client._PUB_FENCE_MAX_IDS
        )
        # First chunk of request_facts already proves >250 non-empty; skips request_facts_v2 and chunk 2.
        assert calls == [("request_facts", 2000)]
        assert empty == set()
        assert all(("svc_alpha", "request", bid) in c._non_empty_stale_batches for bid in non_empty_bids)
        assert all(("svc_alpha", "request", bid, 1) not in c._empty_stale_batches for bid in stale_bids[300:])
        # Subsequent checks see >250 known non-empty and skip probing altogether.
        assert c._has_uncached_stale_batches("svc_alpha", "request", versions, non_stale_count=0) is False
        assert (
            c._filter_empty_stale_batches(
                "svc_alpha", "request", versions, non_stale_count=0, max_kept=ch.client._PUB_FENCE_MAX_IDS
            )
            == set()
        )
        assert len(calls) == 1
    finally:
        c.close()


@pytest.mark.no_postgres
def test_filter_empty_stale_batches_exponential_backoff_slow_scan_and_ingest_skip(settings, monkeypatch) -> None:
    from backend.core.clickhouse.workload import INGEST_WORKLOAD

    stale_bids = [str(UUID(int=i + 1)) for i in range(60)]
    versions = dict.fromkeys(stale_bids, 1)
    now = 100.0
    monkeypatch.setattr(ch.time, "monotonic", lambda: now)
    calls = 0

    def _always_timeout(_op: str, *, data=None, settings=None):  # noqa: ARG001
        nonlocal calls
        calls += 1
        raise ClickHouseError("timeout", query_id=f"qid-{calls}", status_code=500, ch_code=159)

    c = ch.ClickHouseClient(settings, transport=httpx.MockTransport(lambda _r: response([])))
    try:
        monkeypatch.setattr(c, "_request", _always_timeout)
        # Timeout #1 -> 120s backoff
        c._filter_empty_stale_batches("svc_alpha", "request", versions)
        assert calls == 1
        now = 219.0
        c._filter_empty_stale_batches("svc_alpha", "request", versions)
        assert calls == 1
        # Timeout #2 -> 240s backoff
        now = 221.0
        c._filter_empty_stale_batches("svc_alpha", "request", versions)
        assert calls == 2
        now = 460.0
        c._filter_empty_stale_batches("svc_alpha", "request", versions)
        assert calls == 2
        # Timeout #3 -> 480s backoff
        now = 462.0
        c._filter_empty_stale_batches("svc_alpha", "request", versions)
        assert calls == 3
        now = 941.0
        c._filter_empty_stale_batches("svc_alpha", "request", versions)
        assert calls == 3

        # Slow successful scan resets timeout failure count and applies slow-scan backoff.
        def _slow_ok(_op: str, *, data=None, settings=None):  # noqa: ARG001
            nonlocal calls, now
            calls += 1
            now += 5.0
            return []

        monkeypatch.setattr(c, "_request", _slow_ok)
        now = 943.0
        empty = c._filter_empty_stale_batches("svc_alpha", "request", versions)
        assert calls == 4
        assert empty == set(stale_bids)
        assert ("svc_alpha", "request") not in c._stale_probe_failures
        assert c._stale_probe_retry_after[("svc_alpha", "request")] == pytest.approx(now + 50.0)
    finally:
        c.close()

    # Workers (INGEST_WORKLOAD) skip stale-batch probing and never schedule bg probes.
    worker_calls = 0

    def _worker_request(_op: str, *, data=None, settings=None):  # noqa: ARG001
        nonlocal worker_calls
        worker_calls += 1
        return [{"domain": "request", "batch_id": bid, "latest_version": 1, "is_stale": 1} for bid in stale_bids]

    wc = ch.ClickHouseClient(settings, transport=httpx.MockTransport(lambda _r: response([])))
    try:
        wc.default_workload = INGEST_WORKLOAD
        monkeypatch.setattr(wc, "_request", _worker_request)
        ch.client._PENDING_BATCHES_TLS.defer_stale_probe = True
        snap = wc._compute_pending_batches("svc_alpha")
        assert snap is not None and len(snap.by_domain["request"]) == 60
        # Probe LIMIT 251 + bounded receipt query; zero request_facts stale-batch probes.
        assert worker_calls == 2
        assert ch.client._PENDING_BATCHES_TLS.needs_bg_probe is False
        assert wc._has_uncached_stale_batches("svc_alpha", "request", versions) is False
        assert wc._filter_empty_stale_batches("svc_alpha", "request", versions) == set()
        assert worker_calls == 2
    finally:
        ch.client._PENDING_BATCHES_TLS.defer_stale_probe = False
        wc.close()


@pytest.mark.no_postgres
def test_filter_empty_stale_batches_probes_indexed_derived_domains_and_skips_unindexed(settings, monkeypatch) -> None:
    stale_bids = [str(UUID(int=i + 1)) for i in range(60)]
    versions = dict.fromkeys(stale_bids, 1)
    cached_empty_bid = stale_bids[0]

    # 1. Indexed derived domain (all tables have idx_batch_id) IS probed in bounded chunks.
    indexed_probes: list[dict] = []

    def _indexed_request(_op: str, *, data=None, settings=None):  # noqa: ARG001
        sql = data["query"]
        if "system.data_skipping_indices" in sql:
            return [{"table": "request_aggregates"}]
        if "LIMIT 251" in sql:
            return [{"batch_id": bid} for bid in stale_bids]
        if "high_scale_batch_publications" in sql:
            return [
                {"domain": "request_aggregate", "generation": "1", "batch_id": bid, "latest_version": 1, "is_stale": 1}
                for bid in stale_bids
            ]
        indexed_probes.append(dict(data))
        return []

    c_idx = ch.ClickHouseClient(settings, transport=httpx.MockTransport(lambda _r: response([])))
    try:
        monkeypatch.setattr(c_idx, "_request", _indexed_request)
        c_idx._empty_stale_batches[("svc_alpha", "request_aggregate", cached_empty_bid, 1)] = True
        assert c_idx._has_uncached_stale_batches("svc_alpha", "request_aggregate", versions) is True
        assert c_idx._filter_empty_stale_batches("svc_alpha", "request_aggregate", versions) == set(stale_bids)
        assert len(indexed_probes) == 1
        assert "FROM `request_aggregates`" in indexed_probes[0]["query"]
    finally:
        c_idx.close()

    # 2. Unindexed derived domain (missing idx_batch_id on any domain table) is NOT probed above 25.
    unindexed_probes: list[dict] = []

    def _unindexed_request(_op: str, *, data=None, settings=None):  # noqa: ARG001
        sql = data["query"]
        if "system.data_skipping_indices" in sql:
            return [{"table": "performance_minute_dimensions"}]  # v2 missing if dual-write, or empty for others
        if "LIMIT 251" in sql:
            return [{"batch_id": bid} for bid in stale_bids]
        if "high_scale_batch_publications" in sql:
            return [
                {
                    "domain": "network_dimensions",
                    "generation": "1",
                    "batch_id": bid,
                    "latest_version": 1,
                    "is_stale": 1,
                }
                for bid in stale_bids
            ]
        unindexed_probes.append(dict(data))
        return []

    c_unidx = ch.ClickHouseClient(settings, transport=httpx.MockTransport(lambda _r: response([])))
    try:
        monkeypatch.setattr(c_unidx, "_request", _unindexed_request)
        c_unidx._empty_stale_batches[("svc_alpha", "network_dimensions", cached_empty_bid, 1)] = True
        assert c_unidx._filter_empty_stale_batches("svc_alpha", "network_dimensions", versions) == {cached_empty_bid}
        assert unindexed_probes == []
        # Once cached unindexed, interactive check does not schedule background probe.
        assert c_unidx._has_uncached_stale_batches("svc_alpha", "network_dimensions", versions) is False
        ch.client._PENDING_BATCHES_TLS.defer_stale_probe = True
        snap = c_unidx._compute_pending_batches("svc_alpha")
        assert snap is not None
        assert len(snap.by_domain["network_dimensions"]) == 59
        assert cached_empty_bid not in snap.by_domain["network_dimensions"]
        assert ch.client._PENDING_BATCHES_TLS.needs_bg_probe is False
        assert unindexed_probes == []
    finally:
        ch.client._PENDING_BATCHES_TLS.defer_stale_probe = False
        c_unidx.close()

    # 3. Failed system.data_skipping_indices query fails closed (treats derived table as unindexed).
    fail_probes: list[dict] = []

    def _fail_idx_request(_op: str, *, data=None, settings=None):  # noqa: ARG001
        if "system.data_skipping_indices" in data["query"]:
            raise ClickHouseError("boom", query_id="qid-idx", status_code=500, ch_code=1000)
        fail_probes.append(dict(data))
        return []

    c_fail = ch.ClickHouseClient(settings, transport=httpx.MockTransport(lambda _r: response([])))
    try:
        monkeypatch.setattr(c_fail, "_request", _fail_idx_request)
        assert c_fail._filter_empty_stale_batches("svc_alpha", "assets_dims", versions) == set()
        assert fail_probes == []
        assert c_fail._has_uncached_stale_batches("svc_alpha", "assets_dims", versions) is False
    finally:
        c_fail.close()


@pytest.mark.no_postgres
def test_filter_empty_stale_batches_uses_limit_and_keeps_unprobed_uncached_on_multi_table(
    settings, monkeypatch
) -> None:
    stale_bids = [str(UUID(int=i + 1)) for i in range(600)]
    t1_hits = stale_bids[:200]
    t2_hits = stale_bids[150:450]
    queries: list[str] = []

    def _fake_request(_op: str, *, data=None, settings=None):  # noqa: ARG001
        sql = data["query"]
        queries.append(sql)
        if "`request_facts_v2`" in sql:
            return [{"batch_id": bid} for bid in t2_hits[:251]]
        return [{"batch_id": bid} for bid in t1_hits]

    monkeypatch.setattr(
        ch,
        "_DOMAIN_TABLES",
        {**ch._DOMAIN_TABLES, "request": ("request_facts", "request_facts_v2")},
    )
    c = ch.ClickHouseClient(settings, transport=httpx.MockTransport(lambda _r: response([])))
    try:
        monkeypatch.setattr(c, "_request", _fake_request)
        empty = c._filter_empty_stale_batches(
            "svc_alpha", "request", dict.fromkeys(stale_bids, 1), non_stale_count=0, max_kept=250
        )
    finally:
        c.close()

    assert empty == set()
    # Both tables must request LIMIT 251 (not 51 on table 2!) so overlapping matches cannot stop early.
    assert len(queries) == 2
    assert queries[0].endswith("LIMIT 251")
    assert queries[1].endswith("LIMIT 251")
    # Unprobed batches past the short-circuit must never be cached as empty.
    assert all(("svc_alpha", "request", bid, 1) not in c._empty_stale_batches for bid in stale_bids[401:])


@pytest.mark.no_postgres
def test_filter_empty_stale_batches_short_circuited_slow_probe_backs_off(settings, monkeypatch) -> None:
    stale_bids = [str(UUID(int=i + 1)) for i in range(600)]
    versions = dict.fromkeys(stale_bids, 1)
    now = 100.0
    monkeypatch.setattr(ch.time, "monotonic", lambda: now)
    calls = 0

    def _slow_hit_limit(_op: str, *, data=None, settings=None):  # noqa: ARG001
        nonlocal calls, now
        calls += 1
        now += 5.0
        # Return 251 unmatched IDs to trigger hit_limit/short_circuited while keeping known_non_empty at 0.
        return [{"batch_id": str(UUID(int=10_000 + i))} for i in range(251)]

    c = ch.ClickHouseClient(settings, transport=httpx.MockTransport(lambda _r: response([])))
    try:
        monkeypatch.setattr(c, "_request", _slow_hit_limit)
        empty = c._filter_empty_stale_batches(
            "svc_alpha", "request", versions, non_stale_count=0, max_kept=ch.client._PUB_FENCE_MAX_IDS
        )
        assert empty == set()
        assert calls == 1
        assert c._stale_probe_retry_after[("svc_alpha", "request")] == pytest.approx(now + 50.0)
        assert c._has_uncached_stale_batches("svc_alpha", "request", versions, non_stale_count=0) is False

        now += 10.0
        assert (
            c._filter_empty_stale_batches(
                "svc_alpha", "request", versions, non_stale_count=0, max_kept=ch.client._PUB_FENCE_MAX_IDS
            )
            == set()
        )
        assert calls == 1

        now += 41.0
        assert c._has_uncached_stale_batches("svc_alpha", "request", versions, non_stale_count=0) is True
    finally:
        c.close()


@pytest.mark.no_postgres
def test_filter_empty_stale_batches_stops_after_slow_chunk_and_backs_off(settings, monkeypatch) -> None:
    stale_bids = [str(UUID(int=i + 1)) for i in range(4724)]
    versions = dict.fromkeys(stale_bids, 1)
    now = 100.0
    monkeypatch.setattr(ch.time, "monotonic", lambda: now)
    chunk_sizes: list[int] = []

    def _slow_chunk(_op: str, *, data=None, settings=None):  # noqa: ARG001
        nonlocal now
        chunk_ids = json.loads(data["param_batch_ids"].replace("'", '"'))
        chunk_sizes.append(len(chunk_ids))
        now += 3.0
        return []

    c = ch.ClickHouseClient(settings, transport=httpx.MockTransport(lambda _r: response([])))
    try:
        monkeypatch.setattr(c, "_request", _slow_chunk)
        first = c._filter_empty_stale_batches("svc_alpha", "request", versions)
        assert chunk_sizes == [2000]
        assert first == set(stale_bids[:2000])
        assert all(("svc_alpha", "request", bid, 1) not in c._empty_stale_batches for bid in stale_bids[2000:])
        assert all(("svc_alpha", "request", bid) not in c._non_empty_stale_batches for bid in stale_bids[2000:])
        assert c._stale_probe_retry_after[("svc_alpha", "request")] == pytest.approx(now + 30.0)

        now += 10.0
        assert c._filter_empty_stale_batches("svc_alpha", "request", versions) == set(stale_bids[:2000])
        assert chunk_sizes == [2000]

        now += 21.0
        second = c._filter_empty_stale_batches("svc_alpha", "request", versions)
        assert chunk_sizes == [2000, 2000]
        assert second == set(stale_bids[:4000])
        assert all(("svc_alpha", "request", bid, 1) not in c._empty_stale_batches for bid in stale_bids[4000:])
    finally:
        c.close()


@pytest.mark.no_postgres
def test_stale_batch_caches_hold_more_than_32768_entries_without_eviction(settings) -> None:
    c = ch.ClickHouseClient(settings, transport=httpx.MockTransport(lambda _r: response([])))
    try:
        count = 80_000
        for i in range(count):
            domain = f"dom_{i % 16}"
            bid = f"bid-{i}"
            c._empty_stale_batches[("svc_alpha", domain, bid, 1)] = True
            c._non_empty_stale_batches[("svc_alpha", domain, bid)] = True
        assert len(c._empty_stale_batches) == count
        assert len(c._non_empty_stale_batches) == count
        assert ("svc_alpha", "dom_0", "bid-0", 1) in c._empty_stale_batches
        assert ("svc_alpha", "dom_0", "bid-0") in c._non_empty_stale_batches
    finally:
        c.close()


@pytest.mark.no_postgres
def test_domain_tables_includes_indexed_derived_domains_only_and_caches_frozen_v1(settings, monkeypatch) -> None:
    assert ch._DOMAIN_TABLES["origin_summary"] == ("origin_minute_summary",)
    assert ch._DOMAIN_TABLES["origin_dimensions"] == ("origin_minute_dimensions",)
    assert ch._DOMAIN_TABLES["performance_summary"] == ("performance_minute_summary",)
    assert ch._DOMAIN_TABLES["performance_scatter"] == ("performance_scatter_samples",)
    for unindexed in ("cmcd_aggregate", "rum_vitals_aggregate", "rum_errors_aggregate"):
        assert unindexed not in ch._DOMAIN_TABLES

    b_empty, b_present = str(UUID(int=901)), str(UUID(int=902))
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_DUAL_WRITE", "1")
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V2_READ", "1")
    monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V1_WRITE", "false")
    assert ch._domain_tables("request") == ("request_facts_v2", "request_facts")

    calls: list[tuple[str, str]] = []

    def _fake_request(_op: str, *, data=None, settings=None):  # noqa: ARG001
        sql = data["query"]
        tbl = sql.split("`")[1]
        calls.append((tbl, data["param_batch_ids"]))
        if tbl == "request_facts" and b_present in data["param_batch_ids"]:
            return [{"batch_id": b_present}]
        return []

    c = ch.ClickHouseClient(settings, transport=httpx.MockTransport(lambda _r: response([])))
    try:
        monkeypatch.setattr(c, "_request", _fake_request)
        # First probe hits v2 first, then frozen v1; caches only b_empty in frozen-empty cache.
        assert c._filter_empty_stale_batches("svc_alpha", "request", {b_empty: 1, b_present: 1}) == {b_empty}
        assert [tbl for tbl, _ in calls] == ["request_facts_v2", "request_facts"]

        # New manifest version for b_empty skips frozen v1 completely; new version for b_present still probes v1.
        calls.clear()
        assert c._filter_empty_stale_batches("svc_alpha", "request", {b_empty: 2}) == {b_empty}
        assert [tbl for tbl, _ in calls] == ["request_facts_v2"]

        calls.clear()
        c._non_empty_stale_batches.clear()
        assert c._filter_empty_stale_batches("svc_alpha", "request", {b_present: 2}) == set()
        assert [tbl for tbl, _ in calls] == ["request_facts_v2", "request_facts"]

        # Re-enabling v1 writes bypasses the frozen-empty cache.
        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V1_WRITE", "true")
        calls.clear()
        assert c._filter_empty_stale_batches("svc_alpha", "request", {b_empty: 3}) == {b_empty}
        assert [tbl for tbl, _ in calls] == ["request_facts_v2", "request_facts"]

        # Invalidating b_empty clears frozen cache entry as well.
        monkeypatch.setenv("HIGH_SCALE_REQUEST_FACTS_V1_WRITE", "false")
        assert ("svc_alpha", "request_facts", b_empty) in c._frozen_v1_empty_batches
        c._invalidate_empty_stale_batches("request_facts", {b_empty})
        assert ("svc_alpha", "request_facts", b_empty) not in c._frozen_v1_empty_batches
    finally:
        c.close()


@pytest.mark.no_postgres
def test_query_non_visible_batches_excludes_retired_while_visible_fence_excludes_retired(settings, monkeypatch) -> None:
    from pathlib import Path

    from chdb.session import Session

    from backend.high_scale.archive.clickhouse_batch import prepare_schema_sql

    b_pending = str(UUID(int=1))
    b_retired = str(UUID(int=2))
    b_visible = str(UUID(int=3))
    extra_pending = [str(UUID(int=100 + i)) for i in range(255)]
    ddl = prepare_schema_sql(
        Path("backend/high_scale/sql/publication_schema.sql").read_text(encoding="utf-8"), replicated=False
    )
    db_name = f"test_retired_{uuid4().hex[:12]}"
    c = ch.ClickHouseClient(settings, transport=_NoNetworkTransport())
    with Session() as db:
        db.query(f"CREATE DATABASE {db_name}")
        try:
            db.query(f"USE {db_name}")
            for statement in filter(str.strip, ddl.split(";")):
                db.query(statement)
            rows_sql = [
                f"('{b_pending}', 'svc_a', 'request', '1', 'd', 1, 0, 0, 'pending', 1, now64(3))",
                f"('{b_retired}', 'svc_a', 'request', '1', 'd', 1, 0, 0, 'pending', 1, now64(3))",
                f"('{b_retired}', 'svc_a', 'request', '1', 'd', 1, 0, 0, 'retired', 2, now64(3))",
                f"('{b_visible}', 'svc_a', 'request', '1', 'd', 1, 0, 0, 'pending', 1, now64(3))",
                f"('{b_visible}', 'svc_a', 'request', '1', 'd', 1, 1, 1, 'visible', 2, now64(3))",
            ]
            db.query(
                "INSERT INTO high_scale_batch_publications "
                "(batch_id, service_id, domain, generation, batch_digest, expected_rows, visible_rows, "
                "quorum_acked, publication_state, manifest_version, updated_at) VALUES " + ", ".join(rows_sql)
            )

            def _chdb_request(_op: str, *, data=None, settings=None):  # noqa: ARG001
                sql = data["query"].replace("{service_id:String}", f"'{data['param_service_id']}'")
                if "param_batch_ids" in data:
                    sql = sql.replace("{batch_ids:Array(String)}", data["param_batch_ids"])
                return json.loads(str(db.query(sql, "JSON")))["data"]

            monkeypatch.setattr(c, "_request", _chdb_request)
            # <= 250 GROUP BY path excludes retired and visible, keeps pending.
            res_small = c.query_non_visible_batches("svc_a")
            assert {r["batch_id"] for r in res_small} == {b_pending}

            # Visible fence strictly excludes retired and pending, keeps visible.
            vis_sql = (
                "SELECT batch_id FROM high_scale_batch_publications "
                "WHERE service_id = 'svc_a' GROUP BY domain, generation, batch_id "
                "HAVING argMax(publication_state, manifest_version) = 'visible'"
            )
            assert {r["batch_id"] for r in json.loads(str(db.query(vis_sql, "JSON")))["data"]} == {b_visible}

            # > 250 FINAL path also excludes retired.
            more_sql = [
                f"('{bid}', 'svc_a', 'request', '1', 'd', 1, 0, 0, 'pending', 1, now64(3))" for bid in extra_pending
            ]
            db.query(
                "INSERT INTO high_scale_batch_publications "
                "(batch_id, service_id, domain, generation, batch_digest, expected_rows, visible_rows, "
                "quorum_acked, publication_state, manifest_version, updated_at) VALUES " + ", ".join(more_sql)
            )
            res_large = c.query_non_visible_batches("svc_a")
            ids_large = {r["batch_id"] for r in res_large}
            assert b_retired not in ids_large
            assert b_visible not in ids_large
            assert ids_large == {b_pending, *extra_pending}
        finally:
            c.close()
            db.query("USE default")
            db.query(f"DROP DATABASE IF EXISTS {db_name}")


@pytest.mark.no_postgres
@pytest.mark.parametrize("enable_analyzer", ["0", "1"])
def test_query_non_visible_batches_fallback_forwards_in_order_setting_and_chdb_parity(
    settings, monkeypatch, enable_analyzer: str
) -> None:
    from pathlib import Path

    from chdb.session import Session

    from backend.high_scale.archive.clickhouse_batch import prepare_schema_sql

    stale_vis = [str(UUID(int=i + 1)) for i in range(140)]
    stale_ret = [str(UUID(int=1000 + i)) for i in range(140)]
    live_pending = str(UUID(int=2001))
    reopened = str(UUID(int=2002))
    retired_later = str(UUID(int=2003))
    ddl = prepare_schema_sql(
        Path("backend/high_scale/sql/publication_schema.sql").read_text(encoding="utf-8"), replicated=False
    )
    db_name = f"test_in_order_{enable_analyzer}_{uuid4().hex[:10]}"
    seen_calls: list[tuple[str, dict[str, str] | None]] = []
    c = ch.ClickHouseClient(settings, transport=_NoNetworkTransport())
    with Session() as db:
        db.query(f"CREATE DATABASE {db_name}")
        try:
            db.query(f"USE {db_name}")
            for statement in filter(str.strip, ddl.split(";")):
                db.query(statement)
            cols = (
                "(batch_id, service_id, domain, generation, batch_digest, expected_rows, visible_rows, "
                "quorum_acked, publication_state, manifest_version, updated_at)"
            )
            old_ts = "now64(3) - INTERVAL 10 MINUTE"
            part1 = (
                [f"('{bid}', 'svc_a', 'request', '1', 'd', 1, 0, 0, 'pending', 1, {old_ts})" for bid in stale_vis]
                + [f"('{bid}', 'svc_a', 'request', '1', 'd', 1, 0, 0, 'pending', 1, {old_ts})" for bid in stale_ret]
                + [
                    f"('{live_pending}', 'svc_a', 'request', '1', 'd', 1, 0, 0, 'pending', 1, {old_ts})",
                    f"('{reopened}', 'svc_a', 'request', '1', 'd', 1, 1, 1, 'visible', 1, {old_ts})",
                    f"('{retired_later}', 'svc_a', 'request', '1', 'd', 1, 0, 0, 'pending', 1, {old_ts})",
                ]
            )
            part2 = (
                [f"('{bid}', 'svc_a', 'request', '1', 'd', 1, 1, 1, 'visible', 2, now64(3))" for bid in stale_vis]
                + [f"('{bid}', 'svc_a', 'request', '1', 'd', 1, 0, 0, 'retired', 2, now64(3))" for bid in stale_ret]
                + [
                    f"('{reopened}', 'svc_a', 'request', '1', 'd', 1, 0, 0, 'pending', 2, now64(3))",
                    f"('{retired_later}', 'svc_a', 'request', '1', 'd', 1, 0, 0, 'retired', 2, now64(3))",
                ]
            )
            db.query(f"INSERT INTO high_scale_batch_publications {cols} VALUES " + ", ".join(part1))
            db.query(f"INSERT INTO high_scale_batch_publications {cols} VALUES " + ", ".join(part2))

            def _chdb_request(_op: str, *, data=None, settings=None):
                seen_calls.append((data["query"], dict(settings) if settings else None))
                sql = data["query"].replace("{service_id:String}", f"'{data['param_service_id']}'")
                if "param_batch_ids" in data:
                    sql = sql.replace("{batch_ids:Array(String)}", data["param_batch_ids"])
                extra = [f"enable_analyzer = {enable_analyzer}"]
                for k, v in (settings or {}).items():
                    extra.append(f"{k} = {v}")
                sql = f"{sql} SETTINGS {', '.join(extra)}"
                return json.loads(str(db.query(sql, "JSON")))["data"]

            monkeypatch.setattr(c, "_request", _chdb_request)
            rows = c.query_non_visible_batches("svc_a")
            expected_sql = (
                "SELECT domain, generation, batch_id, max(manifest_version) AS latest_version, "
                "argMax(updated_at, manifest_version) AS latest_updated_at "
                "FROM high_scale_batch_publications FINAL WHERE service_id = 'svc_a' "
                "GROUP BY domain, generation, batch_id "
                f"HAVING argMax(publication_state, manifest_version) = 'pending' SETTINGS enable_analyzer = {enable_analyzer}"
            )
            final_rows = json.loads(str(db.query(expected_sql, "JSON")))["data"]
            assert {(r["domain"], r["generation"], r["batch_id"], int(r["latest_version"])) for r in rows} == {
                (r["domain"], r["generation"], r["batch_id"], int(r["latest_version"])) for r in final_rows
            }
            by_id = {r["batch_id"]: r for r in rows}
            assert set(by_id) == {live_pending, reopened}
            assert int(by_id[live_pending]["is_stale"]) == 1
            assert int(by_id[reopened]["is_stale"]) == 0
            assert by_id[live_pending]["latest_updated_at"] is not None
            assert len(seen_calls) == 2
            assert "LIMIT 251" in seen_calls[0][0]
            assert seen_calls[0][1] is None
            assert seen_calls[1][1] == {"optimize_aggregation_in_order": "1"}
            assert "AND publication_state = 'pending'" in seen_calls[1][0]
            assert "WHERE (domain, generation, batch_id) IN (" in seen_calls[1][0]
            assert "30 DAY" not in seen_calls[1][0].upper()
            assert "PREWHERE updated_at" not in seen_calls[1][0]
        finally:
            c.close()
            db.query("USE default")
            db.query(f"DROP DATABASE IF EXISTS {db_name}")


@pytest.mark.no_postgres
def test_query_non_visible_batches_forwards_in_order_over_http(settings) -> None:
    seen_params: list[tuple[str, str | None]] = []

    def _handler(request: httpx.Request) -> httpx.Response:
        body = request.read().decode("utf-8", errors="ignore")
        seen_params.append((body, request.url.params.get("optimize_aggregation_in_order")))
        if "LIMIT 251" in body:
            return response([{"batch_id": str(UUID(int=i + 1))} for i in range(251)])
        return response([])

    c = ch.ClickHouseClient(settings, transport=httpx.MockTransport(_handler))
    try:
        assert c.query_non_visible_batches("svc_http") == []
    finally:
        c.close()

    assert len(seen_params) == 2
    assert seen_params[0][1] is None
    assert seen_params[1][1] == "1"


@pytest.mark.no_postgres
def test_query_non_visible_batches_caches_probe_overflow_until_expiry_or_invalidation(settings, monkeypatch) -> None:
    queries: list[tuple[str, dict[str, str] | None]] = []
    now = [1000.0]
    monkeypatch.setattr(ch.client.time, "monotonic", lambda: now[0])

    def _fake_request(_op: str, *, data=None, settings=None):
        queries.append((data["query"], dict(settings) if settings else None))
        if "LIMIT 251" in data["query"]:
            return [{"batch_id": str(UUID(int=i + 1))} for i in range(251)]
        return [
            {
                "domain": "request",
                "generation": "1",
                "batch_id": str(UUID(int=9999)),
                "latest_version": 1,
                "latest_updated_at": "2026-12-30 12:00:00.000",
                "is_stale": 0,
            }
        ]

    c = ch.ClickHouseClient(settings, transport=_NoNetworkTransport())
    try:
        monkeypatch.setattr(c, "_request", _fake_request)
        c.query_non_visible_batches("svc_alpha")
        assert len(queries) == 2 and "LIMIT 251" in queries[0][0]

        # Within TTL: probe skipped, goes straight to fallback with optimize_aggregation_in_order=1.
        queries.clear()
        now[0] += ch.client._PUB_FENCE_PROBE_OVERFLOW_TTL_S - 1.0
        c.query_non_visible_batches("svc_alpha")
        assert len(queries) == 1
        assert "LIMIT 251" not in queries[0][0]
        assert queries[0][1] == {"optimize_aggregation_in_order": "1"}

        # After TTL expiry: probe runs again and refreshes overflow entry.
        queries.clear()
        now[0] += 2.0
        c.query_non_visible_batches("svc_alpha")
        assert len(queries) == 2 and "LIMIT 251" in queries[0][0]

        # Explicit invalidation clears cached overflow so next scan probes again.
        queries.clear()
        c._empty_stale_batches[("svc_alpha", "request", str(UUID(int=5)), 1)] = True
        c._invalidate_empty_stale_batches("request_facts", {str(UUID(int=5))})
        c.query_non_visible_batches("svc_alpha")
        assert len(queries) == 2 and "LIMIT 251" in queries[0][0]
    finally:
        c.close()


@pytest.mark.no_postgres
def test_bg_refresh_uses_incremental_delta_fail_closed_and_advances_staleness(settings, monkeypatch) -> None:
    b_keep = str(UUID(int=1))
    b_vis = str(UUID(int=2))
    b_stale_ver = str(UUID(int=3))
    b_repub = str(UUID(int=4))
    b_new = str(UUID(int=5))
    b_ret = str(UUID(int=6))
    t0 = datetime(2026, 12, 30, 12, 0, tzinfo=UTC)
    clock_utc = [t0]
    clock_mono = [1000.0]

    class _FakeDateTime(datetime):
        @classmethod
        def now(cls, tz=None):
            return clock_utc[0] if tz is None else clock_utc[0].astimezone(tz)

    monkeypatch.setattr(ch.client, "datetime", _FakeDateTime)
    monkeypatch.setattr(ch.client.time, "monotonic", lambda: clock_mono[0])
    monkeypatch.setattr(ch.client.random, "uniform", lambda _a, _b: 1.0)

    calls: list[str] = []
    delta_payload: list[dict] = []
    full_payload: list[dict] = [
        {
            "domain": "request",
            "generation": "1",
            "batch_id": b_keep,
            "latest_version": 1,
            "latest_updated_at": t0.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3],
            "is_stale": 0,
        },
        {
            "domain": "request",
            "generation": "1",
            "batch_id": b_vis,
            "latest_version": 2,
            "latest_updated_at": t0.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3],
            "is_stale": 0,
        },
        {
            "domain": "request",
            "generation": "1",
            "batch_id": b_stale_ver,
            "latest_version": 3,
            "latest_updated_at": t0.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3],
            "is_stale": 0,
        },
        {
            "domain": "request",
            "generation": "1",
            "batch_id": b_ret,
            "latest_version": 1,
            "latest_updated_at": t0.strftime("%Y-%m-%d %H:%M:%S.%f")[:-3],
            "is_stale": 0,
        },
    ]

    c = ch.ClickHouseClient(settings, transport=_NoNetworkTransport())
    c._http._transport = httpx.BaseTransport()  # bypass MockTransport short-circuit
    try:

        def _fake_request(_op: str, *, data=None, settings=None):  # noqa: ARG001
            sql = data["query"]
            calls.append(sql)
            if "PREWHERE updated_at >=" in sql:
                return list(delta_payload)
            if "LIMIT 251" in sql:
                return [{"batch_id": r["batch_id"]} for r in full_payload]
            return list(full_payload)

        monkeypatch.setattr(c, "_request", _fake_request)
        # Cold start runs full scan and anchors full reconcile window.
        snap0 = c._get_pending_batches("svc_alpha")
        assert snap0 is not None
        assert set(snap0.by_domain["request"]) == {b_keep, b_vis, b_stale_ver, b_ret}
        assert sum("PREWHERE updated_at >=" in q for q in calls) == 0

        # Background refresh within full-reconcile window uses delta query only.
        calls.clear()
        clock_utc[0] = t0 + timedelta(seconds=40)
        clock_mono[0] += 40.0
        delta_payload.extend(
            [
                # Flips pending -> visible with newer version: removed.
                {
                    "domain": "request",
                    "generation": "1",
                    "batch_id": b_vis,
                    "state": "visible",
                    "latest_version": 3,
                    "latest_updated_at": clock_utc[0].strftime("%Y-%m-%d %H:%M:%S.%f")[:-3],
                    "is_stale": 0,
                },
                # Flips pending -> retired with equal version: removed.
                {
                    "domain": "request",
                    "generation": "1",
                    "batch_id": b_ret,
                    "state": "retired",
                    "latest_version": 1,
                    "latest_updated_at": clock_utc[0].strftime("%Y-%m-%d %H:%M:%S.%f")[:-3],
                    "is_stale": 0,
                },
                # Lower-version visible row must NOT drop cached v3 pending batch.
                {
                    "domain": "request",
                    "generation": "1",
                    "batch_id": b_stale_ver,
                    "state": "visible",
                    "latest_version": 2,
                    "latest_updated_at": clock_utc[0].strftime("%Y-%m-%d %H:%M:%S.%f")[:-3],
                    "is_stale": 0,
                },
                # Previously visible batch re-published as pending: added.
                {
                    "domain": "request",
                    "generation": "1",
                    "batch_id": b_repub,
                    "state": "pending",
                    "latest_version": 4,
                    "latest_updated_at": clock_utc[0].strftime("%Y-%m-%d %H:%M:%S.%f")[:-3],
                    "is_stale": 0,
                },
                # Brand-new pending batch: added.
                {
                    "domain": "request",
                    "generation": "1",
                    "batch_id": b_new,
                    "state": "pending",
                    "latest_version": 1,
                    "latest_updated_at": clock_utc[0].strftime("%Y-%m-%d %H:%M:%S.%f")[:-3],
                    "is_stale": 0,
                },
            ]
        )
        c._refresh_pending_batches_bg("svc_alpha")
        assert len(calls) == 1 and "PREWHERE updated_at >=" in calls[0]
        snap1 = c._pub_fence_cache["svc_alpha"][1]
        assert snap1 is not None
        assert set(snap1.by_domain["request"]) == {b_keep, b_stale_ver, b_repub, b_new}

        # Advance past _pub_fence_stale_s with empty delta: untouched b_keep/b_stale_ver become stale via latest_updated_at.
        calls.clear()
        delta_payload.clear()
        clock_utc[0] = t0 + timedelta(seconds=c._pub_fence_stale_s + 5)
        clock_mono[0] += c._pub_fence_stale_s - 35.0
        c._refresh_pending_batches_bg("svc_alpha")
        assert len(calls) == 1 and "PREWHERE updated_at >=" in calls[0]
        raw_after = c._pub_fence_raw_non_visible["svc_alpha"][1]
        assert raw_after[("request", "1", b_keep)][1] is True
        assert raw_after[("request", "1", b_stale_ver)][1] is True
        assert raw_after[("request", "1", b_new)][1] is False

        # Backward wall-clock jump forces full reconcile.
        calls.clear()
        clock_utc[0] = t0
        clock_mono[0] += 5.0
        c._refresh_pending_batches_bg("svc_alpha")
        assert any("LIMIT 251" in q for q in calls)

        # Past full-reconcile interval forces full reconcile.
        calls.clear()
        clock_utc[0] = t0 + timedelta(seconds=601)
        clock_mono[0] += 601.0
        c._refresh_pending_batches_bg("svc_alpha")
        assert any("LIMIT 251" in q for q in calls)

        # Overflow (>250 delta rows) forces full reconcile.
        calls.clear()
        delta_payload.extend(
            {
                "domain": "request",
                "generation": "1",
                "batch_id": str(UUID(int=5000 + i)),
                "state": "pending",
                "latest_version": 1,
                "latest_updated_at": clock_utc[0].strftime("%Y-%m-%d %H:%M:%S.%f")[:-3],
                "is_stale": 0,
            }
            for i in range(251)
        )
        clock_utc[0] += timedelta(seconds=10)
        clock_mono[0] += 10.0
        c._refresh_pending_batches_bg("svc_alpha")
        assert any("PREWHERE updated_at >=" in q for q in calls)
        assert any("LIMIT 251" in q for q in calls)

        # Invalidation clears anchor so next bg refresh runs full reconcile.
        calls.clear()
        delta_payload.clear()
        c._empty_stale_batches[("svc_alpha", "request", b_keep, 1)] = True
        c._invalidate_empty_stale_batches("request_facts", {b_keep})
        c._refresh_pending_batches_bg("svc_alpha")
        assert all("PREWHERE updated_at >=" not in q for q in calls)
        assert any("LIMIT 251" in q for q in calls)

        # Error clears anchor: failed delta returns None, subsequent refresh runs full reconcile.
        calls.clear()
        monkeypatch.setattr(
            c,
            "_request",
            lambda _op, *, data=None, settings=None: (
                (_ for _ in ()).throw(RuntimeError("boom"))
                if "PREWHERE updated_at >=" in data["query"]
                else _fake_request(_op, data=data, settings=settings)
            ),
        )
        clock_utc[0] += timedelta(seconds=10)
        clock_mono[0] += 10.0
        c._refresh_pending_batches_bg("svc_alpha")
        assert c._pub_fence_cache["svc_alpha"][1] is None
        assert "svc_alpha" not in c._pub_fence_raw_non_visible
        calls.clear()
        monkeypatch.setattr(c, "_request", _fake_request)
        c._refresh_pending_batches_bg("svc_alpha")
        assert all("PREWHERE updated_at >=" not in q for q in calls)
        assert any("LIMIT 251" in q for q in calls)
    finally:
        c.close()


@pytest.mark.no_postgres
def test_pub_fence_jitter_and_slow_scan_backoff_prevent_repeat_scans(settings, monkeypatch) -> None:
    now = [1000.0]
    compute_calls = 0
    elapsed_step = [0.0]
    bg_calls: list[str] = []
    monkeypatch.setattr(ch.client.time, "monotonic", lambda: now[0])
    monkeypatch.setattr(ch.client.random, "uniform", lambda _a, b: b)  # +20% jitter

    c = ch.ClickHouseClient(settings, transport=_NoNetworkTransport())
    c._http._transport = httpx.BaseTransport()  # bypass MockTransport short-circuit
    try:

        def _fake_compute(_sid: str) -> ch.PendingBatchSnapshot:
            nonlocal compute_calls
            compute_calls += 1
            now[0] += elapsed_step[0]
            ch.client._PENDING_BATCHES_TLS.raw_non_visible = {}
            ch.client._PENDING_BATCHES_TLS.raw_updated_at = {}
            ch.client._PENDING_BATCHES_TLS.did_full_scan = True
            return ch.PendingBatchSnapshot(datetime.now(UTC), {"request": (_BATCH_A,)})

        monkeypatch.setattr(c, "_compute_pending_batches", _fake_compute)
        monkeypatch.setattr(c, "_refresh_pending_batches_bg", bg_calls.append)

        # Cold scan is slow (15s): backoff = 15 * 10 = 150s, * 1.2 jitter = 180s; refresh_due = 30 * 1.2 = 36s.
        elapsed_step[0] = 15.0
        assert c._get_pending_batches("svc_alpha") is not None
        assert compute_calls == 1
        assert c._pub_fence_refresh_due["svc_alpha"] == pytest.approx(36.0)
        assert c._pub_fence_retry_after["svc_alpha"] == pytest.approx(1015.0 + 180.0)

        # Past nominal 30s (at +32s): jittered refresh_due (36s) holds off bg refresh.
        now[0] = 1015.0 + 32.0
        assert c._get_pending_batches("svc_alpha") is not None
        assert bg_calls == []

        # Past jittered refresh_due (36s) and even past max_age (120s): slow-scan backoff holds off repeat scan.
        now[0] = 1015.0 + 150.0
        assert c._get_pending_batches("svc_alpha") is not None
        assert bg_calls == []
        assert compute_calls == 1

        # After backoff expires (180s): fast scan runs and clears retry_after.
        elapsed_step[0] = 0.05
        now[0] = 1015.0 + 181.0
        assert c._get_pending_batches("svc_alpha") is not None
        assert compute_calls == 2
        assert "svc_alpha" not in c._pub_fence_retry_after
    finally:
        c.close()


_NON_ASYNC_INSERT_TABLES = (
    "request_facts_v2",
    "request_facts",
    "log_facts",
    "high_scale_batch_publications",
)


@pytest.mark.no_postgres
@pytest.mark.parametrize("flag_value", [None, "0"])
def test_derived_async_insert_defaults_off(clients, monkeypatch, flag_value: str | None) -> None:
    if flag_value is None:
        monkeypatch.delenv("CLICKHOUSE_DERIVED_ASYNC_INSERT", raising=False)
    else:
        monkeypatch.setenv("CLICKHOUSE_DERIVED_ASYNC_INSERT", flag_value)
    seen: list[dict[str, str]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append(dict(request.url.params))
        return httpx.Response(200)

    client = clients(handler)
    for table in sorted(ch.client._ASYNC_INSERT_DERIVED_TABLES):
        client.insert_rows(table, ["service_id"], [("svc-1",)])
        client.insert_rowbinary(table, ["service_id"], b"\x01", 1)

    assert len(seen) == 2 * len(ch.client._ASYNC_INSERT_DERIVED_TABLES)
    assert all(p["async_insert"] == "0" and "wait_for_async_insert" not in p for p in seen)


@pytest.mark.no_postgres
@pytest.mark.parametrize("flag_value", ["1", "true", "yes"])
def test_derived_async_insert_only_applies_to_derived_tables(clients, monkeypatch, flag_value: str) -> None:
    monkeypatch.setenv("CLICKHOUSE_DERIVED_ASYNC_INSERT", flag_value)
    seen_by_table: list[tuple[str, dict[str, str]]] = []

    class _StubTransport(httpx.BaseTransport):
        def handle_request(self, request: httpx.Request) -> httpx.Response:
            table = request.url.params["query"].split("`")[1]
            seen_by_table.append((table, dict(request.url.params)))
            return httpx.Response(200)

    client = clients(lambda _req: httpx.Response(200))
    client._http._transport = _StubTransport()

    for table in sorted(ch.client._ASYNC_INSERT_DERIVED_TABLES):
        client.insert_rows(table, ["service_id"], [("svc-1",)])
        client.insert_rowbinary(table, ["service_id"], b"\x01", 1)
    for table in _NON_ASYNC_INSERT_TABLES:
        client.insert_rows(table, ["service_id"], [("svc-1",)])
        client.insert_rowbinary(table, ["service_id"], b"\x01", 1)

    assert len(seen_by_table) == 2 * (len(ch.client._ASYNC_INSERT_DERIVED_TABLES) + len(_NON_ASYNC_INSERT_TABLES))
    for table, params in seen_by_table:
        if table in ch.client._ASYNC_INSERT_DERIVED_TABLES:
            assert params["async_insert"] == "1"
            assert params["wait_for_async_insert"] == "1"
            assert params["async_insert_busy_timeout_ms"] == "1000"
            assert params["async_insert_max_data_size"] == "33554432"
        else:
            assert params["async_insert"] == "0"
            assert "wait_for_async_insert" not in params
            assert "async_insert_busy_timeout_ms" not in params
            assert "async_insert_max_data_size" not in params


@pytest.mark.no_postgres
def test_stop_clickhouse_container_reports_unexpected_exit(monkeypatch, capsys) -> None:
    import subprocess
    import warnings

    from tests.high_scale.conftest import stop_clickhouse_container

    commands: list[list[str]] = []

    def _run_healthy(cmd, **_kwargs):
        commands.append(cmd)
        if cmd[:2] == ["docker", "inspect"]:
            return subprocess.CompletedProcess(
                cmd, 0, stdout='{"status":"running","exit_code":0,"oom_killed":false}\n', stderr=""
            )
        return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

    monkeypatch.setattr(subprocess, "run", _run_healthy)
    with warnings.catch_warnings(record=True) as recorded:
        warnings.simplefilter("always")
        stop_clickhouse_container("ch-ok")
    assert not recorded
    assert capsys.readouterr().out == ""
    assert [cmd[:2] for cmd in commands] == [["docker", "inspect"], ["docker", "rm"]]

    for label, inspect_res in [
        (
            "oom",
            subprocess.CompletedProcess(
                ["docker", "inspect"],
                0,
                stdout='{"status":"exited","exit_code":137,"oom_killed":true}\n',
                stderr="",
            ),
        ),
        (
            "restarted-after-oom",
            subprocess.CompletedProcess(
                ["docker", "inspect"],
                0,
                stdout='{"status":"running","exit_code":0,"oom_killed":true}\n',
                stderr="",
            ),
        ),
        (
            "nonzero-exit",
            subprocess.CompletedProcess(
                ["docker", "inspect"],
                0,
                stdout='{"status":"running","exit_code":139,"oom_killed":false}\n',
                stderr="",
            ),
        ),
        (
            "inspect-failed",
            subprocess.CompletedProcess(["docker", "inspect"], 1, stdout="", stderr="no such container"),
        ),
    ]:
        commands.clear()

        def _run_failed(cmd, _res=inspect_res, **_kwargs):
            commands.append(cmd)
            if cmd[:2] == ["docker", "inspect"]:
                return _res
            if cmd[:2] == ["docker", "logs"]:
                return subprocess.CompletedProcess(cmd, 0, stdout="segfault line\n", stderr="fatal stderr\n")
            return subprocess.CompletedProcess(cmd, 0, stdout="", stderr="")

        monkeypatch.setattr(subprocess, "run", _run_failed)
        with pytest.warns(RuntimeWarning, match=r"\[clickhouse-teardown\] ch-bad") as warns:
            stop_clickhouse_container("ch-bad")
        out = capsys.readouterr().out
        assert "segfault line" in out and "fatal stderr" in out, label
        assert "segfault line" in str(warns[0].message), label
        if label == "oom":
            assert "Status=exited ExitCode=137 OOMKilled=True" in out
        elif label == "inspect-failed":
            assert "no such container" in out
        assert commands[1] == ["docker", "logs", "--tail", "40", "ch-bad"]
        assert commands[2] == ["docker", "rm", "-f", "ch-bad"]
