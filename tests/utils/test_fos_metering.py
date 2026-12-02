from __future__ import annotations

import logging
from types import SimpleNamespace
from unittest.mock import patch

import boto3
import pytest
from botocore import UNSIGNED
from botocore.awsrequest import HeadersDict
from botocore.config import Config
from botocore.exceptions import EndpointConnectionError, ReadTimeoutError
from moto.server import ThreadedMotoServer

import backend.utils.telemetry as telemetry
from backend.utils.telemetry import fos_metering

BUCKET = "metering-bucket"
SERVICE_ID = "svc-metering"


@pytest.fixture
def moto_host_port():
    server = ThreadedMotoServer(port=0)
    server.start()
    host, port = server.get_host_and_port()
    boto3.client(
        "s3",
        endpoint_url=f"http://{host}:{port}",
        region_name="us-east-1",
        aws_access_key_id="testing",
        aws_secret_access_key="testing",
    ).create_bucket(Bucket=BUCKET)
    try:
        yield f"{host}:{port}"
    finally:
        server.stop()


@pytest.fixture
def captured_rows():
    rows: list[tuple[str, str | None, dict]] = []

    def _capture(service_id, batch, process_context=None):
        rows.extend((service_id, process_context, row) for row in batch)

    telemetry._reset_for_tests()
    with patch("backend.core.metadata.log_usage_calls", side_effect=_capture):
        yield rows
    telemetry._reset_for_tests()


def test_metered_calls_persist_to_the_usage_log_with_billing_classes(moto_host_port):
    """End to end against a real S3 store and the Postgres usage log."""
    import backend.core.metadata.usage_log as usage_log_db

    telemetry._reset_for_tests()
    client = boto3.client(
        "s3",
        endpoint_url=f"http://{moto_host_port}",
        region_name="us-east-1",
        aws_access_key_id="testing",
        aws_secret_access_key="testing",
        config=Config(
            s3={"addressing_style": "path"},
            request_checksum_calculation="when_required",
            response_checksum_validation="when_required",
        ),
    )
    fos_metering.install_fos_metering(client, service_id=SERVICE_ID, service="FOS")
    with telemetry.process_context_scope("cron:metering"):
        client.put_object(Bucket=BUCKET, Key="k.txt", Body=b"x" * 100)
        assert client.get_object(Bucket=BUCKET, Key="k.txt")["Body"].read() == b"x" * 100
        client.list_objects_v2(Bucket=BUCKET)
        telemetry._flush_log_writes_for_tests()
    telemetry._reset_for_tests()

    rows = (
        usage_log_db.get_con(SERVICE_ID)
        .execute("SELECT operation_class, operation_type, url, bytes, process_context FROM usage_log ORDER BY id")
        .fetchall()
    )
    assert [(r["operation_class"], r["operation_type"], r["url"], r["process_context"]) for r in rows] == [
        ("A", "PUT", f"/{BUCKET}/k.txt", "cron:metering"),
        ("B", "GET", f"/{BUCKET}/k.txt", "cron:metering"),
        ("A", "LIST_OBJECTS_V2", f"/{BUCKET}?list-type=2&encoding-type=url", "cron:metering"),
    ]
    assert rows[1]["bytes"] == 100


def _emit(client, op: str, *, url: str, method: str = "GET", response=None, exception=None):
    request = SimpleNamespace(url=url, method=method, headers={})
    client.meta.events.emit(f"before-send.s3.{op}", request=request)
    client.meta.events.emit(
        f"response-received.s3.{op}", response_dict=response, parsed_response=None, context={}, exception=exception
    )
    telemetry._flush_log_writes_for_tests()
    return request


def _response(status: int, headers: dict[str, str], body: bytes = b""):
    return {"status_code": status, "headers": HeadersDict(headers), "body": body}


def _metered_client(service: str, cdn_secret: str = ""):
    client = boto3.client("s3", region_name="us-east-1", config=Config(signature_version=UNSIGNED))
    fos_metering.install_fos_metering(client, service_id=SERVICE_ID, service=service, cdn_secret=cdn_secret)
    return client


@pytest.mark.no_postgres
def test_cdn_full_miss_adds_a_synthesized_fos_get_object_row_and_sends_the_cdn_key(captured_rows):
    client = _metered_client("CDN", cdn_secret="sentinel-cdn-key")
    with telemetry.process_context_scope("cron:cdn"):
        request = _emit(
            client,
            "GetObject",
            url="https://cdn.example.net/bucket/k.parquet",
            response=_response(200, {"X-Cache": "MISS, MISS", "Content-Length": "1024"}, body=b"x" * 1024),
        )
    assert request.headers["x-fastly-key"] == "sentinel-cdn-key"
    rows = [row for _, _, row in captured_rows]
    assert [(r["service"], r["method"], r["caller"]) for r in rows] == [
        ("CDN", "GET", "boto3.getobject"),
        ("FOS", "GET_OBJECT", "cdn.miss"),
    ]
    assert rows[0]["details"] == "MISS, MISS · boto3.getobject"
    assert rows[1]["details"] == "1,024 bytes · Class B · synthesized from CDN MISS"


@pytest.mark.no_postgres
def test_cdn_chain_with_a_hit_is_not_synthesized(captured_rows):
    client = _metered_client("CDN")
    _emit(client, "GetObject", url="https://cdn.example.net/b/k", response=_response(200, {"X-Cache": "MISS, HIT"}))
    assert [row["service"] for _, _, row in captured_rows] == ["CDN"]


@pytest.mark.parametrize(
    ("exception", "status"),
    [
        (ReadTimeoutError(endpoint_url="https://fos.example"), "HTTP 504"),
        (EndpointConnectionError(endpoint_url="https://fos.example"), "HTTP 502"),
    ],
)
@pytest.mark.no_postgres
def test_failed_attempt_records_gateway_status_and_zero_bytes(captured_rows, exception, status):
    client = _metered_client("FOS")
    _emit(client, "GetObject", url="https://fos.example/b/k", exception=exception)
    [(_, _, row)] = captured_rows
    assert (row["status"], row["bytes"]) == (status, 0)


@pytest.mark.no_postgres
def test_streamed_get_counts_content_length_and_head_counts_zero(captured_rows):
    client = _metered_client("FOS")
    streaming = {"status_code": 200, "headers": HeadersDict({"Content-Length": "4096"}), "body": object()}
    _emit(client, "GetObject", url="https://fos.example/b/k", response=streaming)
    _emit(
        client,
        "HeadObject",
        url="https://fos.example/b/k",
        method="HEAD",
        response=_response(200, {"Content-Length": "4096"}),
    )
    assert [row["bytes"] for _, _, row in captured_rows] == [4096, 0]


@pytest.mark.no_postgres
def test_caller_hint_and_process_context_come_from_the_calling_thread(captured_rows):
    client = _metered_client("FOS")
    token = fos_metering._BOTO3_CALLER_HINT.set("ingest_scan")
    try:
        with telemetry.process_context_scope("cron:ingest"):
            _emit(
                client,
                "ListObjectsV2",
                url="https://fos.example/b?list-type=2&prefix=raw%2F",
                response=_response(200, {}),
            )
    finally:
        fos_metering._BOTO3_CALLER_HINT.reset(token)
    [(sid, ctx, row)] = captured_rows
    assert (sid, ctx, row["caller"], row["method"], row["path"]) == (
        SERVICE_ID,
        "cron:ingest",
        "ingest_scan",
        "LIST_OBJECTS_V2",
        "/b?list-type=2&prefix=raw%2F",
    )


@pytest.mark.no_postgres
def test_untagged_thread_falls_back_to_thread_name(captured_rows):
    client = _metered_client("FOS")
    telemetry._set_process_context_for_tests(None)
    _emit(client, "PutObject", url="https://fos.example/b/k", method="PUT", response=_response(200, {}))
    [(_, ctx, _row)] = captured_rows
    assert ctx.startswith("untagged:")


@pytest.mark.no_postgres
def test_dashboard_context_reading_fos_is_warned_but_health_checks_are_not(captured_rows, caplog):
    client = _metered_client("FOS")
    caplog.set_level(logging.WARNING, logger="backend.utils.telemetry.fos_metering")
    for ctx in ("api:GET /api/dashboard/aggregates", "api:GET /api/health"):
        with telemetry.process_context_scope(ctx):
            _emit(client, "GetObject", url="https://fos.example/b/k", response=_response(200, {}))
    warnings = [r.getMessage() for r in caplog.records if "dashboard context hitting FOS" in r.getMessage()]
    assert len(warnings) == 1 and "/api/dashboard/aggregates" in warnings[0]
