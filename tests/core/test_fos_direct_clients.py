from __future__ import annotations

from unittest.mock import patch

import boto3
import pytest
from botocore import UNSIGNED
from moto.server import ThreadedMotoServer

import backend.utils.telemetry as telemetry
from backend.core import fos_client
from backend.utils.telemetry import fos_metering

pytestmark = pytest.mark.no_postgres

BUCKET = "direct-bucket"


@pytest.fixture(autouse=True)
def _fresh_client_cache():
    fos_client.clear_fos_client()
    yield
    fos_client.clear_fos_client()
    fos_metering._pending.stack = []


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


def _source(**overrides) -> dict:
    return {
        "name": "svc-direct",
        "service_id": "svc-direct",
        "endpoint": "us-east-1.object.fastlystorage.app",
        "fos_native_endpoint": "us-east-1.object.fastlystorage.app",
        "access_key_id": "AKIDEXAMPLE",
        "secret_access_key": "sentinel-secret-value",
        "region": "us-east-1",
        "bucket": BUCKET,
        "prefix": "",
        "cdn_url": "",
        "cdn_secret": "",
        "provisioning": {},
        **overrides,
    }


class _Sent(Exception):
    pass


def _capture_requests(shim) -> list:
    """Record each outgoing request on both underlying clients and stop it before the network."""
    sent: list = []

    def _stop(request, **_kwargs):
        sent.append(request)
        raise _Sent

    for client in {id(c): c for c in (shim._native, shim._cdn) if c is not None}.values():
        client.meta.events.register_last("before-send.s3.*", _stop)
    return sent


def test_native_client_sends_checksums_only_when_required():
    """FOS returns 400 InvalidRequest on botocore's default aws-chunked PutObject checksum trailer."""
    shim = fos_client._get_fos_client(_source())
    config = shim._native.meta.config
    assert (config.request_checksum_calculation, config.response_checksum_validation) == (
        "when_required",
        "when_required",
    )


def test_put_object_is_signed_without_a_checksum_trailer():
    shim = fos_client._get_fos_client(_source())
    sent = _capture_requests(shim)
    with pytest.raises(_Sent):
        shim.put_object(Bucket=BUCKET, Key="k.txt", Body=b"payload")
    [request] = sent
    headers = {k.lower(): v.decode() if isinstance(v, bytes) else v for k, v in request.headers.items()}
    assert request.url.startswith("https://us-east-1.object.fastlystorage.app/")
    assert headers["authorization"].startswith("AWS4-HMAC-SHA256 Credential=AKIDEXAMPLE/")
    assert "x-amz-trailer" not in headers and "aws-chunked" not in headers.get("content-encoding", "")
    assert "sentinel-secret-value" not in repr(request.headers)


def test_reads_go_to_the_cdn_unsigned_with_the_cdn_key_and_everything_else_goes_native():
    shim = fos_client._get_fos_client(
        _source(cdn_url="https://logs-cdn.global.ssl.fastly.net/", cdn_secret="sentinel-cdn-key")
    )
    sent = _capture_requests(shim)
    for call in (
        lambda: shim.get_object(Bucket=BUCKET, Key="k"),
        lambda: shim.head_object(Bucket=BUCKET, Key="k"),
        lambda: shim.put_object(Bucket=BUCKET, Key="k", Body=b"x"),
        lambda: shim.list_objects_v2(Bucket=BUCKET),
        lambda: shim.delete_objects(Bucket=BUCKET, Delete={"Objects": [{"Key": "k"}]}),
    ):
        with pytest.raises(_Sent):
            call()
    hosts = [r.url.split("/")[2] for r in sent]
    assert hosts == ["logs-cdn.global.ssl.fastly.net"] * 2 + ["us-east-1.object.fastlystorage.app"] * 3
    for request in sent[:2]:
        headers = {k.lower(): v for k, v in request.headers.items()}
        assert headers["x-fastly-key"] == "sentinel-cdn-key" and "authorization" not in headers
    for request in sent[2:]:
        assert "x-fastly-key" not in {k.lower() for k in request.headers}


@pytest.mark.parametrize("edge_only_field", ["provisioning", "top_level"])
def test_edge_only_false_keeps_reads_native(edge_only_field):
    overrides = {"provisioning": {"edge_only": False}} if edge_only_field == "provisioning" else {"edge_only": False}
    shim = fos_client._get_fos_client(_source(cdn_url="https://logs-cdn.global.ssl.fastly.net", **overrides))
    assert shim._cdn is None
    sent = _capture_requests(shim)
    with pytest.raises(_Sent):
        shim.get_object(Bucket=BUCKET, Key="k")
    assert sent[0].url.split("/")[2] == "us-east-1.object.fastlystorage.app"


def test_source_without_credentials_is_sent_unsigned_even_with_ambient_aws_credentials(monkeypatch):
    monkeypatch.setenv("AWS_ACCESS_KEY_ID", "AKIDAMBIENT")
    monkeypatch.setenv("AWS_SECRET_ACCESS_KEY", "ambient-secret")
    shim = fos_client._get_fos_client(_source(access_key_id="", secret_access_key=""))
    assert shim._native.meta.config.signature_version is UNSIGNED
    sent = _capture_requests(shim)
    with pytest.raises(_Sent):
        shim.list_objects_v2(Bucket=BUCKET)
    assert "authorization" not in {k.lower() for k in sent[0].headers}


def test_a_cdn_error_is_caught_by_the_shims_exception_classes():
    shim = fos_client._get_fos_client(_source(cdn_url="https://logs-cdn.global.ssl.fastly.net"))
    assert shim._cdn.exceptions.NoSuchKey is shim.exceptions.NoSuchKey


def test_close_closes_both_clients():
    shim = fos_client._get_fos_client(_source(cdn_url="https://logs-cdn.global.ssl.fastly.net"))
    with patch.object(shim._native, "close") as native_close, patch.object(shim._cdn, "close") as cdn_close:
        shim.close()
    native_close.assert_called_once_with()
    cdn_close.assert_called_once_with()


def test_get_fos_client_round_trips_and_meters_without_the_proxy(moto_host_port):
    rows: list[dict] = []
    telemetry._reset_for_tests()
    source = _source(
        endpoint=f"http://{moto_host_port}",
        fos_native_endpoint=f"http://{moto_host_port}",
        access_key_id="testing",
        secret_access_key="testing",
    )
    with (
        patch(
            "backend.core.metadata.log_usage_calls",
            side_effect=lambda _sid, batch, process_context=None: rows.extend(batch),
        ),
    ):
        shim = fos_client._get_fos_client(source)
        shim.put_object(Bucket=BUCKET, Key="a/b.txt", Body=b"hello")
        assert shim.get_object(Bucket=BUCKET, Key="a/b.txt")["Body"].read() == b"hello"
        pages = list(shim.get_paginator("list_objects_v2", caller_hint="ingest_scan").paginate(Bucket=BUCKET))
        telemetry._flush_log_writes_for_tests()
    assert [o["Key"] for o in pages[0]["Contents"]] == ["a/b.txt"]
    assert [(r["method"], r["service"], r["caller"], r["bytes"]) for r in rows] == [
        ("PUT", "FOS", "boto3.putobject", 0),
        ("GET", "FOS", "boto3.getobject", 5),
        ("LIST_OBJECTS_V2", "FOS", "ingest_scan", rows[2]["bytes"]),
    ]
    telemetry._reset_for_tests()
