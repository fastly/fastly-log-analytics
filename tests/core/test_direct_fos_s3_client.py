from __future__ import annotations

from typing import Any

import boto3
import pytest

from backend.high_scale import cold_start_restore
from backend.provision import fos_setup

pytestmark = pytest.mark.no_postgres

_EXPECTED_CONFIG = {
    "signature_version": "s3v4",
    "s3": {"addressing_style": "path"},
    "retries": {"max_attempts": 5, "mode": "standard"},
    "request_checksum_calculation": "when_required",
    "response_checksum_validation": "when_required",
}


@pytest.fixture
def boto_calls(monkeypatch: pytest.MonkeyPatch) -> list[tuple[tuple[Any, ...], dict[str, Any]]]:
    calls: list[tuple[tuple[Any, ...], dict[str, Any]]] = []

    def _client(*args: Any, **kwargs: Any) -> object:
        calls.append((args, kwargs))
        return object()

    monkeypatch.setattr(boto3, "client", _client)
    return calls


def _shape(call: tuple[tuple[Any, ...], dict[str, Any]]) -> tuple[tuple[Any, ...], dict[str, Any], dict[str, Any]]:
    args, kwargs = call
    rest = {k: v for k, v in kwargs.items() if k != "config"}
    return args, rest, dict(kwargs["config"]._user_provided_options)


def test_restore_and_provisioning_build_the_same_direct_sigv4_client(
    boto_calls: list[tuple[tuple[Any, ...], dict[str, Any]]], monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setattr(fos_setup, "is_mock_mode", lambda: False)

    restored = cold_start_restore._build_direct_fos_s3_client(access_key="AK", secret_key="SK", region="eu-central")
    provisioned = fos_setup._get_fos_s3_client("AK", "SK", "eu-central")

    assert len(boto_calls) == 2
    expected = (
        ("s3",),
        {
            "endpoint_url": "https://eu-central.object.fastlystorage.app",
            "aws_access_key_id": "AK",
            "aws_secret_access_key": "SK",
            "region_name": "eu-central",
        },
        _EXPECTED_CONFIG,
    )
    assert _shape(boto_calls[0]) == expected
    assert _shape(boto_calls[1]) == expected
    assert restored is not provisioned
