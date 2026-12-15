from __future__ import annotations

import inspect
from types import SimpleNamespace
from typing import Any

import pytest

from backend.high_scale import query as hs_query
from backend.high_scale.ingest_controller import coordinator

pytestmark = pytest.mark.no_postgres


def test_real_decoder_accepts_a_per_object_decompression_limit() -> None:
    assert "max_decompressed_bytes" in inspect.signature(hs_query.decode_source_object).parameters
    assert coordinator.decode_source_object is hs_query.decode_source_object


@pytest.mark.parametrize(
    ("remaining", "expected_limit"),
    [
        pytest.param(
            coordinator.MAX_DECOMPRESSED_OBJECT_BYTES * 4, coordinator.MAX_DECOMPRESSED_OBJECT_BYTES, id="cap"
        ),
        pytest.param(4096, 4096, id="remaining"),
    ],
)
def test_decode_with_budget_passes_the_object_limit(
    monkeypatch: pytest.MonkeyPatch, remaining: int, expected_limit: int
) -> None:
    calls: list[tuple[Any, bytes, dict[str, Any]]] = []
    decoded = SimpleNamespace(decoded_bytes=10)

    def _decode(
        source: Any,
        payload: bytes,
        *,
        transform_version: str,
        domain: str | None = None,
        max_decompressed_bytes: int | None = None,
    ) -> Any:
        calls.append(
            (
                source,
                payload,
                {
                    "transform_version": transform_version,
                    "domain": domain,
                    "max_decompressed_bytes": max_decompressed_bytes,
                },
            )
        )
        return decoded

    monkeypatch.setattr(coordinator, "decode_source_object", _decode)
    source = object()

    result = coordinator._decode_with_budget(
        source,  # type: ignore[arg-type]
        b"payload",
        transform_version="normalize.v1",
        domain="request",
        remaining_bytes=remaining,
    )

    assert result == (decoded, 10)
    assert calls == [
        (
            source,
            b"payload",
            {"transform_version": "normalize.v1", "domain": "request", "max_decompressed_bytes": expected_limit},
        )
    ]
