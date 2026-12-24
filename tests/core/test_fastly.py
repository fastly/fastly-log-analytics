"""Tests for ``backend.core.fastly.client.fastly`` — the Fastly API HTTP shim.

The shim is everywhere: every provisioning step, every config refresh,
every alert evaluation that needs Fastly metadata flows through it.
A regression in its retry/error logic surfaces as either silent data
loss (false-positive empty responses) or noisy failures the wizard
can't recover from.

The interesting branches:
  - HTTP 5xx / 429 → exponential backoff + retry (caps at max_retries)
  - non-retryable HTTP error → RuntimeError with status + body
  - network errors (URLError, ConnectionError, TimeoutError) → retry
  - ``expect_empty=True`` → return {} without JSON-parsing
  - empty response body → return {} regardless of expect_empty
  - body is JSON-serialised + Content-Type header added
  - missing telemetry module → skip the context manager
"""

from __future__ import annotations

import json
import os
import urllib.parse
from unittest.mock import MagicMock, patch

import httpx
import pytest
import vcr

import backend.core.fastly.client as service
from backend.core.fastly import client as fastly_client

CASSETTE_DIR = os.path.join(os.path.dirname(__file__), "..", "cassettes")

_my_vcr = vcr.VCR(
    cassette_library_dir=CASSETTE_DIR,
    record_mode="none",
    filter_headers=[("Fastly-Key", "REDACTED"), ("Authorization", "REDACTED")],
    match_on=["method", "scheme", "host", "port", "path", "query"],
)


def _fake_resp(
    body: bytes = b'{"ok": true}',
    *,
    status_code: int = 200,
    headers: dict[str, str] | None = None,
    method: str = "GET",
    url: str = "https://api.fastly.com/x",
) -> httpx.Response:
    return httpx.Response(
        status_code,
        content=body,
        headers=headers,
        request=httpx.Request(method, url),
    )


def _fake_client(
    *,
    return_value: httpx.Response | None = None,
    side_effect=None,
) -> MagicMock:
    client = MagicMock()
    if side_effect is not None:
        client.request.side_effect = side_effect
    elif return_value is not None:
        client.request.return_value = return_value
    return client


@pytest.mark.parametrize(
    ("granularity", "path_granularity", "timestamp", "expected_start_time"),
    [
        ("minute", "minutely", "2026-07-23T10:00:00Z", 1784800800),
        ("hour", "hourly", "2026-07-23T10:00:00Z", 1784800800),
        ("day", "daily", "2026-07-23T00:00:00Z", 1784764800),
    ],
)
def test_platform_metrics_maps_granularity_and_queries_entities(
    granularity, path_granularity, timestamp, expected_start_time
):
    calls = []

    def fake_fastly(method, path, **kwargs):
        calls.append((method, path, kwargs))
        return {
            "data": [
                {
                    "timestamp": timestamp,
                    "requests": 12,
                    "edge_requests": 7,
                }
            ],
            "meta": {"total": 1},
        }

    with patch.object(fastly_client, "fastly", side_effect=fake_fastly):
        result = fastly_client.fastly_platform_metrics(
            entity_id="svc/entity",
            granularity=granularity,
            from_epoch=1784800800,
            to_epoch=1784804400,
            metrics=("requests", "edge_requests"),
            token="sentinel-platform-token",
        )

    method, path, kwargs = calls[0]
    parsed = urllib.parse.urlsplit(path)
    assert method == "GET"
    assert parsed.path == f"/metrics/v2/platform/entities/svc%2Fentity/{path_granularity}"
    assert urllib.parse.parse_qs(parsed.query) == {
        "from": ["2026-07-23T10:00:00Z"],
        "to": ["2026-07-23T11:00:00Z"],
        "metric": ["requests,edge_requests"],
        "limit": ["10000"],
    }
    assert kwargs == {
        "token": "sentinel-platform-token",
        "timeout": 30,
        "max_retries": 3,
    }
    assert result == {
        "status": "success",
        "data": [
            {
                "timestamp": timestamp,
                "start_time": expected_start_time,
                "requests": 12,
                "edge_requests": 7,
            }
        ],
        "meta": {"total": 1},
    }


def test_platform_metrics_works_in_mock_mode():
    with patch.object(fastly_client, "is_mock_mode", return_value=True):
        result = fastly_client.fastly_platform_metrics(
            entity_id="svc-1",
            granularity="hour",
            from_epoch=1784800800,
            to_epoch=1784804400,
            metrics=("requests",),
            token="mock-token",
        )
    assert result == {"status": "success", "data": [], "meta": {}}


def test_platform_metrics_queries_aggregate_and_keeps_sparse_records_sparse():
    calls = []
    with patch.object(
        fastly_client,
        "fastly",
        side_effect=lambda method, path, **kwargs: (
            calls.append(path) or {"data": [{"timestamp": "2026-07-23T10:05:00+00:00", "requests": 3}]}
        ),
    ):
        result = fastly_client.fastly_platform_metrics(
            entity_id=None,
            granularity="minutely",
            from_epoch=1784801100,
            to_epoch=1784801160,
            metrics=("requests", "edge_requests"),
            token="token",
            timeout=8,
            max_retries=1,
        )

    assert urllib.parse.urlsplit(calls[0]).path == "/metrics/v2/platform/aggregate/minutely"
    assert result["data"] == [
        {
            "timestamp": "2026-07-23T10:05:00+00:00",
            "start_time": 1784801100,
            "requests": 3,
        }
    ]


def test_platform_metrics_adds_supported_group_by_and_preserves_group():
    with patch.object(
        fastly_client,
        "fastly",
        return_value={"data": [{"timestamp": "2026-07-23T00:00:00Z", "region": "europe", "requests": 3}]},
    ) as fetch:
        result = fastly_client.fastly_platform_metrics(
            entity_id="svc",
            granularity="day",
            from_epoch=1784764800,
            to_epoch=1784851200,
            metrics=("requests",),
            token="token",
            group_by="region",
        )

    query = urllib.parse.parse_qs(urllib.parse.urlsplit(fetch.call_args.args[1]).query)
    assert query["group_by"] == ["region"]
    assert result["data"][0]["region"] == "europe"


def test_platform_metrics_rejects_unsupported_group_by():
    with pytest.raises(ValueError, match="Unsupported Platform Metrics group_by"):
        fastly_client.fastly_platform_metrics(
            entity_id="svc",
            granularity="day",
            from_epoch=1784764800,
            to_epoch=1784851200,
            metrics=("requests",),
            token="token",
            group_by="service",  # type: ignore[arg-type]
        )


@pytest.mark.parametrize("group", [None, "", "   ", 42])
def test_platform_metrics_rejects_missing_or_invalid_group(group):
    with (
        patch.object(
            fastly_client,
            "fastly",
            return_value={"data": [{"timestamp": "2026-07-23T00:00:00Z", "region": group, "requests": 3}]},
        ),
        pytest.raises(RuntimeError, match="group"),
    ):
        fastly_client.fastly_platform_metrics(
            entity_id="svc",
            granularity="day",
            from_epoch=1784764800,
            to_epoch=1784851200,
            metrics=("requests",),
            token="token",
            group_by="region",
        )


def test_platform_metrics_allows_same_timestamp_for_distinct_groups():
    with patch.object(
        fastly_client,
        "fastly",
        return_value={
            "data": [
                {"timestamp": "2026-07-23T00:00:00Z", "region": "europe", "requests": 3},
                {"timestamp": "2026-07-23T00:00:00Z", "region": "usa", "requests": 2},
            ]
        },
    ):
        result = fastly_client.fastly_platform_metrics(
            entity_id="svc",
            granularity="day",
            from_epoch=1784764800,
            to_epoch=1784851200,
            metrics=("requests",),
            token="token",
            group_by="region",
        )

    assert [row["region"] for row in result["data"]] == ["europe", "usa"]


def test_platform_metrics_rejects_duplicate_timestamp_and_group():
    with (
        patch.object(
            fastly_client,
            "fastly",
            return_value={
                "data": [
                    {"timestamp": "2026-07-23T00:00:00Z", "region": "europe", "requests": 3},
                    {"timestamp": "2026-07-23T00:00:00Z", "region": "europe", "requests": 2},
                ]
            },
        ),
        pytest.raises(RuntimeError, match="duplicate"),
    ):
        fastly_client.fastly_platform_metrics(
            entity_id="svc",
            granularity="day",
            from_epoch=1784764800,
            to_epoch=1784851200,
            metrics=("requests",),
            token="token",
            group_by="region",
        )


def test_platform_metrics_accepts_buckets_overlapping_partial_window():
    with patch.object(
        fastly_client,
        "fastly",
        return_value={
            "data": [
                {"timestamp": "2026-07-23T10:00:00Z", "requests": 1},
                {"timestamp": "2026-07-23T10:01:00Z", "requests": 2},
            ]
        },
    ):
        result = fastly_client.fastly_platform_metrics(
            entity_id="svc",
            granularity="minute",
            from_epoch=1784800830,
            to_epoch=1784800890,
            metrics=("requests",),
            token="token",
        )

    assert [row["start_time"] for row in result["data"]] == [1784800800, 1784800860]


def test_platform_metrics_follows_top_level_cursor_until_omitted():
    paths = []
    pages = iter(
        [
            {
                "data": [{"timestamp": "2026-07-23T10:00:00Z", "requests": 1}],
                "next_cursor": "page-2",
                "meta": {"region": "all"},
            },
            {
                "data": [{"timestamp": "2026-07-23T10:01:00Z", "requests": 2}],
                "meta": {"region": "all", "complete": True},
            },
        ]
    )

    def fake_fastly(method, path, **kwargs):
        paths.append(path)
        return next(pages)

    with patch.object(fastly_client, "fastly", side_effect=fake_fastly):
        result = fastly_client.fastly_platform_metrics(
            entity_id="svc",
            granularity="minute",
            from_epoch=1784800800,
            to_epoch=1784800920,
            metrics=("requests",),
            token="token",
        )

    assert len(result["data"]) == 2
    assert urllib.parse.parse_qs(urllib.parse.urlsplit(paths[1]).query)["cursor"] == ["page-2"]
    assert result["meta"] == {"region": "all", "complete": True}


@pytest.mark.parametrize(
    "timestamp",
    [
        "not-a-time",
        "2026-07-23T10:00:00",
        "2026-07-23 10:00:00Z",
        "2026-07-23T09:59:59Z",
        "2026-07-23T11:00:00Z",
    ],
)
def test_platform_metrics_rejects_malformed_and_out_of_window_timestamps_without_leaking_token(timestamp):
    token = "sentinel-do-not-log"
    with (
        patch.object(
            fastly_client,
            "fastly",
            return_value={"data": [{"timestamp": timestamp, "requests": 1}]},
        ),
        pytest.raises(RuntimeError) as exc,
    ):
        fastly_client.fastly_platform_metrics(
            entity_id="svc",
            granularity="hour",
            from_epoch=1784800800,
            to_epoch=1784804400,
            metrics=("requests",),
            token=token,
        )

    assert token not in str(exc.value)


def test_platform_metrics_rejects_duplicate_timestamps_across_pages():
    pages = iter(
        [
            {
                "data": [{"timestamp": "2026-07-23T10:00:00Z", "requests": 1}],
                "next_cursor": "page-2",
            },
            {"data": [{"timestamp": "2026-07-23T10:00:00Z", "requests": 2}]},
        ]
    )
    with (
        patch.object(fastly_client, "fastly", side_effect=lambda *args, **kwargs: next(pages)),
        pytest.raises(RuntimeError, match="duplicate"),
    ):
        fastly_client.fastly_platform_metrics(
            entity_id="svc",
            granularity="hour",
            from_epoch=1784800800,
            to_epoch=1784804400,
            metrics=("requests",),
            token="token",
        )


def test_platform_metrics_rejects_repeated_cursor_without_exposing_it():
    cursor = "sentinel-cursor"
    with (
        patch.object(
            fastly_client,
            "fastly",
            side_effect=[
                {"data": [], "next_cursor": cursor},
                {"data": [], "next_cursor": cursor},
            ],
        ),
        pytest.raises(RuntimeError, match="repeated cursor") as exc,
    ):
        fastly_client.fastly_platform_metrics(
            entity_id="svc",
            granularity="hour",
            from_epoch=1784800800,
            to_epoch=1784804400,
            metrics=("requests",),
            token="token",
        )

    assert cursor not in str(exc.value)


def test_platform_metrics_bounds_unique_cursor_pages(monkeypatch):
    monkeypatch.setattr(fastly_client, "_PLATFORM_METRICS_MAX_PAGES", 2)
    pages = iter(
        [
            {"data": [], "next_cursor": "page-2"},
            {"data": [], "next_cursor": "page-3"},
        ]
    )
    with (
        patch.object(fastly_client, "fastly", side_effect=lambda *args, **kwargs: next(pages)),
        pytest.raises(RuntimeError, match="page limit"),
    ):
        fastly_client.fastly_platform_metrics(
            entity_id="svc",
            granularity="hour",
            from_epoch=1784800800,
            to_epoch=1784804400,
            metrics=("requests",),
            token="token",
        )


def test_fastly_returns_parsed_json_on_success():
    client = _fake_client(return_value=_fake_resp(b'{"data": [1, 2]}'))
    with patch.object(fastly_client, "_get_http_client", return_value=client):
        out = fastly_client.fastly("GET", "/services", token="tkn")

    assert out == {"data": [1, 2]}


def test_fastly_includes_fastly_key_and_accept_headers():
    """The ``Fastly-Key`` header is what authenticates the request —
    losing it would 401 every call. Pinned alongside Accept so a
    refactor that changes header construction is forced through tests."""
    client = _fake_client(return_value=_fake_resp())
    with patch.object(fastly_client, "_get_http_client", return_value=client):
        fastly_client.fastly("GET", "/service/foo", token="my-token")

    headers = client.request.call_args.kwargs["headers"]
    assert headers["Fastly-Key"] == "my-token"
    assert headers["Accept"] == "application/json"


def test_fastly_serialises_body_to_json_and_adds_content_type():
    """When a body is provided, it's JSON-encoded and a
    Content-Type header is added. Pinned because Fastly's API
    rejects POST/PATCH without ``application/json``."""
    captured: dict = {}

    def _capture(method, url, *, content=None, headers=None, timeout=None):
        captured["data"] = content
        captured["content_type"] = (headers or {}).get("Content-Type")
        return _fake_resp()

    with patch.object(fastly_client, "_get_http_client", return_value=_fake_client(side_effect=_capture)):
        fastly_client.fastly("POST", "/services", body={"name": "new-svc"}, token="t")

    assert captured["data"] == json.dumps({"name": "new-svc"}).encode()
    assert captured["content_type"] == "application/json"


def test_fastly_omits_content_type_when_no_body():
    """GET/DELETE shouldn't add a body OR a Content-Type — pinned
    because adding Content-Type to a body-less request causes
    Fastly's API gateway to log a warning."""
    captured: dict = {}

    def _capture(method, url, *, content=None, headers=None, timeout=None):
        captured["data"] = content
        captured["content_type"] = (headers or {}).get("Content-Type")
        return _fake_resp()

    with patch.object(fastly_client, "_get_http_client", return_value=_fake_client(side_effect=_capture)):
        fastly_client.fastly("GET", "/service/foo", token="t")

    assert captured["data"] is None
    assert captured["content_type"] is None


def test_fastly_returns_empty_dict_when_expect_empty_is_true():
    """``expect_empty=True`` skips JSON parsing — used for DELETE
    endpoints that return 204 with an empty body. Pinned because
    json.loads('') raises and would crash every DELETE call."""
    client = _fake_client(return_value=_fake_resp(b'{"trailing": "ignored"}'))
    with patch.object(fastly_client, "_get_http_client", return_value=client):
        out = fastly_client.fastly("DELETE", "/x", token="t", expect_empty=True)
    assert out == {}


def test_fastly_returns_empty_dict_when_response_body_is_blank():
    """Whitespace-only response → {}, not a JSON parse error.
    Pinned because some Fastly endpoints return ``\\n`` on success."""
    client = _fake_client(return_value=_fake_resp(b"  \n  "))
    with patch.object(fastly_client, "_get_http_client", return_value=client):
        out = fastly_client.fastly("PATCH", "/x", token="t")
    assert out == {}


def test_fastly_raises_runtime_error_on_4xx_with_body_message():
    """Non-retryable HTTP error (400, 401, 403, 404) → RuntimeError
    with status code and response body. Pinned because the provision
    wizard renders this exact string in its error pane."""
    resp = _fake_resp(b'{"msg": "bad token"}', status_code=403)
    with patch.object(fastly_client, "_get_http_client", return_value=_fake_client(return_value=resp)):
        with pytest.raises(RuntimeError, match="HTTP 403"):
            fastly_client.fastly("GET", "/x", token="t")


def test_fastly_includes_path_and_method_in_error_message():
    """The error mentions both ``method`` and ``path`` so the operator
    can correlate it with a specific call site. Pinned because losing
    either of these would make wizard error messages much harder to
    debug."""
    resp = _fake_resp(
        b"service not found",
        status_code=404,
        method="DELETE",
        url="https://api.fastly.com/services/abc",
    )
    with patch.object(fastly_client, "_get_http_client", return_value=_fake_client(return_value=resp)):
        with pytest.raises(RuntimeError) as exc:
            fastly_client.fastly("DELETE", "/services/abc", token="t")

    assert "DELETE" in str(exc.value)
    assert "/services/abc" in str(exc.value)


@pytest.mark.parametrize("retry_code", [429, 500, 502, 503, 504])
def test_fastly_retries_on_retryable_status_codes(retry_code):
    """Each of {429, 500, 502, 503, 504} triggers a retry. Pinned per
    code so a refactor that flattens the list (e.g. drops 502) is
    caught — losing 502 retries would manifest as wizard failures
    during Fastly's edge maintenance windows."""
    attempts = [
        _fake_resp(b"", status_code=retry_code),
        _fake_resp(b"", status_code=retry_code),
        _fake_resp(b'{"ok": true}'),
    ]

    with (
        patch.object(
            fastly_client,
            "_get_http_client",
            return_value=_fake_client(side_effect=lambda *args, **kwargs: attempts.pop(0)),
        ),
        patch("time.sleep"),
    ):
        out = fastly_client.fastly("GET", "/x", token="t")

    assert out == {"ok": True}
    assert attempts == []


def test_fastly_does_not_retry_on_non_retryable_status():
    """A 400 (validation error) shouldn't retry — pinned because
    retrying validation errors wastes time and could rate-limit the
    legitimate request that follows."""
    resp = _fake_resp(b"validation failed", status_code=400, method="POST")
    client = _fake_client(return_value=resp)

    with patch.object(fastly_client, "_get_http_client", return_value=client), patch("time.sleep"):
        with pytest.raises(RuntimeError):
            fastly_client.fastly("POST", "/x", token="t")

    assert client.request.call_count == 1


def test_fastly_gives_up_after_max_retries_on_5xx():
    """After ``max_retries+1`` attempts, a persistent 5xx raises
    RuntimeError with the last response's body. Pinned because
    infinite retries would hang the wizard."""
    client = _fake_client(side_effect=lambda *args, **kwargs: _fake_resp(b"still down", status_code=503))
    with patch.object(fastly_client, "_get_http_client", return_value=client), patch("time.sleep"):
        with pytest.raises(RuntimeError, match="HTTP 503"):
            fastly_client.fastly("GET", "/x", token="t", max_retries=2)


def test_fastly_uses_exponential_backoff_between_retries():
    """Retry delays follow ``2**attempt`` (1s, 2s, 4s, …) PLUS a
    [0, 2)s jitter component so two concurrent admin retries don't
    collide in lock-step against Fastly's per-token+minute rate-limit
    window. Pinned because a flat retry interval would worsen load
    during an outage AND because un-jittered retries thrash the
    rate-limit ceiling."""
    sleeps: list[float] = []

    def _flaky(method, url, **kwargs):
        if len(sleeps) < 2:
            return _fake_resp(b"", status_code=500)
        return _fake_resp()

    with (
        patch.object(fastly_client, "_get_http_client", return_value=_fake_client(side_effect=_flaky)),
        patch("time.sleep", side_effect=sleeps.append),
    ):
        fastly_client.fastly("GET", "/x", token="t")

    assert len(sleeps) == 2
    assert 1.0 <= sleeps[0] < 3.0, f"first sleep {sleeps[0]} out of [1, 3)"
    assert 2.0 <= sleeps[1] < 4.0, f"second sleep {sleeps[1]} out of [2, 4)"


def test_fastly_retries_on_transport_error():
    """``httpx.TransportError`` (DNS failures, connection refused) → retry.
    Pinned because DNS flaps and TCP RST are common during cluster
    maintenance and the wizard should tolerate them."""
    err = httpx.ConnectError("connection refused")
    attempts = [err, _fake_resp(b'{"ok": true}')]

    def _side_effect(method, url, **kwargs):
        x = attempts.pop(0)
        if isinstance(x, Exception):
            raise x
        return x

    with (
        patch.object(fastly_client, "_get_http_client", return_value=_fake_client(side_effect=_side_effect)),
        patch("time.sleep"),
    ):
        out = fastly_client.fastly("GET", "/x", token="t")

    assert out == {"ok": True}


@pytest.mark.parametrize("exc", [TimeoutError("read timed out"), ConnectionError("reset by peer")])
def test_fastly_retries_on_timeout_and_connection_errors(exc):
    attempts = [exc, _fake_resp()]

    def _side_effect(method, url, **kwargs):
        x = attempts.pop(0)
        if isinstance(x, Exception):
            raise x
        return x

    client = _fake_client(side_effect=_side_effect)
    with (
        patch.object(fastly_client, "_get_http_client", return_value=client),
        patch("time.sleep") as mock_sleep,
    ):
        fastly_client.fastly("GET", "/x", token="t")

    assert client.request.call_count == 2
    mock_sleep.assert_called_once()


def test_fastly_raises_runtime_error_after_max_network_retries():
    """Persistent network failure → RuntimeError with the underlying
    cause. Pinned because losing the wrapping would leave the
    wizard to handle TransportError directly (which it doesn't catch)."""

    def _always_fail(method, url, **kwargs):
        raise httpx.ConnectError("network unreachable")

    with (
        patch.object(fastly_client, "_get_http_client", return_value=_fake_client(side_effect=_always_fail)),
        patch("time.sleep"),
    ):
        with pytest.raises(RuntimeError, match="Network error"):
            fastly_client.fastly("GET", "/x", token="t", max_retries=1)


def test_fastly_wraps_call_in_telemetry_context_when_available():
    fake_ctx = MagicMock()
    fake_ctx.__enter__ = MagicMock(return_value=None)
    fake_ctx.__exit__ = MagicMock(return_value=False)

    with (
        patch("backend.utils.telemetry.tracked_call", return_value=fake_ctx) as mock_tracker,
        patch.object(fastly_client, "_get_http_client", return_value=_fake_client(return_value=_fake_resp())),
    ):
        fastly_client.fastly("GET", "/services/abc", token="t")

    mock_tracker.assert_called_once()
    args, kwargs = mock_tracker.call_args
    assert args[0] == "GET"
    assert args[1] == "/services/abc"
    assert kwargs["service"] == "Fastly API"
    fake_ctx.__enter__.assert_called_once()
    fake_ctx.__exit__.assert_called_once()


def test_fastly_rt_targets_rt_host_with_token(monkeypatch):
    monkeypatch.delenv("FASTLY_MOCK_MODE", raising=False)
    seen = {}

    def _request(method, url, *, content=None, headers=None, timeout=None):
        seen["url"] = url
        seen["key"] = (headers or {}).get("Fastly-Key")
        seen["timeout"] = timeout
        return _fake_resp(json.dumps({"Data": []}).encode(), url=url)

    with patch.object(fastly_client, "_get_http_client", return_value=_fake_client(side_effect=_request)):
        out = fastly_client.fastly_rt("/v1/channel/abc/ts/h/limit/120", token="tok")

    assert out == {"Data": []}
    assert seen == {"url": "https://rt.fastly.com/v1/channel/abc/ts/h/limit/120", "key": "tok", "timeout": 10}


def test_fastly_rt_raises_runtime_error_on_http_error(monkeypatch):
    monkeypatch.delenv("FASTLY_MOCK_MODE", raising=False)
    resp = _fake_resp(b"denied", status_code=403, url="https://rt.fastly.com/x")
    with (
        patch.object(fastly_client, "_get_http_client", return_value=_fake_client(return_value=resp)),
        pytest.raises(RuntimeError, match="HTTP 403 GET /x"),
    ):
        fastly_client.fastly_rt("/x", token="tok")


def test_fastly_rt_mock_mode_skips_network(monkeypatch):
    monkeypatch.setenv("FASTLY_MOCK_MODE", "1")
    with patch.object(fastly_client, "_get_http_client", side_effect=AssertionError("network")):
        assert fastly_client.fastly_rt("/v1/channel/abc/ts/h", token="tok") == {"ok": True}


def test_fastly_http_client_reuses_pool_isolates_cookies_and_closes():
    fastly_client.close_http_client()
    try:
        c1 = fastly_client._get_http_client()
        c2 = fastly_client._get_http_client()
        assert c1 is c2
        assert c1.follow_redirects is True
        assert c1.trust_env is True
        assert c1._transport._pool._keepalive_expiry == 60.0

        seen_cookies: list[str | None] = []

        def _handler(request: httpx.Request) -> httpx.Response:
            seen_cookies.append(request.headers.get("cookie"))
            return httpx.Response(200, json={"ok": True}, headers={"Set-Cookie": "sid=secret; Path=/"})

        c1._transport = httpx.MockTransport(_handler)
        assert fastly_client.fastly("GET", "/a", token="tok-a") == {"ok": True}
        assert fastly_client.fastly("GET", "/b", token="tok-b") == {"ok": True}
        assert seen_cookies == [None, None]
        assert list(c1.cookies) == []
    finally:
        fastly_client.close_http_client()

    assert c1.is_closed
    c3 = fastly_client._get_http_client()
    try:
        assert c3 is not c1
    finally:
        fastly_client.close_http_client()


def test_get_service_returns_parsed_json():
    with _my_vcr.use_cassette("fastly_get_service_success.yaml"):
        result = fastly_client.fastly("GET", "/service/SU3xxxxxxxxxxxxxx0000", token="test-token-not-real")

    assert result["id"] == "SU3xxxxxxxxxxxxxx0000"
    assert result["name"] == "Test CDN"
    assert result["active_version"]["number"] == 42


def test_503_is_retried_then_succeeds():
    """The client's retry policy: 503 triggers an exponential-backoff
    retry. The cassette has 503 then 200; the call should succeed and
    surface the 200 body."""
    with patch("tenacity.nap.time.sleep"):
        with _my_vcr.use_cassette("fastly_503_then_success.yaml"):
            result = fastly_client.fastly("GET", "/account", token="test-token-not-real")

    assert result == {"id": "acct-1", "name": "Test Account"}


def test_429_is_retried_then_succeeds():
    """429 (rate limit) is treated identically to 5xx by
    ``_is_retryable_fastly_error``. The cassette serves 429 then 200; the
    client must retry and surface the 200 body."""
    with patch("tenacity.nap.time.sleep"):
        with _my_vcr.use_cassette("fastly_429_then_success.yaml"):
            result = fastly_client.fastly("GET", "/service/SU3xxxxxxxxxxxxxx0000", token="test-token-not-real")

    assert result["id"] == "SU3xxxxxxxxxxxxxx0000"
    assert result["name"] == "Test CDN"


@pytest.fixture
def seeded_metadata_db():
    import backend.core.metadata as metadata_db

    service_id = "svc1"
    metadata_db.insert_ingested_files(
        service_id,
        [
            ("s3://bkt/raw/2026-05-13/21/2026-05-13T21:46:00.000-aaa.log.gz", 100, 1234),
            ("s3://bkt/raw/2026-05-13/21/2026-05-13T21:47:00.000-bbb.log.gz", 200, 2345),
            ("s3://bkt/raw/2026-05-13/22/2026-05-13T22:00:00.000-ccc.log.gz", 300, 3456),
            ("__seeding_attempted__", 0, 0),
        ],
    )
    return service_id


@patch("backend.config.is_usage_logging_enabled", return_value=True)
@patch("backend.core.metadata.log_synthetic_usage")
def test_backfill_calls_metadata_db(_log_synth, _enabled, seeded_metadata_db):
    from backend.core import fos_client as _db

    _log_synth.return_value = 3
    inserted = _db.backfill_fastly_edge_writes({"name": seeded_metadata_db})

    assert inserted == 3
    assert _log_synth.called
    calls = _log_synth.call_args[0][1]
    assert len(calls) == 3
    paths = sorted(c["path"] for c in calls)
    assert paths[0].endswith("aaa.log.gz")
    assert "__seeding_attempted__" not in paths

    by_path = {c["path"]: c for c in calls}
    assert by_path[paths[0]]["method"] == "PUT_OBJECT"
    assert by_path[paths[0]]["bytes"] == 1234
    assert by_path[paths[0]]["_timestamp_override"] == "2026-05-13T21:46:00Z"


@patch("backend.config.is_usage_logging_enabled", return_value=True)
def test_backfill_is_idempotent_end_to_end(_enabled, seeded_metadata_db):
    from backend.core import fos_client as _db

    first = _db.backfill_fastly_edge_writes({"name": seeded_metadata_db})
    second = _db.backfill_fastly_edge_writes({"name": seeded_metadata_db})
    third = _db.backfill_fastly_edge_writes({"name": seeded_metadata_db})

    assert first == 3
    assert second == 0
    assert third == 0

    import backend.core.metadata.usage_log as usage_log_db

    con = usage_log_db.get_con(seeded_metadata_db)
    total = con.execute("SELECT count(*) FROM usage_log WHERE function_name = 'fastly.edge'").fetchone()[0]
    assert total == 3


@patch("backend.config.is_usage_logging_enabled", return_value=False)
@patch("backend.core.metadata.log_synthetic_usage")
def test_backfill_skips_when_usage_logging_disabled(_log_synth, _enabled, seeded_metadata_db):
    from backend.core import fos_client as _db

    inserted = _db.backfill_fastly_edge_writes({"name": seeded_metadata_db})

    assert inserted == 0
    assert not _log_synth.called


@patch("backend.config.is_usage_logging_enabled", return_value=True)
def test_backfill_incremental_skips_already_backfilled_files(_enabled, seeded_metadata_db):
    """After the first backfill, subsequent calls should hand log_synthetic_usage
    an empty list — the NOT EXISTS filter prunes already-backfilled files at the
    SQL level, so we don't even pay the dedup IN-clause cost.
    """
    import backend.core.metadata as metadata_db
    from backend.core import fos_client as _db

    first = _db.backfill_fastly_edge_writes({"name": seeded_metadata_db})
    assert first == 3

    metadata_db.insert_ingested_files(
        seeded_metadata_db,
        [("s3://bkt/raw/2026-05-13/22/2026-05-13T22:05:00.000-ddd.log.gz", 400, 4567)],
    )

    with patch("backend.core.metadata.log_synthetic_usage") as log_synth:
        log_synth.return_value = 1
        _db.backfill_fastly_edge_writes({"name": seeded_metadata_db})
        calls = log_synth.call_args[0][1]
        assert len(calls) == 1
        assert calls[0]["path"].endswith("ddd.log.gz")

    _db.backfill_fastly_edge_writes({"name": seeded_metadata_db})
    with patch("backend.core.metadata.log_synthetic_usage") as log_synth:
        _db.backfill_fastly_edge_writes({"name": seeded_metadata_db})
        assert not log_synth.called


def test_unbackfilled_lookup_scopes_usage_log_to_candidate_files(seeded_metadata_db):
    import backend.core.metadata as metadata_db
    import backend.core.metadata.usage_log as usage_log_db

    real_open = usage_log_db.open_readonly
    fetched: list[int] = []

    def _spy_open(service_id):
        con = real_open(service_id)
        orig_execute = con.execute

        def _execute(sql, params=()):
            cur = orig_execute(sql, params)
            if "fastly.edge" in sql:
                rows = cur.fetchall()
                fetched.append(len(rows))

                class _Rows:
                    def fetchall(self_inner):
                        return rows

                return _Rows()
            return cur

        con.execute = _execute
        return con

    metadata_db.log_synthetic_usage(
        seeded_metadata_db,
        [{"method": "PUT_OBJECT", "path": f"s3://bkt/raw/old/{i}.log.gz", "bytes": 1} for i in range(50)],
    )

    with patch.object(usage_log_db, "open_readonly", _spy_open):
        files = metadata_db.list_unbackfilled_fastly_edge_files(seeded_metadata_db, since="2000-01-01 00:00:00")

    assert len(files) == 3
    assert fetched and sum(fetched) == 0


def _http_error(code: int, retry_after: str | None = None) -> httpx.Response:
    headers = {"Retry-After": retry_after} if retry_after is not None else None
    return _fake_resp(b"{}", status_code=code, headers=headers)


@pytest.mark.parametrize(
    ("raw", "expected"),
    [
        ("5", 5.0),
        ("0", 0.0),
        ("2.5", 2.5),
        ("999", 30.0),
        ("-3", None),
        ("nan", None),
        ("soon", None),
        ("", None),
        (None, None),
    ],
)
def test_parse_retry_after(raw, expected):
    assert fastly_client.parse_retry_after(raw) == expected


def test_get_429_sleeps_for_retry_after_seconds():
    attempts = [_http_error(429, "7"), _fake_resp()]

    with (
        patch.object(
            fastly_client,
            "_get_http_client",
            return_value=_fake_client(side_effect=lambda *args, **kwargs: attempts.pop(0)),
        ),
        patch("time.sleep") as sleep,
    ):
        assert fastly_client.fastly("GET", "/x", token="t") == {"ok": True}

    sleep.assert_called_once_with(7.0)


def test_get_429_retry_after_is_capped():
    attempts = [_http_error(429, "3600"), _fake_resp()]

    with (
        patch.object(
            fastly_client,
            "_get_http_client",
            return_value=_fake_client(side_effect=lambda *args, **kwargs: attempts.pop(0)),
        ),
        patch("time.sleep") as sleep,
    ):
        fastly_client.fastly("GET", "/x", token="t")

    sleep.assert_called_once_with(fastly_client.RETRY_AFTER_CAP_S)


def test_get_429_without_header_uses_default_backoff():
    attempts = [_http_error(429), _fake_resp()]

    with (
        patch.object(
            fastly_client,
            "_get_http_client",
            return_value=_fake_client(side_effect=lambda *args, **kwargs: attempts.pop(0)),
        ),
        patch("time.sleep") as sleep,
    ):
        fastly_client.fastly("GET", "/x", token="t")

    (waited,) = sleep.call_args[0]
    assert 1.0 <= waited <= 3.0  # exponential floor 1s + up to 2s jitter


def test_mutation_429_ignores_retry_after():
    attempts = [_http_error(429, "25"), _fake_resp()]

    with (
        patch.object(
            fastly_client,
            "_get_http_client",
            return_value=_fake_client(side_effect=lambda *args, **kwargs: attempts.pop(0)),
        ),
        patch("time.sleep") as sleep,
    ):
        fastly_client.fastly("POST", "/x", {"a": 1}, token="t")

    (waited,) = sleep.call_args[0]
    assert 1.0 <= waited <= 3.0


def _pages(*bodies):
    it = iter(bodies)
    return MagicMock(side_effect=lambda method, path, **kw: next(it))


def test_cursor_three_pages_sends_cursor_and_stops_on_empty():
    f = _pages(
        {"data": [1], "meta": {"next_cursor": "c1"}},
        {"data": [2], "meta": {"next_cursor": "c2"}},
        {"data": [3], "meta": {"next_cursor": ""}},
    )
    with patch.object(fastly_client, "fastly", f):
        pages = list(fastly_client.fastly_paginate("/ngwaf/v1/w/requests", token="t", params={"q": "a b", "limit": 2}))

    assert [p["data"] for p in pages] == [[1], [2], [3]]
    paths = [c.args[1] for c in f.call_args_list]
    assert paths == [
        "/ngwaf/v1/w/requests?q=a%20b&limit=2",
        "/ngwaf/v1/w/requests?q=a%20b&limit=2&cursor=c1",
        "/ngwaf/v1/w/requests?q=a%20b&limit=2&cursor=c2",
    ]
    assert all(c.kwargs["token"] == "t" and c.args[0] == "GET" for c in f.call_args_list)


@pytest.mark.no_postgres
def test_cursor_repeat_raises():
    f = _pages(*[{"data": [i], "meta": {"next_cursor": "same"}} for i in range(10)])
    with patch.object(fastly_client, "fastly", f):
        with pytest.raises(RuntimeError, match="cursor.*repeated"):
            list(fastly_client.fastly_paginate("/x", token="t"))
    assert f.call_count == 2


@pytest.mark.no_postgres
def test_non_string_cursor_raises():
    f = _pages({"data": [1], "meta": {"next_cursor": 42}})
    with patch.object(fastly_client, "fastly", f):
        with pytest.raises(RuntimeError, match="malformed cursor"):
            list(fastly_client.fastly_paginate("/x", token="t"))


@pytest.mark.no_postgres
def test_max_pages_raises_while_more_pages_remain():
    f = _pages(*[{"data": [i], "meta": {"next_cursor": f"c{i}"}} for i in range(10)])
    with patch.object(fastly_client, "fastly", f):
        with pytest.raises(RuntimeError, match="max_pages=3"):
            list(fastly_client.fastly_paginate("/x", token="t", max_pages=3))
    assert f.call_count == 3


@pytest.mark.no_postgres
def test_max_pages_does_not_raise_after_terminal_page():
    f = _pages(
        {"data": [1], "meta": {"next_cursor": "c1"}},
        {"data": [2], "meta": {"next_cursor": ""}},
    )
    with patch.object(fastly_client, "fastly", f):
        pages = list(fastly_client.fastly_paginate("/x", token="t", max_pages=2))
    assert len(pages) == 2


@pytest.mark.no_postgres
def test_page_style_stops_on_short_page():
    f = _pages({"data": [1, 2]}, {"data": [3, 4]}, {"data": [5]})
    with patch.object(fastly_client, "fastly", f):
        pages = list(fastly_client.fastly_paginate("/x?a=1", token="t", style="page", per_page=2))
    assert len(pages) == 3
    assert [c.args[1] for c in f.call_args_list] == [
        "/x?a=1&page=1&per_page=2",
        "/x?a=1&page=2&per_page=2",
        "/x?a=1&page=3&per_page=2",
    ]


@pytest.mark.no_postgres
def test_link_style_follows_relative_and_api_host_links():
    f = _pages(
        {"data": [1], "links": {"next": "/x?page=2"}},
        {"data": [2], "links": {"next": "https://api.fastly.com/x?page=3"}},
        {"data": [3], "links": {}},
    )
    with patch.object(fastly_client, "fastly", f):
        pages = list(fastly_client.fastly_paginate("/x", token="t", style="link"))
    assert len(pages) == 3
    assert [c.args[1] for c in f.call_args_list] == ["/x", "/x?page=2", "/x?page=3"]


@pytest.mark.no_postgres
def test_link_style_refuses_off_host_link():
    f = _pages({"data": [1], "links": {"next": "https://evil.example/x?page=2"}}, {"data": [2]})
    with patch.object(fastly_client, "fastly", f):
        with pytest.raises(RuntimeError, match="off-host"):
            list(fastly_client.fastly_paginate("/x", token="t", style="link"))
    assert f.call_count == 1


def test_mock_mode_makes_no_network_calls(monkeypatch):
    monkeypatch.setenv("FASTLY_MOCK_MODE", "1")
    with patch.object(fastly_client, "_get_http_client") as get_client:
        pages = list(fastly_client.fastly_paginate("/services", token="t", max_pages=5))
    get_client.assert_not_called()
    assert 1 <= len(pages) <= 5


def test_ngwaf_verified_bots_paged_uses_cursor_pagination():
    from backend.cron.jobs.metadata import fetch_verified_bots_paged

    bot = {"id": "r1", "timestamp": "2026-10-01T00:00:00Z", "signals": [{"id": "VERIFIED-BOT", "value": "Googlebot"}]}
    f = _pages(
        {"data": [bot, {"id": "r2", "signals": []}], "meta": {"next_cursor": "c1"}},
        {"data": [], "meta": {"next_cursor": ""}},
    )
    with patch.object(fastly_client, "fastly", f), patch("time.sleep"):
        out = list(fetch_verified_bots_paged("key", "ws1", "-1d"))

    assert [(len(recs), ts, raw) for recs, ts, raw in out] == [(1, "2026-10-01T00:00:00Z", 2), (0, None, 0)]
    assert out[0][0][0]["bot_name"] == "Googlebot"
    paths = [c.args[1] for c in f.call_args_list]
    assert paths[0].startswith("/ngwaf/v1/workspaces/ws1/requests?q=tag%3AVERIFIED-BOT%20from%3A")
    assert paths[1].endswith("&cursor=c1")


def test_get_active_version_returns_active_number():
    fake_versions = [
        {"number": 1, "active": False},
        {"number": 7, "active": True},
        {"number": 3, "active": False},
    ]
    with patch("backend.core.fastly.client.fastly", return_value=fake_versions):
        assert service.get_active_version("svc-1", "tkn") == 7


def test_get_active_version_returns_none_when_no_active():
    """Service exists but no version is active (between deploys) →
    None. Pinned because raising would block re-provisioning and the
    wizard relies on this distinction to render a "configure first"
    state."""
    with patch("backend.core.fastly.client.fastly", return_value=[{"number": 1, "active": False}]):
        assert service.get_active_version("svc-1", "tkn") is None


def test_get_active_version_returns_none_on_api_error():
    """RuntimeError (401, 404, network) → None. Pinned because the
    teardown path calls this on best-effort basis; raising would
    leave half-provisioned services dangling."""
    with patch("backend.core.fastly.client.fastly", side_effect=RuntimeError("401")):
        assert service.get_active_version("svc-1", "tkn") is None


def test_get_active_version_returns_first_active_when_multiple():
    """If two versions are flagged active (data corruption), the
    first wins. Pinned to lock the precedence — flipping it would
    cause the wizard to read from the wrong version."""
    fake = [{"number": 5, "active": True}, {"number": 9, "active": True}]
    with patch("backend.core.fastly.client.fastly", return_value=fake):
        assert service.get_active_version("svc-1", "tkn") == 5


def test_get_generated_vcl_returns_content():
    """generated_vcl returns JSON {"content": "<vcl>"} — the wrapper unwraps
    the content string. Pinned because the proactive rate-limit detector reads
    the account-level ``ratelimit_opt_in`` pragma out of this body."""
    vcl = "sub vcl_recv {\n  pragma optional_param ratelimit_opt_in true;\n}\n"
    with patch("backend.core.fastly.client.fastly", return_value={"content": vcl, "version": 5}):
        assert service.get_generated_vcl("svc-1", 5, "tkn") == vcl


def test_get_generated_vcl_pins_endpoint_path():
    calls = []

    def fake(method, path, **kwargs):
        calls.append((method, path))
        return {"content": "x"}

    with patch("backend.core.fastly.client.fastly", side_effect=fake):
        service.get_generated_vcl("svc-9", 42, "tkn")
    assert calls == [("GET", "/service/svc-9/version/42/generated_vcl")]


def test_get_generated_vcl_returns_none_on_api_error():
    """RuntimeError (Compute/wasm services 404 here, plus 401/network) → None.
    The detector treats None as 'undetermined' and falls through."""
    with patch("backend.core.fastly.client.fastly", side_effect=RuntimeError("404")):
        assert service.get_generated_vcl("svc-1", 1, "tkn") is None


def test_get_generated_vcl_returns_none_on_empty_or_nondict():
    with patch("backend.core.fastly.client.fastly", return_value={"content": ""}):
        assert service.get_generated_vcl("svc-1", 1, "tkn") is None
    with patch("backend.core.fastly.client.fastly", return_value={}):
        assert service.get_generated_vcl("svc-1", 1, "tkn") is None
    with patch("backend.core.fastly.client.fastly", return_value="not-a-dict"):
        assert service.get_generated_vcl("svc-1", 1, "tkn") is None


def test_find_service_by_name_returns_match():
    services = [
        {"id": "svc-a", "name": "Production"},
        {"id": "svc-b", "name": "Staging"},
    ]
    with patch("backend.core.fastly.client.fastly", return_value=services):
        assert service.find_service_by_name("Staging", "tkn")["id"] == "svc-b"


def test_find_service_by_name_returns_none_for_unknown():
    with patch("backend.core.fastly.client.fastly", return_value=[]):
        assert service.find_service_by_name("ghost", "tkn") is None


def test_find_service_by_name_returns_none_on_error():
    with patch("backend.core.fastly.client.fastly", side_effect=RuntimeError("403")):
        assert service.find_service_by_name("anything", "tkn") is None


def test_find_condition_iterates_and_matches_by_name():
    conditions = [
        {"name": "Cond-A", "statement": 'req.url == "/"'},
        {"name": "Cond-B", "statement": 'req.method == "POST"'},
    ]
    with patch("backend.core.fastly.client.fastly", return_value=conditions):
        out = service.find_condition("Cond-B", "svc-1", 5, "tkn")
    assert out["statement"] == 'req.method == "POST"'


def test_find_condition_returns_none_when_no_match():
    with patch("backend.core.fastly.client.fastly", return_value=[]):
        assert service.find_condition("absent", "svc-1", 5, "tkn") is None


def test_ensure_condition_creates_when_absent():
    """No existing condition → POST. Pinned because a regression that
    sent PUT on a missing condition would 404 instead of creating."""
    calls: list = []

    def _spy(method, path, payload=None, token=None, **kwargs):
        calls.append((method, path, payload))
        if method == "GET":
            return []
        return {"id": "new"}

    with patch("backend.core.fastly.client.fastly", side_effect=_spy):
        service.ensure_condition("My Cond", 'req.url ~ "/"', "REQUEST", "svc-1", 5, "tkn")

    methods = [c[0] for c in calls]
    assert "POST" in methods
    assert "PUT" not in methods


def test_ensure_condition_noops_when_statement_and_type_match():
    """If the existing condition has the same statement AND type, no
    write. Pinned because re-saving an unchanged condition increments
    the Fastly version number for nothing."""
    existing = {"name": "X", "statement": "S", "type": "REQUEST"}
    calls: list = []

    def _spy(method, path, payload=None, token=None, **kwargs):
        calls.append(method)
        return [existing]

    with patch("backend.core.fastly.client.fastly", side_effect=_spy):
        out = service.ensure_condition("X", "S", "REQUEST", "svc-1", 5, "tkn")

    assert out == existing
    assert calls.count("POST") == 0
    assert calls.count("PUT") == 0


def test_ensure_condition_updates_when_statement_changes():
    """Existing condition + different statement → PUT to update.
    Pinned because re-creating (POST) instead would fail with a
    name-conflict 400."""
    existing = {"name": "X", "statement": "OLD", "type": "REQUEST"}
    calls: list = []

    def _spy(method, path, payload=None, token=None, **kwargs):
        calls.append((method, path))
        if method == "GET":
            return [existing]
        return {"id": "updated"}

    with patch("backend.core.fastly.client.fastly", side_effect=_spy):
        service.ensure_condition("X", "NEW", "REQUEST", "svc-1", 5, "tkn")

    put_calls = [c for c in calls if c[0] == "PUT"]
    assert len(put_calls) == 1


def test_ensure_condition_url_encodes_condition_name():
    """Condition names can contain ``/`` and ``%`` — those must be
    URL-encoded in the PUT path or the request routes to the wrong
    resource (or 404s). Pinned to prevent naming-edge regressions."""
    existing = {"name": "Path / With % Spaces", "statement": "S", "type": "REQ"}
    calls: list = []

    def _spy(method, path, payload=None, token=None, **kwargs):
        calls.append((method, path))
        if method == "GET":
            return [existing]
        return {}

    with patch("backend.core.fastly.client.fastly", side_effect=_spy):
        service.ensure_condition("Path / With % Spaces", "NEW", "REQ", "svc-1", 5, "tkn")

    put_path = next(c[1] for c in calls if c[0] == "PUT")
    assert "Path%20%2F%20With%20%25%20Spaces" in put_path
    assert put_path.endswith("Path%20%2F%20With%20%25%20Spaces")


def test_list_log_endpoints_reads_only_fos():
    calls: list[str] = []

    def fake(method, path, **_kw):
        calls.append(path)
        assert "/logging/s3" not in path
        return [{"name": "native-logs"}, {"name": "rum-logs"}]

    with patch("backend.core.fastly.client.fastly", side_effect=fake):
        assert service.list_log_endpoints("svc", 5, "tkn") == {
            "native-logs": "fos",
            "rum-logs": "fos",
        }
    assert calls == ["/service/svc/version/5/logging/fos"]


def test_list_log_endpoints_returns_empty_on_error():
    """RuntimeError → empty mapping. Pinned because the cron's
    teardown-detector reads this to know what to remove; a raise
    would abort the whole teardown."""
    with patch("backend.core.fastly.client.fastly", side_effect=RuntimeError("404")):
        assert service.list_log_endpoints("svc", 5, "tkn") == {}


@pytest.mark.parametrize(
    ("token_info", "extra", "allowed"),
    [
        ({"user_id": "u1"}, {"/current_user": {"role": "superuser", "limit_services": True}}, True),
        ({"user_id": "u1"}, {"/current_user": {"role": "engineer", "limit_services": False}}, True),
        ({"user_id": "u1"}, {"/current_user": {"role": "engineer", "limit_services": True}}, False),
        ({"user_id": "u1"}, {"/current_user": {"role": "user", "limit_services": False}}, False),
        ({"id": "tok1", "role": "engineer"}, {}, True),
        ({"id": "tok1"}, {"/automation-tokens/tok1": {"role": "superuser"}}, True),
        ({"id": "tok1"}, {"/automation-tokens/tok1": {"role": "user"}}, False),
    ],
)
def test_logging_endpoint_role_error(token_info, extra, allowed):
    responses = {"/tokens/self": token_info, **extra}

    def fake(method, path, **_kw):
        assert method == "GET"
        return responses[path]

    with patch("backend.core.fastly.client.fastly", side_effect=fake):
        error = service.logging_endpoint_role_error("tkn")
    assert (error is None) is allowed
    if not allowed:
        assert "Engineer" in error and "Superuser" in error


def test_get_log_endpoint_reads_fos_without_s3_fallback():
    calls: list[str] = []

    def fake(method, path, **_kw):
        calls.append(path)
        assert "/logging/s3" not in path
        return {"name": "Fastly Log Analytics", "period": "60"}

    with patch("backend.core.fastly.client.fastly", side_effect=fake):
        assert service.get_log_endpoint("svc", 5, "Fastly Log Analytics", "tkn")["period"] == "60"
    assert calls == ["/service/svc/version/5/logging/fos/Fastly%20Log%20Analytics"]

    calls.clear()
    with (
        patch(
            "backend.core.fastly.client.fastly",
            side_effect=lambda _m, p, **_kw: (
                calls.append(p),
                (_ for _ in ()).throw(RuntimeError("HTTP 404: not found")),
            ),
        ),
        pytest.raises(RuntimeError, match="404"),
    ):
        service.get_log_endpoint("svc", 5, "Fastly Log Analytics", "tkn")
    assert calls == ["/service/svc/version/5/logging/fos/Fastly%20Log%20Analytics"]


def test_list_vcl_snippets_returns_names_list():
    fake = [{"name": "init"}, {"name": "recv"}]
    with patch("backend.core.fastly.client.fastly", return_value=fake):
        assert service.list_vcl_snippets("svc", 5, "tkn") == ["init", "recv"]


def test_list_vcl_snippets_returns_empty_on_error():
    with patch("backend.core.fastly.client.fastly", side_effect=RuntimeError("403")):
        assert service.list_vcl_snippets("svc", 5, "tkn") == []


def test_ensure_vcl_snippet_creates_when_absent():
    calls: list = []

    def _spy(method, path, payload=None, token=None, **kwargs):
        calls.append((method, path, payload))
        if method == "GET":
            return []
        return {"id": "snip-new"}

    with patch("backend.core.fastly.client.fastly", side_effect=_spy):
        service.ensure_vcl_snippet("my-snip", "init", "set req.x = 1;", 100, "svc", 5, "tkn")

    methods = [c[0] for c in calls]
    assert "POST" in methods
    post_payload = next(c[2] for c in calls if c[0] == "POST")
    assert post_payload["dynamic"] == 0


def test_ensure_vcl_snippet_noops_when_all_fields_match():
    """A snippet that already exists with the same type, content,
    AND priority → return existing, no write. Pinned because
    re-saving bumps the Fastly service version, polluting the
    change history with no-op deploys."""
    existing = {"name": "x", "type": "init", "content": "C", "priority": 100, "id": "old"}
    calls: list = []

    def _spy(method, path, payload=None, token=None, **kwargs):
        calls.append(method)
        return [existing]

    with patch("backend.core.fastly.client.fastly", side_effect=_spy):
        out = service.ensure_vcl_snippet("x", "init", "C", 100, "svc", 5, "tkn")

    assert out == existing
    assert calls.count("POST") == 0
    assert calls.count("PUT") == 0


def test_ensure_vcl_snippet_updates_when_content_changes():
    """Differing content → PUT update. Pinned because the most common
    re-provision case is "VCL changed" and POST instead of PUT would
    fail with a name-conflict 400."""
    existing = {"name": "x", "type": "init", "content": "OLD", "priority": 100, "id": "old"}
    calls: list = []

    def _spy(method, path, payload=None, token=None, **kwargs):
        calls.append((method, path))
        if method == "GET":
            return [existing]
        return {}

    with patch("backend.core.fastly.client.fastly", side_effect=_spy):
        service.ensure_vcl_snippet("x", "init", "NEW", 100, "svc", 5, "tkn")

    put_calls = [c for c in calls if c[0] == "PUT"]
    assert len(put_calls) == 1


def test_ensure_vcl_snippet_updates_when_priority_changes():
    existing = {"name": "x", "type": "init", "content": "C", "priority": 100, "id": "old"}
    calls: list = []

    def _spy(method, path, payload=None, token=None, **kwargs):
        calls.append(method)
        if method == "GET":
            return [existing]
        return {}

    with patch("backend.core.fastly.client.fastly", side_effect=_spy):
        service.ensure_vcl_snippet("x", "init", "C", 200, "svc", 5, "tkn")

    assert "PUT" in calls


def test_ensure_vcl_snippet_url_encodes_snippet_name():
    existing = {"name": "edge / case", "type": "init", "content": "OLD", "priority": 100, "id": "x"}
    calls: list = []

    def _spy(method, path, payload=None, token=None, **kwargs):
        calls.append((method, path))
        if method == "GET":
            return [existing]
        return {}

    with patch("backend.core.fastly.client.fastly", side_effect=_spy):
        service.ensure_vcl_snippet("edge / case", "init", "NEW", 100, "svc", 5, "tkn")

    put_path = next(c[1] for c in calls if c[0] == "PUT")
    assert "edge%20%2F%20case" in put_path


def test_ensure_vcl_snippet_creates_on_get_failure():
    """If the GET fails (404, network), fall through to the POST
    create. Pinned because a transient GET error shouldn't lock us
    out of provisioning."""
    calls: list = []

    def _spy(method, path, payload=None, token=None, **kwargs):
        calls.append(method)
        if method == "GET":
            raise RuntimeError("404")
        return {"id": "new"}

    with patch("backend.core.fastly.client.fastly", side_effect=_spy):
        service.ensure_vcl_snippet("x", "init", "C", 100, "svc", 5, "tkn")

    assert "POST" in calls


import asyncio

import pytest

from backend.core.realtime import error_tick_payload, gap_tick_payload, transform_rt_response


@pytest.mark.no_postgres
class TestTransformRtResponse:
    def test_undefined_ratios_are_not_zero_or_perfect_hits(self):
        tick = transform_rt_response(
            {
                "Data": [
                    {
                        "aggregated": {"requests": 2, "hits": 2, "shield_hit_requests": 0, "shield_miss_requests": 0},
                        "datacenter": {"SJC": {"requests": 2, "hits": 0, "miss": 0}},
                    }
                ]
            }
        )
        assert tick["data"]["cache_hit_ratio"] is None
        assert tick["data"]["shield_hit_ratio"] is None
        assert tick["data"]["top_pops"][0]["hit_ratio"] is None
        assert tick["data"]["error_rate"] is None
        assert tick["data"].get("degraded_pops") is None
        assert tick["data"].get("status_breakdown") is None
        assert tick["data"].get("waf_blocked") is None
        misses = transform_rt_response({"Data": [{"aggregated": {"requests": 1, "hits": 0, "miss": 1}}]})
        assert misses["data"]["cache_hit_ratio"] == 0
        assert gap_tick_payload()["data"]["cache_hit_ratio"] is None
        assert error_tick_payload()["data"]["cache_hit_ratio"] is None

    def test_basic_aggregation(self):
        rt = {
            "Data": [
                {
                    "aggregated": {
                        "requests": 100,
                        "status_2xx": 90,
                        "status_4xx": 7,
                        "status_5xx": 3,
                        "hits": 80,
                        "miss": 20,
                        "pass": 0,
                        "synth": 0,
                        "resp_body_bytes": 1_000_000,
                        "resp_header_bytes": 10_000,
                        "shield": 10,
                        "shield_hit_requests": 6,
                        "shield_miss_requests": 2,
                        "shield_resp_body_bytes": 200_000,
                        "shield_resp_header_bytes": 2000,
                        "bereq_header_bytes": 5000,
                        "bereq_body_bytes": 0,
                        "waf_blocked": 1,
                        "waf_logged": 2,
                        "waf_passed": 97,
                    }
                }
            ],
            "Timestamp": 1720000000,
            "AggregateDelay": 3,
        }
        tick = transform_rt_response(rt)

        assert tick["event"] == "metrics_tick"
        assert tick["event_schema_version"] == 2
        assert tick["status"] == "ok"
        assert tick["aggregate_delay"] == 3

        data = tick["data"]
        assert data["requests_per_second"] == 100.0
        assert data["error_rate"] == pytest.approx(0.1, abs=0.001)
        assert data["cache_hit_ratio"] == pytest.approx(0.8, abs=0.001)
        assert data["bandwidth_mbps"] > 0
        assert "status_4xx" in data["status_breakdown"]
        assert "status_5xx" in data["status_breakdown"]
        assert data["estimated_cost_usd"] >= 0
        assert data["total_requests"] == 100
        assert data["total_hits"] == 80
        assert data["total_miss"] == 20
        assert data["total_pass"] == 0
        assert data["total_errors"] == 10
        assert data["origin_requests_per_second"] == 20.0
        assert data["shield_hit_ratio"] == pytest.approx(0.75, abs=0.001)
        assert data["waf_blocked"] == 1
        assert data["waf_logged"] == 2
        assert data["pop_count"] == 0

    def test_multiple_data_points(self):
        rt = {
            "Data": [
                {
                    "aggregated": {
                        "requests": 50,
                        "hits": 40,
                        "miss": 10,
                        "resp_body_bytes": 500_000,
                        "resp_header_bytes": 5000,
                    }
                },
                {
                    "aggregated": {
                        "requests": 50,
                        "hits": 40,
                        "miss": 10,
                        "resp_body_bytes": 500_000,
                        "resp_header_bytes": 5000,
                    }
                },
            ],
            "Timestamp": 1720000001,
        }
        tick = transform_rt_response(rt)
        data = tick["data"]
        assert data["requests_per_second"] == 50.0
        assert data["cache_hit_ratio"] == pytest.approx(0.8, abs=0.001)

    def test_empty_data_array(self):
        tick = transform_rt_response({"Data": [], "Timestamp": 0})
        data = tick["data"]
        assert data["requests_per_second"] is None
        assert data["error_rate"] is None
        assert data["cache_hit_ratio"] is None
        assert data["bandwidth_mbps"] is None

    def test_missing_data_key(self):
        tick = transform_rt_response({"Timestamp": 0})
        assert tick["data"]["requests_per_second"] is None

    def test_datacenter_format(self):
        rt = {
            "Data": [
                {
                    "datacenter": {
                        "SJC": {
                            "requests": 200,
                            "status_5xx": 0,
                            "hits": 180,
                            "miss": 20,
                            "resp_body_bytes": 2_000_000,
                            "resp_header_bytes": 20_000,
                        },
                        "DCA": {
                            "requests": 100,
                            "status_5xx": 10,
                            "hits": 60,
                            "miss": 20,
                            "resp_body_bytes": 1_000_000,
                            "resp_header_bytes": 10_000,
                        },
                    }
                }
            ],
            "Timestamp": 1720000002,
        }
        tick = transform_rt_response(rt)
        data = tick["data"]
        assert data["pop_count"] == 2
        assert "DCA" in data["degraded_pops"]
        assert "SJC" not in data["degraded_pops"]
        assert {p["name"]: p["hit_ratio"] for p in data["top_pops"]} == {"SJC": 0.9, "DCA": 0.75}


@pytest.mark.no_postgres
class TestErrorTickPayload:
    def test_no_last_good(self):
        tick = error_tick_payload()
        assert tick["status"] == "rt_down"
        assert tick["data"]["requests_per_second"] is None

    def test_with_last_good(self):
        last_good = {
            "data": {
                "requests_per_second": 42,
                "error_rate": 0.01,
                "cache_hit_ratio": 0.95,
                "bandwidth_mbps": 1.5,
                "status_breakdown": {},
                "estimated_cost_usd": 0.001,
            }
        }
        tick = error_tick_payload(last_good)
        assert tick["status"] == "rt_down"
        assert tick["data"]["requests_per_second"] == 42


def _test_mock_rt_response() -> dict:
    return {
        "Data": [
            {
                "aggregated": {
                    "requests": 150,
                    "status_2xx": 140,
                    "status_3xx": 5,
                    "status_4xx": 3,
                    "status_5xx": 2,
                    "hits": 120,
                    "miss": 30,
                    "pass": 0,
                    "synth": 0,
                    "resp_body_bytes": 5_000_000,
                    "resp_header_bytes": 50_000,
                    "shield": 10,
                    "shield_resp_body_bytes": 2_000_000,
                    "shield_resp_header_bytes": 20_000,
                    "bereq_header_bytes": 10_000,
                    "bereq_body_bytes": 0,
                    "waf_blocked": 1,
                    "waf_logged": 2,
                    "waf_passed": 147,
                    "origin_offload": 0.78,
                    "hit_time": 0.001,
                    "miss_time": 0.045,
                    "pass_time": 0.032,
                    "http2": 95,
                    "http3": 40,
                    "ipv6": 20,
                    "tls_v12": 15,
                    "tls_v13": 120,
                    "status_200": 130,
                    "status_204": 5,
                    "status_301": 3,
                    "status_304": 2,
                    "status_404": 2,
                    "status_503": 1,
                    "object_size_10k": 45,
                    "object_size_100k": 50,
                    "object_size_1m": 25,
                    "origin_fetches": 15,
                    "origin_revalidations": 8,
                    "origin_cache_fetches": 5,
                    "shield_hit_requests": 8,
                    "shield_miss_requests": 2,
                    "shield_revalidations": 3,
                    "shield_fetch_body_bytes": 500_000,
                    "request_collapse_usable_count": 12,
                    "request_collapse_unusable_count": 3,
                    "segblock_origin_fetches": 2,
                    "segblock_shield_fetches": 1,
                    "bot_challenge_starts": 5,
                    "bot_challenges_issued": 4,
                    "bot_challenges_succeeded": 3,
                    "bot_challenges_failed": 1,
                    "bot_edge_requests_detected_count": 8,
                    "bot_edge_requests_verified_count": 2,
                    "bot_edge_requests_ai_crawler_count": 1,
                    "compute_execution_time_ms": 12.5,
                    "compute_request_time_ms": 18.3,
                    "compute_ram_used": 4_200_000,
                    "compute_bereq_errors": 0,
                    "compute_guest_errors": 0,
                    "restarts": 0,
                    "recv_sub_count": 150,
                    "recv_sub_time": 2_000_000,
                    "fetch_sub_count": 30,
                    "fetch_sub_time": 45_000_000,
                    "deliver_sub_count": 150,
                    "deliver_sub_time": 1_000_000,
                    "error_sub_count": 2,
                    "error_sub_time": 1_000_000,
                    "miss_histogram": {"10": 5, "20": 8, "30": 6, "60": 4, "120": 3, "250": 2},
                },
                "datacenter": {
                    "SJC": {
                        "requests": 80,
                        "status_5xx": 1,
                        "hits": 65,
                        "miss": 15,
                    },
                    "DCA": {
                        "requests": 70,
                        "status_5xx": 1,
                        "hits": 55,
                        "miss": 15,
                    },
                },
            }
        ],
        "Timestamp": 1720000000,
        "AggregateDelay": 3,
    }


@pytest.mark.no_postgres
def test_mock_rt_response_valid_shape():
    rt = _test_mock_rt_response()
    assert "Data" in rt
    assert "Timestamp" in rt
    assert len(rt["Data"]) > 0

    tick = transform_rt_response(rt)
    assert tick["status"] == "ok"
    assert tick["data"]["requests_per_second"] > 0
    assert tick["data"]["vcl_recv_time_ms"] == 2.0
    assert tick["data"]["vcl_fetch_time_ms"] == 45.0
    assert tick["data"]["vcl_deliver_time_ms"] == 1.0
    assert tick["data"]["vcl_error_time_ms"] == 1.0


def test_poller_fetch_without_credentials_skips_network(monkeypatch):
    import backend.core.realtime as poller_mod
    from backend import config as config_mod

    monkeypatch.setattr(config_mod, "get_fastly_api_key", lambda service_id: None)
    monkeypatch.setattr(config_mod, "get_fastly_logging_service_id", lambda service_id: None)

    class _NoNetworkSession:
        headers: dict[str, str] = {}

        def get(self, *args, **kwargs):
            raise AssertionError("fetch with no credentials attempted network I/O")

    rt = poller_mod.RealtimePoller()._fetch_realtime(_NoNetworkSession(), "svc", 0)

    assert rt is None


@pytest.mark.asyncio
async def test_poller_starts_and_suspends(monkeypatch):
    import backend.core.realtime as poller_mod
    from backend.core.realtime import RealtimeMetricsPublisher

    monkeypatch.setattr("backend.config.SSE_BACKPLANE", "memory")
    test_publisher = RealtimeMetricsPublisher()
    test_publisher.bind_loop(asyncio.get_running_loop())
    monkeypatch.setattr(poller_mod, "publisher", test_publisher)
    monkeypatch.setattr(poller_mod, "POLL_INTERVAL", 0)

    fetch_count = 0

    def _fake_fetch(self, session, service_id, cursor):
        nonlocal fetch_count
        fetch_count += 1
        return _test_mock_rt_response()

    monkeypatch.setattr(poller_mod.RealtimePoller, "_fetch_realtime", _fake_fetch)

    p = poller_mod.RealtimePoller()
    p.ensure_polling("test-svc")

    state = p._services.get("test-svc")
    assert state is not None
    for _ in range(100):
        await asyncio.sleep(0.05)
        if state.thread is None or not state.thread.is_alive():
            break
    assert state.thread is None or not state.thread.is_alive()
    assert fetch_count >= 1


async def _drain(sub_iter):
    try:
        async for _ in sub_iter:
            pass
    except asyncio.CancelledError:
        pass


@pytest.mark.asyncio
async def test_cursor_advances(monkeypatch):
    import threading

    import backend.core.realtime as poller_mod
    from backend.core.realtime import RealtimeMetricsPublisher

    monkeypatch.setattr("backend.config.SSE_BACKPLANE", "memory")
    test_publisher = RealtimeMetricsPublisher()
    test_publisher.bind_loop(asyncio.get_running_loop())
    monkeypatch.setattr(poller_mod, "publisher", test_publisher)
    monkeypatch.setattr(poller_mod, "POLL_INTERVAL", 0)

    cursors_seen: list[int] = []
    got_two = threading.Event()

    def _fake_fetch(self, session, service_id, cursor):
        cursors_seen.append(cursor)
        resp = _test_mock_rt_response()
        resp["Timestamp"] = 1720000000 + len(cursors_seen)
        if len(cursors_seen) >= 2:
            got_two.set()
        return resp

    monkeypatch.setattr(poller_mod.RealtimePoller, "_fetch_realtime", _fake_fetch)

    p = poller_mod.RealtimePoller()

    sub_iter = test_publisher.subscribe("test-svc")
    drain_task = asyncio.ensure_future(_drain(sub_iter))
    # Yield so the drain coroutine enters `async for` and registers the
    # subscriber queue — otherwise the thread starts and sees
    # subscriber_count=0 before the event loop has a tick.
    await asyncio.sleep(0)

    p.ensure_polling("test-svc")

    # Wait for the thread to poll at least twice without blocking the
    # asyncio loop (publish uses call_soon_threadsafe, which needs the
    # loop to be running for the drain subscriber to consume ticks and
    # keep subscriber_count > 0).
    await asyncio.get_running_loop().run_in_executor(None, got_two.wait, 2.0)

    drain_task.cancel()
    try:
        await drain_task
    except (asyncio.CancelledError, StopAsyncIteration):
        pass

    assert len(cursors_seen) >= 2
    assert cursors_seen[0] == 0
    assert cursors_seen[1] > 0


@pytest.mark.asyncio
async def test_poller_resets_cursor_clears_history_and_emits_per_second_ticks(monkeypatch):
    import backend.core.realtime as poller_mod
    from backend.core.realtime import RealtimeMetricsPublisher

    monkeypatch.setattr("backend.config.SSE_BACKPLANE", "memory")
    test_publisher = RealtimeMetricsPublisher(history_ttl_seconds=0.1)
    test_publisher.bind_loop(asyncio.get_running_loop())
    monkeypatch.setattr(poller_mod, "publisher", test_publisher)
    monkeypatch.setattr(poller_mod, "POLL_INTERVAL", 0)

    def _pt(reqs: int) -> dict:
        return {
            "aggregated": {
                "requests": reqs,
                "hits": reqs - 1,
                "miss": 1,
                "pass": 0,
                "status_2xx": reqs,
                "resp_body_bytes": reqs * 100,
                "resp_header_bytes": 0,
            },
            "datacenter": {"SJC": {"requests": reqs, "status_5xx": 0, "hits": reqs - 1, "miss": 1}},
        }

    # First session: 1 backfill point, then suspends when subscriber leaves
    call_n = 0

    def _fake_fetch(self, session, service_id, cursor):
        import time as _time

        nonlocal call_n
        call_n += 1
        if call_n == 1:
            return {"Timestamp": 1720000100, "AggregateDelay": 2, "Data": [_pt(5)]}
        if call_n == 2:
            # Multi-second batch on non-zero cursor (cursor != 0) must still emit per-second ticks!
            return {"Timestamp": 1720000103, "AggregateDelay": 4, "Data": [_pt(10), _pt(20), _pt(30)]}
        _time.sleep(0.02)
        return {"Timestamp": 1720000104, "AggregateDelay": 1, "Data": [_pt(7)]}

    monkeypatch.setattr(poller_mod.RealtimePoller, "_fetch_realtime", _fake_fetch)

    p = poller_mod.RealtimePoller()
    emitted: list[dict] = []
    sub_iter = test_publisher.subscribe("svc-multi")

    async def _collect():
        async for item in sub_iter:
            emitted.append(item)

    collect_task = asyncio.ensure_future(_collect())
    await asyncio.sleep(0)
    p.ensure_polling("svc-multi")
    for _ in range(100):
        await asyncio.sleep(0.02)
        if call_n >= 2 and len(emitted) >= 4:
            break
    collect_task.cancel()
    try:
        await collect_task
    except (asyncio.CancelledError, StopAsyncIteration):
        pass

    # Multi-second batch [10, 20, 30] MUST have emitted 3 individual per-second ticks, NEVER a summed 60-req tick!
    rps_values = [t["data"]["total_requests"] for t in emitted]
    assert 60 not in rps_values
    assert [5, 10, 20, 30] == rps_values[:4]

    # Wait for poller to suspend on idle: must reset cursor=0 and clear replay history
    state = p._services["svc-multi"]
    for _ in range(100):
        await asyncio.sleep(0.02)
        if state.thread is None:
            break
    assert state.thread is None
    assert state.cursor == 0
    assert test_publisher.get_recent_ticks("svc-multi") == []


def test_realtime_publisher_expires_stale_history(monkeypatch):
    from backend.core.realtime import RealtimeMetricsPublisher

    now_mono = [100.0]
    monkeypatch.setattr("backend.core.realtime.time.monotonic", lambda: now_mono[0])

    pub = RealtimeMetricsPublisher(history_ttl_seconds=15.0)
    pub.publish("svc-ttl", {"timestamp": "2026-12-15T20:00:00+00:00", "data": {"requests_per_second": 5.0}})
    assert len(pub.get_recent_ticks("svc-ttl")) == 1

    now_mono[0] = 120.0
    assert pub.get_recent_ticks("svc-ttl") == []


@pytest.mark.asyncio
async def test_poller_keeps_history_during_idle_grace_before_suspending(monkeypatch):
    import backend.core.realtime as poller_mod
    from backend.core.realtime import RealtimeMetricsPublisher

    monkeypatch.setattr("backend.config.SSE_BACKPLANE", "memory")
    test_publisher = RealtimeMetricsPublisher(history_ttl_seconds=60.0)
    test_publisher.bind_loop(asyncio.get_running_loop())
    monkeypatch.setattr(poller_mod, "publisher", test_publisher)
    monkeypatch.setattr(poller_mod, "POLL_INTERVAL", 0)
    monkeypatch.setattr(poller_mod, "IDLE_GRACE_CYCLES", 3)

    history_counts: list[int] = []

    def _fake_fetch(self, session, service_id, cursor):
        history_counts.append(len(test_publisher.get_recent_ticks(service_id)))
        return _test_mock_rt_response()

    monkeypatch.setattr(poller_mod.RealtimePoller, "_fetch_realtime", _fake_fetch)

    p = poller_mod.RealtimePoller()
    p.ensure_polling("grace-svc")
    state = p._services["grace-svc"]
    for _ in range(100):
        await asyncio.sleep(0.02)
        if state.thread is None:
            break
    assert state.thread is None
    assert len(history_counts) == 3
    assert history_counts[1] >= 1 and history_counts[2] >= 1
    assert test_publisher.get_recent_ticks("grace-svc") == []


FULL_AGG = {
    "requests": 1000,
    "hits": 800,
    "miss": 150,
    "pass": 40,
    "synth": 10,
    "status_1xx": 0,
    "status_2xx": 900,
    "status_3xx": 50,
    "status_4xx": 30,
    "status_5xx": 20,
    "resp_body_bytes": 5000000,
    "resp_header_bytes": 50000,
    "bereq_header_bytes": 10000,
    "bereq_body_bytes": 1000,
    "shield": 200,
    "shield_resp_body_bytes": 1000000,
    "shield_resp_header_bytes": 10000,
    "waf_blocked": 5,
    "waf_logged": 3,
    "waf_passed": 992,
    "origin_offload": 0.85,
    "hit_time": 0.001,
    "miss_time": 0.15,
    "pass_time": 0.08,
    "http2": 600,
    "http3": 300,
    "ipv6": 150,
    "tls_v12": 200,
    "tls_v13": 800,
    "ddos_action_blackhole": 2,
    "ddos_action_tarpit": 1,
    "ddos_action_close": 3,
    "ddos_action_downgrade": 0,
    "ddos_protection_requests_detect_count": 10,
    "ddos_protection_requests_mitigate_count": 6,
    "status_200": 850,
    "status_204": 50,
    "status_301": 20,
    "status_302": 15,
    "status_304": 15,
    "status_400": 10,
    "status_401": 5,
    "status_403": 8,
    "status_404": 5,
    "status_429": 2,
    "status_500": 8,
    "status_502": 5,
    "status_503": 4,
    "status_504": 3,
    "object_size_1k": 100,
    "object_size_10k": 300,
    "object_size_100k": 250,
    "object_size_1m": 200,
    "object_size_10m": 100,
    "object_size_100m": 30,
    "object_size_1g": 5,
    "object_size_other": 15,
    "origin_fetches": 160,
    "origin_revalidations": 40,
    "origin_cache_fetches": 20,
    "shield_hit_requests": 180,
    "shield_miss_requests": 20,
    "shield_revalidations": 10,
    "shield_fetch_body_bytes": 500000,
    "request_collapse_usable_count": 50,
    "request_collapse_unusable_count": 5,
}

RT_RESPONSE = {
    "Data": [{"aggregated": FULL_AGG, "datacenter": {}}],
    "Timestamp": 1720000000,
    "AggregateDelay": 7,
}


@pytest.mark.no_postgres
def test_new_fields_extracted():
    result = transform_rt_response(RT_RESPONSE)
    d = result["data"]

    assert d["origin_offload"] == 0.85

    assert d["hit_latency_ms"] == 1.0
    assert d["miss_latency_ms"] == 150.0
    assert d["pass_latency_ms"] == 80.0

    assert d["http2"] == 600
    assert d["http3"] == 300
    assert d["ipv6"] == 150
    assert d["tls_v12"] == 200
    assert d["tls_v13"] == 800

    assert d["h2_pct"] == 60.0
    assert d["h3_pct"] == 30.0
    assert d["ipv6_pct"] == 15.0
    assert d["tls12_pct"] == 20.0
    assert d["tls13_pct"] == 80.0

    assert d["ddos_action_blackhole"] == 2
    assert d["ddos_action_tarpit"] == 1
    assert d["ddos_action_close"] == 3
    assert d["ddos_action_downgrade"] == 0
    assert d["ddos_detect"] == 10
    assert d["ddos_mitigate"] == 6

    assert d["status_detail"]["200"] == 850
    assert d["status_detail"]["204"] == 50
    assert d["status_detail"]["301"] == 20
    assert d["status_detail"]["404"] == 5
    assert d["status_detail"]["503"] == 4

    assert d["object_size_distribution"]["1k"] == 100
    assert d["object_size_distribution"]["10k"] == 300
    assert d["object_size_distribution"]["100k"] == 250
    assert d["object_size_distribution"]["1g"] == 5

    assert d["origin_fetches"] == 160
    assert d["origin_revalidations"] == 40
    assert d["origin_cache_fetches"] == 20

    assert d["shield_hit_requests"] == 180
    assert d["shield_miss_requests"] == 20
    assert d["shield_revalidations"] == 10
    assert d["shield_fetch_body_bytes"] == 500000

    assert d["request_collapse_usable"] == 50
    assert d["request_collapse_unusable"] == 5


@pytest.mark.no_postgres
def test_gap_tick_does_not_claim_measurements():
    gap = gap_tick_payload()
    d = gap["data"]

    assert d["requests_per_second"] is None
    assert all(value is None for value in d.values())


@pytest.mark.no_postgres
def test_missing_new_fields_are_not_measured_zeroes():
    minimal_agg = {
        "requests": 500,
        "hits": 400,
        "miss": 80,
        "pass": 15,
        "synth": 5,
        "status_1xx": 0,
        "status_2xx": 450,
        "status_3xx": 20,
        "status_4xx": 20,
        "status_5xx": 10,
        "resp_body_bytes": 2000000,
        "resp_header_bytes": 20000,
        "bereq_header_bytes": 5000,
        "bereq_body_bytes": 500,
        "shield": 100,
        "shield_resp_body_bytes": 500000,
        "shield_resp_header_bytes": 5000,
        "waf_blocked": 2,
        "waf_logged": 1,
        "waf_passed": 497,
    }
    rt = {
        "Data": [{"aggregated": minimal_agg, "datacenter": {}}],
        "Timestamp": 1720000000,
        "AggregateDelay": 5,
    }
    result = transform_rt_response(rt)
    d = result["data"]

    assert d["requests_per_second"] == 500
    assert d["waf_blocked"] == 2
    for key in (
        "origin_offload",
        "hit_latency_ms",
        "miss_latency_ms",
        "pass_latency_ms",
        "http2",
        "http3",
        "ipv6",
        "tls_v12",
        "tls_v13",
        "h2_pct",
        "h3_pct",
        "ipv6_pct",
        "tls12_pct",
        "tls13_pct",
        "ddos_action_blackhole",
        "ddos_action_tarpit",
        "ddos_action_close",
        "ddos_action_downgrade",
        "ddos_detect",
        "ddos_mitigate",
        "status_detail",
        "object_size_distribution",
        "origin_fetches",
        "origin_revalidations",
        "origin_cache_fetches",
        "shield_hit_requests",
        "shield_miss_requests",
        "shield_revalidations",
        "shield_fetch_body_bytes",
        "request_collapse_usable",
        "request_collapse_unusable",
    ):
        assert d.get(key) is None, key
    minimal_agg.update({"http2": 0, "ddos_action_blackhole": 0, "hit_time": 0})
    measured = transform_rt_response(rt)["data"]
    assert measured["h2_pct"] == 0
    assert measured["ddos_action_blackhole"] == 0
    assert measured["hit_latency_ms"] == 0


@pytest.mark.no_postgres
def test_multi_second_aggregation():
    agg1 = {
        "requests": 1000,
        "hits": 800,
        "miss": 150,
        "pass": 40,
        "synth": 10,
        "status_2xx": 900,
        "status_4xx": 30,
        "status_5xx": 20,
        "resp_body_bytes": 5000000,
        "resp_header_bytes": 50000,
        "bereq_header_bytes": 10000,
        "bereq_body_bytes": 1000,
        "shield": 200,
        "shield_resp_body_bytes": 1000000,
        "shield_resp_header_bytes": 10000,
        "waf_blocked": 5,
        "waf_logged": 3,
        "waf_passed": 992,
        "origin_offload": 0.90,
        "hit_time": 0.002,
        "miss_time": 0.10,
        "pass_time": 0.06,
        "http2": 600,
        "http3": 300,
        "ipv6": 100,
        "tls_v12": 200,
        "tls_v13": 800,
        "ddos_action_blackhole": 2,
        "ddos_action_tarpit": 1,
        "ddos_action_close": 3,
        "ddos_action_downgrade": 0,
        "ddos_protection_requests_detect_count": 10,
        "ddos_protection_requests_mitigate_count": 6,
        "status_200": 800,
        "status_404": 5,
        "object_size_1k": 100,
        "object_size_10k": 200,
        "origin_fetches": 100,
        "origin_revalidations": 30,
        "origin_cache_fetches": 10,
        "shield_hit_requests": 150,
        "shield_miss_requests": 30,
        "shield_revalidations": 5,
        "shield_fetch_body_bytes": 400000,
        "request_collapse_usable_count": 40,
        "request_collapse_unusable_count": 3,
    }
    agg2 = {
        "requests": 1000,
        "hits": 700,
        "miss": 200,
        "pass": 80,
        "synth": 20,
        "status_2xx": 850,
        "status_4xx": 50,
        "status_5xx": 30,
        "resp_body_bytes": 6000000,
        "resp_header_bytes": 60000,
        "bereq_header_bytes": 12000,
        "bereq_body_bytes": 2000,
        "shield": 180,
        "shield_resp_body_bytes": 900000,
        "shield_resp_header_bytes": 9000,
        "waf_blocked": 3,
        "waf_logged": 2,
        "waf_passed": 995,
        "origin_offload": 0.80,
        "hit_time": 0.004,
        "miss_time": 0.20,
        "pass_time": 0.10,
        "http2": 400,
        "http3": 200,
        "ipv6": 200,
        "tls_v12": 300,
        "tls_v13": 700,
        "ddos_action_blackhole": 1,
        "ddos_action_tarpit": 0,
        "ddos_action_close": 2,
        "ddos_action_downgrade": 1,
        "ddos_protection_requests_detect_count": 8,
        "ddos_protection_requests_mitigate_count": 4,
        "status_200": 750,
        "status_404": 10,
        "object_size_1k": 50,
        "object_size_10k": 300,
        "origin_fetches": 120,
        "origin_revalidations": 20,
        "origin_cache_fetches": 15,
        "shield_hit_requests": 130,
        "shield_miss_requests": 40,
        "shield_revalidations": 8,
        "shield_fetch_body_bytes": 600000,
        "request_collapse_usable_count": 30,
        "request_collapse_unusable_count": 7,
    }

    rt = {
        "Data": [
            {"aggregated": agg1, "datacenter": {}},
            {"aggregated": agg2, "datacenter": {}},
        ],
        "Timestamp": 1720000000,
        "AggregateDelay": 5,
    }
    result = transform_rt_response(rt)
    d = result["data"]

    assert d["http2"] == 1000
    assert d["http3"] == 500
    assert d["ipv6"] == 300
    assert d["tls_v12"] == 500
    assert d["tls_v13"] == 1500
    assert d["ddos_action_blackhole"] == 3
    assert d["ddos_action_tarpit"] == 1
    assert d["ddos_action_close"] == 5
    assert d["ddos_action_downgrade"] == 1
    assert d["ddos_detect"] == 18
    assert d["ddos_mitigate"] == 10
    assert d["origin_fetches"] == 220
    assert d["origin_revalidations"] == 50
    assert d["origin_cache_fetches"] == 25
    assert d["shield_hit_requests"] == 280
    assert d["shield_miss_requests"] == 70
    assert d["shield_revalidations"] == 13
    assert d["shield_fetch_body_bytes"] == 1000000
    assert d["request_collapse_usable"] == 70
    assert d["request_collapse_unusable"] == 10

    assert d["status_detail"]["200"] == 1550
    assert d["status_detail"]["404"] == 15

    assert d["object_size_distribution"]["1k"] == 150
    assert d["object_size_distribution"]["10k"] == 500

    assert d["hit_latency_ms"] == round((0.002 + 0.004) / 2 * 1000, 2)
    assert d["miss_latency_ms"] == round((0.10 + 0.20) / 2 * 1000, 2)
    assert d["pass_latency_ms"] == round((0.06 + 0.10) / 2 * 1000, 2)

    assert d["origin_offload"] == round((0.90 + 0.80) / 2, 4)

    assert d["h2_pct"] == 50.0
    assert d["h3_pct"] == 25.0
    assert d["ipv6_pct"] == 15.0
    assert d["tls12_pct"] == 25.0
    assert d["tls13_pct"] == 75.0


@pytest.mark.no_postgres
def test_shared_pure_endpoint_and_region_helpers():
    from backend.core.fastly import client as fastly_client

    assert fastly_client.API_BASE == "https://api.fastly.com"
    assert fastly_client.SHIELD_MAP["us-east-1"] == "iad-va-us"
    assert fastly_client.region_endpoint("eu-central-1") == "eu-central-1.object.fastlystorage.app"


@pytest.mark.no_postgres
@pytest.mark.parametrize(
    ("vcl", "expected"),
    [
        ("pragma optional_param ratelimit_opt_in true;", True),
        ("pragma optional_param ratelimit_opt_in\ttrue\n", True),
        ("pragma optional_param ratelimit_opt_in false;", False),
        ("pragma optional_param ratelimit_opt_in trueish;", False),
        ("sub vcl_recv {}\n", False),
        ("", False),
    ],
)
def test_vcl_has_rate_limiting_classifier(vcl, expected):
    from backend.core.fastly import client as fastly_client

    assert fastly_client.vcl_has_rate_limiting(vcl) is expected


@pytest.mark.no_postgres
def test_sigv4_local_vars_match_rendered_block_and_deconflict_helper():
    import re

    from backend.core.fastly import client as fastly_client

    block = fastly_client.render_vcl_sigv4_signing_block(condition='req.method == "GET"')
    declared = tuple(re.findall(r"declare local var\.([A-Za-z0-9_]+) STRING;", block))
    assert declared == fastly_client.SIGV4_LOCAL_VARS

    unmanaged = ["declare local var.fosAccessKey STRING;", "declare local var.scope STRING;"]
    updated, omitted = fastly_client.deconflict_vcl_local_vars(block, unmanaged)
    assert omitted == ("fosAccessKey", "scope")
    assert "# declare local var.fosAccessKey STRING; (omitted to prevent collision with unmanaged snippet)" in updated
    assert "# declare local var.scope STRING; (omitted to prevent collision with unmanaged snippet)" in updated
    assert "declare local var.fosSecretKey STRING;" in updated
    assert "declare local var.fosAccessKey STRING;" in block

    unchanged, omitted_none = fastly_client.deconflict_vcl_local_vars(block, [])
    assert unchanged == block
    assert omitted_none == ()

    custom_body = "declare local var.customVar STRING;"
    custom_updated, custom_omitted = fastly_client.deconflict_vcl_local_vars(
        custom_body,
        ["declare local var.customVar STRING;", "declare local var.absentVar STRING;"],
        ("customVar", "absentVar"),
    )
    assert custom_omitted == ("customVar", "absentVar")
    assert (
        custom_updated == "# declare local var.customVar STRING; (omitted to prevent collision with unmanaged snippet)"
    )
