from __future__ import annotations

import pytest

from backend import config as svcconfig

pytestmark = pytest.mark.no_postgres


@pytest.mark.parametrize(
    ("env", "expected"),
    [
        ({"VALKEY_URL": "redis://new:6379/0", "CELERY_BROKER_URL": "redis://old:6379/0"}, "redis://new:6379/0"),
        ({"CELERY_BROKER_URL": "redis://old:6379/0"}, "redis://old:6379/0"),
        ({"VALKEY_URL": " redis://new:6379/0 "}, "redis://new:6379/0"),
        ({}, ""),
    ],
)
def test_valkey_url_prefers_the_new_name_and_falls_back_to_celery_broker_url(monkeypatch, env, expected):
    for name in ("VALKEY_URL", "CELERY_BROKER_URL"):
        monkeypatch.delenv(name, raising=False)
    for name, value in env.items():
        monkeypatch.setenv(name, value)
    assert svcconfig.valkey_url() == expected
    assert svcconfig.valkey_url("redis://localhost:6379/0") == (expected or "redis://localhost:6379/0")


def test_sse_backplane_defaults_to_valkey_when_only_the_new_name_is_set(monkeypatch):
    monkeypatch.delenv("SSE_BACKPLANE", raising=False)
    monkeypatch.setattr(svcconfig, "VALKEY_URL", "redis://new:6379/0")
    assert svcconfig._default_sse_backplane() == "valkey"
    monkeypatch.setattr(svcconfig, "VALKEY_URL", "")
    assert svcconfig._default_sse_backplane() == "local"


def test_log_flusher_connects_to_valkey_url(monkeypatch):
    import redis

    from backend.utils.telemetry import log_flusher

    seen: list[str] = []
    monkeypatch.setattr(redis.Redis, "from_url", classmethod(lambda _cls, url, **_kw: seen.append(url) or object()))
    monkeypatch.setenv("VALKEY_URL", "redis://new:6379/0")
    monkeypatch.setenv("CELERY_BROKER_URL", "redis://old:6379/0")
    monkeypatch.setattr(log_flusher, "_sync_redis", None)
    log_flusher._get_sync_redis()
    monkeypatch.setattr(log_flusher, "_sync_redis", None)
    assert seen == ["redis://new:6379/0"]


def test_high_scale_worker_queue_falls_back_to_valkey_url_then_celery_broker_url():
    from backend.high_scale.archive.topology import _worker_queue_url

    dsn = "postgresql://meta"
    assert _worker_queue_url({"VALKEY_URL": "redis://new", "CELERY_BROKER_URL": "redis://old"}, dsn) == "redis://new"
    assert _worker_queue_url({"CELERY_BROKER_URL": "redis://old"}, dsn) == "redis://old"
    assert (
        _worker_queue_url({"HIGH_SCALE_WORKER_QUEUE_URL": "redis://q", "VALKEY_URL": "redis://new"}, dsn) == "redis://q"
    )
    assert _worker_queue_url({}, dsn) == dsn
