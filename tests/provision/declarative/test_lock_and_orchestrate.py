from __future__ import annotations

import os
import time
from pathlib import Path
from types import SimpleNamespace
from typing import Any
from unittest.mock import MagicMock

import pytest

from backend import config as svcconfig
from backend.provision.declarative import fastly_ops, orchestrate
from backend.provision.declarative.models import (
    DeclarativeComputeService,
    LockAcquisitionTimeout,
    LoggingEndpoint,
    ReconciliationResult,
    VCLSnippet,
)

pytestmark = pytest.mark.no_postgres

SID = "srv_cov"


@pytest.fixture
def isolated_configs(tmp_path: Path, monkeypatch: pytest.MonkeyPatch) -> Path:
    configs_dir = tmp_path / "configs"
    configs_dir.mkdir(exist_ok=True)
    monkeypatch.setattr("backend.config.CONFIGS_DIR", configs_dir)
    monkeypatch.chdir(tmp_path)
    store: dict[str, str] = {}

    def _save(sid: str, cfg: dict[str, Any]) -> None:
        import json

        store[sid] = json.dumps(cfg)

    def _load(sid: str) -> dict[str, Any] | None:
        import json

        raw = store.get(sid)
        return json.loads(raw) if raw is not None else None

    def _snap(sid: str, **_k: Any) -> str | None:
        return store.get(sid)

    def _restore(sid: str, raw: str) -> None:
        store[sid] = raw

    def _mutate(sid: str, fn: Any) -> dict[str, Any] | None:
        import json

        raw = store.get(sid)
        if raw is None:
            return None
        data = json.loads(raw)
        fn(data)
        store[sid] = json.dumps(data)
        return data

    monkeypatch.setattr(svcconfig, "save_config", _save)
    monkeypatch.setattr(svcconfig, "load_config", _load)
    monkeypatch.setattr(svcconfig, "snapshot_config", _snap)
    monkeypatch.setattr(svcconfig, "restore_config_snapshot", _restore)
    monkeypatch.setattr(svcconfig, "mutate_config", _mutate)
    return configs_dir


def test_active_version_cache_nests_hits_and_invalidates(monkeypatch: pytest.MonkeyPatch) -> None:
    calls: list[tuple[str, str]] = []

    def _fetch(service_id: str, token: str) -> int:
        calls.append((service_id, token))
        return 7

    monkeypatch.setattr(fastly_ops.fastly_integration, "fetch_active_version", _fetch)

    assert fastly_ops._get_cached_active_version(SID, "tok") == 7
    assert len(calls) == 1

    with fastly_ops._active_version_cache():
        assert fastly_ops._get_cached_active_version(SID, "tok") == 7
        assert fastly_ops._get_cached_active_version(SID, "tok") == 7
        with fastly_ops._active_version_cache():
            assert fastly_ops._get_cached_active_version(SID, "tok") == 7
            fastly_ops._invalidate_active_version_cache(SID)
        assert fastly_ops._get_cached_active_version(SID, "tok") == 7

    fastly_ops._invalidate_active_version_cache(SID)
    assert len(calls) == 3


def test_pg_advisory_lock_handles_reentrancy_and_unlock() -> None:
    conn = MagicMock()
    held = fastly_ops._vcl_lock_state.__dict__.setdefault("held", {})
    held.pop(SID, None)
    try:
        held[SID] = 2
        with fastly_ops.PgAdvisoryLock(SID, conn):
            pass
        assert held[SID] == 1
        conn.execute.assert_not_called()
        conn.close.assert_not_called()

        with fastly_ops.PgAdvisoryLock(SID, conn):
            pass
        assert SID not in held
        conn.execute.assert_called_once()
        conn.close.assert_called_once()
    finally:
        held.pop(SID, None)


def test_file_lock_heartbeat_and_reentrant_release(tmp_path: Path) -> None:
    lock_path = tmp_path / f"{SID}.vcl.lock"
    lock_path.write_text("owner-1")
    old_mtime = time.time() - 60
    os.utime(lock_path, (old_mtime, old_mtime))

    inner = MagicMock()
    held = fastly_ops._vcl_lock_state.__dict__.setdefault("held", {})
    held.pop(SID, None)
    try:
        held[SID] = 2
        fl = fastly_ops.FileLock(lock_path, _lock=inner, heartbeat_interval=0.01, owner="owner-1", service_id=SID)
        fl.start_heartbeat()
        time.sleep(0.04)
        with fl:
            pass
        assert held[SID] == 1
        inner.release.assert_not_called()

        with fl:
            pass
        assert SID not in held
        inner.release.assert_called_once()
        assert lock_path.stat().st_mtime > old_mtime

        lock_path.unlink()
        fl2 = fastly_ops.FileLock(lock_path, _lock=None, heartbeat_interval=0.01, owner="owner-1", service_id=None)
        fl2.start_heartbeat()
        time.sleep(0.03)
        with fl2:
            pass
    finally:
        held.pop(SID, None)


def test_acquire_vcl_lock_pg_acquire_retry_timeout_and_fallback(
    isolated_configs: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from backend.core.metadata import pg_pool

    class _FakePgConn:
        def __init__(self, results: list[bool]) -> None:
            self._results = list(results)
            self.closed = False

        def execute(self, *_args: Any) -> Any:
            val = self._results.pop(0) if self._results else False
            return SimpleNamespace(fetchone=lambda: (val,))

        def close(self) -> None:
            self.closed = True

    monkeypatch.setattr(pg_pool, "PgConnectionWrapper", _FakePgConn)
    monkeypatch.setattr(pg_pool, "is_postgres", lambda: True)
    monkeypatch.setattr(time, "sleep", lambda _s: None)

    conn = _FakePgConn([False, True])
    monkeypatch.setattr(pg_pool, "get_pg_readonly_connection", lambda: conn)
    with fastly_ops.acquire_vcl_lock(SID, timeout_sec=5) as outer:
        assert isinstance(outer, fastly_ops.PgAdvisoryLock)
        with fastly_ops.acquire_vcl_lock(SID, timeout_sec=5) as inner:
            assert isinstance(inner, fastly_ops._ReentrantVclLock)
    assert conn.closed is True

    busy_conn = _FakePgConn([False, False])
    monkeypatch.setattr(pg_pool, "get_pg_readonly_connection", lambda: busy_conn)
    with pytest.raises(LockAcquisitionTimeout):
        fastly_ops.acquire_vcl_lock(SID, timeout_sec=-1)
    assert busy_conn.closed is True

    non_pg_conn = MagicMock()
    monkeypatch.setattr(pg_pool, "get_pg_readonly_connection", lambda: non_pg_conn)
    with fastly_ops.acquire_vcl_lock(SID, timeout_sec=5) as fl:
        assert isinstance(fl, fastly_ops.FileLock)
    non_pg_conn.close.assert_called_once()


def test_acquire_vcl_lock_file_stale_cleanup_and_timeout(
    isolated_configs: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    from backend.core.metadata import pg_pool

    monkeypatch.setattr(pg_pool, "is_postgres", lambda: False)
    monkeypatch.setenv("FASTLY_VCL_LOCK_STALE_SECONDS", "0.01")
    lock_path = isolated_configs.parent / "data" / "services" / f"{SID}.vcl.lock"
    lock_path.parent.mkdir(parents=True, exist_ok=True)
    lock_path.write_text("stale")
    old_time = time.time() - 10
    os.utime(lock_path, (old_time, old_time))

    with fastly_ops.acquire_vcl_lock(SID, timeout_sec=5) as fl:
        assert isinstance(fl, fastly_ops.FileLock)
        assert lock_path.exists()

    import filelock

    monkeypatch.setattr(filelock.SoftFileLock, "acquire", MagicMock(side_effect=filelock.Timeout(str(lock_path))))
    with pytest.raises(LockAcquisitionTimeout):
        fastly_ops.acquire_vcl_lock(SID, timeout_sec=-1)


def test_upload_rum_tracker_best_effort_reports_success_and_warning(monkeypatch: pytest.MonkeyPatch) -> None:
    messages: list[str] = []
    monkeypatch.setattr(fastly_ops, "upload_rum_tracker_js", lambda *_a, **_k: {"ok": True})
    fastly_ops._upload_rum_tracker_best_effort(SID, "tok", messages.append)
    assert any("Ensuring RUM tracker JS" in m for m in messages)

    messages.clear()
    monkeypatch.setattr(fastly_ops, "upload_rum_tracker_js", MagicMock(side_effect=RuntimeError("boom secret")))
    fastly_ops._upload_rum_tracker_best_effort(SID, "tok", messages.append)
    assert any("RUM JS upload warning" in m for m in messages)


def test_transactional_vcl_reconcile_edge_paths(isolated_configs: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    with pytest.raises(RuntimeError, match="No service config"):
        orchestrate.transactional_vcl_reconcile(SID, "tok")

    svcconfig.save_config(SID, {"service_id": SID, "log_period": 60, "sample_rate": 100})
    monkeypatch.setattr(orchestrate, "_get_cached_active_version", MagicMock(side_effect=RuntimeError("offline")))
    monkeypatch.setattr(
        orchestrate,
        "reconcile_vcl_state",
        lambda *_a, **_k: ReconciliationResult(service_id=SID, error="apply failed"),
    )
    with pytest.raises(RuntimeError, match="apply failed"):
        orchestrate.transactional_vcl_reconcile(SID, "tok")

    orig_mutate = svcconfig.mutate_config
    monkeypatch.setattr(svcconfig, "mutate_config", lambda *_a, **_k: None)
    with pytest.raises(RuntimeError, match="No service config"):
        orchestrate.transactional_vcl_reconcile(SID, "tok", mutate_fn=lambda c: c.update({"log_period": 30}))

    monkeypatch.setattr(svcconfig, "mutate_config", orig_mutate)
    monkeypatch.setattr(orchestrate, "_get_cached_active_version", lambda *_a, **_k: 3)
    monkeypatch.setattr(
        orchestrate,
        "reconcile_vcl_state",
        lambda *_a, **_k: ReconciliationResult(service_id=SID, activated_version=None),
    )

    dry_res = orchestrate.transactional_vcl_reconcile(
        SID, "tok", dry_run=True, mutate_fn=lambda c: c.update({"log_period": 120})
    )
    assert dry_res.service_id == SID
    assert svcconfig.load_config(SID)["log_period"] == 60

    no_act_res = orchestrate.transactional_vcl_reconcile(SID, "tok", activate=False)
    assert no_act_res.service_id == SID

    monkeypatch.setattr(orchestrate, "_get_cached_active_version", MagicMock(side_effect=[3, RuntimeError("flap")]))
    recorded = MagicMock()
    monkeypatch.setattr(svcconfig, "record_deployed_config", recorded)
    orchestrate.transactional_vcl_reconcile(SID, "tok")
    recorded.assert_called_once_with(SID, 3, previous_version=3)


def test_finalize_reconcile_early_exit(monkeypatch: pytest.MonkeyPatch) -> None:
    res = ReconciliationResult(service_id=SID)
    monkeypatch.setattr(orchestrate, "_fetch_active_version", lambda *_a, **_k: 9)
    out = orchestrate._finalize_reconcile_early_exit(res, SID, "tok", time.time())
    assert out.activated_version == 9
    assert out.duration_ms >= 0

    monkeypatch.setattr(orchestrate, "_fetch_active_version", MagicMock(side_effect=RuntimeError("no active")))
    out2 = orchestrate._finalize_reconcile_early_exit(ReconciliationResult(service_id=SID), SID, "tok", time.time())
    assert out2.activated_version is None

    out3 = orchestrate._finalize_reconcile_early_exit(
        ReconciliationResult(service_id=SID), SID, "tok", time.time(), active_ver=4, lookup_active=False
    )
    assert out3.activated_version == 4


def test_bootstrap_featurestate_from_fastly_branches(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(orchestrate.fastly_integration, "fetch_active_version", lambda *_a, **_k: None)
    monkeypatch.setattr(orchestrate, "_fetch_highest_version", lambda *_a, **_k: None)
    empty = orchestrate._bootstrap_featurestate_from_fastly(SID, "tok")
    assert empty.service_id == SID
    assert empty.rum_enabled is False

    monkeypatch.setattr(orchestrate.fastly_integration, "fetch_active_version", lambda *_a, **_k: 5)
    monkeypatch.setattr(
        orchestrate.fastly_integration,
        "fetch_snippets",
        lambda *_a, **_k: [VCLSnippet(name="CMCD Capture", priority=10, body="", subroutine="recv")],
    )
    monkeypatch.setattr(
        orchestrate.fastly_integration,
        "fetch_logging_endpoints",
        lambda *_a, **_k: [
            LoggingEndpoint(
                name="Fastly Log Analytics",
                endpoint_type="fos",
                path="/raw/",
                period=30,
                response_condition="",
                format_string="{}",
                placement=None,
                response_object_name="",
            ),
            LoggingEndpoint(
                name="Fastly Log Analytics RUM",
                endpoint_type="fos",
                path="/rum/",
                period=15,
                response_condition="",
                format_string="{}",
                placement=None,
                response_object_name="",
            ),
        ],
    )
    monkeypatch.setattr(
        orchestrate,
        "fastly",
        lambda *_a, **_k: {"items": [{"content": "backend F_fos_origin; session_scorer"}]},
    )
    state = orchestrate._bootstrap_featurestate_from_fastly(SID, "tok")
    assert state.rum_enabled is True
    assert state.scoring.enabled is True
    assert state.cmcd.enabled is True
    assert state.log_period == 30
    assert state.rum_log_period == 15

    monkeypatch.setattr(orchestrate, "fastly", MagicMock(side_effect=RuntimeError("unreadable")))
    fallback = orchestrate._bootstrap_featurestate_from_fastly(SID, "tok")
    assert fallback.rum_enabled is False


def test_reconcile_cdn_service_state_missing_and_dry_run_create(
    isolated_configs: Path, monkeypatch: pytest.MonkeyPatch
) -> None:
    with pytest.raises(FileNotFoundError):
        orchestrate.reconcile_cdn_service_state(SID, "tok")

    svcconfig.save_config(SID, {"service_id": SID, "fos_proxy": {}})
    with pytest.raises(ValueError, match="CDN URL is required"):
        orchestrate.reconcile_cdn_service_state(SID, "tok")

    svcconfig.save_config(
        SID,
        {
            "service_id": SID,
            "fos_proxy": {"domain": "https://cdn-test.global.ssl.fastly.net"},
        },
    )
    msgs: list[str] = []
    monkeypatch.setattr(orchestrate, "find_service_by_name", lambda *_a, **_k: {"id": SID})
    res = orchestrate.reconcile_cdn_service_state(SID, "tok", dry_run=True, status_cb=msgs.append)
    assert res.service_id == "dry-run-cdn"
    assert any("Ignoring service" in m for m in msgs)
    assert any("Would create new CDN service" in m for m in msgs)

    svcconfig.save_config(
        SID,
        {
            "service_id": SID,
            "_system_generated_cdn_domain": True,
            "fos_proxy": {"domain": "https://cdn-taken.global.ssl.fastly.net"},
        },
    )
    created: list[str] = []
    monkeypatch.setattr(orchestrate, "find_service_by_name", lambda *_a, **_k: None)
    monkeypatch.setattr(
        "backend.provision.opaque_names.generate_opaque_cdn_prefix",
        lambda: "cdn-retry-ok",
    )
    monkeypatch.setattr(
        "backend.provision.opaque_names.is_domain_collision_error",
        lambda exc: "taken" in str(exc),
    )

    def _fake_fastly(method: str, path: str, *_a: Any, **_k: Any) -> dict[str, Any]:
        if method == "POST" and path == "/service":
            return {"id": "cdn_new"}
        if method == "POST" and path == "/service/cdn_new/version/1/domain":
            raise RuntimeError("domain already taken")
        return {}

    monkeypatch.setattr(orchestrate, "fastly", _fake_fastly)
    msgs.clear()
    with pytest.raises(RuntimeError, match="domain already taken"):
        orchestrate.reconcile_cdn_service_state(SID, "tok", status_cb=msgs.append, on_created=created.append)
    assert created == ["cdn_new"]
    assert any("CDN domain collision" in m for m in msgs)
    assert svcconfig.load_config(SID)["cdn_url"] == "https://cdn-retry-ok.global.ssl.fastly.net"


def test_verify_readiness_probe_guards_and_exhaustion(monkeypatch: pytest.MonkeyPatch) -> None:
    import socket

    import httpx
    from tenacity import RetryError

    compute = DeclarativeComputeService(
        name="scorer",
        package_path="scorer.tar.gz",
        domains=["scorer.example.com"],
        linked_kv_stores=[],
    )
    monkeypatch.setattr("backend.utils.webhook_url.restricted_webhook_host", lambda host: host == "127.0.0.1")
    with pytest.raises(ValueError, match="restricted_webhook_host"):
        orchestrate.verify_compute_scorer_readiness(
            DeclarativeComputeService(name="s", package_path="p", domains=["127.0.0.1"], linked_kv_stores=[]),
            "tok",
        )

    monkeypatch.setattr(
        socket,
        "getaddrinfo",
        lambda *_a, **_k: [(socket.AF_INET, socket.SOCK_STREAM, 0, "", ("127.0.0.1", 443))],
    )
    with pytest.raises(ValueError, match="restricted_webhook_address"):
        orchestrate.verify_compute_scorer_readiness(compute, "tok")

    monkeypatch.setattr(socket, "getaddrinfo", MagicMock(side_effect=socket.gaierror("nxdomain")))
    monkeypatch.setattr(time, "sleep", lambda _s: None)
    monkeypatch.setattr(httpx, "get", MagicMock(side_effect=httpx.ConnectError("down")))
    msgs: list[str] = []
    with pytest.raises(
        RuntimeError, match=r"Readiness probe failed: Scorer service at https://scorer\.example\.com/health"
    ) as exc_info:
        orchestrate.verify_compute_scorer_readiness(compute, "tok", status_cb=msgs.append)
    assert isinstance(exc_info.value.__cause__, RetryError)
    assert sum("Probe" in m and "failed" in m for m in msgs) == 10

    monkeypatch.setattr(
        httpx,
        "get",
        MagicMock(side_effect=[SimpleNamespace(status_code=503), SimpleNamespace(status_code=200)]),
    )
    msgs.clear()
    orchestrate.verify_compute_scorer_readiness(compute, "tok", status_cb=msgs.append)
    assert any("hot (status 200)" in m for m in msgs)


def test_reconcile_infrastructure_guard_and_dry_run(isolated_configs: Path, monkeypatch: pytest.MonkeyPatch) -> None:
    with pytest.raises(RuntimeError, match="is required for live deployment"):
        orchestrate.reconcile_infrastructure(SID, "tok")

    svcconfig.save_config(SID, {"service_id": SID, "log_period": 60, "sample_rate": 100, "scoring": {"enabled": False}})
    discover = MagicMock(return_value={"kv_stores": {}, "compute_scorer": None})
    monkeypatch.setattr(orchestrate, "discover_current_state", discover)
    msgs: list[str] = []
    orchestrate.reconcile_infrastructure(SID, "tok", dry_run=True, status_cb=msgs.append)
    discover.assert_called_once()
    assert any("Discovering active edge resources" in m for m in msgs)

    monkeypatch.setattr("backend.config.mutate_config", lambda *_a, **_k: None)
    monkeypatch.setattr(orchestrate, "_get_cached_active_version", MagicMock(side_effect=RuntimeError("offline")))
    with pytest.raises(RuntimeError, match="disappeared during reconciliation"):
        orchestrate.reconcile_infrastructure(SID, "tok", pre_mutate=lambda c: c.update({"log_period": 10}))
