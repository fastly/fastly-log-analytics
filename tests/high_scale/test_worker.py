from __future__ import annotations

import logging
import os
from collections import Counter
from dataclasses import dataclass, field
from threading import Event
from typing import Any
from unittest.mock import MagicMock, patch

import pytest

from backend.core.clickhouse import maintain_clickhouse_system_tables
from backend.core.metadata import pg_pool
from backend.high_scale import worker
from backend.high_scale.archive import HighScaleConfig, TopologyProfile, from_environment
from backend.high_scale.ingest_controller import PageRun
from backend.high_scale.worker import (
    FairPageSelector,
    HighScaleWorkerLoop,
    _MultiServiceWorkerLoop,
    _weights_from_env,
)
from tests._helpers.pg_pool_fakes import install_fake_pg_pool


@dataclass
class _Coordinator:
    calls: list[tuple[str, str]]

    def run_page(self, *, service_id: str, domain: str) -> PageRun:
        self.calls.append((service_id, domain))
        return PageRun(None, None, 1, 1, 0, 0)


def test_worker_loop_processes_each_configured_service_domain_once() -> None:
    coordinator = _Coordinator([])
    loop = HighScaleWorkerLoop(
        coordinator=coordinator,  # type: ignore[arg-type]
        service_ids=("svc-a", "svc-b"),
        domains=("request", "rum"),
        interval_seconds=0,
    )

    results = loop.run_once()

    assert coordinator.calls == [
        ("svc-a", "request"),
        ("svc-a", "rum"),
        ("svc-b", "request"),
        ("svc-b", "rum"),
    ]
    assert [(result.service_id, result.domain, result.page.processed) for result in results] == [
        ("svc-a", "request", 1),
        ("svc-a", "rum", 1),
        ("svc-b", "request", 1),
        ("svc-b", "rum", 1),
    ]


def test_worker_loop_stops_after_requested_iterations() -> None:
    coordinator = _Coordinator([])
    loop = HighScaleWorkerLoop(
        coordinator=coordinator,  # type: ignore[arg-type]
        service_ids=("svc",),
        domains=("request",),
        interval_seconds=0,
    )

    loop.run(max_iterations=2)

    assert coordinator.calls == [("svc", "request"), ("svc", "request")]


@dataclass
class _RetryingCoordinator(_Coordinator):
    retries: list[tuple[str, int]] = field(default_factory=list)
    fail: bool = False

    def retry_archived_publications(self, *, service_id: str, limit: int) -> None:
        self.retries.append((service_id, limit))
        if self.fail:
            raise RuntimeError("archive unavailable")


def test_publication_retries_run_for_every_service_at_most_once_per_interval(caplog: pytest.LogCaptureFixture) -> None:
    failing, healthy = _RetryingCoordinator([], fail=True), _RetryingCoordinator([])
    loop = HighScaleWorkerLoop(
        coordinators=(("svc-a", failing), ("svc-b", healthy)),  # type: ignore[arg-type]
        domains=("request",),
        interval_seconds=0,
        publication_retry_interval_seconds=60,
        publication_retry_limit=3,
    )

    with caplog.at_level(logging.ERROR):
        loop.run_once()
        loop.run_once()

    assert (failing.retries, healthy.retries) == ([("svc-a", 3)], [("svc-b", 3)])
    assert healthy.calls == [("svc-b", "request")] * 2
    assert "high-scale publication retry failed" in caplog.text


class _BlockingSweeper:
    def __init__(self) -> None:
        self.started = Event()
        self.release = Event()
        self.calls = 0

    def sweep(self, *, service_id: str, limit: int) -> None:
        self.calls += 1
        self.started.set()
        self.release.wait(timeout=5)


def test_slow_deletion_sweep_does_not_block_ingest_pages() -> None:
    coordinator = _Coordinator([])
    sweeper = _BlockingSweeper()
    loop = HighScaleWorkerLoop(
        coordinator=coordinator,  # type: ignore[arg-type]
        service_ids=("svc",),
        domains=("request",),
        interval_seconds=0,
        deletion_sweeper=sweeper,  # type: ignore[arg-type]
    )

    loop.run_once()
    assert sweeper.started.wait(timeout=2)
    loop.run_once()
    loop.run_once()

    assert coordinator.calls == [("svc", "request")] * 3
    assert sweeper.calls == 1
    sweeper.release.set()
    loop.wait_for_deletion_sweep(timeout=2)
    loop.run_once()
    loop.wait_for_deletion_sweep(timeout=2)
    assert sweeper.calls == 2


def test_worker_loop_with_interval_sleeps_and_stops() -> None:
    coordinator = _Coordinator([])
    sleeps: list[float] = []
    loop = HighScaleWorkerLoop(
        coordinator=coordinator,  # type: ignore[arg-type]
        service_ids=("svc",),
        domains=("request",),
        interval_seconds=2.0,
        sleeper=sleeps.append,
    )

    loop.run(max_iterations=2)

    assert coordinator.calls == [("svc", "request"), ("svc", "request")]
    assert len(sleeps) == 1
    assert 1.0 <= sleeps[0] <= 2.0


def test_multi_service_worker_loop_with_interval_sleeps_and_stops() -> None:
    coord_a = _Coordinator([])
    coord_b = _Coordinator([])
    sleeps: list[float] = []
    loop = _MultiServiceWorkerLoop(
        coordinators=(("svc-a", coord_a), ("svc-b", coord_b)),  # type: ignore[arg-type]
        domains=("request",),
        interval_seconds=2.0,
    )
    loop._sleeper = sleeps.append

    loop.run(max_iterations=2)

    assert coord_a.calls == [("svc-a", "request"), ("svc-a", "request")]
    assert coord_b.calls == [("svc-b", "request"), ("svc-b", "request")]
    assert len(sleeps) == 1
    assert 1.0 <= sleeps[0] <= 2.0


def _config(profile: str) -> HighScaleConfig:
    return HighScaleConfig(
        clickhouse_url="http://clickhouse",
        fos_bucket="archive",
        archive_manifest_dsn="postgresql://manifest",
        worker_queue_url="redis://queue",
        profile=profile,
    )


def test_config_resolves_its_profile_through_the_topology_module() -> None:
    topology = _config("portable-production").topology_profile()

    assert (topology.name, topology.clickhouse_replicas_per_shard, topology.keeper_members) == (
        "portable-production",
        2,
        3,
    )
    assert topology.production_ha is True


def test_config_validation_rejects_unknown_profiles_via_the_topology_module() -> None:
    with pytest.raises(ValueError, match="local or portable-production"):
        _config("unknown-magic").validate()


def test_config_validation_accepts_every_profile_the_topology_module_builds() -> None:
    _config("local").validate()
    _config("portable-production").validate()


def test_validation_follows_the_topology_module_not_a_duplicated_name_list() -> None:
    sentinel = TopologyProfile("sentinel", 1, 1, True, False, 1)
    with patch("backend.high_scale.archive.build_topology_profile", return_value=sentinel):
        assert _config("anything").topology_profile() is sentinel
        _config("anything").validate()


def test_from_environment_applies_the_profile_validation(monkeypatch: pytest.MonkeyPatch) -> None:
    for name, value in {
        "CLICKHOUSE_URL": "http://clickhouse",
        "HIGH_SCALE_FOS_BUCKET": "archive",
        "HIGH_SCALE_ARCHIVE_MANIFEST_DSN": "postgresql://manifest",
        "HIGH_SCALE_WORKER_QUEUE_URL": "redis://queue",
    }.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setenv("HIGH_SCALE_PROFILE", "portable-production")
    assert from_environment().topology_profile().production_ha is True

    monkeypatch.setenv("HIGH_SCALE_PROFILE", "nope")
    with pytest.raises(ValueError, match="local or portable-production"):
        from_environment()


def test_worker_startup_logs_the_resolved_topology(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    monkeypatch.setattr(worker, "from_environment", lambda: _config("portable-production"))
    monkeypatch.delenv("HIGH_SCALE_SERVICE_IDS", raising=False)
    monkeypatch.setattr(worker.app_config, "list_configs", lambda: [])
    monkeypatch.setattr(worker.app_config, "load_clickhouse_config", lambda: MagicMock())
    monkeypatch.setattr(worker, "ClickHouseClient", lambda _s: MagicMock())
    monkeypatch.setattr("backend.core.metadata.base.ensure_pg_schema", lambda: None)
    monkeypatch.setattr("backend.utils.runtime_modes.validate_mock_modes", lambda: None)
    monkeypatch.setattr(worker, "PostgresControlPlane", lambda: MagicMock())
    monkeypatch.setattr(worker, "reaper_from_environment", lambda _c, _ch: None)
    installed: list[object] = []
    monkeypatch.setattr(
        "backend.high_scale.archive.clickhouse_batch.install_clickhouse_schema",
        lambda client=None: installed.append(client),
    )

    with caplog.at_level(logging.INFO, logger="backend.high_scale.worker"):
        built = worker.build_worker_from_environment()

    record = next(r for r in caplog.records if r.getMessage() == "high_scale.topology_profile")
    assert (record.profile, record.keeper_members, record.production_ha) == ("portable-production", 3, True)  # type: ignore[attr-defined]
    assert any(r.getMessage() == "high_scale.worker_waiting_for_services" for r in caplog.records)
    assert built._service_ids == ()
    assert len(installed) == 1

    with pytest.raises(ValueError, match="at least one high-scale service is required"):
        worker.HighScaleWorkerLoop(coordinators=())


@pytest.mark.no_postgres
def test_worker_startup_creates_the_metadata_schema_before_reading_service_configs(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    """``from_environment`` can read ``service_configs``; on a fresh database that table must exist first."""
    from backend.core.metadata import base as metadata_base

    order: list[str] = []
    monkeypatch.setattr(metadata_base, "ensure_pg_schema", lambda: order.append("schema"))

    def _config_reads_service_configs():
        order.append("service_configs")
        raise RuntimeError("stop after config")

    monkeypatch.setattr(worker, "from_environment", _config_reads_service_configs)

    with pytest.raises(RuntimeError, match="stop after config"):
        worker.build_worker_from_environment()
    assert order == ["schema", "service_configs"]


def test_worker_startup_rejects_an_unknown_profile_before_any_work(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(worker, "from_environment", lambda: _config("bogus"))

    with pytest.raises(ValueError, match="local or portable-production"):
        worker.build_worker_from_environment()


def test_health_snapshot_reports_the_configured_topology(client, monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("HIGH_SCALE_PROFILE", "portable-production")
    body = client.get("/api/admin/health-snapshot").json()

    assert body["high_scale"]["topology"] == {
        "name": "portable-production",
        "clickhouse_replicas_per_shard": 2,
        "keeper_members": 3,
        "persistent_serving_storage": True,
        "production_ha": True,
        "shard_count": 3,
    }


def test_health_snapshot_degrades_to_no_topology_for_an_unknown_profile(
    client, monkeypatch: pytest.MonkeyPatch
) -> None:
    monkeypatch.setenv("HIGH_SCALE_PROFILE", "bogus")
    resp = client.get("/api/admin/health-snapshot")

    assert resp.status_code == 200
    assert resp.json()["high_scale"]["topology"] is None


def test_maintain_clickhouse_system_tables_suppresses_http_413() -> None:
    client = MagicMock()
    client.execute.side_effect = RuntimeError("ClickHouse HTTP 413: Request Entity Too Large")

    maintain_clickhouse_system_tables(client)
    assert client.execute.called


def test_worker_run_once_continues_when_maintenance_fails(caplog: pytest.LogCaptureFixture) -> None:
    coordinator = MagicMock()
    coordinator.run_page.return_value = MagicMock()

    worker_loop = HighScaleWorkerLoop(
        coordinator=coordinator,
        service_ids=("svc_test",),
        domains=("request",),
        interval_seconds=0.0,
    )

    worker_loop._last_system_cleanup = 0.0

    mock_client = MagicMock()
    mock_client.execute.side_effect = RuntimeError("HTTP 413")

    with (
        patch("backend.core.clickhouse.get_clickhouse_client", return_value=mock_client),
        patch("backend.utils.telemetry.run_usage_log_cleanup", return_value=None),
        caplog.at_level(logging.DEBUG),
    ):
        results = worker_loop.run_once()

    assert len(results) == 1
    assert results[0].error is None
    assert coordinator.run_page.called


@dataclass
class _Coordinator_batch_ingest:
    calls: list[tuple[str, str]] = field(default_factory=list)
    skipped_discovery: list[tuple[str, str]] = field(default_factory=list)

    def run_page(self, *, service_id: str, domain: str, skip_discovery: bool = False) -> PageRun:
        self.calls.append((service_id, domain))
        if skip_discovery:
            self.skipped_discovery.append((service_id, domain))
        return PageRun(None, None, 1, 1, 0, 0)


def _loop(services, domains, **kwargs):
    coordinator = _Coordinator_batch_ingest()
    loop = HighScaleWorkerLoop(
        coordinator=coordinator,  # type: ignore[arg-type]
        service_ids=services,
        domains=domains,
        interval_seconds=0,
        **kwargs,
    )
    return loop, coordinator


def test_uncapped_loop_keeps_the_original_service_and_domain_order() -> None:
    loop, coordinator = _loop(("svc-z", "svc-a", "svc-m"), ("request", "rum_vitals", "rum_errors"))

    results = loop.run_once()

    expected = [(s, d) for s in ("svc-z", "svc-a", "svc-m") for d in ("request", "rum_vitals", "rum_errors")]
    assert coordinator.calls == expected
    assert coordinator.skipped_discovery == [(s, "rum_errors") for s in ("svc-z", "svc-a", "svc-m")]
    assert [(r.service_id, r.domain) for r in results] == expected


def test_capped_loop_runs_at_most_capacity_pages_per_tick_and_never_drops_work() -> None:
    loop, coordinator = _loop(("hot", "small"), ("d1", "d2", "d3"), pages_per_tick=2)

    per_tick = []
    for _ in range(3):
        before = len(coordinator.calls)
        loop.run_once()
        per_tick.append(coordinator.calls[before:])

    assert all(len(calls) == 2 for calls in per_tick)
    assert set(coordinator.calls) == {(s, d) for s in ("hot", "small") for d in ("d1", "d2", "d3")}


def test_every_service_keeps_minimum_progress_under_a_cap() -> None:
    loop, coordinator = _loop(("hot", "a", "b"), ("d1", "d2", "d3", "d4"), pages_per_tick=3, service_weights={"hot": 5})

    for _ in range(4):
        before = len(coordinator.calls)
        loop.run_once()
        tick = coordinator.calls[before:]
        assert {service for service, _ in tick} >= {"hot", "a", "b"}


def test_weights_let_a_dominant_service_borrow_idle_capacity() -> None:
    loop, coordinator = _loop(
        ("asmall", "zhot"), ("d1", "d2", "d3", "d4", "d5", "d6"), pages_per_tick=5, service_weights={"zhot": 2}
    )

    loop.run_once()

    counts = Counter(service for service, _ in coordinator.calls)
    assert counts == {"asmall": 2, "zhot": 3}


def test_deferred_pages_are_logged(caplog: pytest.LogCaptureFixture) -> None:
    loop, _ = _loop(("a", "b"), ("d1", "d2"), pages_per_tick=2)

    with caplog.at_level(logging.INFO, logger="backend.high_scale.worker"):
        loop.run_once()

    record = next(r for r in caplog.records if r.getMessage() == "high_scale.fair_dispatch")
    assert (record.dispatched, record.deferred, record.capacity) == (2, 2, 2)  # type: ignore[attr-defined]


def test_no_fair_dispatch_log_when_everything_runs(caplog: pytest.LogCaptureFixture) -> None:
    loop, _ = _loop(("a", "b"), ("d1",))

    with caplog.at_level(logging.INFO, logger="backend.high_scale.worker"):
        loop.run_once()

    assert not [r for r in caplog.records if r.getMessage() == "high_scale.fair_dispatch"]


def test_page_failures_do_not_stop_the_rest_of_the_selection() -> None:
    class _Flaky(_Coordinator_batch_ingest):
        def run_page(self, *, service_id: str, domain: str) -> PageRun:
            if (service_id, domain) == ("a", "d1"):
                raise RuntimeError("boom")
            return super().run_page(service_id=service_id, domain=domain)

    coordinator = _Flaky()
    loop = HighScaleWorkerLoop(
        coordinator=coordinator,  # type: ignore[arg-type]
        service_ids=("a", "b"),
        domains=("d1",),
        interval_seconds=0,
    )

    results = loop.run_once()

    assert [(r.service_id, r.error is not None) for r in results] == [("a", True), ("b", False)]


def test_multi_service_loop_dispatches_each_service_through_its_own_coordinator() -> None:
    coordinators = {"a": _Coordinator_batch_ingest(), "b": _Coordinator_batch_ingest()}
    loop = _MultiServiceWorkerLoop(
        coordinators=tuple((sid, c) for sid, c in coordinators.items()),  # type: ignore[arg-type]
        domains=("d1", "d2"),
        interval_seconds=0,
        pages_per_tick=2,
    )

    loop.run_once()
    loop.run_once()

    assert coordinators["a"].calls == [("a", "d1"), ("a", "d2")]
    assert coordinators["b"].calls == [("b", "d1"), ("b", "d2")]


def test_capacity_below_the_service_count_is_rejected() -> None:
    with pytest.raises(ValueError, match="at least the number of services"):
        FairPageSelector((("a", "d"), ("b", "d")), capacity=1)


def test_weights_environment_parsing(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setenv("HIGH_SCALE_SERVICE_WEIGHTS", "svc-a=3, svc-b=1")
    assert _weights_from_env() == {"svc-a": 3, "svc-b": 1}

    monkeypatch.setenv("HIGH_SCALE_SERVICE_WEIGHTS", "svc-a=0")
    with pytest.raises(ValueError, match="positive_integer"):
        _weights_from_env()

    monkeypatch.setenv("HIGH_SCALE_SERVICE_WEIGHTS", "no-equals")
    with pytest.raises(ValueError, match="positive_integer"):
        _weights_from_env()

    monkeypatch.delenv("HIGH_SCALE_SERVICE_WEIGHTS")
    assert _weights_from_env() == {}


@pytest.mark.parametrize("run_fails", [False, True])
def test_bounded_worker_run_closes_the_metadata_pool_it_opened(
    monkeypatch: pytest.MonkeyPatch, run_fails: bool
) -> None:
    opened = install_fake_pg_pool(monkeypatch)

    class _Loop:
        def run(self, max_iterations: int | None = None) -> None:
            pg_pool.get_pg_pool()
            if run_fails:
                raise RuntimeError("pg down")

    monkeypatch.setattr(worker, "build_worker_from_environment", lambda **_: _Loop())
    monkeypatch.setattr("sys.argv", ["worker", "--once"])

    prev_pool_max = os.environ.get("METADATA_PG_POOL_MAX")
    try:
        if run_fails:
            with pytest.raises(RuntimeError, match="pg down"):
                worker.main()
        else:
            assert worker.main() == 0
    finally:
        if prev_pool_max is None:
            os.environ.pop("METADATA_PG_POOL_MAX", None)
        else:
            os.environ["METADATA_PG_POOL_MAX"] = prev_pool_max
    assert os.environ.get("METADATA_PG_POOL_MAX") == prev_pool_max
    assert len(opened) == 1 and opened[0].closed
    assert pg_pool._pool is None


@pytest.mark.no_postgres
def test_worker_loop_runs_archive_flushes_with_configured_interval_and_isolates_errors() -> None:
    flush_calls: list[tuple[str, str, int]] = []

    class _FlushingCoordinator:
        def run_page(self, *, service_id: str, domain: str):
            return MagicMock()

        def flush_archive_snapshot(self, *, service_id: str, domain: str, snapshot_interval_minutes: int = 5):
            flush_calls.append((service_id, domain, snapshot_interval_minutes))
            if domain == "rum_vitals":
                raise RuntimeError("transient flush failure")

    loop = HighScaleWorkerLoop(
        coordinator=_FlushingCoordinator(),  # type: ignore[arg-type]
        service_ids=("svc-a",),
        domains=("request", "rum_vitals", "rum_errors"),
        interval_seconds=0.0,
        snapshot_interval_loader=lambda sid: 60 if sid == "svc-a" else 5,
        archive_flush_check_interval_seconds=0.0,
    )
    results = loop.run_once()
    assert len(results) == 3
    assert flush_calls == [
        ("svc-a", "request", 60),
        ("svc-a", "rum_vitals", 60),
        ("svc-a", "rum_errors", 60),
    ]


@pytest.mark.no_postgres
def test_worker_loop_runs_publication_reaper_without_deletion_sweeper_and_avoids_double_run(
    caplog: pytest.LogCaptureFixture,
) -> None:
    reaper = MagicMock()
    reaper.maybe_reap.side_effect = [RuntimeError("reaper boom"), None]

    loop = HighScaleWorkerLoop(
        coordinators=(("svc-a", _Coordinator([])), ("svc-b", _Coordinator([]))),  # type: ignore[arg-type]
        domains=("request",),
        interval_seconds=0,
        deletion_sweepers=(("svc-a", None), ("svc-b", None)),
        publication_reaper=reaper,
    )
    with caplog.at_level(logging.ERROR):
        results = loop.run_once()

    assert len(results) == 2
    assert reaper.maybe_reap.call_args_list == [(("svc-a",),), (("svc-b",),)]
    assert "high-scale publication reaper failed" in caplog.text

    reaper_shared = MagicMock()
    sweeper_with_reaper = MagicMock(_publication_reaper=reaper_shared)
    loop_with_sweeper = HighScaleWorkerLoop(
        coordinators=(("svc-a", _Coordinator([])),),  # type: ignore[arg-type]
        domains=("request",),
        interval_seconds=0,
        deletion_sweepers=(("svc-a", sweeper_with_reaper),),
        publication_reaper=reaper_shared,
    )
    loop_with_sweeper.run_once()
    loop_with_sweeper.wait_for_deletion_sweep(timeout=2)
    reaper_shared.maybe_reap.assert_not_called()


@pytest.mark.no_postgres
def test_worker_loop_gates_publication_reaper_with_discovery_slot() -> None:
    calls: list[tuple[str, str, float]] = []

    class _SlotControl:
        def __init__(self, allowed: dict[str, bool]) -> None:
            self._allowed = allowed

        def try_acquire_discovery_slot(self, service_id: str, domain: str, *, min_interval_seconds: float) -> bool:
            calls.append((service_id, domain, min_interval_seconds))
            return self._allowed[service_id]

    reaper = MagicMock()
    reaper._interval_seconds = 120.0
    loop = HighScaleWorkerLoop(
        coordinators=(("svc-a", _Coordinator([])), ("svc-b", _Coordinator([]))),  # type: ignore[arg-type]
        domains=("request",),
        interval_seconds=0,
        deletion_sweepers=(("svc-a", None), ("svc-b", None)),
        publication_reaper=reaper,
        control_plane=_SlotControl({"svc-a": False, "svc-b": True}),
    )
    loop._run_publication_reaper()

    assert calls == [
        ("svc-a", "__publication_reaper__", 120.0),
        ("svc-b", "__publication_reaper__", 120.0),
    ]
    reaper.maybe_reap.assert_called_once_with("svc-b")

    # Non-numeric interval on a mock reaper falls back to 60.0s.
    calls.clear()
    mock_interval_reaper = MagicMock()
    loop_mock_interval = HighScaleWorkerLoop(
        coordinators=(("svc-b", _Coordinator([])),),  # type: ignore[arg-type]
        domains=("request",),
        interval_seconds=0,
        deletion_sweepers=(("svc-b", None),),
        publication_reaper=mock_interval_reaper,
        control_plane=_SlotControl({"svc-b": True}),
    )
    loop_mock_interval._run_publication_reaper()
    assert calls == [("svc-b", "__publication_reaper__", 60.0)]
    mock_interval_reaper.maybe_reap.assert_called_once_with("svc-b")

    # Control plane without try_acquire_discovery_slot preserves ungated behavior.
    ungated_reaper = MagicMock()
    loop_ungated = HighScaleWorkerLoop(
        coordinators=(("svc-a", _Coordinator([])),),  # type: ignore[arg-type]
        domains=("request",),
        interval_seconds=0,
        deletion_sweepers=(("svc-a", None),),
        publication_reaper=ungated_reaper,
        control_plane=object(),
    )
    loop_ungated._run_publication_reaper()
    ungated_reaper.maybe_reap.assert_called_once_with("svc-a")


@pytest.mark.no_postgres
def test_worker_loop_skips_publication_reaper_when_service_lock_busy_and_releases_on_error() -> None:
    from contextlib import contextmanager

    events: list[str] = []
    slot_calls: list[tuple[str, str, float]] = []

    class _LockControl:
        def __init__(self, allowed: dict[str, bool]) -> None:
            self._allowed = allowed

        @contextmanager
        def try_service_lock(self, service_id: str, name: str):
            acquired = self._allowed[service_id]
            events.append(f"enter:{service_id}:{name}:{acquired}")
            try:
                yield acquired
            finally:
                events.append(f"exit:{service_id}:{name}")

        def try_acquire_discovery_slot(self, service_id: str, domain: str, *, min_interval_seconds: float) -> bool:
            slot_calls.append((service_id, domain, min_interval_seconds))
            return True

    reaped: list[str] = []

    def _maybe_reap(service_id: str) -> None:
        reaped.append(service_id)
        if service_id == "svc-b":
            raise RuntimeError("reap failed")

    reaper = MagicMock()
    reaper._interval_seconds = 60.0
    reaper.maybe_reap.side_effect = _maybe_reap
    loop = HighScaleWorkerLoop(
        coordinators=(
            ("svc-a", _Coordinator([])),  # type: ignore[arg-type]
            ("svc-b", _Coordinator([])),  # type: ignore[arg-type]
            ("svc-c", _Coordinator([])),  # type: ignore[arg-type]
        ),
        domains=("request",),
        interval_seconds=0,
        deletion_sweepers=(("svc-a", None), ("svc-b", None), ("svc-c", None)),
        publication_reaper=reaper,
        control_plane=_LockControl({"svc-a": False, "svc-b": True, "svc-c": True}),
    )
    loop._run_publication_reaper()

    assert slot_calls == [
        ("svc-b", "__publication_reaper__", 60.0),
        ("svc-c", "__publication_reaper__", 60.0),
    ]
    assert reaped == ["svc-b", "svc-c"]
    assert events == [
        "enter:svc-a:__publication_reaper__:False",
        "exit:svc-a:__publication_reaper__",
        "enter:svc-b:__publication_reaper__:True",
        "exit:svc-b:__publication_reaper__",
        "enter:svc-c:__publication_reaper__:True",
        "exit:svc-c:__publication_reaper__",
    ]


@pytest.mark.no_postgres
@pytest.mark.parametrize("deletion_enabled", ["0", "1"])
def test_build_worker_from_environment_always_wires_publication_reaper(
    monkeypatch: pytest.MonkeyPatch, deletion_enabled: str
) -> None:
    monkeypatch.setenv("HIGH_SCALE_SERVICE_IDS", "svc-test")
    monkeypatch.setenv("HIGH_SCALE_DELETION_ENABLED", deletion_enabled)
    monkeypatch.setattr(worker, "from_environment", lambda: _config("local"))
    monkeypatch.setattr(worker, "ClickHouseClient", lambda _s: MagicMock())
    monkeypatch.setattr(worker.app_config, "load_clickhouse_config", lambda: MagicMock())
    monkeypatch.setattr(worker.app_config, "load_config", lambda _sid: {})
    monkeypatch.setattr("backend.core.metadata.base.ensure_pg_schema", lambda: None)
    monkeypatch.setattr("backend.utils.runtime_modes.validate_mock_modes", lambda: None)
    monkeypatch.setattr(
        "backend.core.fos_client.get_source_for_service",
        lambda _sid: {"bucket": "bkt", "prefix": "raw/"},
    )
    monkeypatch.setattr("backend.core.fos_client._get_fos_client", lambda _src: MagicMock())
    ctrl_mock = MagicMock()
    monkeypatch.setattr(worker, "PostgresControlPlane", lambda: ctrl_mock)
    sentinel_reaper = MagicMock()
    monkeypatch.setattr(worker, "reaper_from_environment", lambda _c, _ch: sentinel_reaper)

    built = worker.build_worker_from_environment()
    assert built._publication_reaper is sentinel_reaper
    if deletion_enabled == "0":
        assert built._deletion_sweepers == (("svc-test", None),)
    else:
        sweeper = dict(built._deletion_sweepers)["svc-test"]
        assert sweeper is not None
        assert sweeper._publication_reaper is sentinel_reaper


@dataclass
class _QueryingCoordinator:
    seen_at_start: list[int] = field(default_factory=list)

    def run_page(self, *, service_id: str, domain: str) -> PageRun:
        from backend.utils.telemetry import get_queries

        self.seen_at_start.append(len(get_queries()))
        get_queries().extend({"sql": "SELECT 1"} for _ in range(50))
        return PageRun(None, None, 1, 1, 0, 0)


@pytest.mark.no_postgres
def test_worker_run_once_clears_tracked_queries_so_the_loop_never_accumulates_them() -> None:
    from backend.utils.telemetry import clear_queries

    clear_queries()
    coordinator = _QueryingCoordinator()
    loop = HighScaleWorkerLoop(
        coordinator=coordinator,  # type: ignore[arg-type]
        service_ids=("svc",),
        domains=("request",),
        interval_seconds=0,
    )

    for _ in range(3):
        loop.run_once()

    assert coordinator.seen_at_start == [0, 0, 0]


@pytest.mark.no_postgres
def test_pages_per_tick_below_the_service_count_is_raised_to_one_page_per_service() -> None:
    loop, coordinator = _loop(("svc-a", "svc-b", "svc-c"), ("request",), pages_per_tick=1)

    loop.run_once()

    assert sorted(coordinator.calls) == [("svc-a", "request"), ("svc-b", "request"), ("svc-c", "request")]


@pytest.mark.no_postgres
def test_build_worker_from_environment_skips_services_without_a_usable_source(
    monkeypatch: pytest.MonkeyPatch, caplog: pytest.LogCaptureFixture
) -> None:
    sources = {
        "svc-good": {"bucket": "bkt", "prefix": "raw/"},
        "svc-missing": None,
        "svc-no-bucket": {"bucket": "", "prefix": "raw/"},
    }
    monkeypatch.setenv("HIGH_SCALE_SERVICE_IDS", "svc-missing,svc-good,svc-no-bucket")
    monkeypatch.setenv("HIGH_SCALE_PAGES_PER_TICK", "1")
    monkeypatch.setattr(worker, "from_environment", lambda: _config("local"))
    monkeypatch.setattr(worker, "ClickHouseClient", lambda _s: MagicMock())
    monkeypatch.setattr(worker.app_config, "load_clickhouse_config", lambda: MagicMock())
    monkeypatch.setattr(worker.app_config, "load_config", lambda _sid: {})
    monkeypatch.setattr("backend.core.metadata.base.ensure_pg_schema", lambda: None)
    monkeypatch.setattr("backend.utils.runtime_modes.validate_mock_modes", lambda: None)
    monkeypatch.setattr("backend.core.fos_client.get_source_for_service", lambda sid: sources[sid])
    monkeypatch.setattr("backend.core.fos_client._get_fos_client", lambda _src: MagicMock())
    monkeypatch.setattr(worker, "PostgresControlPlane", lambda: MagicMock())
    monkeypatch.setattr(worker, "reaper_from_environment", lambda _c, _ch: MagicMock())

    with caplog.at_level(logging.WARNING, logger=worker._worker_logger.name):
        built = worker.build_worker_from_environment()

    assert [sid for sid, _ in built._coordinators] == ["svc-good"]
    assert [sid for sid, _ in built._deletion_sweepers] == ["svc-good"]
    skipped = [r for r in caplog.records if "without a usable FOS source" in r.getMessage()]
    assert sorted(r.service_id for r in skipped) == ["svc-missing", "svc-no-bucket"]


@pytest.mark.no_postgres
@pytest.mark.parametrize(
    ("raw_period", "expected"),
    [
        (10, 5.0),
        (20, 10.0),
        (60, 15.0),
        (300, 15.0),
        (5, 5.0),
        ("10", 5.0),
        (None, 15.0),
        ("", 15.0),
        ("invalid", 15.0),
        (0, 15.0),
        (-10, 15.0),
        (True, 15.0),
        (False, 15.0),
        (float("nan"), 15.0),
        (float("inf"), 15.0),
    ],
)
def test_discovery_interval_for_period_clamps_and_falls_back(raw_period: Any, expected: float) -> None:
    assert worker.discovery_interval_for_period(raw_period) == expected


@pytest.mark.no_postgres
def test_credential_signature_changes_when_log_period_changes() -> None:
    base = {
        "fos_access_key_id": "ak",
        "fos_secret_access_key": "sk",
        "fos_bucket": "bkt",
        "fos_prefix": "raw/",
        "fos_region": "us-east",
    }
    sig_10 = worker._credential_signature({**base, "log_period": 10})
    sig_60 = worker._credential_signature({**base, "log_period": 60})
    sig_300 = worker._credential_signature({**base, "log_period": 300})
    assert len({sig_10, sig_60, sig_300}) == 3

    sig_rum_off = worker._credential_signature(
        {**base, "log_period": 60, "rum_enabled": False, "rum": {"log_period": 10}}
    )
    sig_rum_on_10 = worker._credential_signature(
        {**base, "log_period": 60, "rum_enabled": True, "rum": {"log_period": 10}}
    )
    sig_rum_on_60 = worker._credential_signature(
        {**base, "log_period": 60, "rum_enabled": True, "rum": {"log_period": 60}}
    )
    assert len({sig_rum_off, sig_rum_on_10, sig_rum_on_60}) == 3


@pytest.mark.no_postgres
def test_build_worker_from_environment_derives_discovery_interval_from_log_period_and_ignores_env(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    configs: dict[str, dict[str, Any]] = {
        "svc-fast": {"log_period": 10, "fos_bucket": "bkt", "fos_prefix": "raw/"},
        "svc-std": {"log_period": 60, "fos_bucket": "bkt", "fos_prefix": "raw/"},
        "svc-rum-fast": {
            "log_period": 60,
            "rum_enabled": True,
            "rum": {"log_period": 10},
            "fos_bucket": "bkt",
            "fos_prefix": "raw/",
        },
        "svc-rum-off": {
            "log_period": 60,
            "rum_enabled": False,
            "rum": {"log_period": 10},
            "fos_bucket": "bkt",
            "fos_prefix": "raw/",
        },
        "svc-unset": {"fos_bucket": "bkt", "fos_prefix": "raw/"},
    }
    monkeypatch.setenv("HIGH_SCALE_SERVICE_IDS", ",".join(configs))
    monkeypatch.setenv("HIGH_SCALE_DISCOVERY_INTERVAL_SECONDS", "999")
    monkeypatch.setattr(worker, "from_environment", lambda: _config("local"))
    monkeypatch.setattr(worker, "ClickHouseClient", lambda _s: MagicMock())
    monkeypatch.setattr(worker.app_config, "load_clickhouse_config", lambda: MagicMock())
    monkeypatch.setattr(worker.app_config, "load_config", lambda sid: configs[sid])
    monkeypatch.setattr(
        worker.app_config,
        "config_to_source",
        lambda cfg: {"bucket": cfg["fos_bucket"], "prefix": cfg["fos_prefix"]},
    )
    monkeypatch.setattr("backend.core.metadata.base.ensure_pg_schema", lambda: None)
    monkeypatch.setattr("backend.utils.runtime_modes.validate_mock_modes", lambda: None)
    monkeypatch.setattr(
        "backend.core.fos_client.get_source_for_service",
        lambda _sid: {"bucket": "bkt", "prefix": "raw/"},
    )
    monkeypatch.setattr("backend.core.fos_client._get_fos_client", lambda _src: MagicMock())
    monkeypatch.setattr("backend.core.fos_client.clear_fos_client", lambda _sid: None)
    monkeypatch.setattr(worker, "PostgresControlPlane", lambda: MagicMock())
    monkeypatch.setattr(worker, "reaper_from_environment", lambda _c, _ch: MagicMock())

    built = worker.build_worker_from_environment()
    intervals = {sid: coord._min_discovery_interval_seconds for sid, coord in built._coordinators}
    assert intervals == {
        "svc-fast": 5.0,
        "svc-std": 15.0,
        "svc-rum-fast": 5.0,
        "svc-rum-off": 15.0,
        "svc-unset": 15.0,
    }

    configs["svc-std"] = {**configs["svc-std"], "log_period": 10}
    assert built._refresh_fn is not None
    refreshed = built._refresh_fn()
    assert refreshed is not None
    refreshed_intervals = {sid: coord._min_discovery_interval_seconds for sid, coord in refreshed[0]}
    assert refreshed_intervals["svc-std"] == 5.0


@pytest.mark.no_postgres
@pytest.mark.parametrize(
    ("periods", "expected"),
    [
        ((10,), 2.5),
        ((5,), 1.25),
        ((1,), 1.0),
        ((60,), 5.0),
        ((300,), 5.0),
        ((60, 10), 2.5),
        ((60, "5"), 1.25),
        ((60, None, 0, -10, True, False, "invalid", float("nan"), float("inf")), 5.0),
        ((), 2.0),
        ((None, "", "invalid", 0, -10, True, False, float("nan"), float("inf")), 2.0),
    ],
)
def test_worker_interval_for_periods_clamps_and_falls_back(periods: tuple[Any, ...], expected: float) -> None:
    assert worker.worker_interval_for_periods(periods) == expected


@pytest.mark.no_postgres
def test_build_worker_from_environment_derives_worker_interval_and_refreshes(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    configs: dict[str, dict[str, Any]] = {
        "svc-std": {"service_id": "svc-std", "log_period": 60, "fos_bucket": "bkt", "fos_prefix": "raw/"},
        "svc-slow": {"service_id": "svc-slow", "log_period": 300, "fos_bucket": "bkt", "fos_prefix": "raw/"},
    }
    monkeypatch.delenv("HIGH_SCALE_SERVICE_IDS", raising=False)
    monkeypatch.setenv("HIGH_SCALE_WORKER_INTERVAL_SECONDS", "999")
    monkeypatch.setattr(worker, "from_environment", lambda: _config("local"))
    monkeypatch.setattr(worker, "ClickHouseClient", lambda _s: MagicMock())
    monkeypatch.setattr(worker.app_config, "load_clickhouse_config", lambda: MagicMock())
    monkeypatch.setattr(worker.app_config, "list_configs", lambda: list(configs.values()))
    monkeypatch.setattr(worker.app_config, "load_config", lambda sid: configs[sid])
    monkeypatch.setattr(
        worker.app_config,
        "config_to_source",
        lambda cfg: {"bucket": cfg["fos_bucket"], "prefix": cfg["fos_prefix"]},
    )
    monkeypatch.setattr("backend.core.metadata.base.ensure_pg_schema", lambda: None)
    monkeypatch.setattr("backend.utils.runtime_modes.validate_mock_modes", lambda: None)
    monkeypatch.setattr(
        "backend.core.fos_client.get_source_for_service",
        lambda _sid: {"bucket": "bkt", "prefix": "raw/"},
    )
    monkeypatch.setattr("backend.core.fos_client._get_fos_client", lambda _src: MagicMock())
    monkeypatch.setattr("backend.core.fos_client.clear_fos_client", lambda _sid: None)
    monkeypatch.setattr(worker, "PostgresControlPlane", lambda: MagicMock())
    monkeypatch.setattr(worker, "reaper_from_environment", lambda _c, _ch: MagicMock())

    built = worker.build_worker_from_environment()
    assert built._interval_seconds == 5.0

    # Force _maybe_refresh to run on each assertion below.
    configs["svc-std"] = {**configs["svc-std"], "log_period": 10}
    built._last_refresh = 0.0
    built._maybe_refresh()
    assert built._interval_seconds == 2.5

    configs["svc-std"] = {**configs["svc-std"], "log_period": 60, "rum_enabled": True, "rum": {"log_period": 5}}
    built._last_refresh = 0.0
    built._maybe_refresh()
    assert built._interval_seconds == 1.25

    configs["svc-std"] = {**configs["svc-std"], "rum_enabled": False}
    built._last_refresh = 0.0
    built._maybe_refresh()
    assert built._interval_seconds == 5.0

    configs.clear()
    built._last_refresh = 0.0
    built._maybe_refresh()
    assert built._interval_seconds == 2.0

    configs["svc-new"] = {"service_id": "svc-new", "log_period": 10, "fos_bucket": "bkt", "fos_prefix": "raw/"}
    built._last_refresh = 0.0
    built._maybe_refresh()
    assert built._interval_seconds == 2.5


@pytest.mark.no_postgres
def test_build_worker_from_environment_falls_back_when_no_services_bound(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("HIGH_SCALE_SERVICE_IDS", raising=False)
    monkeypatch.setenv("HIGH_SCALE_WORKER_INTERVAL_SECONDS", "999")
    monkeypatch.setattr(worker, "from_environment", lambda: _config("local"))
    monkeypatch.setattr(worker, "ClickHouseClient", lambda _s: MagicMock())
    monkeypatch.setattr(worker.app_config, "load_clickhouse_config", lambda: MagicMock())
    monkeypatch.setattr(worker.app_config, "list_configs", lambda: [])
    monkeypatch.setattr("backend.core.metadata.base.ensure_pg_schema", lambda: None)
    monkeypatch.setattr("backend.utils.runtime_modes.validate_mock_modes", lambda: None)
    monkeypatch.setattr(worker, "PostgresControlPlane", lambda: MagicMock())
    monkeypatch.setattr(worker, "reaper_from_environment", lambda _c, _ch: MagicMock())

    built = worker.build_worker_from_environment()
    assert built._interval_seconds == 2.0


@pytest.mark.no_postgres
def test_build_worker_from_environment_defaults_snapshot_bytes_to_32_mib(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.delenv("HIGH_SCALE_SERVICE_IDS", raising=False)
    monkeypatch.delenv("HIGH_SCALE_SNAPSHOT_MAX_BYTES", raising=False)
    monkeypatch.delenv("HIGH_SCALE_SNAPSHOT_CACHE_MAX_BYTES", raising=False)
    monkeypatch.setattr(worker, "from_environment", lambda: _config("local"))
    monkeypatch.setattr(worker, "ClickHouseClient", lambda _s: MagicMock())
    monkeypatch.setattr(worker.app_config, "load_clickhouse_config", lambda: MagicMock())
    monkeypatch.setattr(worker.app_config, "list_configs", lambda: [])
    monkeypatch.setattr("backend.core.metadata.base.ensure_pg_schema", lambda: None)
    monkeypatch.setattr("backend.utils.runtime_modes.validate_mock_modes", lambda: None)
    monkeypatch.setattr(worker, "PostgresControlPlane", lambda: MagicMock())
    monkeypatch.setattr(worker, "reaper_from_environment", lambda _c, _ch: MagicMock())

    worker.build_worker_from_environment()
    assert os.environ["HIGH_SCALE_SNAPSHOT_MAX_BYTES"] == str(32 * 1024 * 1024)
    assert os.environ["HIGH_SCALE_SNAPSHOT_CACHE_MAX_BYTES"] == str(32 * 1024 * 1024)

    monkeypatch.setenv("HIGH_SCALE_SNAPSHOT_MAX_BYTES", str(4 * 1024 * 1024))
    monkeypatch.setenv("HIGH_SCALE_SNAPSHOT_CACHE_MAX_BYTES", str(6 * 1024 * 1024))
    worker.build_worker_from_environment()
    assert os.environ["HIGH_SCALE_SNAPSHOT_MAX_BYTES"] == str(4 * 1024 * 1024)
    assert os.environ["HIGH_SCALE_SNAPSHOT_CACHE_MAX_BYTES"] == str(6 * 1024 * 1024)


@pytest.mark.no_postgres
def test_has_full_page_skips_sleep_when_processed_reaches_max_batch_objects(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    monkeypatch.setenv("HIGH_SCALE_MAX_BATCH_OBJECTS", "10")
    coord = _Coordinator([])
    coord._page_size = 500  # type: ignore[attr-defined]
    loop = HighScaleWorkerLoop(
        coordinators=(("svc", coord),),  # type: ignore[arg-type]
        domains=("request",),
        interval_seconds=2.0,
    )
    full_batch = (worker.WorkerPageResult("svc", "request", PageRun(None, None, 10, 10, 0, 0)),)
    partial_batch = (worker.WorkerPageResult("svc", "request", PageRun(None, None, 9, 9, 0, 0)),)
    assert loop._has_full_page(full_batch) is True
    assert loop._has_full_page(partial_batch) is False


def test_has_full_page_skips_sleep_when_pg_has_queued_discovered_rows(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from uuid import uuid4

    from backend.high_scale.postgres_control import PostgresControlPlane

    monkeypatch.setenv("HIGH_SCALE_MAX_BATCH_OBJECTS", "50")
    sid = f"svc-{uuid4().hex[:8]}"
    control = PostgresControlPlane()
    control.create_schema()
    owner = control.initialize_owner(sid, owner="high_scale", source_cursor="__initial__")
    coord = _Coordinator([])
    coord._page_size = 500  # type: ignore[attr-defined]
    loop = HighScaleWorkerLoop(
        coordinators=(("svc-other", coord), (sid, coord)),  # type: ignore[arg-type]
        domains=("request",),
        interval_seconds=2.0,
        control_plane=control,
    )
    res = (worker.WorkerPageResult(sid, "request", PageRun(None, None, 0, 4, 0, 0)),)
    assert loop._has_full_page(res) is False

    control.discover_source(
        sid,
        "request",
        f"raw/request/{uuid4().hex}.log",
        "sha256:abc",
        size_bytes=123,
        version="v1",
        expected_owner="high_scale",
        expected_owner_epoch=owner.owner_epoch,
    )
    assert loop._has_full_page(res) is True
    errored = (worker.WorkerPageResult(sid, "request", None, RuntimeError("boom")),)
    assert loop._has_full_page(errored) is False


@pytest.mark.no_postgres
def test_worker_loop_archive_flush_drain_loop_is_bounded_and_respects_thresholds(
    monkeypatch: pytest.MonkeyPatch,
) -> None:
    from backend.high_scale.ingest_controller.deferred_archive import SnapshotFlushResult

    monkeypatch.setenv("HIGH_SCALE_SNAPSHOT_MAX_OBJECTS", "10")
    monkeypatch.setenv("HIGH_SCALE_SNAPSHOT_MAX_BYTES", "1000")

    with pytest.raises(ValueError, match="archive flush max iterations must be positive"):
        HighScaleWorkerLoop(
            coordinator=_Coordinator([]),  # type: ignore[arg-type]
            service_ids=("svc-a",),
            domains=("request",),
            archive_flush_max_iterations=0,
        )

    class _FakeControl:
        def __init__(self, backlog: dict[str, tuple[int, int]]) -> None:
            self.backlog = backlog

        def unarchived_appended_summary(self, service_id: str, domain: str):
            count, total_bytes = self.backlog[domain]
            return (count, total_bytes, None)

    class _DrainCoordinator:
        def __init__(self, control: _FakeControl, plan: dict[str, list[Any]]) -> None:
            self._control = control
            self.plan = plan
            self.calls: list[str] = []

        def run_page(self, *, service_id: str, domain: str):
            return MagicMock()

        def flush_archive_snapshot(self, *, service_id: str, domain: str, snapshot_interval_minutes: int = 5):
            self.calls.append(domain)
            flushed, new_count, new_bytes = self.plan[domain].pop(0)
            if isinstance(flushed, Exception):
                raise flushed
            self._control.backlog[domain] = (new_count, new_bytes)
            return SnapshotFlushResult(service_id, domain, None, flushed, 0, 0)

    ctrl = _FakeControl(
        {
            "drain_count": (30, 100),
            "drain_bytes": (2, 2500),
            "stops_zero": (50, 5000),
            "capped": (100, 10_000),
            "errors": (50, 5000),
        }
    )
    coord = _DrainCoordinator(
        ctrl,
        {
            "drain_count": [(10, 20, 100), (10, 10, 100), (5, 5, 50)],
            "drain_bytes": [(2, 2, 1200), (2, 1, 500)],
            "stops_zero": [(0, 50, 5000)],
            "capped": [(10, 90, 9000), (10, 80, 8000), (10, 70, 7000)],
            "errors": [(10, 40, 4000), (RuntimeError("boom"), 40, 4000)],
        },
    )
    loop = HighScaleWorkerLoop(
        coordinator=coord,  # type: ignore[arg-type]
        service_ids=("svc-a",),
        domains=("drain_count", "drain_bytes", "stops_zero", "capped", "errors"),
        control_plane=ctrl,
        interval_seconds=0.0,
        archive_flush_check_interval_seconds=0.0,
        archive_flush_max_iterations=2,
    )
    loop._run_archive_flushes()
    assert coord.calls == [
        "drain_count",
        "drain_count",  # capped at 2 even though backlog=10 >= 10
        "drain_bytes",
        "drain_bytes",  # drops to 500 < 1000
        "stops_zero",  # stops immediately when sources_flushed == 0
        "capped",
        "capped",  # capped at max_iterations=2
        "errors",
        "errors",  # breaks out on error without blocking remaining domains
    ]


def test_has_full_page_skips_sleep_when_pg_rows_are_in_backoff(monkeypatch: pytest.MonkeyPatch) -> None:
    from uuid import uuid4

    from backend.high_scale.postgres_control import PostgresControlPlane

    monkeypatch.setenv("HIGH_SCALE_MAX_BATCH_OBJECTS", "50")
    sid = f"svc-{uuid4().hex[:8]}"
    control = PostgresControlPlane()
    control.create_schema()
    owner = control.initialize_owner(sid, owner="high_scale", source_cursor="__initial__")
    key = f"raw/request/{uuid4().hex}.log"
    control.discover_source(
        sid,
        "request",
        key,
        "sha256:backoff",
        size_bytes=123,
        version="v1",
        expected_owner="high_scale",
        expected_owner_epoch=owner.owner_epoch,
    )
    claimed = control.claim_sources_batch(sid, [key], "w1", expected_owner_epoch=owner.owner_epoch)
    control.fail_sources_batch(
        sid,
        [key],
        expected_owner_epoch=owner.owner_epoch,
        error="transient error",
        claim_tokens=[claimed[0].claim_token],
    )
    coord = _Coordinator([])
    coord._page_size = 500  # type: ignore[attr-defined]
    loop = HighScaleWorkerLoop(
        coordinators=((sid, coord),),  # type: ignore[arg-type]
        domains=("request",),
        interval_seconds=2.0,
        control_plane=control,
    )
    res = (worker.WorkerPageResult(sid, "request", PageRun(None, None, 0, 0, 0, 0)),)
    assert loop._has_full_page(res) is False
    with control.transaction() as conn:
        conn.execute(
            "UPDATE high_scale_source_objects SET retry_after = clock_timestamp() - interval '1 second' "
            "WHERE service_id=%s AND object_key=%s",
            (sid, key),
        )
    assert loop._has_full_page(res) is True


@pytest.mark.no_postgres
def test_build_worker_from_environment_registers_strong_delete_listener_and_unregisters_on_close(
    monkeypatch: pytest.MonkeyPatch,
    caplog: pytest.LogCaptureFixture,
) -> None:
    import gc
    from uuid import uuid4

    from backend.core.clickhouse.client import notify_batch_deleted

    deleted: list[tuple[tuple[str, ...], str]] = []
    fail_once = [True]

    class _Control:
        def create_schema(self) -> None:
            pass

        def mark_reaper_batch_deleted(self, table_names, batch_uuid: str) -> int:
            deleted.append((tuple(table_names), batch_uuid))
            if fail_once[0]:
                fail_once[0] = False
                raise RuntimeError("transient pg error")
            return 1

    monkeypatch.delenv("HIGH_SCALE_SERVICE_IDS", raising=False)
    monkeypatch.setattr(worker, "from_environment", lambda: _config("local"))
    monkeypatch.setattr(worker, "ClickHouseClient", lambda _s: MagicMock())
    monkeypatch.setattr(worker.app_config, "load_clickhouse_config", lambda: MagicMock())
    monkeypatch.setattr(worker.app_config, "list_configs", lambda: [])
    monkeypatch.setattr("backend.core.metadata.base.ensure_pg_schema", lambda: None)
    monkeypatch.setattr("backend.utils.runtime_modes.validate_mock_modes", lambda: None)
    monkeypatch.setattr(worker, "PostgresControlPlane", lambda: _Control())
    monkeypatch.setattr(worker, "reaper_from_environment", lambda _c, _ch: None)

    built = worker.build_worker_from_environment()
    try:
        gc.collect()
        u1 = str(uuid4())
        u2 = str(uuid4())
        with caplog.at_level(logging.WARNING, logger=worker._worker_logger.name):
            notify_batch_deleted("request_facts", u1.upper())
            notify_batch_deleted("request_facts", u2)
        assert deleted == [(("request_facts",), u1), (("request_facts",), u2)]
        assert "shared present cache delete marker failed" in caplog.text
    finally:
        built.close()

    u3 = str(uuid4())
    notify_batch_deleted("request_facts", u3)
    assert deleted == [(("request_facts",), u1), (("request_facts",), u2)]
