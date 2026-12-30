from __future__ import annotations

import importlib
import threading
from collections.abc import Callable, Iterator
from concurrent.futures import ThreadPoolExecutor
from datetime import UTC, datetime
from pathlib import Path
from types import SimpleNamespace
from typing import Any, cast
from unittest.mock import MagicMock, patch

import httpx
import pytest

from backend import config
from backend.core import lifespan
from backend.core.clickhouse import ClickHouseClient, ClickHouseError
from backend.core.clickhouse.workload import (
    BACKGROUND_WORKLOAD,
    INGEST_WORKLOAD,
    PAGE_WORKLOAD,
    current_workload,
    workload_scope,
)
from backend.high_scale import cold_start_restore, worker
from backend.high_scale.insights import evaluator, rollup_migration
from backend.utils.telemetry import get_process_context_with_fallback, process_context_scope

pytestmark = pytest.mark.no_postgres

Handler = Callable[[httpx.Request], httpx.Response]


def _ok(rows: list[dict[str, Any]] | None = None) -> httpx.Response:
    return httpx.Response(200, json={"data": rows or [{"ok": 1}], "statistics": {}})


def _refusal(code: int, text: str, status: int = 500) -> httpx.Response:
    return httpx.Response(status, headers={"X-ClickHouse-Exception-Code": str(code)}, text=f"Code: {code}. {text}")


@pytest.fixture
def make_client() -> Iterator[Callable[[Handler], ClickHouseClient]]:
    opened: list[ClickHouseClient] = []

    def build(handler: Handler) -> ClickHouseClient:
        settings = config.ClickHouseConfig(
            host="localhost", port=8123, database="analytics", user="default", password="", secure=False
        )
        opened.append(ClickHouseClient(settings, transport=httpx.MockTransport(handler)))
        return opened[-1]

    yield build
    for client in opened:
        client.close()


@pytest.fixture
def sent(make_client: Callable[[Handler], ClickHouseClient]) -> tuple[ClickHouseClient, list[str | None]]:
    workloads: list[str | None] = []

    def handler(request: httpx.Request) -> httpx.Response:
        workloads.append(request.url.params.get("workload"))
        return _ok()

    return make_client(handler), workloads


def test_page_query_is_never_classed_by_another_threads_background_work(
    sent: tuple[ClickHouseClient, list[str | None]],
) -> None:
    from backend.cron.scheduler.lifecycle import cron_task

    client, workloads = sent
    in_job, release = threading.Event(), threading.Event()

    @cron_task("reaper", job_name="reaper")
    def job(_service_id: str) -> None:
        in_job.set()
        assert release.wait(5)
        client.execute("SELECT 1")

    background = threading.Thread(target=job, args=("svc",))
    background.start()
    try:
        assert in_job.wait(5)
        assert get_process_context_with_fallback() == "reaper"
        client.execute("SELECT 1")
        assert workloads == [PAGE_WORKLOAD]
    finally:
        release.set()
        background.join(5)
    assert workloads == [PAGE_WORKLOAD, BACKGROUND_WORKLOAD]


def test_scheduled_jobs_run_in_the_background_workload_and_leave_their_thread_clean() -> None:
    from backend.cron.scheduler import lifecycle

    seen: list[str | None] = []

    @lifecycle.cron_task("rum_sync", job_name="rum_sync")
    def service_job(_service_id: str) -> None:
        seen.append(current_workload())

    @lifecycle.global_job("sweep", color="0", tag="t", label="l")
    def job_for_all_services() -> str:
        seen.append(current_workload())
        return "done"

    pool = ThreadPoolExecutor(max_workers=1)
    with (
        patch.object(lifecycle, "_get_watchdog_executor", return_value=pool),
        patch.object(lifecycle, "record_job_run"),
    ):
        service_job("svc")
        job_for_all_services()
        assert pool.submit(current_workload).result(5) is None
    pool.shutdown()
    assert seen == [BACKGROUND_WORKLOAD, BACKGROUND_WORKLOAD]
    assert current_workload() is None


def test_backend_threads_that_no_page_waits_for_run_in_the_background_workload(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: dict[str, str | None] = {}
    done = threading.Event()

    def note(name: str) -> Callable[..., None]:
        return lambda *_a, **_k: seen.__setitem__(name, current_workload())

    stop = threading.Event()

    def migration_control_plane() -> None:
        note("rollup_migration")()
        stop.set()
        raise RuntimeError("no database here")

    monkeypatch.setattr(rollup_migration, "PostgresControlPlane", migration_control_plane)
    rollup_migration.start_rollup_migration_worker(object(), ["svc"], stop).join(5)

    stop_refresher = threading.Event()

    def refresh() -> None:
        note("usage_refresher")()
        stop_refresher.set()
        done.set()

    monkeypatch.setattr(lifespan, "_refresh_all_usage_storage", refresh)
    lifespan._start_usage_storage_refresher(stop_refresher, interval_seconds=0.001).join(5)
    assert done.is_set()

    modules = {
        "backend.routers.admin": SimpleNamespace(compute_sync_status_cached=note("warm_sync")),
        "backend.routers.session_scoring.scoring_vcl": SimpleNamespace(prewarm_scoring_status=note("warm_scoring")),
        "backend.services.log_accounting": SimpleNamespace(prewarm_log_accounting=note("warm_accounting")),
        "backend.routers.usage": SimpleNamespace(prewarm_usage_storage=note("warm_usage")),
    }
    monkeypatch.setattr(lifespan._fos, "get_source_for_service", lambda _sid: {"name": "svc"})
    monkeypatch.setattr("backend.core.metadata.reap_running_cron_runs", lambda _sid: 0)
    monkeypatch.setattr(lifespan.importlib, "import_module", modules.__getitem__)
    lifespan._initialize_service({"service_id": "svc"})

    assert seen == dict.fromkeys(
        ["rollup_migration", "usage_refresher", "warm_sync", "warm_scoring", "warm_accounting", "warm_usage"],
        BACKGROUND_WORKLOAD,
    )


def test_worker_reads_and_writes_as_ingest_but_sweeps_and_reaps_as_background(
    monkeypatch: pytest.MonkeyPatch, sent: tuple[ClickHouseClient, list[str | None]]
) -> None:
    client, workloads = sent
    monkeypatch.delenv("HIGH_SCALE_SERVICE_IDS", raising=False)
    for name, value in {
        "CLICKHOUSE_URL": "http://clickhouse",
        "HIGH_SCALE_FOS_BUCKET": "archive",
        "HIGH_SCALE_ARCHIVE_MANIFEST_DSN": "postgresql://manifest",
        "HIGH_SCALE_WORKER_QUEUE_URL": "redis://queue",
    }.items():
        monkeypatch.setenv(name, value)
    monkeypatch.setattr(worker.app_config, "list_configs", lambda: [])
    monkeypatch.setattr(worker.app_config, "load_clickhouse_config", lambda: MagicMock())
    monkeypatch.setattr(worker, "ClickHouseClient", lambda _settings: client)
    monkeypatch.setattr("backend.core.metadata.base.ensure_pg_schema", lambda: None)
    monkeypatch.setattr("backend.utils.runtime_modes.validate_mock_modes", lambda: None)
    monkeypatch.setattr(worker, "PostgresControlPlane", lambda: MagicMock())
    monkeypatch.setattr(worker, "reaper_from_environment", lambda _control, _client: None)
    monkeypatch.setattr("backend.high_scale.archive.clickhouse_batch.install_clickhouse_schema", lambda _client: None)
    loop = worker.build_worker_from_environment()
    with ThreadPoolExecutor(max_workers=1) as pool:
        pool.submit(client.execute, "SELECT 1").result(5)
    assert workloads == [INGEST_WORKLOAD]

    def query(*_a: Any, **_k: Any) -> None:
        client.execute("SELECT 1")

    loop._sweep_targets((("svc", cast(Any, SimpleNamespace(sweep=query))),))
    loop._coordinators = (("svc", MagicMock()),)
    loop._publication_reaper = cast(Any, SimpleNamespace(maybe_reap=query))
    loop._run_publication_reaper()
    assert workloads == [INGEST_WORKLOAD, BACKGROUND_WORKLOAD, BACKGROUND_WORKLOAD]


@pytest.mark.parametrize(
    "module",
    [
        "aggregates_v2_migration",
        "hourly_rollup",
        "insights.rollup_backfill",
        "insights.settled_rollup",
        "perf_dims_v2_migration",
        "publication_reaper",
        "request_facts_v2_migration",
    ],
)
def test_backfill_commands_run_in_the_background_workload(monkeypatch: pytest.MonkeyPatch, module: str) -> None:
    seen: list[str | None] = []

    def connect() -> None:
        seen.append(current_workload())
        raise RuntimeError("stop here")

    monkeypatch.setattr("backend.core.clickhouse.get_clickhouse_client", connect)
    monkeypatch.setattr(config, "load_clickhouse_config", connect)
    with pytest.raises(RuntimeError, match="stop here"):
        importlib.import_module(f"backend.high_scale.{module}").main(["--service-id", "svc"])
    assert seen == [BACKGROUND_WORKLOAD]


def test_restoring_the_serving_tables_runs_in_the_ingest_workload(monkeypatch: pytest.MonkeyPatch) -> None:
    seen: list[str | None] = []

    def install_schema(_client: Any) -> None:
        seen.append(current_workload())
        raise RuntimeError("stop here")

    monkeypatch.setattr(cold_start_restore, "_ensure_clickhouse_schema", install_schema)
    with pytest.raises(RuntimeError, match="stop here"):
        cold_start_restore._rebuild_clickhouse_serving_domains(
            sid="svc",
            ctrl=None,
            archive_pub=MagicMock(),
            manifests=[],
            observed=datetime(2026, 1, 1, tzinfo=UTC),
            cfg={},
            active_secrets=[],
            clickhouse_client=object(),
            serving_publication=None,
            aggregates_publication=None,
        )
    assert seen == [INGEST_WORKLOAD]


@pytest.mark.parametrize(
    ("code", "status", "text"),
    [
        (115, 404, "DB::Exception: Unknown setting workload. (UNKNOWN_SETTING)"),
        (164, 500, "DB::Exception: Cannot modify 'workload' setting in readonly mode. (READONLY)"),
        (452, 500, "DB::Exception: Setting workload should not be changed. (SETTING_CONSTRAINT_VIOLATION)"),
        (
            673,
            500,
            "DB::Exception: Could not access resource 'cpu'. Please check `throw_on_unknown_workload` setting."
            " (RESOURCE_ACCESS_DENIED)",
        ),
    ],
)
def test_server_that_refuses_the_workload_setting_still_answers(
    make_client: Callable[[Handler], ClickHouseClient], code: int, status: int, text: str
) -> None:
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return _refusal(code, text, status) if "workload" in request.url.params else _ok([{"n": 3}])

    client = make_client(handler)
    assert client.execute("SELECT 3 AS n") == [{"n": 3}]
    assert client.execute("SELECT 3 AS n") == [{"n": 3}]
    assert ["workload" in r.url.params for r in requests] == [True, False, False]


def test_refused_insert_is_sent_again_whole(make_client: Callable[[Handler], ClickHouseClient]) -> None:
    bodies: list[bytes] = []

    def handler(request: httpx.Request) -> httpx.Response:
        bodies.append(request.content)
        if "workload" in request.url.params:
            return _refusal(115, "Unknown setting workload")
        return httpx.Response(200)

    client = make_client(handler)
    client._request("insert", sql="INSERT INTO t FORMAT JSONEachRow", content=b'{"a": 1}\n', rows_written=1)
    assert bodies == [b'{"a": 1}\n', b'{"a": 1}\n']


def test_only_a_refusal_of_the_setting_is_retried(make_client: Callable[[Handler], ClickHouseClient]) -> None:
    requests: list[httpx.Request] = []

    def handler(request: httpx.Request) -> httpx.Response:
        requests.append(request)
        return _refusal(47, "Unknown expression identifier `workload`", 404)

    client = make_client(handler)
    with pytest.raises(ClickHouseError):
        client.execute("SELECT workload")
    assert [r.url.params.get("workload") for r in requests] == [PAGE_WORKLOAD]


def test_refusals_of_the_workload_and_the_analyzer_are_told_apart(
    make_client: Callable[[Handler], ClickHouseClient],
) -> None:
    requests: list[tuple[bool, str | None]] = []
    refused = {"workload"}

    def handler(request: httpx.Request) -> httpx.Response:
        params = request.url.params
        requests.append(("workload" in params, params.get("enable_analyzer")))
        for name in ("workload", "enable_analyzer"):
            if name in refused and name in params:
                return _refusal(452, f"Setting {name} should not be changed.")
        return _ok()

    analyzer_off = {"enable_analyzer": "0"}
    client = make_client(handler)
    client._request("execute", data={"query": "SELECT 1"}, settings=analyzer_off)
    assert requests == [(True, "0"), (False, "0")]

    requests.clear()
    refused = {"enable_analyzer"}
    client = make_client(handler)
    client._request("execute", data={"query": "SELECT 1"}, settings=analyzer_off)
    assert requests == [(True, "0"), (True, None)]

    requests.clear()
    refused = {"workload", "enable_analyzer"}
    client = make_client(handler)
    client._request("execute", data={"query": "SELECT 1"}, settings=analyzer_off)
    assert requests == [(True, "0"), (False, "0"), (False, None)]


def test_lookups_a_page_may_wait_for_do_not_run_in_the_callers_background_workload(
    sent: tuple[ClickHouseClient, list[str | None]],
) -> None:
    client, workloads = sent
    with workload_scope(BACKGROUND_WORKLOAD):
        client._compute_pending_batches("svc")
        client._probe_materialized_cf_keys()
        client._probe_materialized_cmcd_cols()
    assert set(workloads) == {PAGE_WORKLOAD}


def test_insights_run_in_the_workload_of_whoever_waits_for_them(monkeypatch: pytest.MonkeyPatch) -> None:
    monkeypatch.setattr(evaluator, "_REFRESH_POOL", refresh_pool := ThreadPoolExecutor(max_workers=1))
    monkeypatch.setattr(evaluator, "_COLD_POOL", cold_pool := ThreadPoolExecutor(max_workers=1))
    monkeypatch.setattr(evaluator, "_store", lambda *_a: None)
    seen: dict[str, str | None] = {}

    def evaluate(name: str) -> Callable[..., tuple[dict[str, Any], bool]]:
        def run(on_meta: Any = None) -> tuple[dict[str, Any], bool]:
            seen[name] = current_workload()
            return {}, False

        return run

    release = threading.Event()
    refresh_pool.submit(release.wait, 5)
    try:
        with workload_scope(BACKGROUND_WORKLOAD), process_context_scope("insights_prewarmer"):
            prewarm = evaluator._start_or_join(("prewarm",), evaluate("prewarm"), interactive=False)
            promoted = evaluator._start_or_join(("promoted",), evaluate("promoted"), interactive=False)
        assert evaluator._start_or_join(("promoted",), evaluate("late"), interactive=True) is promoted
        promoted.future.result(5)
        forced = evaluator._start_or_join(("forced",), evaluate("forced"), interactive=False)
        behind = evaluator._start_or_join(
            ("behind",), evaluate("behind"), interactive=False, workload=BACKGROUND_WORKLOAD
        )
    finally:
        release.set()
    for job in (prewarm, forced, behind):
        job.future.result(5)
    refresh_pool.shutdown()
    cold_pool.shutdown()
    assert seen == {
        "prewarm": BACKGROUND_WORKLOAD,
        "promoted": None,
        "forced": None,
        "behind": BACKGROUND_WORKLOAD,
    }


def test_chart_defines_the_workloads_the_client_sends() -> None:
    values = (Path(__file__).parents[2] / "deploy/chart/clickhouse/values.yaml").read_text()
    for name in (PAGE_WORKLOAD, INGEST_WORKLOAD, BACKGROUND_WORKLOAD):
        assert f"CREATE WORKLOAD {name} " in values


def test_background_workload_caps_default_max_threads_and_respects_explicit_override(
    monkeypatch: pytest.MonkeyPatch, make_client: Callable[[Handler], ClickHouseClient]
) -> None:
    seen: list[tuple[str | None, str | None]] = []

    def handler(request: httpx.Request) -> httpx.Response:
        seen.append((request.url.params.get("workload"), request.url.params.get("max_threads")))
        return _ok()

    client = make_client(handler)
    monkeypatch.setenv("CLICKHOUSE_QUERY_MAX_THREADS", "6")
    monkeypatch.delenv("CLICKHOUSE_BACKGROUND_MAX_THREADS", raising=False)

    client.execute("SELECT 1")
    with workload_scope(BACKGROUND_WORKLOAD):
        client.execute("SELECT 1")
        client.execute("SELECT 1", settings={"max_threads": "3"})
    monkeypatch.setenv("CLICKHOUSE_BACKGROUND_MAX_THREADS", "not-a-number")
    with workload_scope(BACKGROUND_WORKLOAD):
        client.execute("SELECT 1")
    monkeypatch.setenv("CLICKHOUSE_BACKGROUND_MAX_THREADS", "1")
    with workload_scope(BACKGROUND_WORKLOAD):
        client.execute("SELECT 1")

    assert seen == [
        (PAGE_WORKLOAD, "6"),
        (BACKGROUND_WORKLOAD, "2"),
        (BACKGROUND_WORKLOAD, "3"),
        (BACKGROUND_WORKLOAD, "2"),
        (BACKGROUND_WORKLOAD, "1"),
    ]


def test_get_pending_batches_defers_stale_probe_to_background_workload(
    monkeypatch: pytest.MonkeyPatch, make_client: Callable[[Handler], ClickHouseClient]
) -> None:
    from uuid import UUID

    stale_bids = [str(UUID(int=i + 1)) for i in range(51)]
    seen: list[tuple[str | None, str | None, str]] = []
    bg_done = threading.Event()

    def handler(request: httpx.Request) -> httpx.Response:
        sql = request.read().decode("utf-8", errors="ignore")
        seen.append((request.url.params.get("workload"), request.url.params.get("max_threads"), sql))
        if "FROM `request_facts`" in sql:
            return _ok([])
        return _ok([{"domain": "request", "batch_id": bid, "is_stale": 1, "latest_version": 1} for bid in stale_bids])

    class _FakeTransport(httpx.BaseTransport):
        def handle_request(self, request: httpx.Request) -> httpx.Response:
            return handler(request)

    client = make_client(handler)
    # Bypass MockTransport short-circuit inside _get_pending_batches.
    client._http._transport = _FakeTransport()
    monkeypatch.setenv("CLICKHOUSE_QUERY_MAX_THREADS", "6")
    monkeypatch.delenv("CLICKHOUSE_BACKGROUND_MAX_THREADS", raising=False)

    orig_bg = client._refresh_pending_batches_bg

    def _wrapped_bg(service_id: str) -> None:
        try:
            orig_bg(service_id)
        finally:
            bg_done.set()

    monkeypatch.setattr(client, "_refresh_pending_batches_bg", _wrapped_bg)

    snap = client._get_pending_batches("svc_alpha")
    assert snap is not None
    # Unprobed stale batches stay conservatively fenced until background probe completes.
    assert set(snap.by_domain["request"]) == set(stale_bids)
    # Initial interactive leader call only queried publications, never request_facts.
    assert bg_done.wait(timeout=5.0)
    pub_calls = [item for item in seen if "high_scale_batch_publications" in item[2]]
    probe_calls = [item for item in seen if "FROM `request_facts`" in item[2]]
    assert len(pub_calls) >= 2
    assert pub_calls[0][:2] == (PAGE_WORKLOAD, "6")
    assert pub_calls[-1][:2] == (BACKGROUND_WORKLOAD, "2")
    assert probe_calls and all(item[:2] == (BACKGROUND_WORKLOAD, "2") for item in probe_calls)
    # After background probe completes, empty stale batches are pruned from cache.
    cached = client._get_pending_batches("svc_alpha")
    assert cached is not None and cached.by_domain == {}
